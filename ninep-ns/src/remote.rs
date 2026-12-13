//! Remote [`MountTarget`] adapter over [`ninep_client::ClientCore`].
//!
//! [`RemoteClientTarget`] bridges the sans-IO [`MountTarget`] interface to a
//! remote 9P2000 peer through [`ninep_client::ClientCore`], managing:
//!
//! - Automatic `Tversion` -> `Tattach` root handshake on downstream wire fid `0`.
//! - Bounded bijective mapping between monotonic [`TargetFid`] handles and
//!   reusable downstream wire `u32` fids (`1..=max_fids`).
//! - Bounded deferred `Tclunk` queueing when a retired fid is still busy on
//!   `ClientCore` (`AdmissionError::FidBusy` or temporary capacity pressure).
//! - Clean `Tflush` cancellation propagation and leak-free hard-retirement of
//!   in-flight operations (including newly created `Walk` fids).

use alloc::collections::BTreeMap;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use core::error::Error;
use core::fmt;

use ninep_client::AdmissionError;
use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_client::Status;
use ninep_server::CancelDisposition;
use ninep_server::RetireReason;
use ninep_transport::FrameId;
use ninep_wire::NOFID;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;

use crate::target::MountTarget;
use crate::target::TargetContext;
use crate::target::TargetFid;
use crate::target::TargetOpId;
use crate::target::TargetPoll;
use crate::target::TargetReply;
use crate::target::TargetRequest;
use crate::target::TargetStart;

/// Reserved downstream wire fid for the attached remote root directory.
const ROOT_FID: u32 = 0;

/// Default bounded maintenance step count when advancing completions inline.
const DEFAULT_DRIVE_STEP: usize = 64;

/// Configuration for [`RemoteClientTarget`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteTargetConfig {
    /// Limits passed directly to the underlying [`ClientCore`].
    pub client_limits: Limits,
    /// `msize` offered during the initial `Tversion` handshake.
    pub offered_msize: u32,
    /// User name (`uname`) sent in the root `Tattach`.
    pub uname: String,
    /// Attach tree name (`aname`) sent in the root `Tattach`.
    pub aname: String,
    /// Maximum concurrently allocated non-root downstream wire fids
    /// (bounded by `client_limits.fid_slots`).
    pub max_fids: usize,
    /// Maximum concurrently tracked pending operations
    /// (bounded by `client_limits.regular_slots`).
    pub max_pending_ops: usize,
    /// Maximum queued deferred downstream `Tclunk` wire fids.
    pub max_deferred_clunks: usize,
}

impl Default for RemoteTargetConfig {
    fn default() -> Self {
        Self {
            client_limits: Limits::default(),
            offered_msize: 65_536,
            uname: String::from("none"),
            aname: String::from("/"),
            max_fids: 128,
            max_pending_ops: 32,
            max_deferred_clunks: 128,
        }
    }
}

impl RemoteTargetConfig {
    /// Validates all configured bounds before constructing [`RemoteClientTarget`].
    pub fn validate(&self) -> Result<(), RemoteTargetError> {
        if self.max_fids == 0
            || self.max_fids > self.client_limits.fid_slots
            || self.max_fids >= NOFID as usize
        {
            return Err(RemoteTargetError::InvalidConfig);
        }
        if self.max_pending_ops == 0 || self.max_pending_ops > self.client_limits.regular_slots {
            return Err(RemoteTargetError::InvalidConfig);
        }
        if self.max_deferred_clunks == 0 {
            return Err(RemoteTargetError::InvalidConfig);
        }
        let offered = usize::try_from(self.offered_msize).ok();
        if offered
            .filter(|size| (ninep_wire::MIN_FRAME..=self.client_limits.max_frame).contains(size))
            .is_none()
        {
            return Err(RemoteTargetError::InvalidConfig);
        }
        if self.uname.len() > u16::MAX as usize
            || self.aname.len() > u16::MAX as usize
            || self.uname.as_bytes().contains(&0)
            || self.aname.as_bytes().contains(&0)
        {
            return Err(RemoteTargetError::InvalidConfig);
        }
        Ok(())
    }
}

/// Construction error returned by [`RemoteClientTarget::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteTargetError {
    /// One or more [`RemoteTargetConfig`] bounds were zero or out of range.
    InvalidConfig,
    /// Underlying [`ClientCore`] rejected construction or `Tversion` submission.
    Client(AdmissionError),
}

impl fmt::Display for RemoteTargetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig => f.write_str("invalid remote target configuration"),
            Self::Client(err) => write!(f, "remote client admission error: {err}"),
        }
    }
}

impl Error for RemoteTargetError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidConfig => None,
            Self::Client(err) => Some(err),
        }
    }
}

/// Lifecycle state of a [`RemoteClientTarget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteTargetState {
    /// Initial `Tversion` frame has been queued; awaiting `Rversion`.
    NegotiatingVersion,
    /// `Rversion` succeeded and root `Tattach` on wire fid `0` is in flight.
    AttachingRoot,
    /// Root `Rattach` succeeded; target is ready to accept [`TargetRequest`]s.
    Ready,
    /// Target permanently failed or disconnected.
    Failed,
}

#[derive(Clone, Copy, Debug)]
enum OpKind {
    Walk { newfid: u32, expected_len: usize },
    Open,
    Create,
    Read,
    Write,
    Stat,
    Wstat,
    Remove { wire_fid: u32 },
}

enum OpState {
    InFlight { req_id: RequestId },
    Ready(Result<TargetReply, String>),
    CancelAcknowledged,
}

struct TrackedOp {
    kind: OpKind,
    state: OpState,
}

/// Sans-IO [`MountTarget`] backed by a remote 9P2000 peer via [`ClientCore`].
pub struct RemoteClientTarget {
    config: RemoteTargetConfig,
    client: ClientCore,
    state: RemoteTargetState,
    failure_reason: Option<String>,
    version_req: Option<RequestId>,
    attach_req: Option<RequestId>,
    root_qid: Option<Qid>,

    // Bounded monotonic external IDs.
    next_target_fid: Option<u64>,
    next_op_id: Option<u64>,

    // Bijective external fid -> downstream wire fid (`1..=max_fids`).
    target_fids: BTreeMap<TargetFid, u32>,
    next_wire_fid: u32,
    free_wire_fids: VecDeque<u32>,

    // Active and orphaned operations.
    ops: BTreeMap<TargetOpId, TrackedOp>,
    req_to_op: BTreeMap<RequestId, TargetOpId>,
    orphaned_ops: BTreeMap<RequestId, OpKind>,

    // Bounded deferred `Tclunk` queue and in-flight `Tclunk` tracker.
    deferred_clunks: VecDeque<u32>,
    in_flight_clunks: BTreeMap<RequestId, u32>,
}

impl RemoteClientTarget {
    /// Constructs a new [`RemoteClientTarget`] and queues the initial `Tversion` frame.
    pub fn new(config: RemoteTargetConfig) -> Result<Self, RemoteTargetError> {
        config.validate()?;
        let mut client =
            ClientCore::new(config.client_limits).map_err(RemoteTargetError::Client)?;
        let version_req = client
            .begin_version(config.offered_msize)
            .map_err(RemoteTargetError::Client)?;
        Ok(Self {
            config,
            client,
            state: RemoteTargetState::NegotiatingVersion,
            failure_reason: None,
            version_req: Some(version_req),
            attach_req: None,
            root_qid: None,
            next_target_fid: Some(1),
            next_op_id: Some(1),
            target_fids: BTreeMap::new(),
            next_wire_fid: 1,
            free_wire_fids: VecDeque::new(),
            ops: BTreeMap::new(),
            req_to_op: BTreeMap::new(),
            orphaned_ops: BTreeMap::new(),
            deferred_clunks: VecDeque::new(),
            in_flight_clunks: BTreeMap::new(),
        })
    }

    /// Returns the current lifecycle state of this remote target.
    pub fn state(&self) -> RemoteTargetState {
        self.state
    }

    /// Returns `true` once version negotiation and root attach have completed.
    pub fn is_ready(&self) -> bool {
        self.state == RemoteTargetState::Ready && self.client.status() == Status::Ready
    }

    /// Returns the terminal failure message if the target entered [`RemoteTargetState::Failed`].
    pub fn failure_reason(&self) -> Option<&str> {
        self.failure_reason.as_deref()
    }

    /// Returns the number of currently allocated non-root downstream wire fids
    /// (live target fids, in-flight walk/remove fids, deferred clunks, and in-flight clunks).
    pub fn active_fids(&self) -> usize {
        let allocated = usize::try_from(self.next_wire_fid.saturating_sub(1)).unwrap_or(usize::MAX);
        allocated.saturating_sub(self.free_wire_fids.len())
    }

    /// Returns the number of retired wire fids currently queued for deferred `Tclunk`.
    pub fn deferred_clunks(&self) -> usize {
        self.deferred_clunks.len()
    }

    /// Returns the number of pending or uncollected operations tracked by this target
    /// (including hard-retired operations still settling on [`ClientCore`]).
    pub fn pending_ops(&self) -> usize {
        self.ops.len().saturating_add(self.orphaned_ops.len())
    }

    /// Borrows the underlying [`ClientCore`] for read-only inspection.
    pub fn client(&self) -> &ClientCore {
        &self.client
    }

    /// Pumps nonblocking outbound writes, inbound frame decoding, and internal completion
    /// maintenance over any [`ninep_transport::NonblockingIo`] stream.
    ///
    /// Performs at most `budget` IO/maintenance steps and returns the number of work units used.
    /// Returns `Err` if the peer closes, framing fails, or the remote target enters
    /// [`RemoteTargetState::Failed`].
    #[cfg(feature = "std")]
    pub fn pump_io<I: ninep_transport::NonblockingIo>(
        &mut self,
        io: &mut I,
        decoder: &mut ninep_transport::FrameDecoder,
        budget: usize,
    ) -> Result<usize, String> {
        if budget == 0 {
            return Ok(0);
        }
        if !self.is_healthy() {
            return Err(self.failure_message());
        }

        let mut work = 0usize;

        // 1. Flush queued outbound frames.
        work += self.pump_writes(io, budget - work)?;

        // 2. Read inbound bytes, decode complete frames, and deliver to `ClientCore`.
        let mut buf = [0u8; 4096];
        while work < budget && self.is_healthy() {
            if decoder.buffered_bytes() == 0 && decoder.max_frame() != self.client.max_frame() {
                let _ = decoder.set_max_frame(self.client.max_frame());
            }
            match io.read(&mut buf) {
                Ok(0) => {
                    self.disconnect();
                    return Err(String::from("remote peer closed connection (EOF)"));
                }
                Ok(n) => {
                    let mut offset = 0usize;
                    while offset < n {
                        match decoder.feed(&buf[offset..n]) {
                            Ok(feed) => {
                                offset = offset.saturating_add(feed.consumed);
                                if let Some(packet) = feed.packet {
                                    self.inbound_receive(packet)?;
                                    work = work.saturating_add(1);
                                    if decoder.buffered_bytes() == 0
                                        && decoder.max_frame() != self.client.max_frame()
                                    {
                                        let _ = decoder.set_max_frame(self.client.max_frame());
                                    }
                                } else if feed.consumed == 0 {
                                    break;
                                }
                            }
                            Err(err) => {
                                let msg = format!("remote frame decode error: {err}");
                                self.enter_failed(msg.clone());
                                return Err(msg);
                            }
                        }
                    }
                    if !self.is_healthy() {
                        return Err(self.failure_message());
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                    work = work.saturating_add(1);
                }
                Err(err) => {
                    let msg = format!("remote transport read error: {err}");
                    self.enter_failed(msg.clone());
                    return Err(msg);
                }
            }
        }

        // 3. Advance remaining completions and deferred clunks.
        if work < budget {
            work = work.saturating_add(self.drive(budget - work));
        }

        // 4. Flush any newly queued outbound frames (e.g., `Tattach` or deferred `Tclunk`).
        if work < budget && self.is_healthy() && self.outbound_front().is_some() {
            work = work.saturating_add(self.pump_writes(io, budget - work)?);
        }

        if !self.is_healthy() {
            return Err(self.failure_message());
        }
        Ok(work)
    }

    #[cfg(feature = "std")]
    fn pump_writes<I: ninep_transport::NonblockingIo>(
        &mut self,
        io: &mut I,
        budget: usize,
    ) -> Result<usize, String> {
        let mut work = 0usize;
        while work < budget && self.is_healthy() {
            let Some((id, slice)) = self.outbound_front() else {
                break;
            };
            let slice_len = slice.len();
            match io.write(slice) {
                Ok(0) => {
                    let msg = String::from("remote transport write returned zero bytes");
                    self.enter_failed(msg.clone());
                    return Err(msg);
                }
                Ok(n) if n > slice_len => {
                    let msg = String::from("remote transport write count exceeded slice length");
                    self.enter_failed(msg.clone());
                    return Err(msg);
                }
                Ok(n) => {
                    if let Err(err) = self.outbound_written(id, n) {
                        let msg = format!("remote outbound write acknowledgement error: {err}");
                        self.enter_failed(msg.clone());
                        return Err(msg);
                    }
                    work = work.saturating_add(1);
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                    work = work.saturating_add(1);
                }
                Err(err) => {
                    let msg = format!("remote transport write error: {err}");
                    self.enter_failed(msg.clone());
                    return Err(msg);
                }
            }
        }
        Ok(work)
    }

    fn failure_message(&self) -> String {
        self.failure_reason
            .clone()
            .unwrap_or_else(|| String::from("remote target failed"))
    }

    fn enter_failed(&mut self, reason: String) {
        if self.failure_reason.is_none() {
            self.failure_reason = Some(reason);
        }
        self.state = RemoteTargetState::Failed;
        self.version_req = None;
        self.attach_req = None;

        if self.client.status() != Status::Closed {
            self.client.disconnect(CloseReason::Disconnected);
        }
        // Drain any residual completions from `ClientCore` so its internal queues stay tidy.
        while self.client.completion().is_some() {}

        let err_msg = self.failure_message();
        for tracked in self.ops.values_mut() {
            if matches!(tracked.state, OpState::InFlight { .. }) {
                tracked.state = OpState::Ready(Err(err_msg.clone()));
            }
        }
        self.req_to_op.clear();
        self.orphaned_ops.clear();
        self.target_fids.clear();
        self.deferred_clunks.clear();
        self.in_flight_clunks.clear();
        self.free_wire_fids.clear();
        self.next_wire_fid = 1;
    }

    fn alloc_target_fid(&mut self) -> Option<TargetFid> {
        let id = self.next_target_fid?;
        self.next_target_fid = id.checked_add(1);
        Some(TargetFid(id))
    }

    fn alloc_op_id(&mut self) -> Option<TargetOpId> {
        let id = self.next_op_id?;
        self.next_op_id = id.checked_add(1);
        Some(TargetOpId(id))
    }

    fn alloc_wire_fid(&mut self) -> Option<u32> {
        if let Some(fid) = self.free_wire_fids.pop_front() {
            return Some(fid);
        }
        let next = self.next_wire_fid;
        if usize::try_from(next).ok()? <= self.config.max_fids && next != NOFID {
            self.next_wire_fid = next.checked_add(1)?;
            Some(next)
        } else {
            None
        }
    }

    fn release_wire_fid(&mut self, wire_fid: u32) {
        if wire_fid == ROOT_FID || self.state == RemoteTargetState::Failed {
            return;
        }
        self.free_wire_fids.push_back(wire_fid);
    }

    fn retire_wire_fid(&mut self, wire_fid: u32) {
        if wire_fid == ROOT_FID || self.state != RemoteTargetState::Ready {
            return;
        }
        match self.client.submit(&Request::Clunk { fid: wire_fid }) {
            Ok(req_id) => {
                self.in_flight_clunks.insert(req_id, wire_fid);
            }
            Err(
                AdmissionError::FidBusy
                | AdmissionError::Capacity(_)
                | AdmissionError::Output(
                    ninep_transport::Error::QueueFull | ninep_transport::Error::ByteLimit,
                ),
            ) => {
                self.enqueue_deferred_clunk(wire_fid);
            }
            Err(AdmissionError::UnknownFid) => {
                self.release_wire_fid(wire_fid);
            }
            Err(AdmissionError::Closed) => {
                self.enter_failed(String::from("remote client closed during clunk"));
            }
            Err(err) => {
                self.enter_failed(format!("remote clunk submission failed: {err}"));
            }
        }
    }

    fn enqueue_deferred_clunk(&mut self, wire_fid: u32) {
        if self.deferred_clunks.len() >= self.config.max_deferred_clunks {
            // Try flushing at least one slot before failing closed.
            let _ = self.flush_deferred_clunks(1);
        }
        if self.deferred_clunks.len() >= self.config.max_deferred_clunks {
            self.enter_failed(String::from("deferred clunk queue capacity exceeded"));
            return;
        }
        self.deferred_clunks.push_back(wire_fid);
    }

    fn flush_deferred_clunks(&mut self, budget: usize) -> usize {
        if budget == 0 || self.state != RemoteTargetState::Ready || self.deferred_clunks.is_empty()
        {
            return 0;
        }
        let mut work = 0usize;
        let attempts = self.deferred_clunks.len();
        for _ in 0..attempts {
            if work >= budget || self.state != RemoteTargetState::Ready {
                break;
            }
            let Some(wire_fid) = self.deferred_clunks.pop_front() else {
                break;
            };
            match self.client.submit(&Request::Clunk { fid: wire_fid }) {
                Ok(req_id) => {
                    self.in_flight_clunks.insert(req_id, wire_fid);
                    work += 1;
                }
                Err(AdmissionError::FidBusy) => {
                    // Rotate busy fid to the back so non-busy fids can still make progress.
                    self.deferred_clunks.push_back(wire_fid);
                }
                Err(
                    AdmissionError::Capacity(_)
                    | AdmissionError::Output(
                        ninep_transport::Error::QueueFull | ninep_transport::Error::ByteLimit,
                    ),
                ) => {
                    // Global client capacity is saturated; stop trying for this step.
                    self.deferred_clunks.push_front(wire_fid);
                    break;
                }
                Err(AdmissionError::UnknownFid) => {
                    self.release_wire_fid(wire_fid);
                    work += 1;
                }
                Err(AdmissionError::Closed) => {
                    self.enter_failed(String::from("remote client closed during deferred clunk"));
                    break;
                }
                Err(err) => {
                    self.enter_failed(format!("deferred clunk submission failed: {err}"));
                    break;
                }
            }
        }
        work
    }

    fn handle_completion(&mut self, completion: Completion) {
        match completion {
            Completion::CancelSettled { .. } => {
                // Control-slot settlement; original operation already received
                // `Replied`, `Cancelled`, or `Failed`.
            }
            Completion::Replied { id, reply } => {
                if self.version_req == Some(id) {
                    self.handle_version_reply(reply);
                } else if self.attach_req == Some(id) {
                    self.handle_attach_reply(reply);
                } else if let Some(wire_fid) = self.in_flight_clunks.remove(&id) {
                    // Per 9P2000 `clunk(5)`, `ClientCore` retires the fid on both `Rclunk` and `Rerror`.
                    self.release_wire_fid(wire_fid);
                } else if let Some(op_id) = self.req_to_op.remove(&id) {
                    self.finish_op_reply(op_id, reply);
                } else if let Some(kind) = self.orphaned_ops.remove(&id) {
                    self.finish_orphaned_reply(kind, reply);
                }
            }
            Completion::Cancelled { id } => {
                if let Some(wire_fid) = self.in_flight_clunks.remove(&id) {
                    // A cancelled clunk leaves the wire fid live in `ClientCore`; retry clunking it.
                    self.retire_wire_fid(wire_fid);
                } else if let Some(op_id) = self.req_to_op.remove(&id) {
                    self.finish_op_cancelled(op_id);
                } else if let Some(kind) = self.orphaned_ops.remove(&id) {
                    self.finish_orphaned_cancelled(kind);
                }
            }
            Completion::Failed { id, reason, .. } => {
                let _ = self.in_flight_clunks.remove(&id);
                let _ = self.orphaned_ops.remove(&id);
                let msg = format!("remote connection failed: {reason:?}");
                if let Some(op_id) = self.req_to_op.remove(&id)
                    && let Some(tracked) = self.ops.get_mut(&op_id)
                {
                    tracked.state = OpState::Ready(Err(msg.clone()));
                }
                self.enter_failed(msg);
            }
        }
    }

    fn handle_version_reply(&mut self, reply: Reply) {
        self.version_req = None;
        match reply {
            Reply::Version { version, .. }
                if version == "9P2000" && self.client.status() == Status::Ready =>
            {
                let attach = Request::Attach {
                    fid: ROOT_FID,
                    afid: NOFID,
                    uname: self.config.uname.clone(),
                    aname: self.config.aname.clone(),
                };
                match self.client.submit(&attach) {
                    Ok(attach_id) => {
                        self.attach_req = Some(attach_id);
                        self.state = RemoteTargetState::AttachingRoot;
                    }
                    Err(err) => {
                        self.enter_failed(format!("root attach submission failed: {err}"));
                    }
                }
            }
            Reply::Version { version, .. } => {
                self.enter_failed(format!("remote peer declined 9P2000 version: {version}"));
            }
            Reply::Error { ename } => {
                self.enter_failed(format!("version handshake rejected: {ename}"));
            }
            _ => {
                self.enter_failed(String::from("unexpected reply to version handshake"));
            }
        }
    }

    fn handle_attach_reply(&mut self, reply: Reply) {
        self.attach_req = None;
        match reply {
            Reply::Attach { qid } => {
                self.root_qid = Some(qid);
                self.state = RemoteTargetState::Ready;
            }
            Reply::Error { ename } => {
                self.enter_failed(format!("root attach rejected: {ename}"));
            }
            _ => {
                self.enter_failed(String::from("unexpected reply to root attach"));
            }
        }
    }

    fn finish_op_reply(&mut self, op_id: TargetOpId, reply: Reply) {
        let Some(kind) = self.ops.get(&op_id).map(|tracked| tracked.kind) else {
            return;
        };
        let result = match (kind, reply) {
            (
                OpKind::Walk {
                    newfid,
                    expected_len,
                },
                Reply::Walk { qids },
            ) => {
                if qids.len() == expected_len {
                    if let Some(tfid) = self.alloc_target_fid() {
                        self.target_fids.insert(tfid, newfid);
                        Ok(TargetReply::Walk {
                            fid: Some(tfid),
                            qids,
                        })
                    } else {
                        self.retire_wire_fid(newfid);
                        Err(String::from("target fid identity exhausted"))
                    }
                } else {
                    // Partial walk: `ClientCore` already unreserved `newfid`.
                    self.release_wire_fid(newfid);
                    Ok(TargetReply::Walk { fid: None, qids })
                }
            }
            (OpKind::Walk { newfid, .. }, Reply::Error { ename }) => {
                self.release_wire_fid(newfid);
                Err(ename)
            }
            (OpKind::Walk { newfid, .. }, _) => {
                self.release_wire_fid(newfid);
                Err(String::from("unexpected reply for walk"))
            }
            (OpKind::Open, Reply::Open { qid, iounit }) => Ok(TargetReply::Open { qid, iounit }),
            (OpKind::Create, Reply::Create { qid, iounit }) => {
                Ok(TargetReply::Create { qid, iounit })
            }
            (OpKind::Read, Reply::Read { data }) => Ok(TargetReply::Read { data }),
            (OpKind::Write, Reply::Write { count }) => Ok(TargetReply::Write { count }),
            (OpKind::Stat, Reply::Stat { stat }) => Ok(TargetReply::Stat { stat }),
            (OpKind::Wstat, Reply::Wstat) => Ok(TargetReply::Wstat),
            (OpKind::Remove { wire_fid }, Reply::Remove) => {
                self.release_wire_fid(wire_fid);
                Ok(TargetReply::Remove)
            }
            (OpKind::Remove { wire_fid }, Reply::Error { ename }) => {
                // Per 9P2000 `remove(5)`, `ClientCore` retires `wire_fid` on `Rerror` as well.
                self.release_wire_fid(wire_fid);
                Err(ename)
            }
            (OpKind::Remove { wire_fid }, _) => {
                self.release_wire_fid(wire_fid);
                Err(String::from("unexpected reply for remove"))
            }
            (_, Reply::Error { ename }) => Err(ename),
            _ => Err(String::from("unexpected reply kind from remote peer")),
        };

        if let Some(tracked) = self.ops.get_mut(&op_id) {
            tracked.state = OpState::Ready(result);
        }
    }

    fn finish_op_cancelled(&mut self, op_id: TargetOpId) {
        let Some(kind) = self.ops.get(&op_id).map(|tracked| tracked.kind) else {
            return;
        };
        match kind {
            OpKind::Walk { newfid, .. } => {
                // `ClientCore` unreserved `newfid` when cancelling `Twalk`.
                self.release_wire_fid(newfid);
            }
            OpKind::Remove { wire_fid } => {
                // `ClientCore` kept `wire_fid` live when cancelling `Tremove`; clunk it.
                self.retire_wire_fid(wire_fid);
            }
            _ => {}
        }
        if let Some(tracked) = self.ops.get_mut(&op_id) {
            tracked.state = OpState::CancelAcknowledged;
        }
    }

    fn finish_orphaned_reply(&mut self, kind: OpKind, reply: Reply) {
        match (kind, reply) {
            (
                OpKind::Walk {
                    newfid,
                    expected_len,
                },
                Reply::Walk { qids },
            ) => {
                if qids.len() == expected_len {
                    // The orphaned walk won the race and established `newfid` on the remote peer.
                    self.retire_wire_fid(newfid);
                } else {
                    self.release_wire_fid(newfid);
                }
            }
            (OpKind::Walk { newfid, .. }, _) => {
                self.release_wire_fid(newfid);
            }
            (OpKind::Remove { wire_fid }, _) => {
                self.release_wire_fid(wire_fid);
            }
            _ => {}
        }
    }

    fn finish_orphaned_cancelled(&mut self, kind: OpKind) {
        match kind {
            OpKind::Walk { newfid, .. } => {
                self.release_wire_fid(newfid);
            }
            OpKind::Remove { wire_fid } => {
                self.retire_wire_fid(wire_fid);
            }
            _ => {}
        }
    }

    fn register_pending(&mut self, req_id: RequestId, kind: OpKind) -> TargetStart {
        let Some(op_id) = self.alloc_op_id() else {
            // Identity exhausted: best-effort cancel and track as orphan so no wire fid leaks.
            let _ = self.client.cancel(req_id);
            self.orphaned_ops.insert(req_id, kind);
            return TargetStart::Ready(Err(String::from("target operation identity exhausted")));
        };
        self.ops.insert(
            op_id,
            TrackedOp {
                kind,
                state: OpState::InFlight { req_id },
            },
        );
        self.req_to_op.insert(req_id, op_id);
        TargetStart::Pending(op_id)
    }

    fn clamp_read_count(&self, wire_fid: u32, requested: u32, ctx: TargetContext) -> u32 {
        let mut count = requested.min(ctx.read_capacity);
        if let Some(msize) = self.client.negotiated_msize() {
            let down_cap = u32::try_from(msize.saturating_sub(11)).unwrap_or(u32::MAX);
            count = count.min(down_cap);
        }
        if let Some(info) = self.client.fid(wire_fid)
            && info.iounit != 0
        {
            count = count.min(info.iounit);
        }
        count
    }

    fn drive_step_budget(&self) -> usize {
        self.config
            .client_limits
            .completion_slots
            .max(DEFAULT_DRIVE_STEP)
    }
}

impl MountTarget for RemoteClientTarget {
    fn is_healthy(&self) -> bool {
        self.state != RemoteTargetState::Failed && self.client.status() != Status::Closed
    }

    fn root_qid(&self) -> Option<Qid> {
        self.root_qid.clone()
    }

    fn start(&mut self, ctx: TargetContext, request: TargetRequest) -> TargetStart {
        if self.client.status() == Status::Closed && self.state != RemoteTargetState::Failed {
            self.enter_failed(String::from("remote client closed"));
        }
        match self.state {
            RemoteTargetState::Ready => {}
            RemoteTargetState::Failed => {
                return TargetStart::Ready(Err(self.failure_message()));
            }
            RemoteTargetState::NegotiatingVersion | RemoteTargetState::AttachingRoot => {
                return TargetStart::Ready(Err(String::from("remote target not ready")));
            }
        }

        if self.pending_ops() >= self.config.max_pending_ops {
            if let TargetRequest::Remove { fid } = request
                && let Some(wire_fid) = self.target_fids.remove(&fid)
            {
                self.retire_wire_fid(wire_fid);
            }
            return TargetStart::Ready(Err(String::from("pending operation capacity exhausted")));
        }

        match request {
            TargetRequest::Walk { base, names } => {
                let fid = match base {
                    None => ROOT_FID,
                    Some(tfid) => match self.target_fids.get(&tfid).copied() {
                        Some(wire_fid) => wire_fid,
                        None => return TargetStart::Ready(Err(String::from("unknown target fid"))),
                    },
                };
                let Some(newfid) = self.alloc_wire_fid() else {
                    return TargetStart::Ready(Err(String::from("fid capacity exhausted")));
                };
                let expected_len = names.len();
                match self.client.submit(&Request::Walk { fid, newfid, names }) {
                    Ok(req_id) => self.register_pending(
                        req_id,
                        OpKind::Walk {
                            newfid,
                            expected_len,
                        },
                    ),
                    Err(err) => {
                        self.release_wire_fid(newfid);
                        TargetStart::Ready(Err(format!("walk submission failed: {err}")))
                    }
                }
            }
            TargetRequest::Open { fid, mode } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Open {
                    fid: wire_fid,
                    mode,
                }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Open),
                    Err(err) => TargetStart::Ready(Err(format!("open submission failed: {err}"))),
                }
            }
            TargetRequest::Create {
                fid,
                name,
                perm,
                mode,
            } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Create {
                    fid: wire_fid,
                    name,
                    perm,
                    mode,
                }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Create),
                    Err(err) => TargetStart::Ready(Err(format!("create submission failed: {err}"))),
                }
            }
            TargetRequest::Read { fid, offset, count } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                let clamped = self.clamp_read_count(wire_fid, count, ctx);
                match self.client.submit(&Request::Read {
                    fid: wire_fid,
                    offset,
                    count: clamped,
                }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Read),
                    Err(err) => TargetStart::Ready(Err(format!("read submission failed: {err}"))),
                }
            }
            TargetRequest::Write { fid, offset, data } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Write {
                    fid: wire_fid,
                    offset,
                    data,
                }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Write),
                    Err(err) => TargetStart::Ready(Err(format!("write submission failed: {err}"))),
                }
            }
            TargetRequest::Stat { fid } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Stat { fid: wire_fid }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Stat),
                    Err(err) => TargetStart::Ready(Err(format!("stat submission failed: {err}"))),
                }
            }
            TargetRequest::Wstat { fid, stat } => {
                let Some(wire_fid) = self.target_fids.get(&fid).copied() else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Wstat {
                    fid: wire_fid,
                    stat,
                }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Wstat),
                    Err(err) => TargetStart::Ready(Err(format!("wstat submission failed: {err}"))),
                }
            }
            TargetRequest::Remove { fid } => {
                let Some(wire_fid) = self.target_fids.remove(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                match self.client.submit(&Request::Remove { fid: wire_fid }) {
                    Ok(req_id) => self.register_pending(req_id, OpKind::Remove { wire_fid }),
                    Err(err) => {
                        // Per 9P2000 `remove(5)`, `fid` is retired even when remove fails.
                        self.retire_wire_fid(wire_fid);
                        TargetStart::Ready(Err(format!("remove submission failed: {err}")))
                    }
                }
            }
        }
    }

    fn poll_op(&mut self, op: TargetOpId) -> TargetPoll {
        let budget = self.drive_step_budget();
        let _ = self.drive(budget);
        match self.ops.get(&op).map(|tracked| &tracked.state) {
            None => TargetPoll::Ready(Err(String::from("unknown target operation"))),
            Some(OpState::InFlight { .. }) => TargetPoll::Pending,
            Some(OpState::Ready(_)) => {
                let tracked = self.ops.remove(&op).expect("verified ready op");
                match tracked.state {
                    OpState::Ready(res) => TargetPoll::Ready(res),
                    _ => unreachable!("verified ready state"),
                }
            }
            Some(OpState::CancelAcknowledged) => {
                let _ = self.ops.remove(&op);
                TargetPoll::CancelAcknowledged
            }
        }
    }

    fn cancel_op(&mut self, op: TargetOpId) -> CancelDisposition {
        let budget = self.drive_step_budget();
        let _ = self.drive(budget);
        let req_id = match self.ops.get(&op).map(|tracked| &tracked.state) {
            None => return CancelDisposition::Acknowledged,
            Some(OpState::Ready(_)) => return CancelDisposition::FinishOriginal,
            Some(OpState::CancelAcknowledged) => return CancelDisposition::Acknowledged,
            Some(OpState::InFlight { req_id }) => *req_id,
        };

        match self.client.cancel(req_id) {
            Ok(_) => CancelDisposition::Pending,
            Err(AdmissionError::NotPending) => {
                // Completion may still be queued in `ClientCore`; drain and re-check.
                let _ = self.drive(budget);
                match self.ops.get(&op).map(|tracked| &tracked.state) {
                    Some(OpState::Ready(_)) => CancelDisposition::FinishOriginal,
                    Some(OpState::CancelAcknowledged) | None => CancelDisposition::Acknowledged,
                    Some(OpState::InFlight { .. }) => CancelDisposition::FinishOriginal,
                }
            }
            Err(AdmissionError::Closed) => {
                self.enter_failed(String::from("remote client closed during cancel"));
                CancelDisposition::FinishOriginal
            }
            Err(_) => {
                // Cannot enqueue `Tflush` (e.g., control slot or output buffer full);
                // allow the original operation to finish.
                CancelDisposition::FinishOriginal
            }
        }
    }

    fn hard_retire_op(&mut self, op: TargetOpId, _reason: RetireReason) {
        let Some(tracked) = self.ops.remove(&op) else {
            return;
        };
        match tracked.state {
            OpState::InFlight { req_id } => {
                self.req_to_op.remove(&req_id);
                if self.client.status() == Status::Ready {
                    let _ = self.client.cancel(req_id);
                    self.orphaned_ops.insert(req_id, tracked.kind);
                }
            }
            OpState::Ready(Ok(TargetReply::Walk {
                fid: Some(tfid), ..
            })) => {
                // Unpolled walk succeeded and allocated a fid; clunk it to prevent leaks.
                self.clunk(tfid);
            }
            OpState::Ready(_) | OpState::CancelAcknowledged => {}
        }
    }

    fn clunk(&mut self, fid: TargetFid) {
        let Some(wire_fid) = self.target_fids.remove(&fid) else {
            return;
        };
        self.retire_wire_fid(wire_fid);
    }

    fn drive(&mut self, budget: usize) -> usize {
        if budget == 0 {
            return 0;
        }
        let mut work = 0usize;
        while work < budget {
            let Some(completion) = self.client.completion() else {
                break;
            };
            self.handle_completion(completion);
            work += 1;
        }
        if self.client.status() == Status::Closed && self.state != RemoteTargetState::Failed {
            self.enter_failed(String::from("remote client closed"));
        }
        if work < budget && self.state == RemoteTargetState::Ready {
            work += self.flush_deferred_clunks(budget - work);
        }
        work
    }

    fn retire_all(&mut self, reason: RetireReason) {
        let op_ids: alloc::vec::Vec<TargetOpId> = self.ops.keys().copied().collect();
        for op_id in op_ids {
            self.hard_retire_op(op_id, reason);
        }
        if self.is_ready() {
            let fids: alloc::vec::Vec<TargetFid> = self.target_fids.keys().copied().collect();
            for fid in fids {
                self.clunk(fid);
            }
        } else if !self.is_healthy() {
            self.target_fids.clear();
            self.orphaned_ops.clear();
            self.deferred_clunks.clear();
            self.in_flight_clunks.clear();
            self.free_wire_fids.clear();
            self.next_wire_fid = 1;
        }
    }

    fn outbound_front(&self) -> Option<(FrameId, &[u8])> {
        self.client.front()
    }

    fn outbound_written(
        &mut self,
        id: FrameId,
        count: usize,
    ) -> Result<(), ninep_transport::Error> {
        self.client.written(id, count).map(|_| ())
    }

    fn inbound_receive(&mut self, packet: Packet) -> Result<(), String> {
        if self.state == RemoteTargetState::Failed {
            return Err(self.failure_message());
        }
        match self.client.receive(packet) {
            Ok(()) => {
                let budget = self.drive_step_budget();
                let _ = self.drive(budget);
                Ok(())
            }
            Err(err) => {
                let msg = format!("remote protocol error: {err}");
                self.enter_failed(msg.clone());
                Err(msg)
            }
        }
    }

    fn disconnect(&mut self) {
        self.client.disconnect(CloseReason::Disconnected);
        self.enter_failed(String::from("remote transport disconnected"));
    }
}

#[cfg(feature = "std")]
impl ninep_transport::ProtocolPort for RemoteClientTarget {
    type Error = String;

    fn state(&self) -> ninep_transport::PortState {
        if self.is_healthy() {
            ninep_transport::PortState::Accepting
        } else {
            ninep_transport::PortState::Closed
        }
    }

    fn max_frame(&self) -> usize {
        self.client.max_frame()
    }

    fn receive(&mut self, packet: Packet) -> Result<(), String> {
        self.inbound_receive(packet)
    }

    fn poll_backend(&mut self, budget: usize) -> Result<usize, String> {
        let used = self.drive(budget);
        if self.is_healthy() {
            Ok(used)
        } else {
            Err(self.failure_message())
        }
    }

    fn front(&self) -> Option<(FrameId, &[u8])> {
        self.outbound_front()
    }

    fn written(&mut self, id: FrameId, count: usize) -> Result<(), ninep_transport::Error> {
        self.outbound_written(id, count)
    }

    fn close(&mut self, _cause: ninep_transport::CloseCause) {
        self.disconnect();
    }
}
