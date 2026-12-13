//! In-process [`MountTarget`] adapter over any [`ninep_server::Backend`].

use alloc::collections::BTreeMap;
use alloc::collections::VecDeque;
use alloc::string::String;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use ninep_server::Backend;
use ninep_server::BackendEvent;
use ninep_server::BackendReply;
use ninep_server::CancelDisposition;
use ninep_server::CloseReason;
use ninep_server::Context;
use ninep_server::FidEntry;
use ninep_server::FidState;
use ninep_server::FidTable;
use ninep_server::RetireReason;
use ninep_server::Start;
use ninep_wire::NOFID;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;

use crate::path::MAX_WALK_ELEMENTS;
use crate::target::MountTarget;
use crate::target::TargetContext;
use crate::target::TargetFid;
use crate::target::TargetOpId;
use crate::target::TargetPoll;
use crate::target::TargetReply;
use crate::target::TargetRequest;
use crate::target::TargetStart;

const ROOT_WIRE_FID: u32 = 0;
const ATTACH_MSIZE: u32 = 8192;

/// Resource bounds enforced by [`LocalBackendTarget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalTargetLimits {
    /// Maximum number of active user-allocated [`TargetFid`] handles (excluding internal root fid).
    pub max_fids: usize,
    /// Maximum number of concurrent in-flight [`TargetOpId`] operations.
    pub max_pending: usize,
}

impl Default for LocalTargetLimits {
    fn default() -> Self {
        Self {
            max_fids: 256,
            max_pending: 64,
        }
    }
}

impl LocalTargetLimits {
    /// Validates that every configured bound is non-zero and representable.
    pub fn validate(&self) -> Result<(), LocalTargetError> {
        let max_wire = (u32::MAX as usize) - 1;
        if self.max_fids == 0 || self.max_pending == 0 || self.max_fids >= max_wire {
            return Err(LocalTargetError::InvalidLimits);
        }
        Ok(())
    }
}

/// Errors returned when constructing or attaching a [`LocalBackendTarget`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LocalTargetError {
    /// One or more [`LocalTargetLimits`] fields were zero or out of range.
    InvalidLimits,
    /// Root `Tattach` against the wrapped backend failed synchronously.
    AttachFailed(String),
}

impl fmt::Display for LocalTargetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => f.write_str("invalid local target limits"),
            Self::AttachFailed(msg) => write!(f, "local target attach failed: {msg}"),
        }
    }
}

impl Error for LocalTargetError {}

enum AttachState<P> {
    Attached,
    Pending { context: Context, pending: P },
    Detached,
}

enum OpKind {
    Walk {
        base_wire: u32,
        new_wire: u32,
        expected_len: usize,
        source_qid: Qid,
    },
    Open {
        wire_fid: u32,
        mode: u8,
    },
    Create {
        wire_fid: u32,
        mode: u8,
    },
    Read {
        wire_fid: u32,
        read_capacity: u32,
    },
    Write {
        wire_fid: u32,
        write_len: u32,
    },
    Stat {
        wire_fid: u32,
    },
    Wstat {
        wire_fid: u32,
    },
    Remove {
        target_fid: TargetFid,
        wire_fid: u32,
    },
}

impl OpKind {
    fn references_wire(&self, wire_fid: u32) -> bool {
        match *self {
            Self::Walk {
                base_wire,
                new_wire,
                ..
            } => base_wire == wire_fid || new_wire == wire_fid,
            Self::Open { wire_fid: w, .. }
            | Self::Create { wire_fid: w, .. }
            | Self::Read { wire_fid: w, .. }
            | Self::Write { wire_fid: w, .. }
            | Self::Stat { wire_fid: w }
            | Self::Wstat { wire_fid: w }
            | Self::Remove { wire_fid: w, .. } => w == wire_fid,
        }
    }
}

struct PendingOp<P> {
    context: Context,
    pending: P,
    kind: OpKind,
}

struct DeferredClose<F> {
    wire_fid: u32,
    value: F,
}

/// Sans-IO [`MountTarget`] wrapping an in-process [`ninep_server::Backend`] without wire framing.
///
/// Maintains an internal [`FidTable`] with wire fid `0` reserved for the attached backend root,
/// translating [`TargetRequest`] operations directly into [`ninep_server::Backend`] calls while
/// enforcing explicit fid and pending-operation bounds.
pub struct LocalBackendTarget<B: Backend> {
    backend: B,
    limits: LocalTargetLimits,
    uname: String,
    aname: String,
    fids: FidTable<B::Fid>,
    target_to_wire: BTreeMap<TargetFid, u32>,
    free_wire_fids: Vec<u32>,
    next_wire_fid: u32,
    next_target_fid: Option<u64>,
    next_op_id: Option<u64>,
    epoch: u64,
    pending: BTreeMap<TargetOpId, PendingOp<B::Pending>>,
    deferred_closes: VecDeque<DeferredClose<B::Fid>>,
    attach_state: AttachState<B::Pending>,
    root_qid: Option<Qid>,
    healthy: bool,
}

impl<B: Backend> LocalBackendTarget<B> {
    /// Creates a new [`LocalBackendTarget`] and attaches to the backend root (`uname = "none"`,
    /// `aname = "/"`).
    ///
    /// Synchronous backends (such as [`ninep_server::HelloBackend`]) finish attaching immediately.
    /// Asynchronous backends whose `Attach` returns [`Start::Pending`] remain pending until
    /// [`MountTarget::drive`] completes the attach.
    pub fn new(backend: B, limits: LocalTargetLimits) -> Result<Self, LocalTargetError> {
        Self::attach_root(backend, limits, "none", "/")
    }

    /// Creates a new [`LocalBackendTarget`] and attaches to the backend root with explicit
    /// `uname` and `aname`.
    pub fn attach_root(
        backend: B,
        limits: LocalTargetLimits,
        uname: &str,
        aname: &str,
    ) -> Result<Self, LocalTargetError> {
        limits.validate()?;
        let table_limit = limits
            .max_fids
            .checked_add(1)
            .ok_or(LocalTargetError::InvalidLimits)?;
        let fids = FidTable::new(table_limit).map_err(|_| LocalTargetError::InvalidLimits)?;

        let mut target = Self {
            backend,
            limits,
            uname: String::from(uname),
            aname: String::from(aname),
            fids,
            target_to_wire: BTreeMap::new(),
            free_wire_fids: Vec::new(),
            next_wire_fid: 1,
            next_target_fid: Some(1),
            next_op_id: Some(1),
            epoch: 1,
            pending: BTreeMap::new(),
            deferred_closes: VecDeque::new(),
            attach_state: AttachState::Detached,
            root_qid: None,
            healthy: true,
        };

        target.begin_attach()?;
        Ok(target)
    }

    /// Returns a shared reference to the wrapped [`Backend`].
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Returns a mutable reference to the wrapped [`Backend`].
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }

    /// Returns the configured [`LocalTargetLimits`].
    pub fn limits(&self) -> LocalTargetLimits {
        self.limits
    }

    /// Permanently marks this target unhealthy so subsequent operations fail immediately.
    pub fn mark_unhealthy(&mut self) {
        self.healthy = false;
    }

    /// Returns the number of currently live user-allocated [`TargetFid`] handles.
    pub fn active_fids(&self) -> usize {
        self.target_to_wire.len()
    }

    /// Returns the number of currently in-flight [`TargetOpId`] operations.
    pub fn pending_ops(&self) -> usize {
        self.pending.len()
    }

    fn begin_attach(&mut self) -> Result<(), LocalTargetError> {
        self.fids.reserve(ROOT_WIRE_FID).map_err(|_| {
            LocalTargetError::AttachFailed(String::from("failed to reserve root fid"))
        })?;
        let op_id = self.alloc_op_id().ok_or_else(|| {
            self.fids.remove(ROOT_WIRE_FID);
            LocalTargetError::AttachFailed(String::from("operation id exhausted"))
        })?;
        let context = Context {
            epoch: self.epoch,
            operation: op_id,
            msize: ATTACH_MSIZE,
            read_capacity: 0,
        };
        let req = Request::Attach {
            fid: ROOT_WIRE_FID,
            afid: NOFID,
            uname: self.uname.clone(),
            aname: self.aname.clone(),
        };
        match self.backend.start(context, &req, &self.fids) {
            Start::Ready(result) => self.finish_attach(result),
            Start::Pending(pending) => {
                self.attach_state = AttachState::Pending { context, pending };
                Ok(())
            }
        }
    }

    fn finish_attach(
        &mut self,
        result: Result<BackendReply<B::Fid>, String>,
    ) -> Result<(), LocalTargetError> {
        match result {
            Ok(BackendReply {
                reply: Reply::Attach { qid },
                replacement: Some(root_fid),
            }) => {
                let entry = FidEntry {
                    value: root_fid,
                    state: FidState::Unopened,
                    qid: qid.clone(),
                    iounit: 0,
                    busy: false,
                    mode: 0,
                };
                if let Err((_, entry)) = self.fids.install_reserved(ROOT_WIRE_FID, entry) {
                    self.backend.close_fid(entry.value);
                    self.fids.remove(ROOT_WIRE_FID);
                    self.healthy = false;
                    self.attach_state = AttachState::Detached;
                    return Err(LocalTargetError::AttachFailed(String::from(
                        "root fid slot not reserved",
                    )));
                }
                self.root_qid = Some(qid);
                self.attach_state = AttachState::Attached;
                Ok(())
            }
            Ok(BackendReply { replacement, .. }) => {
                if let Some(value) = replacement {
                    self.backend.close_fid(value);
                }
                self.fids.remove(ROOT_WIRE_FID);
                self.healthy = false;
                self.attach_state = AttachState::Detached;
                Err(LocalTargetError::AttachFailed(String::from(
                    "invalid attach reply from backend",
                )))
            }
            Err(msg) => {
                self.fids.remove(ROOT_WIRE_FID);
                self.healthy = false;
                self.attach_state = AttachState::Detached;
                Err(LocalTargetError::AttachFailed(sanitize_error(msg)))
            }
        }
    }

    fn poll_attach_once(&mut self) -> bool {
        let AttachState::Pending { context, pending } = &mut self.attach_state else {
            return false;
        };
        let event = self.backend.poll(*context, pending);
        match event {
            BackendEvent::Pending => true,
            BackendEvent::Reply(result) => {
                self.attach_state = AttachState::Detached;
                let _ = self.finish_attach(result);
                true
            }
            BackendEvent::CancelAcknowledged => {
                self.fids.remove(ROOT_WIRE_FID);
                self.attach_state = AttachState::Detached;
                self.healthy = false;
                true
            }
        }
    }

    fn alloc_op_id(&mut self) -> Option<u64> {
        let id = self.next_op_id?;
        self.next_op_id = id.checked_add(1);
        Some(id)
    }

    fn alloc_target_fid(&mut self) -> Option<TargetFid> {
        let id = self.next_target_fid?;
        self.next_target_fid = id.checked_add(1);
        Some(TargetFid(id))
    }

    fn alloc_wire_fid(&mut self) -> Option<u32> {
        if let Some(wire) = self.free_wire_fids.pop() {
            return Some(wire);
        }
        if self.next_wire_fid == NOFID {
            return None;
        }
        let wire = self.next_wire_fid;
        self.next_wire_fid += 1;
        Some(wire)
    }

    fn recycle_wire_fid(&mut self, wire_fid: u32) {
        if wire_fid != ROOT_WIRE_FID && !self.free_wire_fids.contains(&wire_fid) {
            self.free_wire_fids.push(wire_fid);
        }
    }

    fn is_wire_referenced(&self, wire_fid: u32) -> bool {
        self.pending
            .values()
            .any(|op| op.kind.references_wire(wire_fid))
    }

    fn flush_deferred_closes(&mut self, budget: usize) -> usize {
        let mut used = 0;
        let mut remaining = self.deferred_closes.len();
        while used < budget && remaining > 0 {
            remaining -= 1;
            let Some(item) = self.deferred_closes.pop_front() else {
                break;
            };
            if self.is_wire_referenced(item.wire_fid) {
                self.deferred_closes.push_back(item);
            } else {
                self.backend.close_fid(item.value);
                self.recycle_wire_fid(item.wire_fid);
                used += 1;
            }
        }
        used
    }

    fn complete_op(
        &mut self,
        kind: OpKind,
        result: Result<BackendReply<B::Fid>, String>,
    ) -> Result<TargetReply, String> {
        match kind {
            OpKind::Walk {
                new_wire,
                expected_len,
                source_qid,
                ..
            } => match result {
                Ok(BackendReply {
                    reply: Reply::Walk { qids },
                    replacement,
                }) => {
                    if qids.len() > expected_len || (expected_len != 0 && qids.is_empty()) {
                        if let Some(value) = replacement {
                            self.backend.close_fid(value);
                        }
                        self.fids.remove(new_wire);
                        self.recycle_wire_fid(new_wire);
                        return Err(String::from("invalid walk reply from backend"));
                    }
                    if qids.len() == expected_len {
                        let Some(value) = replacement else {
                            self.fids.remove(new_wire);
                            self.recycle_wire_fid(new_wire);
                            return Err(String::from("backend omitted replacement fid on walk"));
                        };
                        let Some(target_fid) = self.alloc_target_fid() else {
                            self.backend.close_fid(value);
                            self.fids.remove(new_wire);
                            self.recycle_wire_fid(new_wire);
                            return Err(String::from("target fid space exhausted"));
                        };
                        let qid = qids.last().cloned().unwrap_or(source_qid);
                        let entry = FidEntry {
                            value,
                            state: FidState::Unopened,
                            qid,
                            iounit: 0,
                            busy: false,
                            mode: 0,
                        };
                        if let Err((_, entry)) = self.fids.install_reserved(new_wire, entry) {
                            self.backend.close_fid(entry.value);
                            self.fids.remove(new_wire);
                            self.recycle_wire_fid(new_wire);
                            return Err(String::from("failed to install walked fid"));
                        }
                        self.target_to_wire.insert(target_fid, new_wire);
                        Ok(TargetReply::Walk {
                            fid: Some(target_fid),
                            qids,
                        })
                    } else {
                        if let Some(value) = replacement {
                            self.backend.close_fid(value);
                        }
                        self.fids.remove(new_wire);
                        self.recycle_wire_fid(new_wire);
                        Ok(TargetReply::Walk { fid: None, qids })
                    }
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    self.fids.remove(new_wire);
                    self.recycle_wire_fid(new_wire);
                    Err(String::from("unexpected reply kind for walk"))
                }
                Err(msg) => {
                    self.fids.remove(new_wire);
                    self.recycle_wire_fid(new_wire);
                    Err(sanitize_error(msg))
                }
            },
            OpKind::Open { wire_fid, mode } => match result {
                Ok(BackendReply {
                    reply: Reply::Open { qid, iounit },
                    replacement: Some(value),
                }) => {
                    let entry = FidEntry {
                        value,
                        state: FidState::Opened,
                        qid: qid.clone(),
                        iounit,
                        busy: false,
                        mode,
                    };
                    match self.fids.replace(wire_fid, entry) {
                        Ok(old) => {
                            self.backend.close_fid(old.value);
                            Ok(TargetReply::Open { qid, iounit })
                        }
                        Err((_, entry)) => {
                            self.backend.close_fid(entry.value);
                            Err(String::from("fid closed before open completed"))
                        }
                    }
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid open reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Create { wire_fid, mode } => match result {
                Ok(BackendReply {
                    reply: Reply::Create { qid, iounit },
                    replacement: Some(value),
                }) => {
                    let entry = FidEntry {
                        value,
                        state: FidState::Opened,
                        qid: qid.clone(),
                        iounit,
                        busy: false,
                        mode,
                    };
                    match self.fids.replace(wire_fid, entry) {
                        Ok(old) => {
                            self.backend.close_fid(old.value);
                            Ok(TargetReply::Create { qid, iounit })
                        }
                        Err((_, entry)) => {
                            self.backend.close_fid(entry.value);
                            Err(String::from("fid closed before create completed"))
                        }
                    }
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid create reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Read { read_capacity, .. } => match result {
                Ok(BackendReply {
                    reply: Reply::Read { data },
                    replacement,
                }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    if data.len() > read_capacity as usize {
                        return Err(String::from("backend read exceeded read capacity"));
                    }
                    Ok(TargetReply::Read { data })
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid read reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Write { write_len, .. } => match result {
                Ok(BackendReply {
                    reply: Reply::Write { count },
                    replacement,
                }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    if count > write_len {
                        return Err(String::from("backend write exceeded payload length"));
                    }
                    Ok(TargetReply::Write { count })
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid write reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Stat { .. } => match result {
                Ok(BackendReply {
                    reply: Reply::Stat { stat },
                    replacement,
                }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Ok(TargetReply::Stat { stat })
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid stat reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Wstat { .. } => match result {
                Ok(BackendReply {
                    reply: Reply::Wstat,
                    replacement,
                }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Ok(TargetReply::Wstat)
                }
                Ok(BackendReply { replacement, .. }) => {
                    if let Some(value) = replacement {
                        self.backend.close_fid(value);
                    }
                    Err(String::from("invalid wstat reply from backend"))
                }
                Err(msg) => Err(sanitize_error(msg)),
            },
            OpKind::Remove {
                target_fid,
                wire_fid,
            } => {
                // Per 9P2000 remove(5), fid is always retired even on error.
                self.target_to_wire.remove(&target_fid);
                if let Some(entry) = self.fids.remove(wire_fid) {
                    self.backend.close_fid(entry.value);
                    self.recycle_wire_fid(wire_fid);
                }
                match result {
                    Ok(BackendReply {
                        reply: Reply::Remove,
                        replacement,
                    }) => {
                        if let Some(value) = replacement {
                            self.backend.close_fid(value);
                        }
                        Ok(TargetReply::Remove)
                    }
                    Ok(BackendReply { replacement, .. }) => {
                        if let Some(value) = replacement {
                            self.backend.close_fid(value);
                        }
                        Err(String::from("invalid remove reply from backend"))
                    }
                    Err(msg) => Err(sanitize_error(msg)),
                }
            }
        }
    }

    fn cleanup_aborted_kind(&mut self, kind: OpKind) {
        if let OpKind::Walk { new_wire, .. } = kind {
            self.fids.remove(new_wire);
            self.recycle_wire_fid(new_wire);
        }
    }
}

impl<B: Backend> MountTarget for LocalBackendTarget<B> {
    fn is_healthy(&self) -> bool {
        self.healthy
    }

    fn root_qid(&self) -> Option<Qid> {
        self.root_qid.clone()
    }

    fn start(&mut self, ctx: TargetContext, request: TargetRequest) -> TargetStart {
        if !self.healthy {
            return TargetStart::Ready(Err(String::from("target unhealthy")));
        }
        if matches!(self.attach_state, AttachState::Pending { .. }) {
            let _ = self.poll_attach_once();
        }
        if !self.healthy {
            return TargetStart::Ready(Err(String::from("target unhealthy")));
        }
        if !matches!(self.attach_state, AttachState::Attached) {
            return TargetStart::Ready(Err(String::from("target root not attached")));
        }
        if self.pending.len() >= self.limits.max_pending {
            return TargetStart::Ready(Err(String::from(
                "local target pending operation limit reached",
            )));
        }

        let Some(op_id) = self.alloc_op_id() else {
            return TargetStart::Ready(Err(String::from("local target operation id exhausted")));
        };

        let (req, kind, read_capacity) = match request {
            TargetRequest::Walk { base, names } => {
                if names.len() > MAX_WALK_ELEMENTS {
                    return TargetStart::Ready(Err(String::from("too many walk elements")));
                }
                let base_wire = match base {
                    None => ROOT_WIRE_FID,
                    Some(tfid) => match self.target_to_wire.get(&tfid).copied() {
                        Some(w) => w,
                        None => return TargetStart::Ready(Err(String::from("unknown target fid"))),
                    },
                };
                let Some(base_entry) = self.fids.get(base_wire) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if base_entry.state != FidState::Unopened {
                    return TargetStart::Ready(Err(String::from("cannot walk an open fid")));
                }
                let source_qid = base_entry.qid.clone();

                if self.fids.len() + self.deferred_closes.len() > self.limits.max_fids {
                    return TargetStart::Ready(Err(String::from("local target fid limit reached")));
                }

                let Some(new_wire) = self.alloc_wire_fid() else {
                    return TargetStart::Ready(Err(String::from("wire fid space exhausted")));
                };
                if self.fids.reserve(new_wire).is_err() {
                    self.recycle_wire_fid(new_wire);
                    return TargetStart::Ready(Err(String::from("local target fid limit reached")));
                }
                let expected_len = names.len();
                (
                    Request::Walk {
                        fid: base_wire,
                        newfid: new_wire,
                        names,
                    },
                    OpKind::Walk {
                        base_wire,
                        new_wire,
                        expected_len,
                        source_qid,
                    },
                    0,
                )
            }
            TargetRequest::Open { fid, mode } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                let Some(entry) = self.fids.get(wire_fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if entry.state != FidState::Unopened {
                    return TargetStart::Ready(Err(String::from("fid already open")));
                }
                (
                    Request::Open {
                        fid: wire_fid,
                        mode,
                    },
                    OpKind::Open { wire_fid, mode },
                    0,
                )
            }
            TargetRequest::Create {
                fid,
                name,
                perm,
                mode,
            } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                let Some(entry) = self.fids.get(wire_fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if entry.state != FidState::Unopened {
                    return TargetStart::Ready(Err(String::from("fid already open")));
                }
                if entry.qid.kind & 0x80 == 0 {
                    return TargetStart::Ready(Err(String::from("not a directory")));
                }
                (
                    Request::Create {
                        fid: wire_fid,
                        name,
                        perm,
                        mode,
                    },
                    OpKind::Create { wire_fid, mode },
                    0,
                )
            }
            TargetRequest::Read { fid, offset, count } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                let Some(entry) = self.fids.get(wire_fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if entry.state != FidState::Opened {
                    return TargetStart::Ready(Err(String::from("fid is not open")));
                }
                let effective = count.min(ctx.read_capacity);
                (
                    Request::Read {
                        fid: wire_fid,
                        offset,
                        count: effective,
                    },
                    OpKind::Read {
                        wire_fid,
                        read_capacity: effective,
                    },
                    effective,
                )
            }
            TargetRequest::Write { fid, offset, data } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                let Some(entry) = self.fids.get(wire_fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if entry.state != FidState::Opened {
                    return TargetStart::Ready(Err(String::from("fid is not open")));
                }
                let write_len = match u32::try_from(data.len()) {
                    Ok(n) => n,
                    Err(_) => return TargetStart::Ready(Err(String::from("write too large"))),
                };
                (
                    Request::Write {
                        fid: wire_fid,
                        offset,
                        data,
                    },
                    OpKind::Write {
                        wire_fid,
                        write_len,
                    },
                    0,
                )
            }
            TargetRequest::Stat { fid } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if self.fids.get(wire_fid).is_none() {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                }
                (
                    Request::Stat { fid: wire_fid },
                    OpKind::Stat { wire_fid },
                    0,
                )
            }
            TargetRequest::Wstat { fid, stat } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if self.fids.get(wire_fid).is_none() {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                }
                (
                    Request::Wstat {
                        fid: wire_fid,
                        stat,
                    },
                    OpKind::Wstat { wire_fid },
                    0,
                )
            }
            TargetRequest::Remove { fid } => {
                let Some(&wire_fid) = self.target_to_wire.get(&fid) else {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                };
                if self.fids.get(wire_fid).is_none() {
                    return TargetStart::Ready(Err(String::from("unknown target fid")));
                }
                (
                    Request::Remove { fid: wire_fid },
                    OpKind::Remove {
                        target_fid: fid,
                        wire_fid,
                    },
                    0,
                )
            }
        };

        let context = Context {
            epoch: self.epoch,
            operation: op_id,
            msize: ctx.msize,
            read_capacity,
        };

        match self.backend.start(context, &req, &self.fids) {
            Start::Ready(result) => TargetStart::Ready(self.complete_op(kind, result)),
            Start::Pending(pending) => {
                let target_op = TargetOpId(op_id);
                self.pending.insert(
                    target_op,
                    PendingOp {
                        context,
                        pending,
                        kind,
                    },
                );
                TargetStart::Pending(target_op)
            }
        }
    }

    fn poll_op(&mut self, op: TargetOpId) -> TargetPoll {
        let Some(mut entry) = self.pending.remove(&op) else {
            return TargetPoll::Ready(Err(String::from("unknown pending operation")));
        };
        let event = self.backend.poll(entry.context, &mut entry.pending);
        match event {
            BackendEvent::Pending => {
                self.pending.insert(op, entry);
                TargetPoll::Pending
            }
            BackendEvent::Reply(result) => {
                let completed = self.complete_op(entry.kind, result);
                let _ = self.flush_deferred_closes(1);
                TargetPoll::Ready(completed)
            }
            BackendEvent::CancelAcknowledged => {
                self.cleanup_aborted_kind(entry.kind);
                let _ = self.flush_deferred_closes(1);
                TargetPoll::CancelAcknowledged
            }
        }
    }

    fn cancel_op(&mut self, op: TargetOpId) -> CancelDisposition {
        let Some(mut entry) = self.pending.remove(&op) else {
            return CancelDisposition::Acknowledged;
        };
        let disposition = self.backend.cancel(entry.context, &mut entry.pending);
        match disposition {
            CancelDisposition::Acknowledged => {
                self.cleanup_aborted_kind(entry.kind);
                let _ = self.flush_deferred_closes(1);
            }
            CancelDisposition::Pending | CancelDisposition::FinishOriginal => {
                self.pending.insert(op, entry);
            }
        }
        disposition
    }

    fn hard_retire_op(&mut self, op: TargetOpId, reason: RetireReason) {
        if let Some(entry) = self.pending.remove(&op) {
            self.backend.hard_retire(entry.pending, reason);
            self.cleanup_aborted_kind(entry.kind);
            let _ = self.flush_deferred_closes(1);
        }
    }

    fn clunk(&mut self, fid: TargetFid) {
        let Some(wire_fid) = self.target_to_wire.remove(&fid) else {
            return;
        };
        if let Some(entry) = self.fids.remove(wire_fid) {
            if self.is_wire_referenced(wire_fid) {
                self.deferred_closes.push_back(DeferredClose {
                    wire_fid,
                    value: entry.value,
                });
            } else {
                self.backend.close_fid(entry.value);
                self.recycle_wire_fid(wire_fid);
            }
        }
    }

    fn drive(&mut self, budget: usize) -> usize {
        let mut used = 0;
        if used < budget
            && matches!(self.attach_state, AttachState::Pending { .. })
            && self.poll_attach_once()
        {
            used += 1;
        }
        if used < budget {
            used += self.flush_deferred_closes(budget - used);
        }
        used
    }

    fn retire_all(&mut self, reason: RetireReason) {
        let pending = core::mem::take(&mut self.pending);
        for (_, entry) in pending {
            self.backend.hard_retire(entry.pending, reason);
            self.cleanup_aborted_kind(entry.kind);
        }

        if let AttachState::Pending { pending, .. } =
            core::mem::replace(&mut self.attach_state, AttachState::Detached)
        {
            self.backend.hard_retire(pending, reason);
        }

        for item in self.deferred_closes.drain(..) {
            self.backend.close_fid(item.value);
        }

        self.target_to_wire.clear();
        self.free_wire_fids.clear();
        self.next_wire_fid = 1;
        self.root_qid = None;

        for entry in self.fids.drain() {
            self.backend.close_fid(entry.value);
        }

        self.backend.retire_epoch(self.epoch, reason);
        self.epoch = self.epoch.saturating_add(1);

        if reason == RetireReason::Reset && self.healthy && self.begin_attach().is_err() {
            self.healthy = false;
        }
    }
}

impl<B: Backend> Drop for LocalBackendTarget<B> {
    fn drop(&mut self) {
        self.retire_all(RetireReason::Closed(CloseReason::PeerClosed));
    }
}

fn sanitize_error(mut msg: String) -> String {
    if msg.contains('\0') {
        msg = msg.replace('\0', " ");
    }
    if msg.is_empty() {
        return String::from("backend error");
    }
    msg
}
