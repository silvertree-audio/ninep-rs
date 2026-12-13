use crate::Backend;
use crate::BackendEvent;
use crate::CancelDisposition;
use crate::Context;
use crate::FidTable;
use alloc::collections::BTreeMap;
use alloc::collections::VecDeque;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use ninep_transport::FrameId;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Request;
#[cfg(test)]
mod counter_tests;
mod dispatch;
mod fids;
mod flush;
mod reply;
mod version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_frame: usize,
    pub regular_slots: usize,
    pub control_slots: usize,
    pub fid_slots: usize,
    pub outgoing_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame: 65536,
            regular_slots: 32,
            control_slots: 32,
            fid_slots: 128,
            outgoing_bytes: 4194304,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    InvalidLimits,
    Transport(ninep_transport::Error),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    PeerClosed,
    UnsupportedVersion,
    Protocol,
    Capacity,
    BackendContract,
    IdentityExhausted,
    Transport,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireReason {
    Reset,
    Closed(CloseReason),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Unversioned,
    VersionPending,
    Ready,
    ClosingVersion,
    Closed(CloseReason),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Pending,
    Suppressed,
    Queued,
    Written,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cancellation {
    None,
    Acknowledged,
    Pending,
    FinishOriginal,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Binding {
    fid: u32,
    incarnation: u64,
}
#[derive(Clone, Copy)]
enum Kind {
    Auth,
    Attach,
    Walk { count: usize, inplace: bool },
    Open(u8),
    Create(u8),
    Read,
    Write(u32),
    Clunk,
    Remove,
    Stat,
    Wstat,
}
struct Operation<P> {
    id: u64,
    tag: u16,
    kind: Kind,
    context: Context,
    pending: Option<P>,
    outcome: Outcome,
    cancellation: Cancellation,
    regular: bool,
    reserved: usize,
    reserved_fid: Option<Binding>,
    busy_fid: Option<Binding>,
    target: Option<Binding>,
    references: [Option<Binding>; 2],
    source_qid: Option<Qid>,
}
struct Retired<F> {
    binding: Binding,
    value: F,
}
struct Deferred<F> {
    value: F,
    retired: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub regular: usize,
    pub controls: usize,
    pub pending_tokens: usize,
    pub fids: usize,
    pub retired_fids: usize,
    pub outgoing_reserved_bytes: usize,
    pub deferred_closes: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Operation(u64),
    Control(u64),
    Resolved,
}
struct Control {
    id: u64,
    tag: u16,
    target: Target,
    previous: Option<u64>,
    queued: bool,
    reserved: usize,
}
#[derive(Clone, Copy)]
enum Owner {
    Operation(u64),
    Control(u64),
    Version(bool),
    Old,
}
struct Frame {
    id: FrameId,
    owner: Owner,
    bytes: usize,
}
/// No IO is performed. One owner serializes receive/poll/written calls.
/// Output reservations include retained frames, not backend allocations or RSS.
pub struct ServerCore<B: Backend> {
    backend: B,
    fids: FidTable<B::Fid>,
    output: OutputQueue,
    limits: Limits,
    status: Status,
    msize: usize,
    epoch: u64,
    next: Option<u64>,
    operations: Vec<Operation<B::Pending>>,
    controls: Vec<Control>,
    frames: Vec<Frame>,
    cursor: usize,
    deferred: VecDeque<Deferred<B::Fid>>,
    bindings: BTreeMap<u32, u64>,
    retired_fids: Vec<Retired<B::Fid>>,
}
impl<B: Backend> ServerCore<B> {
    pub fn new(backend: B, limits: Limits) -> Result<Self, ConfigError> {
        let slots = limits
            .regular_slots
            .checked_add(limits.control_slots)
            .filter(|n| *n <= 65535)
            .ok_or(ConfigError::InvalidLimits)?;
        if !(256..=65536).contains(&limits.max_frame)
            || limits.regular_slots == 0
            || limits.control_slots == 0
            || limits.outgoing_bytes < limits.max_frame
            || limits.outgoing_bytes > isize::MAX as usize
        {
            return Err(ConfigError::InvalidLimits);
        }
        let output = OutputQueue::new(QueueLimits {
            max_frame: limits.max_frame,
            max_frames: slots + 2,
            max_bytes: limits.outgoing_bytes,
        })
        .map_err(ConfigError::Transport)?;
        let mut deferred = VecDeque::new();
        deferred
            .try_reserve_exact(2)
            .map_err(|_| ConfigError::Transport(ninep_transport::Error::AllocationFailed))?;
        Ok(Self {
            backend,
            fids: FidTable::new(limits.fid_slots).map_err(|_| ConfigError::InvalidLimits)?,
            output,
            limits,
            status: Status::Unversioned,
            msize: limits.max_frame,
            epoch: 0,
            next: Some(1),
            operations: vec![],
            controls: vec![],
            frames: vec![],
            cursor: 0,
            deferred,
            bindings: BTreeMap::new(),
            retired_fids: vec![],
        })
    }
    pub fn receive(&mut self, packet: Packet) -> Result<(), CloseReason> {
        if let Status::Closed(reason) = self.status {
            return Err(reason);
        }
        if self.status == Status::ClosingVersion {
            return Ok(());
        }
        if packet
            .data
            .len()
            .checked_add(7)
            .is_none_or(|n| n > self.msize)
        {
            return self.fail(CloseReason::Protocol);
        }
        let request = match Request::from_packet(&packet) {
            Ok(r) => r,
            Err(_) => return self.fail(CloseReason::Protocol),
        };
        if let Request::Version { msize, version } = request {
            if packet.tag != u16::MAX || msize < 256 {
                return self.fail(CloseReason::Protocol);
            }
            return self.version(msize, &version);
        }
        if self.status != Status::Ready || packet.tag == u16::MAX || self.tag_used(packet.tag) {
            return self.fail(CloseReason::Protocol);
        }
        if let Request::Flush { oldtag } = request {
            self.flush(packet.tag, oldtag)?;
        } else {
            self.dispatch(packet.tag, request)?;
        }
        self.drive_controls()?;
        Ok(())
    }
    /// Counts actual nonblocking backend polls and deferred normal fid closes.
    /// One deferred independently-owned value can survive a budget boundary.
    pub fn poll_backend(&mut self, budget: usize) -> usize {
        if matches!(self.status, Status::Closed(_) | Status::ClosingVersion) {
            return 0;
        }
        let mut used = 0;
        while used < budget {
            if let Some(value) = self.deferred.pop_front() {
                self.backend.close_fid(value.value);
                used += 1;
                continue;
            }
            let count = self.operations.len();
            let found = (0..count)
                .map(|n| (self.cursor + n) % count)
                .find(|i| self.operations[*i].pending.is_some());
            let Some(index) = found else {
                break;
            };
            self.cursor = (index + 1) % count;
            let event = {
                let op = &mut self.operations[index];
                self.backend
                    .poll(op.context, op.pending.as_mut().expect("selected token"))
            };
            used += 1;
            let id = self.operations[index].id;
            match event {
                BackendEvent::Pending => {}
                BackendEvent::Reply(reply) => {
                    if self.complete(id, reply, true).is_err() {
                        break;
                    }
                }
                BackendEvent::CancelAcknowledged => {
                    if self.operations[index].cancellation != Cancellation::Pending {
                        self.close(CloseReason::BackendContract);
                        break;
                    }
                    self.operations[index].pending.take();
                    self.operations[index].cancellation = Cancellation::Acknowledged;
                    self.cleanup_retired(true);
                    if self.operations[index].outcome == Outcome::Pending {
                        self.suppress(id);
                    }
                }
            }
            if self.drive_controls().is_err() {
                break;
            }
        }
        used
    }
    /// Includes deferred destruction and exact backend-ready tokens. Pending
    /// probes alone do not establish useful work or require busy polling.
    pub fn has_runnable_backend(&self) -> bool {
        !self.deferred.is_empty()
            || self.operations.iter().any(|op| {
                op.pending
                    .as_ref()
                    .is_some_and(|p| self.backend.pending_may_progress(op.context, p))
            })
    }
    pub fn front(&self) -> Option<(FrameId, &[u8])> {
        self.output.front()
    }
    pub fn written(&mut self, id: FrameId, count: usize) -> Result<(), ninep_transport::Error> {
        if self.output.written(id, count)?.is_some() {
            let index = self
                .frames
                .iter()
                .position(|f| f.id == id)
                .expect("every output owns metadata");
            let frame = self.frames.remove(index);
            match frame.owner {
                Owner::Operation(opid) => {
                    if let Some(op) = self.operations.iter_mut().find(|o| o.id == opid) {
                        op.outcome = Outcome::Written;
                        op.regular = false;
                        op.reserved = 0;
                    }
                }
                Owner::Control(cid) => {
                    self.controls.retain(|c| c.id != cid);
                    for c in &mut self.controls {
                        if c.previous == Some(cid) {
                            c.previous = None;
                        }
                        if c.target == Target::Control(cid) {
                            c.target = Target::Resolved;
                        }
                    }
                }
                Owner::Version(unknown) => {
                    if unknown {
                        self.close(CloseReason::UnsupportedVersion);
                    } else {
                        self.status = Status::Ready;
                    }
                }
                Owner::Old => {}
            }
            self.collect();
            let _ = self.drive_controls();
        }
        Ok(())
    }
    pub fn status(&self) -> Status {
        self.status
    }
    pub fn negotiated_msize(&self) -> usize {
        self.msize
    }
    pub fn close_reason(&self) -> Option<CloseReason> {
        if let Status::Closed(reason) = self.status {
            Some(reason)
        } else {
            None
        }
    }
    pub fn close(&mut self, reason: CloseReason) {
        if matches!(self.status, Status::Closed(_)) {
            return;
        }
        self.status = Status::Closed(reason);
        self.retire(RetireReason::Closed(reason));
        self.output.clear();
        self.frames.clear();
    }
    pub fn backend(&self) -> &B {
        &self.backend
    }
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }
    pub fn fids(&self) -> &FidTable<B::Fid> {
        &self.fids
    }
    pub fn reserved_bytes(&self) -> usize {
        self.operations.iter().map(|o| o.reserved).sum::<usize>()
            + self.controls.iter().map(|c| c.reserved).sum::<usize>()
            + self
                .frames
                .iter()
                .filter(|f| matches!(f.owner, Owner::Version(_) | Owner::Old))
                .map(|f| f.bytes)
                .sum::<usize>()
    }
    pub fn usage(&self) -> Usage {
        Usage {
            regular: self.operations.iter().filter(|o| o.regular).count(),
            controls: self.controls.len(),
            pending_tokens: self
                .operations
                .iter()
                .filter(|o| o.pending.is_some())
                .count(),
            fids: self.fids.len(),
            retired_fids: self.retired_fids.len()
                + self.deferred.iter().filter(|d| d.retired).count(),
            outgoing_reserved_bytes: self.reserved_bytes(),
            deferred_closes: self.deferred.len(),
        }
    }
    fn fail<T>(&mut self, reason: CloseReason) -> Result<T, CloseReason> {
        self.close(reason);
        Err(reason)
    }
    fn identity(&mut self) -> Result<u64, CloseReason> {
        let Some(id) = self.next else {
            return self.fail(CloseReason::IdentityExhausted);
        };
        self.next = id.checked_add(1);
        Ok(id)
    }
    fn tag_used(&self, tag: u16) -> bool {
        self.operations.iter().any(|o| o.tag == tag) || self.controls.iter().any(|c| c.tag == tag)
    }
    fn reserve(&mut self, bytes: usize) -> Result<(), CloseReason> {
        if self
            .reserved_bytes()
            .checked_add(bytes)
            .is_none_or(|n| n > self.limits.outgoing_bytes)
        {
            return self.fail(CloseReason::Capacity);
        }
        Ok(())
    }
    fn enqueue(&mut self, packet: &Packet, owner: Owner) -> Result<(), CloseReason> {
        if self.frames.try_reserve(1).is_err() {
            return self.fail(CloseReason::Capacity);
        }
        let id = match self.output.enqueue(packet) {
            Ok(id) => id,
            Err(_) => return self.fail(CloseReason::Capacity),
        };
        self.frames.push(Frame {
            id,
            owner,
            bytes: packet.data.len() + 7,
        });
        Ok(())
    }
    fn collect(&mut self) {
        self.operations.retain(|o| {
            o.regular
                || o.pending.is_some()
                || self
                    .controls
                    .iter()
                    .any(|c| c.target == Target::Operation(o.id))
        });
    }
    fn retire(&mut self, reason: RetireReason) {
        for op in self.operations.drain(..) {
            if let Some(p) = op.pending {
                self.backend.hard_retire(p, reason);
            }
        }
        self.controls.clear();
        for value in self.deferred.drain(..) {
            self.backend.close_fid(value.value);
        }
        for retired in self.retired_fids.drain(..) {
            self.backend.close_fid(retired.value);
        }
        self.bindings.clear();
        for entry in self.fids.drain() {
            self.backend.close_fid(entry.value);
        }
        if self.epoch != 0 {
            self.backend.retire_epoch(self.epoch, reason);
        }
    }
    fn dispose(&mut self, value: B::Fid, defer: bool) {
        if defer {
            self.deferred.push_back(Deferred {
                value,
                retired: false,
            });
        } else {
            self.backend.close_fid(value);
        }
    }
}
impl<B: Backend> Drop for ServerCore<B> {
    fn drop(&mut self) {
        self.close(CloseReason::PeerClosed);
    }
}
