use crate::FidTable;
use crate::RetireReason;
use alloc::string::String;
use ninep_wire::Reply;
use ninep_wire::Request;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Context {
    pub epoch: u64,
    pub operation: u64,
    pub msize: u32,
    pub read_capacity: u32,
}
/// Each replacement is independently owned; replacing a table value closes its
/// predecessor. A token may borrow a fid identity, never double-own its resource.
pub struct BackendReply<F> {
    pub reply: Reply,
    pub replacement: Option<F>,
}
pub enum Start<F, P> {
    Ready(Result<BackendReply<F>, String>),
    Pending(P),
}
pub enum BackendEvent<F> {
    Pending,
    Reply(Result<BackendReply<F>, String>),
    CancelAcknowledged,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelDisposition {
    Acknowledged,
    Pending,
    FinishOriginal,
}
/// Each poll event belongs to the supplied Pending and Context. Worker adapters
/// must compare their local epoch/operation before returning events, and dispose
/// retired callbacks themselves; they must never retarget a new Pending.
/// Hooks and Pending/Fid destructors must be nonblocking. Backend allocations
/// need their own bounds. Version and Flush never enter this trait.
pub trait Backend {
    type Fid;
    type Pending;
    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<Self::Fid>,
    ) -> Start<Self::Fid, Self::Pending>;
    fn poll(&mut self, context: Context, pending: &mut Self::Pending) -> BackendEvent<Self::Fid>;
    /// Conservative readiness hint, without consuming a completion. False must
    /// prove this token cannot progress until external state/IO changes.
    /// Existing backends retain conservative continuation unless they opt in.
    fn pending_may_progress(&self, _context: Context, _pending: &Self::Pending) -> bool {
        true
    }
    fn cancel(&mut self, context: Context, pending: &mut Self::Pending) -> CancelDisposition;
    fn hard_retire(&mut self, pending: Self::Pending, reason: RetireReason);
    fn close_fid(&mut self, fid: Self::Fid);
    fn retire_epoch(&mut self, _epoch: u64, _reason: RetireReason) {}
}
