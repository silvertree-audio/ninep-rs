//! Pluggable sans-IO [`MountTarget`] boundary for `NamespaceBackend`.

use alloc::string::String;
use alloc::vec::Vec;
use ninep_server::CancelDisposition;
use ninep_server::RetireReason;
use ninep_transport::FrameId;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Stat;

/// Opaque fid handle allocated and owned by a [`MountTarget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TargetFid(pub u64);

/// Opaque pending operation handle returned by a [`MountTarget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TargetOpId(pub u64);

/// Request issued by `NamespaceBackend` against a single [`MountTarget`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetRequest {
    /// Walk `names` from `base` (`None` means the target's attached root fid) into a fresh
    /// [`TargetFid`] without mutating `base`.
    ///
    /// An empty `names` list clones `base` (or the target's root fid) into a new [`TargetFid`].
    Walk {
        /// Base fid to walk from, or `None` to walk from the target's root.
        base: Option<TargetFid>,
        /// Validated 9P2000 `wname` elements (length `<= 16`).
        names: Vec<String>,
    },
    /// Open `fid` with 9P2000 `mode`.
    Open {
        /// Target fid to open.
        fid: TargetFid,
        /// 9P2000 open mode byte.
        mode: u8,
    },
    /// Create a child entry in directory `fid`.
    Create {
        /// Parent directory target fid (converted to the newly created open fid on success).
        fid: TargetFid,
        /// New entry name.
        name: String,
        /// 9P2000 permissions (`DMDIR` etc.).
        perm: u32,
        /// 9P2000 open mode byte.
        mode: u8,
    },
    /// Read up to `count` bytes from `fid` starting at `offset`.
    Read {
        /// Opened target fid.
        fid: TargetFid,
        /// Byte offset.
        offset: u64,
        /// Requested byte count.
        count: u32,
    },
    /// Write `data` to `fid` starting at `offset`.
    Write {
        /// Opened target fid.
        fid: TargetFid,
        /// Byte offset.
        offset: u64,
        /// Payload bytes.
        data: Vec<u8>,
    },
    /// Retrieve [`Stat`] metadata for `fid`.
    Stat {
        /// Target fid to stat.
        fid: TargetFid,
    },
    /// Update metadata for `fid`.
    Wstat {
        /// Target fid to update.
        fid: TargetFid,
        /// New [`Stat`] values.
        stat: Stat,
    },
    /// Remove `fid`. Per 9P2000 `remove(5)`, `fid` is retired by the target even on error.
    Remove {
        /// Target fid to remove.
        fid: TargetFid,
    },
}

/// Reply returned by a [`MountTarget`] upon completing a [`TargetRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetReply {
    /// Result of [`TargetRequest::Walk`].
    ///
    /// When `qids.len() == names.len()`, `fid` is `Some(new_fid)`. On a partial walk
    /// (`0 < qids.len() < names.len()`), `fid` is `None`.
    Walk {
        /// Newly allocated target fid on full walk (or root/fid clone), `None` on partial walk.
        fid: Option<TargetFid>,
        /// Qids stepped through (in raw downstream target Qid space; remapped by the proxy).
        qids: Vec<Qid>,
    },
    /// Result of [`TargetRequest::Open`].
    Open {
        /// Raw downstream Qid.
        qid: Qid,
        /// Downstream `iounit` (0 means unspecified).
        iounit: u32,
    },
    /// Result of [`TargetRequest::Create`].
    Create {
        /// Raw downstream Qid.
        qid: Qid,
        /// Downstream `iounit` (0 means unspecified).
        iounit: u32,
    },
    /// Result of [`TargetRequest::Read`].
    Read {
        /// Bytes read (at most requested count and negotiated read capacity).
        data: Vec<u8>,
    },
    /// Result of [`TargetRequest::Write`].
    Write {
        /// Number of bytes written.
        count: u32,
    },
    /// Result of [`TargetRequest::Stat`].
    Stat {
        /// Raw downstream [`Stat`] record.
        stat: Stat,
    },
    /// Result of [`TargetRequest::Wstat`].
    Wstat,
    /// Result of [`TargetRequest::Remove`].
    Remove,
}

/// Immediate result of starting a [`TargetRequest`] on a [`MountTarget`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetStart {
    /// Completed synchronously.
    Ready(Result<TargetReply, String>),
    /// Accepted asynchronously; poll via [`MountTarget::poll_op`].
    Pending(TargetOpId),
}

/// Poll result for an in-flight [`TargetOpId`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetPoll {
    /// Still waiting on backend or remote peer progress.
    Pending,
    /// Operation finished with a normal reply or error message.
    Ready(Result<TargetReply, String>),
    /// Prior [`MountTarget::cancel_op`] was acknowledged and the operation was suppressed.
    CancelAcknowledged,
}

/// Per-operation limits passed from `NamespaceBackend` into a [`MountTarget`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TargetContext {
    /// Upstream negotiated `msize`.
    pub msize: u32,
    /// Upstream effective maximum `Rread` payload (`msize - 11`).
    pub read_capacity: u32,
}

/// Minimal sans-IO boundary representing one mounted 9P2000 target.
///
/// Implementations include `LocalBackendTarget` (in-process [`ninep_server::Backend`])
/// and `RemoteClientTarget` (remote [`ninep_client::ClientCore`]).
pub trait MountTarget {
    /// Returns `false` once the target has permanently failed or disconnected.
    fn is_healthy(&self) -> bool;

    /// Returns the raw downstream root [`Qid`] if known (available after attach/ready).
    fn root_qid(&self) -> Option<Qid>;

    /// Start a nonblocking [`TargetRequest`] against this target.
    fn start(&mut self, ctx: TargetContext, request: TargetRequest) -> TargetStart;

    /// Poll a specific pending operation owned by this target.
    fn poll_op(&mut self, op: TargetOpId) -> TargetPoll;

    /// Request cancellation of an in-flight operation (propagated from upstream `Tflush`).
    fn cancel_op(&mut self, op: TargetOpId) -> CancelDisposition;

    /// Hard-retire an in-flight operation on upstream epoch reset or connection closure.
    fn hard_retire_op(&mut self, op: TargetOpId, reason: RetireReason);

    /// Release a previously acquired [`TargetFid`].
    ///
    /// Local backends close immediately/deferred; remote targets submit `Tclunk` or enqueue it
    /// on a bounded deferred clunk queue if the downstream fid is busy.
    fn clunk(&mut self, fid: TargetFid);

    /// Perform up to `budget` nonblocking maintenance steps (polling backend work, draining
    /// completions, or flushing deferred downstream clunks). Returns work units used.
    fn drive(&mut self, budget: usize) -> usize;

    /// Retire all active operations and fids on this target (e.g., on upstream `Tversion` reset
    /// or session close).
    fn retire_all(&mut self, reason: RetireReason);

    /// Borrow the front outbound wire frame for remote targets (no-op for local targets).
    fn outbound_front(&self) -> Option<(FrameId, &[u8])> {
        None
    }

    /// Acknowledge positive front-frame write progress for remote targets.
    fn outbound_written(
        &mut self,
        _id: FrameId,
        _count: usize,
    ) -> Result<(), ninep_transport::Error> {
        Ok(())
    }

    /// Deliver a decoded inbound reply packet for remote targets.
    fn inbound_receive(&mut self, _packet: Packet) -> Result<(), String> {
        Ok(())
    }

    /// Notify a remote target that its underlying transport disconnected.
    fn disconnect(&mut self) {}
}
