//! Composable 9P2000 namespace proxy implementing [`ninep_server::Backend`].

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;
use ninep_server::Backend;
use ninep_server::BackendEvent;
use ninep_server::BackendReply;
use ninep_server::CancelDisposition;
use ninep_server::Context;
use ninep_server::FidTable;
use ninep_server::RetireReason;
use ninep_server::Start;
use ninep_wire::DMDIR;
use ninep_wire::NOFID;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

use crate::mount::MountFlags;
use crate::mount::Namespace;
use crate::mount::TargetId;
use crate::path::MAX_WALK_ELEMENTS;
use crate::path::cleanname;
use crate::path::join_wnames;
use crate::path::split_wnames;
use crate::path::validate_wname;
use crate::target::MountTarget;
use crate::target::TargetContext;
use crate::target::TargetFid;
use crate::target::TargetOpId;
use crate::target::TargetPoll;
use crate::target::TargetReply;
use crate::target::TargetRequest;
use crate::target::TargetStart;
use crate::union::UnionDirBuilder;
use crate::union::UnionDirReader;
use crate::union::UnionLimits;
use crate::union::decode_stat_stream;

/// Explicit resource bounds enforced by [`NamespaceBackend`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NamespaceBackendLimits {
    /// Maximum number of registered [`MountTarget`] instances.
    pub max_targets: usize,
    /// Maximum number of synthetic Qid mappings retained by [`QidMapper`].
    pub max_qids: usize,
    /// Maximum number of concurrent pending operations in flight.
    pub max_pending: usize,
    /// Bounds applied when snapshotting union directories.
    pub union_limits: UnionLimits,
}

impl Default for NamespaceBackendLimits {
    fn default() -> Self {
        Self {
            max_targets: 64,
            max_qids: 16_384,
            max_pending: 128,
            union_limits: UnionLimits::default(),
        }
    }
}

impl NamespaceBackendLimits {
    /// Validates that every configured bound is non-zero and internally consistent.
    pub fn validate(&self) -> Result<(), NamespaceBackendError> {
        if self.max_targets == 0 || self.max_qids == 0 || self.max_pending == 0 {
            return Err(NamespaceBackendError::InvalidLimits);
        }
        self.union_limits
            .validate()
            .map_err(|_| NamespaceBackendError::InvalidLimits)?;
        Ok(())
    }
}

/// Errors produced when configuring or mutating [`NamespaceBackend`] or [`QidMapper`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamespaceBackendError {
    /// One or more limit fields were zero or invalid.
    InvalidLimits,
    /// Registering another target would exceed [`NamespaceBackendLimits::max_targets`].
    TooManyTargets {
        /// Resulting target count.
        count: usize,
        /// Configured maximum target count.
        max: usize,
    },
    /// A target with the given [`TargetId`] is already registered.
    DuplicateTarget(TargetId),
    /// No target with the given [`TargetId`] is registered.
    UnknownTarget(TargetId),
    /// Allocating a new synthetic Qid would exceed [`NamespaceBackendLimits::max_qids`].
    QidLimitExceeded {
        /// Configured maximum Qid mappings.
        max: usize,
    },
}

impl fmt::Display for NamespaceBackendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => f.write_str("invalid namespace backend limits"),
            Self::TooManyTargets { count, max } => {
                write!(f, "target count {count} exceeds limit of {max}")
            }
            Self::DuplicateTarget(id) => write!(f, "duplicate target id {}", id.0),
            Self::UnknownTarget(id) => write!(f, "unknown target id {}", id.0),
            Self::QidLimitExceeded { max } => {
                write!(f, "qid table limit of {max} entries exceeded")
            }
        }
    }
}

impl Error for NamespaceBackendError {}

/// Deterministic bounded mapper from downstream `(TargetId, raw_qid.path)` pairs and union
/// directory paths into collision-free upstream synthetic `Qid.path` values.
#[derive(Clone, Debug)]
pub struct QidMapper {
    max_qids: usize,
    next_path: Option<u64>,
    by_target: BTreeMap<(TargetId, u64), u64>,
    union_paths: BTreeMap<String, u64>,
}

impl QidMapper {
    /// Creates a new bounded [`QidMapper`].
    pub fn new(max_qids: usize) -> Result<Self, NamespaceBackendError> {
        if max_qids == 0 {
            return Err(NamespaceBackendError::InvalidLimits);
        }
        Ok(Self {
            max_qids,
            next_path: Some(1),
            by_target: BTreeMap::new(),
            union_paths: BTreeMap::new(),
        })
    }

    /// Returns the total number of mapped synthetic Qids (target + union).
    pub fn len(&self) -> usize {
        self.by_target.len() + self.union_paths.len()
    }

    /// Returns `true` if no Qids have been mapped yet.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the configured maximum number of synthetic Qids.
    pub fn max_qids(&self) -> usize {
        self.max_qids
    }

    /// Maps a downstream target's raw [`Qid`] into a globally unique upstream [`Qid`],
    /// preserving `kind` and `version`.
    pub fn map_target_qid(
        &mut self,
        target: TargetId,
        raw: &Qid,
    ) -> Result<Qid, NamespaceBackendError> {
        let key = (target, raw.path);
        if let Some(&mapped) = self.by_target.get(&key) {
            return Ok(Qid {
                kind: raw.kind,
                version: raw.version,
                path: mapped,
            });
        }
        let path = self.alloc_path()?;
        self.by_target.insert(key, path);
        Ok(Qid {
            kind: raw.kind,
            version: raw.version,
            path,
        })
    }

    /// Returns a deterministic synthetic directory [`Qid`] for a multi-layer union mount point.
    pub fn union_dir_qid(&mut self, canonical_path: &str) -> Result<Qid, NamespaceBackendError> {
        if let Some(&mapped) = self.union_paths.get(canonical_path) {
            return Ok(Qid {
                kind: 0x80,
                version: 0,
                path: mapped,
            });
        }
        let path = self.alloc_path()?;
        self.union_paths.insert(String::from(canonical_path), path);
        Ok(Qid {
            kind: 0x80,
            version: 0,
            path,
        })
    }

    /// Remaps `stat.qid` in place for a [`Stat`] originating from `target`.
    pub fn remap_stat(
        &mut self,
        target: TargetId,
        stat: &mut Stat,
    ) -> Result<(), NamespaceBackendError> {
        stat.qid = self.map_target_qid(target, &stat.qid)?;
        Ok(())
    }

    /// Removes all synthetic Qid mappings associated with `target`, returning how many entries
    /// were pruned.
    ///
    /// Monotonic `next_path` allocation is preserved so retired synthetic Qid paths are never
    /// reused for subsequent targets.
    pub fn remove_target(&mut self, target: TargetId) -> usize {
        let before = self.by_target.len();
        self.by_target.retain(|(tid, _), _| *tid != target);
        before - self.by_target.len()
    }

    fn alloc_path(&mut self) -> Result<u64, NamespaceBackendError> {
        if self.len() >= self.max_qids {
            return Err(NamespaceBackendError::QidLimitExceeded { max: self.max_qids });
        }
        let Some(path) = self.next_path else {
            return Err(NamespaceBackendError::QidLimitExceeded { max: self.max_qids });
        };
        self.next_path = path.checked_add(1);
        Ok(path)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct UnionLayer {
    target: TargetId,
    target_path: String,
    flags: MountFlags,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FidKind {
    Concrete {
        target: TargetId,
        target_fid: TargetFid,
    },
    Union {
        layers: Vec<UnionLayer>,
    },
}

/// Fid token stored in `ServerCore`'s [`FidTable`] for [`NamespaceBackend`].
#[derive(Clone, Debug)]
pub struct NamespaceFid {
    id: u64,
    path: String,
    mount_point: String,
    qid: Qid,
    read_only: bool,
    flags: MountFlags,
    kind: FidKind,
}

impl NamespaceFid {
    /// Returns the canonical rooted namespace path of this fid.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the remapped upstream [`Qid`] of this fid.
    pub fn qid(&self) -> &Qid {
        &self.qid
    }

    /// Returns `true` if this fid is restricted to read-only operations.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Returns `true` if this fid represents a multi-layer union directory.
    pub fn is_union(&self) -> bool {
        matches!(self.kind, FidKind::Union { .. })
    }
}

/// Pending operation token returned by [`NamespaceBackend`] when downstream work is asynchronous.
pub struct NamespacePending {
    cancelling: bool,
    finished: bool,
    state: PendingState,
}

enum PendingState {
    Attach(AttachState),
    Walk(WalkState),
    CloneFid {
        source: NamespaceFid,
        target: TargetId,
        op: TargetOpId,
    },
    OpenConcrete {
        old_fid: NamespaceFid,
        target: TargetId,
        op: TargetOpId,
    },
    CreateConcrete {
        old_fid: NamespaceFid,
        name: String,
        target: TargetId,
        op: TargetOpId,
    },
    CreateUnion(UnionCreateState),
    ReadConcrete {
        target: TargetId,
        is_dir: bool,
        read_capacity: u32,
        op: TargetOpId,
    },
    ReadUnion(UnionReadState),
    WriteConcrete {
        target: TargetId,
        write_len: u32,
        op: TargetOpId,
    },
    StatConcrete {
        target: TargetId,
        op: TargetOpId,
    },
    StatUnion(UnionStatState),
    WstatConcrete {
        target: TargetId,
        op: TargetOpId,
    },
    RemoveConcrete {
        old_fid_id: u64,
        target: TargetId,
        op: TargetOpId,
    },
}

struct TargetWalkCursor {
    target: TargetId,
    remaining: Vec<String>,
    offset: usize,
    current_fid: Option<TargetFid>,
    borrowed_base: Option<TargetFid>,
    last_raw_qid: Option<Qid>,
    started: bool,
    pending_op: Option<TargetOpId>,
    expected_batch_len: usize,
}

enum CursorStep {
    Pending,
    Cancelled,
    Done(Result<(TargetFid, Option<Qid>), String>),
}

impl TargetWalkCursor {
    fn from_root(target: TargetId, names: Vec<String>) -> Self {
        Self {
            target,
            remaining: names,
            offset: 0,
            current_fid: None,
            borrowed_base: None,
            last_raw_qid: None,
            started: false,
            pending_op: None,
            expected_batch_len: 0,
        }
    }

    fn from_borrowed(target: TargetId, base: TargetFid, names: Vec<String>) -> Self {
        Self {
            target,
            remaining: names,
            offset: 0,
            current_fid: Some(base),
            borrowed_base: Some(base),
            last_raw_qid: None,
            started: false,
            pending_op: None,
            expected_batch_len: 0,
        }
    }

    fn step(
        &mut self,
        targets: &mut BTreeMap<TargetId, Box<dyn MountTarget>>,
        ctx: TargetContext,
    ) -> CursorStep {
        loop {
            if let Some(op) = self.pending_op {
                let Some(target) = targets.get_mut(&self.target) else {
                    self.pending_op = None;
                    self.cleanup(targets);
                    return CursorStep::Done(Err(String::from("target unavailable")));
                };
                match target.poll_op(op) {
                    TargetPoll::Pending => return CursorStep::Pending,
                    TargetPoll::CancelAcknowledged => {
                        self.pending_op = None;
                        self.cleanup(targets);
                        return CursorStep::Cancelled;
                    }
                    TargetPoll::Ready(result) => {
                        self.pending_op = None;
                        if let Err(err) = self.apply_batch_result(targets, result) {
                            return CursorStep::Done(Err(err));
                        }
                        continue;
                    }
                }
            }

            if self.started && self.offset >= self.remaining.len() {
                let Some(fid) = self.current_fid.take() else {
                    return CursorStep::Done(Err(String::from("walk produced no target fid")));
                };
                return CursorStep::Done(Ok((fid, self.last_raw_qid.clone())));
            }

            let Some(target) = targets.get_mut(&self.target) else {
                self.cleanup(targets);
                return CursorStep::Done(Err(String::from("target unavailable")));
            };
            if !target.is_healthy() {
                self.cleanup(targets);
                return CursorStep::Done(Err(String::from("target unhealthy")));
            }

            let end = (self.offset + MAX_WALK_ELEMENTS).min(self.remaining.len());
            let batch = self.remaining[self.offset..end].to_vec();
            self.expected_batch_len = batch.len();
            self.offset = end;
            self.started = true;

            match target.start(
                ctx,
                TargetRequest::Walk {
                    base: self.current_fid,
                    names: batch,
                },
            ) {
                TargetStart::Pending(op) => {
                    self.pending_op = Some(op);
                    return CursorStep::Pending;
                }
                TargetStart::Ready(result) => {
                    if let Err(err) = self.apply_batch_result(targets, result) {
                        return CursorStep::Done(Err(err));
                    }
                }
            }
        }
    }

    fn apply_batch_result(
        &mut self,
        targets: &mut BTreeMap<TargetId, Box<dyn MountTarget>>,
        result: Result<TargetReply, String>,
    ) -> Result<(), String> {
        match result {
            Ok(TargetReply::Walk {
                fid: Some(new_fid),
                qids,
            }) => {
                if qids.len() != self.expected_batch_len {
                    if let Some(target) = targets.get_mut(&self.target) {
                        target.clunk(new_fid);
                    }
                    self.cleanup(targets);
                    return Err(String::from("invalid target walk reply"));
                }
                if let Some(old) = self.current_fid
                    && Some(old) != self.borrowed_base
                    && let Some(target) = targets.get_mut(&self.target)
                {
                    target.clunk(old);
                }
                self.current_fid = Some(new_fid);
                if let Some(last) = qids.last() {
                    self.last_raw_qid = Some(last.clone());
                }
                Ok(())
            }
            Ok(TargetReply::Walk { fid: None, .. }) => {
                self.cleanup(targets);
                Err(String::from("file does not exist"))
            }
            Ok(_) => {
                self.cleanup(targets);
                Err(String::from("unexpected target reply for walk"))
            }
            Err(msg) => {
                self.cleanup(targets);
                Err(sanitize_error(msg))
            }
        }
    }

    fn cleanup(&mut self, targets: &mut BTreeMap<TargetId, Box<dyn MountTarget>>) {
        if let Some(fid) = self.current_fid.take()
            && Some(fid) != self.borrowed_base
            && let Some(target) = targets.get_mut(&self.target)
        {
            target.clunk(fid);
        }
    }

    fn cancel(
        &mut self,
        targets: &mut BTreeMap<TargetId, Box<dyn MountTarget>>,
    ) -> CancelDisposition {
        if let Some(op) = self.pending_op {
            if let Some(target) = targets.get_mut(&self.target) {
                let disp = target.cancel_op(op);
                if disp == CancelDisposition::Acknowledged {
                    self.pending_op = None;
                    self.cleanup(targets);
                }
                return disp;
            }
            self.pending_op = None;
        }
        self.cleanup(targets);
        CancelDisposition::Acknowledged
    }

    fn hard_retire(
        &mut self,
        targets: &mut BTreeMap<TargetId, Box<dyn MountTarget>>,
        reason: RetireReason,
    ) {
        if let Some(op) = self.pending_op.take()
            && let Some(target) = targets.get_mut(&self.target)
        {
            target.hard_retire_op(op, reason);
        }
        self.cleanup(targets);
    }
}

struct AttachState {
    path: String,
    mount_point: String,
    layers: Vec<UnionLayer>,
    layer_idx: usize,
    cursor: Option<TargetWalkCursor>,
    last_error: Option<String>,
    ctx: TargetContext,
}

enum WalkPosition {
    Concrete {
        target: TargetId,
        target_fid: TargetFid,
        qid: Qid,
        flags: MountFlags,
        owned_temp: bool,
    },
    Union {
        layers: Vec<UnionLayer>,
        qid: Qid,
    },
}

struct WalkStepProbe {
    next_path: String,
    next_mount_point: String,
    candidates: Vec<UnionLayer>,
    candidate_idx: usize,
    cursor: Option<TargetWalkCursor>,
    last_error: Option<String>,
}

struct WalkState {
    names: Vec<String>,
    step_idx: usize,
    current_path: String,
    current_mount_point: String,
    pos: WalkPosition,
    collected_qids: Vec<Qid>,
    probe: Option<WalkStepProbe>,
    ctx: TargetContext,
}

enum UnionCreatePhase {
    Walking(TargetWalkCursor),
    Creating {
        target_fid: TargetFid,
        op: TargetOpId,
    },
}

struct UnionCreateState {
    parent_path: String,
    mount_point: String,
    target: TargetId,
    flags: MountFlags,
    name: String,
    perm: u32,
    mode: u8,
    ctx: TargetContext,
    phase: UnionCreatePhase,
}

enum UnionReadPhase {
    NextLayer,
    Walking(TargetWalkCursor),
    Opening {
        target: TargetId,
        target_fid: TargetFid,
        op: TargetOpId,
    },
    Reading {
        target: TargetId,
        target_fid: TargetFid,
        offset: u64,
        raw_bytes_read: usize,
        seen_names: BTreeSet<String>,
        layer_stats: Vec<Stat>,
        op: Option<TargetOpId>,
    },
}

struct UnionReadState {
    fid_id: u64,
    layers: Vec<UnionLayer>,
    layer_idx: usize,
    succeeded_layers: usize,
    last_error: Option<String>,
    builder: UnionDirBuilder,
    upstream_read_capacity: usize,
    downstream_ctx: TargetContext,
    phase: UnionReadPhase,
}

enum UnionStatPhase {
    NextLayer,
    Walking(TargetWalkCursor),
    Statting {
        target: TargetId,
        target_fid: TargetFid,
        op: TargetOpId,
    },
}

struct UnionStatState {
    union_qid: Qid,
    layers: Vec<UnionLayer>,
    layer_idx: usize,
    last_error: Option<String>,
    ctx: TargetContext,
    phase: UnionStatPhase,
}

type MachineStep = BackendEvent<NamespaceFid>;

/// Composable Plan 9 namespace proxy implementing [`ninep_server::Backend`].
///
/// Routes 9P2000 requests across a [`Namespace`] mount/bind table and a bounded registry of
/// [`MountTarget`] instances (both in-process [`crate::local::LocalBackendTarget`] and remote
/// targets), enforcing read-only mounts, `MCREATE` routing, shallow union lookups, bounded
/// union directory reads, collision-free Qid remapping, and `Tflush` cancellation propagation.
pub struct NamespaceBackend {
    namespace: Namespace,
    limits: NamespaceBackendLimits,
    targets: BTreeMap<TargetId, Box<dyn MountTarget>>,
    qids: QidMapper,
    next_fid_id: Option<u64>,
    owned_target_fids: BTreeMap<u64, (TargetId, TargetFid)>,
    union_readers: BTreeMap<u64, UnionDirReader>,
    active_pending: usize,
}

impl NamespaceBackend {
    /// Creates a new [`NamespaceBackend`] backed by `namespace` and enforcing `limits`.
    pub fn new(
        namespace: Namespace,
        limits: NamespaceBackendLimits,
    ) -> Result<Self, NamespaceBackendError> {
        limits.validate()?;
        let qids = QidMapper::new(limits.max_qids)?;
        Ok(Self {
            namespace,
            limits,
            targets: BTreeMap::new(),
            qids,
            next_fid_id: Some(1),
            owned_target_fids: BTreeMap::new(),
            union_readers: BTreeMap::new(),
            active_pending: 0,
        })
    }

    /// Registers a [`MountTarget`] under `id`.
    pub fn register_target(
        &mut self,
        id: TargetId,
        target: Box<dyn MountTarget>,
    ) -> Result<(), NamespaceBackendError> {
        if self.targets.contains_key(&id) {
            return Err(NamespaceBackendError::DuplicateTarget(id));
        }
        let next_count = self.targets.len() + 1;
        if next_count > self.limits.max_targets {
            return Err(NamespaceBackendError::TooManyTargets {
                count: next_count,
                max: self.limits.max_targets,
            });
        }
        self.targets.insert(id, target);
        Ok(())
    }

    /// Unregisters and returns the [`MountTarget`] associated with `id`, if present, pruning any
    /// synthetic Qid mappings retained for `id`.
    pub fn unregister_target(&mut self, id: TargetId) -> Option<Box<dyn MountTarget>> {
        self.qids.remove_target(id);
        self.targets.remove(&id)
    }

    /// Returns a shared reference to the registered [`MountTarget`] for `id`.
    pub fn target(&self, id: TargetId) -> Option<&dyn MountTarget> {
        self.targets.get(&id).map(Box::as_ref)
    }

    /// Returns a mutable reference to the registered [`MountTarget`] for `id`.
    pub fn target_mut(&mut self, id: TargetId) -> Option<&mut (dyn MountTarget + 'static)> {
        self.targets.get_mut(&id).map(Box::as_mut)
    }

    /// Returns a shared reference to the active [`Namespace`].
    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    /// Returns a mutable reference to the active [`Namespace`].
    pub fn namespace_mut(&mut self) -> &mut Namespace {
        &mut self.namespace
    }

    /// Returns the configured [`NamespaceBackendLimits`].
    pub fn limits(&self) -> NamespaceBackendLimits {
        self.limits
    }

    /// Returns the number of mapped synthetic Qids currently tracked.
    pub fn qid_count(&self) -> usize {
        self.qids.len()
    }

    /// Returns the number of live downstream [`TargetFid`] handles owned by active upstream fids.
    pub fn active_target_fids(&self) -> usize {
        self.owned_target_fids.len()
    }

    /// Returns the number of currently active pending operations tracked by this backend.
    pub fn active_pending_ops(&self) -> usize {
        self.active_pending
    }

    /// Drives maintenance work across all registered targets up to `budget` total work units.
    pub fn drive_targets(&mut self, budget: usize) -> usize {
        let mut used = 0;
        while used < budget {
            let mut pass_used = 0;
            for target in self.targets.values_mut() {
                if used >= budget {
                    break;
                }
                let n = target.drive(budget - used);
                used += n;
                pass_used += n;
            }
            if pass_used == 0 {
                break;
            }
        }
        used
    }

    fn alloc_fid_id(&mut self) -> Result<u64, String> {
        let Some(id) = self.next_fid_id else {
            return Err(String::from("namespace fid id space exhausted"));
        };
        self.next_fid_id = id.checked_add(1);
        Ok(id)
    }

    fn clunk_target_fid(&mut self, target_id: TargetId, tfid: TargetFid) {
        if let Some(target) = self.targets.get_mut(&target_id) {
            target.clunk(tfid);
        }
    }

    fn has_healthy_layer(&self, layers: &[UnionLayer]) -> bool {
        layers
            .iter()
            .any(|l| self.targets.get(&l.target).is_some_and(|t| t.is_healthy()))
    }

    fn resolve_target_qid(&mut self, target_id: TargetId, raw: Option<Qid>) -> Result<Qid, String> {
        let raw_qid = match raw {
            Some(q) => q,
            None => self
                .targets
                .get(&target_id)
                .and_then(|t| t.root_qid())
                .ok_or_else(|| String::from("target root qid unavailable"))?,
        };
        self.qids
            .map_target_qid(target_id, &raw_qid)
            .map_err(|e| e.to_string())
    }

    fn start_state(&mut self, mut state: PendingState) -> Start<NamespaceFid, NamespacePending> {
        match self.step_state(&mut state, false) {
            BackendEvent::Reply(res) => Start::Ready(res),
            BackendEvent::CancelAcknowledged => {
                Start::Ready(Err(String::from("operation cancelled")))
            }
            BackendEvent::Pending => {
                if self.active_pending >= self.limits.max_pending {
                    self.hard_retire_state(
                        state,
                        RetireReason::Closed(ninep_server::CloseReason::Capacity),
                    );
                    return Start::Ready(Err(String::from(
                        "namespace pending operation limit reached",
                    )));
                }
                self.active_pending += 1;
                Start::Pending(NamespacePending {
                    cancelling: false,
                    finished: false,
                    state,
                })
            }
        }
    }

    fn step_state(&mut self, state: &mut PendingState, cancelling: bool) -> MachineStep {
        match state {
            PendingState::Attach(st) => self.step_attach(st, cancelling),
            PendingState::Walk(st) => self.step_walk(st, cancelling),
            PendingState::CloneFid { source, target, op } => {
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            if let Ok(TargetReply::Walk {
                                fid: Some(tfid), ..
                            }) = res
                            {
                                self.clunk_target_fid(target_id, tfid);
                            }
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(self.finish_clone_fid(source, target_id, res))
                    }
                }
            }
            PendingState::OpenConcrete {
                old_fid,
                target,
                op,
            } => {
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(self.finish_open_concrete(old_fid, target_id, res))
                    }
                }
            }
            PendingState::CreateConcrete {
                old_fid,
                name,
                target,
                op,
            } => {
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(
                            self.finish_create_concrete(old_fid, name, target_id, res),
                        )
                    }
                }
            }
            PendingState::CreateUnion(st) => self.step_union_create(st, cancelling),
            PendingState::ReadConcrete {
                target,
                is_dir,
                read_capacity,
                op,
            } => {
                let target_id = *target;
                let is_dir = *is_dir;
                let read_capacity = *read_capacity;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(self.finish_read_concrete(
                            target_id,
                            is_dir,
                            read_capacity,
                            res,
                        ))
                    }
                }
            }
            PendingState::ReadUnion(st) => self.step_union_read(st, cancelling),
            PendingState::WriteConcrete {
                target,
                write_len,
                op,
            } => {
                let target_id = *target;
                let write_len = *write_len;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(finish_write_concrete(write_len, res))
                    }
                }
            }
            PendingState::StatConcrete { target, op } => {
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(self.finish_stat_concrete(target_id, res))
                    }
                }
            }
            PendingState::StatUnion(st) => self.step_union_stat(st, cancelling),
            PendingState::WstatConcrete { target, op } => {
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(finish_wstat_concrete(res))
                    }
                }
            }
            PendingState::RemoveConcrete {
                old_fid_id,
                target,
                op,
            } => {
                let old_fid_id = *old_fid_id;
                let target_id = *target;
                let op_id = *op;
                let Some(t) = self.targets.get_mut(&target_id) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match t.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => MachineStep::CancelAcknowledged,
                    TargetPoll::Ready(res) => {
                        // Target retired the downstream fid even on error.
                        self.owned_target_fids.remove(&old_fid_id);
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(finish_remove_concrete(res))
                    }
                }
            }
        }
    }

    fn step_attach(&mut self, st: &mut AttachState, cancelling: bool) -> MachineStep {
        loop {
            if let Some(cursor) = st.cursor.as_mut() {
                match cursor.step(&mut self.targets, st.ctx) {
                    CursorStep::Pending => return MachineStep::Pending,
                    CursorStep::Cancelled => {
                        st.cursor = None;
                        return MachineStep::CancelAcknowledged;
                    }
                    CursorStep::Done(Ok((tfid, raw_qid))) => {
                        let layer = &st.layers[st.layer_idx];
                        let target_id = layer.target;
                        let flags = layer.flags;
                        st.cursor = None;
                        if cancelling {
                            self.clunk_target_fid(target_id, tfid);
                            return MachineStep::CancelAcknowledged;
                        }
                        let mapped_qid = match self.resolve_target_qid(target_id, raw_qid) {
                            Ok(q) => q,
                            Err(err) => {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::Reply(Err(err));
                            }
                        };
                        let fid_id = match self.alloc_fid_id() {
                            Ok(id) => id,
                            Err(err) => {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::Reply(Err(err));
                            }
                        };
                        self.owned_target_fids.insert(fid_id, (target_id, tfid));
                        let ns_fid = NamespaceFid {
                            id: fid_id,
                            path: st.path.clone(),
                            mount_point: st.mount_point.clone(),
                            qid: mapped_qid.clone(),
                            read_only: flags.read_only,
                            flags,
                            kind: FidKind::Concrete {
                                target: target_id,
                                target_fid: tfid,
                            },
                        };
                        return MachineStep::Reply(Ok(BackendReply {
                            reply: Reply::Attach { qid: mapped_qid },
                            replacement: Some(ns_fid),
                        }));
                    }
                    CursorStep::Done(Err(err)) => {
                        st.cursor = None;
                        if cancelling {
                            return MachineStep::CancelAcknowledged;
                        }
                        st.last_error = Some(err);
                        st.layer_idx += 1;
                    }
                }
            }

            if cancelling {
                return MachineStep::CancelAcknowledged;
            }

            if st.layer_idx >= st.layers.len() {
                let err = st
                    .last_error
                    .take()
                    .unwrap_or_else(|| String::from("attach failed"));
                return MachineStep::Reply(Err(err));
            }

            let layer = &st.layers[st.layer_idx];
            let names = match split_wnames(&layer.target_path) {
                Ok(parts) => parts.into_iter().map(String::from).collect(),
                Err(err) => {
                    st.last_error = Some(err.to_string());
                    st.layer_idx += 1;
                    continue;
                }
            };
            st.cursor = Some(TargetWalkCursor::from_root(layer.target, names));
        }
    }

    fn step_walk(&mut self, st: &mut WalkState, cancelling: bool) -> MachineStep {
        loop {
            if let Some(probe) = st.probe.as_mut() {
                if let Some(cursor) = probe.cursor.as_mut() {
                    match cursor.step(&mut self.targets, st.ctx) {
                        CursorStep::Pending => return MachineStep::Pending,
                        CursorStep::Cancelled => {
                            probe.cursor = None;
                            st.probe = None;
                            self.cleanup_walk_pos(&mut st.pos);
                            return MachineStep::CancelAcknowledged;
                        }
                        CursorStep::Done(Ok((tfid, raw_qid))) => {
                            let layer = probe.candidates[probe.candidate_idx].clone();
                            let next_path = probe.next_path.clone();
                            let next_mount_point = probe.next_mount_point.clone();
                            probe.cursor = None;
                            st.probe = None;
                            if cancelling {
                                self.clunk_target_fid(layer.target, tfid);
                                self.cleanup_walk_pos(&mut st.pos);
                                return MachineStep::CancelAcknowledged;
                            }
                            let mapped_qid = match self.resolve_target_qid(layer.target, raw_qid) {
                                Ok(q) => q,
                                Err(err) => {
                                    self.clunk_target_fid(layer.target, tfid);
                                    return self.finish_walk_failure(st, err);
                                }
                            };
                            self.cleanup_walk_pos(&mut st.pos);
                            st.pos = WalkPosition::Concrete {
                                target: layer.target,
                                target_fid: tfid,
                                qid: mapped_qid.clone(),
                                flags: layer.flags,
                                owned_temp: true,
                            };
                            st.current_path = next_path;
                            st.current_mount_point = next_mount_point;
                            st.collected_qids.push(mapped_qid);
                            st.step_idx += 1;
                            continue;
                        }
                        CursorStep::Done(Err(err)) => {
                            probe.cursor = None;
                            if cancelling {
                                st.probe = None;
                                self.cleanup_walk_pos(&mut st.pos);
                                return MachineStep::CancelAcknowledged;
                            }
                            probe.last_error = Some(err);
                            probe.candidate_idx += 1;
                        }
                    }
                }

                if cancelling {
                    st.probe = None;
                    self.cleanup_walk_pos(&mut st.pos);
                    return MachineStep::CancelAcknowledged;
                }

                if probe.candidate_idx >= probe.candidates.len() {
                    let err = probe
                        .last_error
                        .take()
                        .unwrap_or_else(|| String::from("file does not exist"));
                    st.probe = None;
                    return self.finish_walk_failure(st, err);
                }

                let cand = &probe.candidates[probe.candidate_idx];
                // If `cand.target_path` is empty, we stored a direct single-element step from
                // the current concrete fid (`st.pos`). Otherwise walk from the target's root.
                if cand.target_path.is_empty() {
                    let WalkPosition::Concrete {
                        target, target_fid, ..
                    } = st.pos
                    else {
                        probe.last_error = Some(String::from("invalid concrete walk state"));
                        probe.candidate_idx += 1;
                        continue;
                    };
                    let elem = st.names[st.step_idx].clone();
                    probe.cursor = Some(TargetWalkCursor::from_borrowed(
                        target,
                        target_fid,
                        vec![elem],
                    ));
                } else {
                    let names = match split_wnames(&cand.target_path) {
                        Ok(parts) => parts.into_iter().map(String::from).collect(),
                        Err(err) => {
                            probe.last_error = Some(err.to_string());
                            probe.candidate_idx += 1;
                            continue;
                        }
                    };
                    probe.cursor = Some(TargetWalkCursor::from_root(cand.target, names));
                }
                continue;
            }

            if cancelling {
                self.cleanup_walk_pos(&mut st.pos);
                return MachineStep::CancelAcknowledged;
            }

            // All walk elements completed!
            if st.step_idx >= st.names.len() {
                let fid_id = match self.alloc_fid_id() {
                    Ok(id) => id,
                    Err(err) => {
                        self.cleanup_walk_pos(&mut st.pos);
                        return MachineStep::Reply(Err(err));
                    }
                };
                let replacement = match core::mem::replace(
                    &mut st.pos,
                    WalkPosition::Union {
                        layers: Vec::new(),
                        qid: Qid {
                            kind: 0x80,
                            version: 0,
                            path: 0,
                        },
                    },
                ) {
                    WalkPosition::Concrete {
                        target,
                        target_fid,
                        qid,
                        flags,
                        ..
                    } => {
                        self.owned_target_fids.insert(fid_id, (target, target_fid));
                        NamespaceFid {
                            id: fid_id,
                            path: st.current_path.clone(),
                            mount_point: st.current_mount_point.clone(),
                            qid,
                            read_only: flags.read_only,
                            flags,
                            kind: FidKind::Concrete { target, target_fid },
                        }
                    }
                    WalkPosition::Union { layers, qid } => {
                        let read_only = layers.iter().all(|l| l.flags.read_only);
                        NamespaceFid {
                            id: fid_id,
                            path: st.current_path.clone(),
                            mount_point: st.current_mount_point.clone(),
                            qid,
                            read_only,
                            flags: MountFlags::new(
                                layers.iter().any(|l| l.flags.create && !l.flags.read_only),
                                read_only,
                            ),
                            kind: FidKind::Union { layers },
                        }
                    }
                };
                let qids = core::mem::take(&mut st.collected_qids);
                return MachineStep::Reply(Ok(BackendReply {
                    reply: Reply::Walk { qids },
                    replacement: Some(replacement),
                }));
            }

            // Cannot walk any element out of a non-directory fid.
            let current_qid_kind = match &st.pos {
                WalkPosition::Concrete { qid, .. } | WalkPosition::Union { qid, .. } => qid.kind,
            };
            if current_qid_kind & 0x80 == 0 {
                return self.finish_walk_failure(st, String::from("not a directory"));
            }

            let elem = &st.names[st.step_idx];
            let max_bytes = self.namespace.limits().max_path_bytes;
            let next_path = match join_wnames(&st.current_path, &[elem], max_bytes) {
                Ok(p) => p,
                Err(err) => return self.finish_walk_failure(st, err.to_string()),
            };

            let resolved = match self.namespace.resolve(&next_path) {
                Ok(r) => r,
                Err(err) => return self.finish_walk_failure(st, err.to_string()),
            };

            let resolved_layers: Vec<UnionLayer> = resolved
                .layers
                .into_iter()
                .map(|l| UnionLayer {
                    target: l.target,
                    target_path: l.target_path,
                    flags: l.flags,
                })
                .collect();

            // Case 1: Landing directly on a mount point (`next_path == resolved.mount_point`).
            if resolved.relative.is_empty() {
                if resolved_layers.len() > 1 {
                    if !self.has_healthy_layer(&resolved_layers) {
                        return self
                            .finish_walk_failure(st, String::from("no healthy target for mount"));
                    }
                    let union_qid = match self.qids.union_dir_qid(&next_path) {
                        Ok(q) => q,
                        Err(err) => return self.finish_walk_failure(st, err.to_string()),
                    };
                    self.cleanup_walk_pos(&mut st.pos);
                    st.pos = WalkPosition::Union {
                        layers: resolved_layers,
                        qid: union_qid.clone(),
                    };
                    st.current_path = next_path;
                    st.current_mount_point = resolved.mount_point;
                    st.collected_qids.push(union_qid);
                    st.step_idx += 1;
                    continue;
                }

                // Single-layer mount point: walk from that target's root to its subtree.
                st.probe = Some(WalkStepProbe {
                    next_path,
                    next_mount_point: resolved.mount_point,
                    candidates: resolved_layers,
                    candidate_idx: 0,
                    cursor: None,
                    last_error: None,
                });
                continue;
            }

            // Case 2: Leaving current mount point into a non-mount-point path of another mount
            // (e.g., walking `..` out of `/a/b` into `/a` where `/a` lives inside mount `/`).
            if resolved.mount_point != st.current_mount_point {
                st.probe = Some(WalkStepProbe {
                    next_path,
                    next_mount_point: resolved.mount_point,
                    candidates: resolved_layers,
                    candidate_idx: 0,
                    cursor: None,
                    last_error: None,
                });
                continue;
            }

            // Case 3: Staying within the same mount point (`!resolved.relative.is_empty()`).
            match &st.pos {
                // Case 3a: Stepping into a child from a union directory -> shallow union lookup!
                WalkPosition::Union { .. } => {
                    st.probe = Some(WalkStepProbe {
                        next_path,
                        next_mount_point: resolved.mount_point,
                        candidates: resolved_layers,
                        candidate_idx: 0,
                        cursor: None,
                        last_error: None,
                    });
                }
                // Case 3b: Staying inside a concrete layer -> single-element walk on current fid.
                WalkPosition::Concrete { target, flags, .. } => {
                    st.probe = Some(WalkStepProbe {
                        next_path,
                        next_mount_point: resolved.mount_point,
                        candidates: vec![UnionLayer {
                            target: *target,
                            // Empty sentinel tells probe to walk `elem` directly from current fid.
                            target_path: String::new(),
                            flags: *flags,
                        }],
                        candidate_idx: 0,
                        cursor: None,
                        last_error: None,
                    });
                }
            }
        }
    }

    fn finish_walk_failure(&mut self, st: &mut WalkState, err: String) -> MachineStep {
        self.cleanup_walk_pos(&mut st.pos);
        if st.collected_qids.is_empty() {
            MachineStep::Reply(Err(sanitize_error(err)))
        } else {
            let qids = core::mem::take(&mut st.collected_qids);
            MachineStep::Reply(Ok(BackendReply {
                reply: Reply::Walk { qids },
                replacement: None,
            }))
        }
    }

    fn cleanup_walk_pos(&mut self, pos: &mut WalkPosition) {
        if let WalkPosition::Concrete {
            target,
            target_fid,
            owned_temp,
            ..
        } = pos
            && *owned_temp
        {
            let target_id = *target;
            let tfid = *target_fid;
            *owned_temp = false;
            self.clunk_target_fid(target_id, tfid);
        }
    }

    fn step_union_create(&mut self, st: &mut UnionCreateState, cancelling: bool) -> MachineStep {
        match &mut st.phase {
            UnionCreatePhase::Walking(cursor) => match cursor.step(&mut self.targets, st.ctx) {
                CursorStep::Pending => MachineStep::Pending,
                CursorStep::Cancelled => MachineStep::CancelAcknowledged,
                CursorStep::Done(Err(err)) => {
                    if cancelling {
                        return MachineStep::CancelAcknowledged;
                    }
                    MachineStep::Reply(Err(err))
                }
                CursorStep::Done(Ok((tfid, _))) => {
                    if cancelling {
                        self.clunk_target_fid(st.target, tfid);
                        return MachineStep::CancelAcknowledged;
                    }
                    let Some(target) = self.targets.get_mut(&st.target) else {
                        return MachineStep::Reply(Err(String::from("target unavailable")));
                    };
                    if !target.is_healthy() {
                        target.clunk(tfid);
                        return MachineStep::Reply(Err(String::from("target unhealthy")));
                    }
                    match target.start(
                        st.ctx,
                        TargetRequest::Create {
                            fid: tfid,
                            name: st.name.clone(),
                            perm: st.perm,
                            mode: st.mode,
                        },
                    ) {
                        TargetStart::Pending(op) => {
                            st.phase = UnionCreatePhase::Creating {
                                target_fid: tfid,
                                op,
                            };
                            MachineStep::Pending
                        }
                        TargetStart::Ready(res) => {
                            MachineStep::Reply(self.finish_union_create(st, tfid, res))
                        }
                    }
                }
            },
            UnionCreatePhase::Creating { target_fid, op } => {
                let tfid = *target_fid;
                let op_id = *op;
                let Some(target) = self.targets.get_mut(&st.target) else {
                    return if cancelling {
                        MachineStep::CancelAcknowledged
                    } else {
                        MachineStep::Reply(Err(String::from("target unavailable")))
                    };
                };
                match target.poll_op(op_id) {
                    TargetPoll::Pending => MachineStep::Pending,
                    TargetPoll::CancelAcknowledged => {
                        self.clunk_target_fid(st.target, tfid);
                        MachineStep::CancelAcknowledged
                    }
                    TargetPoll::Ready(res) => {
                        if cancelling {
                            self.clunk_target_fid(st.target, tfid);
                            return MachineStep::CancelAcknowledged;
                        }
                        MachineStep::Reply(self.finish_union_create(st, tfid, res))
                    }
                }
            }
        }
    }

    fn finish_union_create(
        &mut self,
        st: &UnionCreateState,
        tfid: TargetFid,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Create { qid, iounit }) => {
                let mapped_qid = match self.qids.map_target_qid(st.target, &qid) {
                    Ok(q) => q,
                    Err(err) => {
                        self.clunk_target_fid(st.target, tfid);
                        return Err(err.to_string());
                    }
                };
                let max_bytes = self.namespace.limits().max_path_bytes;
                let child_path = match join_wnames(&st.parent_path, &[&st.name], max_bytes) {
                    Ok(p) => p,
                    Err(err) => {
                        self.clunk_target_fid(st.target, tfid);
                        return Err(err.to_string());
                    }
                };
                let fid_id = match self.alloc_fid_id() {
                    Ok(id) => id,
                    Err(err) => {
                        self.clunk_target_fid(st.target, tfid);
                        return Err(err);
                    }
                };
                self.owned_target_fids.insert(fid_id, (st.target, tfid));
                let new_fid = NamespaceFid {
                    id: fid_id,
                    path: child_path,
                    mount_point: st.mount_point.clone(),
                    qid: mapped_qid.clone(),
                    read_only: st.flags.read_only,
                    flags: st.flags,
                    kind: FidKind::Concrete {
                        target: st.target,
                        target_fid: tfid,
                    },
                };
                Ok(BackendReply {
                    reply: Reply::Create {
                        qid: mapped_qid,
                        iounit,
                    },
                    replacement: Some(new_fid),
                })
            }
            Ok(_) => {
                self.clunk_target_fid(st.target, tfid);
                Err(String::from("unexpected target reply for create"))
            }
            Err(msg) => {
                self.clunk_target_fid(st.target, tfid);
                Err(sanitize_error(msg))
            }
        }
    }

    fn step_union_read(&mut self, st: &mut UnionReadState, cancelling: bool) -> MachineStep {
        let max_layer_raw_bytes = self
            .limits
            .union_limits
            .max_bytes
            .saturating_mul(4)
            .max(65_536);

        loop {
            match &mut st.phase {
                UnionReadPhase::NextLayer => {
                    if cancelling {
                        return MachineStep::CancelAcknowledged;
                    }
                    if st.layer_idx >= st.layers.len() {
                        if st.succeeded_layers == 0 {
                            let err = st
                                .last_error
                                .take()
                                .unwrap_or_else(|| String::from("no healthy target for union"));
                            return MachineStep::Reply(Err(err));
                        }
                        let builder = core::mem::replace(
                            &mut st.builder,
                            UnionDirBuilder::new(self.limits.union_limits)
                                .expect("validated limits"),
                        );
                        let mut reader = builder.finish();
                        let data = match reader.read(0, st.upstream_read_capacity) {
                            Ok(d) => d,
                            Err(err) => return MachineStep::Reply(Err(err.to_string())),
                        };
                        self.union_readers.insert(st.fid_id, reader);
                        return MachineStep::Reply(Ok(BackendReply {
                            reply: Reply::Read { data },
                            replacement: None,
                        }));
                    }

                    let layer = &st.layers[st.layer_idx];
                    let healthy = self
                        .targets
                        .get(&layer.target)
                        .is_some_and(|t| t.is_healthy());
                    if !healthy {
                        st.last_error = Some(String::from("target unhealthy"));
                        st.layer_idx += 1;
                        continue;
                    }

                    let names = match split_wnames(&layer.target_path) {
                        Ok(parts) => parts.into_iter().map(String::from).collect(),
                        Err(err) => {
                            st.last_error = Some(err.to_string());
                            st.layer_idx += 1;
                            continue;
                        }
                    };
                    st.phase =
                        UnionReadPhase::Walking(TargetWalkCursor::from_root(layer.target, names));
                }
                UnionReadPhase::Walking(cursor) => {
                    let target_id = cursor.target;
                    match cursor.step(&mut self.targets, st.downstream_ctx) {
                        CursorStep::Pending => return MachineStep::Pending,
                        CursorStep::Cancelled => return MachineStep::CancelAcknowledged,
                        CursorStep::Done(Err(err)) => {
                            if cancelling {
                                return MachineStep::CancelAcknowledged;
                            }
                            st.last_error = Some(err);
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                        }
                        CursorStep::Done(Ok((tfid, _))) => {
                            if cancelling {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::CancelAcknowledged;
                            }
                            let Some(target) = self.targets.get_mut(&target_id) else {
                                st.last_error = Some(String::from("target unavailable"));
                                st.layer_idx += 1;
                                st.phase = UnionReadPhase::NextLayer;
                                continue;
                            };
                            match target.start(
                                st.downstream_ctx,
                                TargetRequest::Open { fid: tfid, mode: 0 },
                            ) {
                                TargetStart::Pending(op) => {
                                    st.phase = UnionReadPhase::Opening {
                                        target: target_id,
                                        target_fid: tfid,
                                        op,
                                    };
                                    return MachineStep::Pending;
                                }
                                TargetStart::Ready(Ok(TargetReply::Open { .. })) => {
                                    st.phase = UnionReadPhase::Reading {
                                        target: target_id,
                                        target_fid: tfid,
                                        offset: 0,
                                        raw_bytes_read: 0,
                                        seen_names: BTreeSet::new(),
                                        layer_stats: Vec::new(),
                                        op: None,
                                    };
                                }
                                TargetStart::Ready(Ok(_)) => {
                                    target.clunk(tfid);
                                    st.last_error =
                                        Some(String::from("unexpected reply for union dir open"));
                                    st.layer_idx += 1;
                                    st.phase = UnionReadPhase::NextLayer;
                                }
                                TargetStart::Ready(Err(err)) => {
                                    target.clunk(tfid);
                                    st.last_error = Some(sanitize_error(err));
                                    st.layer_idx += 1;
                                    st.phase = UnionReadPhase::NextLayer;
                                }
                            }
                        }
                    }
                }
                UnionReadPhase::Opening {
                    target,
                    target_fid,
                    op,
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;
                    let op_id = *op;
                    let Some(t) = self.targets.get_mut(&target_id) else {
                        return if cancelling {
                            MachineStep::CancelAcknowledged
                        } else {
                            st.last_error = Some(String::from("target unavailable"));
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                            continue;
                        };
                    };
                    match t.poll_op(op_id) {
                        TargetPoll::Pending => return MachineStep::Pending,
                        TargetPoll::CancelAcknowledged => {
                            self.clunk_target_fid(target_id, tfid);
                            return MachineStep::CancelAcknowledged;
                        }
                        TargetPoll::Ready(res) => {
                            if cancelling {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::CancelAcknowledged;
                            }
                            match res {
                                Ok(TargetReply::Open { .. }) => {
                                    st.phase = UnionReadPhase::Reading {
                                        target: target_id,
                                        target_fid: tfid,
                                        offset: 0,
                                        raw_bytes_read: 0,
                                        seen_names: BTreeSet::new(),
                                        layer_stats: Vec::new(),
                                        op: None,
                                    };
                                }
                                Ok(_) => {
                                    self.clunk_target_fid(target_id, tfid);
                                    st.last_error =
                                        Some(String::from("unexpected reply for union dir open"));
                                    st.layer_idx += 1;
                                    st.phase = UnionReadPhase::NextLayer;
                                }
                                Err(err) => {
                                    self.clunk_target_fid(target_id, tfid);
                                    st.last_error = Some(sanitize_error(err));
                                    st.layer_idx += 1;
                                    st.phase = UnionReadPhase::NextLayer;
                                }
                            }
                        }
                    }
                }
                UnionReadPhase::Reading {
                    target,
                    target_fid,
                    offset,
                    raw_bytes_read,
                    seen_names,
                    layer_stats,
                    op,
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;

                    let read_result = if let Some(op_id) = *op {
                        let Some(t) = self.targets.get_mut(&target_id) else {
                            if cancelling {
                                return MachineStep::CancelAcknowledged;
                            }
                            st.last_error = Some(String::from("target unavailable"));
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                            continue;
                        };
                        match t.poll_op(op_id) {
                            TargetPoll::Pending => return MachineStep::Pending,
                            TargetPoll::CancelAcknowledged => {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::CancelAcknowledged;
                            }
                            TargetPoll::Ready(res) => {
                                *op = None;
                                if cancelling {
                                    self.clunk_target_fid(target_id, tfid);
                                    return MachineStep::CancelAcknowledged;
                                }
                                res
                            }
                        }
                    } else {
                        if cancelling {
                            self.clunk_target_fid(target_id, tfid);
                            return MachineStep::CancelAcknowledged;
                        }
                        let Some(t) = self.targets.get_mut(&target_id) else {
                            st.last_error = Some(String::from("target unavailable"));
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                            continue;
                        };
                        match t.start(
                            st.downstream_ctx,
                            TargetRequest::Read {
                                fid: tfid,
                                offset: *offset,
                                count: st.downstream_ctx.read_capacity,
                            },
                        ) {
                            TargetStart::Pending(new_op) => {
                                *op = Some(new_op);
                                return MachineStep::Pending;
                            }
                            TargetStart::Ready(res) => res,
                        }
                    };

                    match read_result {
                        Ok(TargetReply::Read { data }) => {
                            if data.is_empty() {
                                let stats = core::mem::take(layer_stats);
                                self.clunk_target_fid(target_id, tfid);
                                if let Err(err) = st.builder.push_layer_stats(stats) {
                                    return MachineStep::Reply(Err(err.to_string()));
                                }
                                st.succeeded_layers += 1;
                                st.layer_idx += 1;
                                st.phase = UnionReadPhase::NextLayer;
                                continue;
                            }

                            *raw_bytes_read = raw_bytes_read.saturating_add(data.len());
                            if *raw_bytes_read > max_layer_raw_bytes {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::Reply(Err(String::from(
                                    "union directory byte limit exceeded",
                                )));
                            }

                            let mut decoded = match decode_stat_stream(&data) {
                                Ok(s) => s,
                                Err(err) => {
                                    self.clunk_target_fid(target_id, tfid);
                                    return MachineStep::Reply(Err(err.to_string()));
                                }
                            };
                            for stat in &mut decoded {
                                if !stat_strings_valid(stat) {
                                    self.clunk_target_fid(target_id, tfid);
                                    return MachineStep::Reply(Err(String::from(
                                        "invalid stat string in union layer",
                                    )));
                                }
                                if let Err(err) = self.qids.remap_stat(target_id, stat) {
                                    self.clunk_target_fid(target_id, tfid);
                                    return MachineStep::Reply(Err(err.to_string()));
                                }
                                if seen_names.insert(stat.name.clone()) {
                                    if layer_stats.len() >= self.limits.union_limits.max_entries {
                                        self.clunk_target_fid(target_id, tfid);
                                        return MachineStep::Reply(Err(String::from(
                                            "union directory entry limit exceeded",
                                        )));
                                    }
                                    layer_stats.push(stat.clone());
                                }
                            }
                            *offset = offset.saturating_add(data.len() as u64);
                        }
                        Ok(_) => {
                            self.clunk_target_fid(target_id, tfid);
                            st.last_error =
                                Some(String::from("unexpected reply for union dir read"));
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                        }
                        Err(err) => {
                            self.clunk_target_fid(target_id, tfid);
                            st.last_error = Some(sanitize_error(err));
                            st.layer_idx += 1;
                            st.phase = UnionReadPhase::NextLayer;
                        }
                    }
                }
            }
        }
    }

    fn step_union_stat(&mut self, st: &mut UnionStatState, cancelling: bool) -> MachineStep {
        loop {
            match &mut st.phase {
                UnionStatPhase::NextLayer => {
                    if cancelling {
                        return MachineStep::CancelAcknowledged;
                    }
                    if st.layer_idx >= st.layers.len() {
                        let err = st
                            .last_error
                            .take()
                            .unwrap_or_else(|| String::from("no healthy target for union"));
                        return MachineStep::Reply(Err(err));
                    }
                    let layer = &st.layers[st.layer_idx];
                    let healthy = self
                        .targets
                        .get(&layer.target)
                        .is_some_and(|t| t.is_healthy());
                    if !healthy {
                        st.last_error = Some(String::from("target unhealthy"));
                        st.layer_idx += 1;
                        continue;
                    }
                    let names = match split_wnames(&layer.target_path) {
                        Ok(parts) => parts.into_iter().map(String::from).collect(),
                        Err(err) => {
                            st.last_error = Some(err.to_string());
                            st.layer_idx += 1;
                            continue;
                        }
                    };
                    st.phase =
                        UnionStatPhase::Walking(TargetWalkCursor::from_root(layer.target, names));
                }
                UnionStatPhase::Walking(cursor) => {
                    let target_id = cursor.target;
                    match cursor.step(&mut self.targets, st.ctx) {
                        CursorStep::Pending => return MachineStep::Pending,
                        CursorStep::Cancelled => return MachineStep::CancelAcknowledged,
                        CursorStep::Done(Err(err)) => {
                            if cancelling {
                                return MachineStep::CancelAcknowledged;
                            }
                            st.last_error = Some(err);
                            st.layer_idx += 1;
                            st.phase = UnionStatPhase::NextLayer;
                        }
                        CursorStep::Done(Ok((tfid, _))) => {
                            if cancelling {
                                self.clunk_target_fid(target_id, tfid);
                                return MachineStep::CancelAcknowledged;
                            }
                            let Some(t) = self.targets.get_mut(&target_id) else {
                                st.last_error = Some(String::from("target unavailable"));
                                st.layer_idx += 1;
                                st.phase = UnionStatPhase::NextLayer;
                                continue;
                            };
                            match t.start(st.ctx, TargetRequest::Stat { fid: tfid }) {
                                TargetStart::Pending(op) => {
                                    st.phase = UnionStatPhase::Statting {
                                        target: target_id,
                                        target_fid: tfid,
                                        op,
                                    };
                                    return MachineStep::Pending;
                                }
                                TargetStart::Ready(res) => {
                                    t.clunk(tfid);
                                    match finish_union_stat(&st.union_qid, res) {
                                        Ok(reply) => return MachineStep::Reply(Ok(reply)),
                                        Err(err) => {
                                            st.last_error = Some(err);
                                            st.layer_idx += 1;
                                            st.phase = UnionStatPhase::NextLayer;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                UnionStatPhase::Statting {
                    target,
                    target_fid,
                    op,
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;
                    let op_id = *op;
                    let Some(t) = self.targets.get_mut(&target_id) else {
                        return if cancelling {
                            MachineStep::CancelAcknowledged
                        } else {
                            st.last_error = Some(String::from("target unavailable"));
                            st.layer_idx += 1;
                            st.phase = UnionStatPhase::NextLayer;
                            continue;
                        };
                    };
                    match t.poll_op(op_id) {
                        TargetPoll::Pending => return MachineStep::Pending,
                        TargetPoll::CancelAcknowledged => {
                            self.clunk_target_fid(target_id, tfid);
                            return MachineStep::CancelAcknowledged;
                        }
                        TargetPoll::Ready(res) => {
                            self.clunk_target_fid(target_id, tfid);
                            if cancelling {
                                return MachineStep::CancelAcknowledged;
                            }
                            match finish_union_stat(&st.union_qid, res) {
                                Ok(reply) => return MachineStep::Reply(Ok(reply)),
                                Err(err) => {
                                    st.last_error = Some(err);
                                    st.layer_idx += 1;
                                    st.phase = UnionStatPhase::NextLayer;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn finish_clone_fid(
        &mut self,
        source: &NamespaceFid,
        target_id: TargetId,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Walk {
                fid: Some(new_tfid),
                ..
            }) => {
                let fid_id = match self.alloc_fid_id() {
                    Ok(id) => id,
                    Err(err) => {
                        self.clunk_target_fid(target_id, new_tfid);
                        return Err(err);
                    }
                };
                self.owned_target_fids.insert(fid_id, (target_id, new_tfid));
                let cloned = NamespaceFid {
                    id: fid_id,
                    path: source.path.clone(),
                    mount_point: source.mount_point.clone(),
                    qid: source.qid.clone(),
                    read_only: source.read_only,
                    flags: source.flags,
                    kind: FidKind::Concrete {
                        target: target_id,
                        target_fid: new_tfid,
                    },
                };
                Ok(BackendReply {
                    reply: Reply::Walk { qids: Vec::new() },
                    replacement: Some(cloned),
                })
            }
            Ok(_) => Err(String::from("unexpected target reply for fid clone")),
            Err(msg) => Err(sanitize_error(msg)),
        }
    }

    fn finish_open_concrete(
        &mut self,
        old_fid: &NamespaceFid,
        target_id: TargetId,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Open { qid, iounit }) => {
                let mapped_qid = self
                    .qids
                    .map_target_qid(target_id, &qid)
                    .map_err(|e| e.to_string())?;
                let new_id = self.alloc_fid_id()?;
                // Transfer downstream TargetFid ownership from `old_fid.id` to `new_id` so
                // `ServerCore`'s `close_fid(old_fid)` does NOT clunk the newly opened fid.
                let (_, tfid) = self
                    .owned_target_fids
                    .remove(&old_fid.id)
                    .ok_or_else(|| String::from("target fid missing during open"))?;
                self.owned_target_fids.insert(new_id, (target_id, tfid));
                let replacement = NamespaceFid {
                    id: new_id,
                    path: old_fid.path.clone(),
                    mount_point: old_fid.mount_point.clone(),
                    qid: mapped_qid.clone(),
                    read_only: old_fid.read_only,
                    flags: old_fid.flags,
                    kind: FidKind::Concrete {
                        target: target_id,
                        target_fid: tfid,
                    },
                };
                Ok(BackendReply {
                    reply: Reply::Open {
                        qid: mapped_qid,
                        iounit,
                    },
                    replacement: Some(replacement),
                })
            }
            Ok(_) => Err(String::from("unexpected target reply for open")),
            Err(msg) => Err(sanitize_error(msg)),
        }
    }

    fn finish_create_concrete(
        &mut self,
        old_fid: &NamespaceFid,
        name: &str,
        target_id: TargetId,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Create { qid, iounit }) => {
                let mapped_qid = self
                    .qids
                    .map_target_qid(target_id, &qid)
                    .map_err(|e| e.to_string())?;
                let max_bytes = self.namespace.limits().max_path_bytes;
                let child_path =
                    join_wnames(&old_fid.path, &[name], max_bytes).map_err(|e| e.to_string())?;
                let new_id = self.alloc_fid_id()?;
                let (_, tfid) = self
                    .owned_target_fids
                    .remove(&old_fid.id)
                    .ok_or_else(|| String::from("target fid missing during create"))?;
                self.owned_target_fids.insert(new_id, (target_id, tfid));
                let replacement = NamespaceFid {
                    id: new_id,
                    path: child_path,
                    mount_point: old_fid.mount_point.clone(),
                    qid: mapped_qid.clone(),
                    read_only: old_fid.read_only,
                    flags: old_fid.flags,
                    kind: FidKind::Concrete {
                        target: target_id,
                        target_fid: tfid,
                    },
                };
                Ok(BackendReply {
                    reply: Reply::Create {
                        qid: mapped_qid,
                        iounit,
                    },
                    replacement: Some(replacement),
                })
            }
            Ok(_) => Err(String::from("unexpected target reply for create")),
            Err(msg) => Err(sanitize_error(msg)),
        }
    }

    fn finish_read_concrete(
        &mut self,
        target_id: TargetId,
        is_dir: bool,
        read_capacity: u32,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Read { data }) => {
                if data.len() > read_capacity as usize {
                    return Err(String::from("target read exceeded capacity"));
                }
                let final_data = if is_dir && !data.is_empty() {
                    let mut stats = decode_stat_stream(&data).map_err(|e| e.to_string())?;
                    let mut out = Vec::with_capacity(data.len());
                    for stat in &mut stats {
                        if !stat_strings_valid(stat) {
                            return Err(String::from("invalid stat string in directory read"));
                        }
                        self.qids
                            .remap_stat(target_id, stat)
                            .map_err(|e| e.to_string())?;
                        let encoded = stat
                            .encode()
                            .map_err(|_| String::from("failed to encode remapped stat"))?;
                        out.extend_from_slice(&encoded);
                    }
                    if out.len() > read_capacity as usize {
                        return Err(String::from("remapped directory read exceeded capacity"));
                    }
                    out
                } else {
                    data
                };
                Ok(BackendReply {
                    reply: Reply::Read { data: final_data },
                    replacement: None,
                })
            }
            Ok(_) => Err(String::from("unexpected target reply for read")),
            Err(msg) => Err(sanitize_error(msg)),
        }
    }

    fn finish_stat_concrete(
        &mut self,
        target_id: TargetId,
        res: Result<TargetReply, String>,
    ) -> Result<BackendReply<NamespaceFid>, String> {
        match res {
            Ok(TargetReply::Stat { mut stat }) => {
                if !stat_strings_valid(&stat) {
                    return Err(String::from("invalid stat string"));
                }
                self.qids
                    .remap_stat(target_id, &mut stat)
                    .map_err(|e| e.to_string())?;
                Ok(BackendReply {
                    reply: Reply::Stat { stat },
                    replacement: None,
                })
            }
            Ok(_) => Err(String::from("unexpected target reply for stat")),
            Err(msg) => Err(sanitize_error(msg)),
        }
    }

    fn cancel_state(&mut self, state: &mut PendingState) -> CancelDisposition {
        match state {
            PendingState::Attach(st) => {
                if let Some(cursor) = st.cursor.as_mut() {
                    let disp = cursor.cancel(&mut self.targets);
                    if disp == CancelDisposition::Acknowledged {
                        st.cursor = None;
                    }
                    disp
                } else {
                    CancelDisposition::Acknowledged
                }
            }
            PendingState::Walk(st) => {
                if let Some(probe) = st.probe.as_mut()
                    && let Some(cursor) = probe.cursor.as_mut()
                {
                    let disp = cursor.cancel(&mut self.targets);
                    if disp == CancelDisposition::Acknowledged {
                        probe.cursor = None;
                        st.probe = None;
                        self.cleanup_walk_pos(&mut st.pos);
                    }
                    return disp;
                }
                self.cleanup_walk_pos(&mut st.pos);
                CancelDisposition::Acknowledged
            }
            PendingState::CloneFid { target, op, .. }
            | PendingState::OpenConcrete { target, op, .. }
            | PendingState::CreateConcrete { target, op, .. }
            | PendingState::ReadConcrete { target, op, .. }
            | PendingState::WriteConcrete { target, op, .. }
            | PendingState::StatConcrete { target, op, .. }
            | PendingState::WstatConcrete { target, op, .. }
            | PendingState::RemoveConcrete { target, op, .. } => {
                if let Some(t) = self.targets.get_mut(target) {
                    t.cancel_op(*op)
                } else {
                    CancelDisposition::Acknowledged
                }
            }
            PendingState::CreateUnion(st) => match &mut st.phase {
                UnionCreatePhase::Walking(cursor) => cursor.cancel(&mut self.targets),
                UnionCreatePhase::Creating { target_fid, op } => {
                    let tfid = *target_fid;
                    let op_id = *op;
                    if let Some(t) = self.targets.get_mut(&st.target) {
                        let disp = t.cancel_op(op_id);
                        if disp == CancelDisposition::Acknowledged {
                            t.clunk(tfid);
                        }
                        disp
                    } else {
                        CancelDisposition::Acknowledged
                    }
                }
            },
            PendingState::ReadUnion(st) => match &mut st.phase {
                UnionReadPhase::NextLayer => CancelDisposition::Acknowledged,
                UnionReadPhase::Walking(cursor) => cursor.cancel(&mut self.targets),
                UnionReadPhase::Opening {
                    target,
                    target_fid,
                    op,
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;
                    let op_id = *op;
                    if let Some(t) = self.targets.get_mut(&target_id) {
                        let disp = t.cancel_op(op_id);
                        if disp == CancelDisposition::Acknowledged {
                            t.clunk(tfid);
                        }
                        disp
                    } else {
                        CancelDisposition::Acknowledged
                    }
                }
                UnionReadPhase::Reading {
                    target,
                    target_fid,
                    op,
                    ..
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;
                    if let Some(op_id) = *op
                        && let Some(t) = self.targets.get_mut(&target_id)
                    {
                        let disp = t.cancel_op(op_id);
                        if disp == CancelDisposition::Acknowledged {
                            *op = None;
                            t.clunk(tfid);
                        }
                        return disp;
                    }
                    self.clunk_target_fid(target_id, tfid);
                    CancelDisposition::Acknowledged
                }
            },
            PendingState::StatUnion(st) => match &mut st.phase {
                UnionStatPhase::NextLayer => CancelDisposition::Acknowledged,
                UnionStatPhase::Walking(cursor) => cursor.cancel(&mut self.targets),
                UnionStatPhase::Statting {
                    target,
                    target_fid,
                    op,
                } => {
                    let target_id = *target;
                    let tfid = *target_fid;
                    let op_id = *op;
                    if let Some(t) = self.targets.get_mut(&target_id) {
                        let disp = t.cancel_op(op_id);
                        if disp == CancelDisposition::Acknowledged {
                            t.clunk(tfid);
                        }
                        disp
                    } else {
                        CancelDisposition::Acknowledged
                    }
                }
            },
        }
    }

    fn hard_retire_state(&mut self, state: PendingState, reason: RetireReason) {
        match state {
            PendingState::Attach(mut st) => {
                if let Some(mut cursor) = st.cursor.take() {
                    cursor.hard_retire(&mut self.targets, reason);
                }
            }
            PendingState::Walk(mut st) => {
                if let Some(mut probe) = st.probe.take()
                    && let Some(mut cursor) = probe.cursor.take()
                {
                    cursor.hard_retire(&mut self.targets, reason);
                }
                self.cleanup_walk_pos(&mut st.pos);
            }
            PendingState::CloneFid { target, op, .. }
            | PendingState::OpenConcrete { target, op, .. }
            | PendingState::CreateConcrete { target, op, .. }
            | PendingState::ReadConcrete { target, op, .. }
            | PendingState::WriteConcrete { target, op, .. }
            | PendingState::StatConcrete { target, op, .. }
            | PendingState::WstatConcrete { target, op, .. }
            | PendingState::RemoveConcrete { target, op, .. } => {
                if let Some(t) = self.targets.get_mut(&target) {
                    t.hard_retire_op(op, reason);
                }
            }
            PendingState::CreateUnion(st) => match st.phase {
                UnionCreatePhase::Walking(mut cursor) => {
                    cursor.hard_retire(&mut self.targets, reason);
                }
                UnionCreatePhase::Creating { target_fid, op } => {
                    if let Some(t) = self.targets.get_mut(&st.target) {
                        t.hard_retire_op(op, reason);
                        t.clunk(target_fid);
                    }
                }
            },
            PendingState::ReadUnion(st) => match st.phase {
                UnionReadPhase::NextLayer => {}
                UnionReadPhase::Walking(mut cursor) => {
                    cursor.hard_retire(&mut self.targets, reason);
                }
                UnionReadPhase::Opening {
                    target,
                    target_fid,
                    op,
                } => {
                    if let Some(t) = self.targets.get_mut(&target) {
                        t.hard_retire_op(op, reason);
                        t.clunk(target_fid);
                    }
                }
                UnionReadPhase::Reading {
                    target,
                    target_fid,
                    op,
                    ..
                } => {
                    if let Some(t) = self.targets.get_mut(&target) {
                        if let Some(op_id) = op {
                            t.hard_retire_op(op_id, reason);
                        }
                        t.clunk(target_fid);
                    }
                }
            },
            PendingState::StatUnion(st) => match st.phase {
                UnionStatPhase::NextLayer => {}
                UnionStatPhase::Walking(mut cursor) => {
                    cursor.hard_retire(&mut self.targets, reason);
                }
                UnionStatPhase::Statting {
                    target,
                    target_fid,
                    op,
                } => {
                    if let Some(t) = self.targets.get_mut(&target) {
                        t.hard_retire_op(op, reason);
                        t.clunk(target_fid);
                    }
                }
            },
        }
    }
}

impl Backend for NamespaceBackend {
    type Fid = NamespaceFid;
    type Pending = NamespacePending;

    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<Self::Fid>,
    ) -> Start<Self::Fid, Self::Pending> {
        let target_ctx = TargetContext {
            msize: context.msize,
            read_capacity: context.read_capacity,
        };

        match request {
            Request::Auth { .. } => Start::Ready(Err(String::from("authentication not required"))),
            Request::Attach { afid, aname, .. } => {
                if *afid != NOFID {
                    return Start::Ready(Err(String::from("authentication not required")));
                }
                let attach_path = if aname.is_empty() {
                    String::from("/")
                } else {
                    match cleanname(aname, self.namespace.limits().max_path_bytes) {
                        Ok(cleaned) if cleaned.starts_with('/') => cleaned,
                        Ok(_) => {
                            return Start::Ready(Err(String::from("attach path must be rooted")));
                        }
                        Err(err) => return Start::Ready(Err(err.to_string())),
                    }
                };
                let resolved = match self.namespace.resolve(&attach_path) {
                    Ok(r) => r,
                    Err(err) => return Start::Ready(Err(err.to_string())),
                };
                let layers: Vec<UnionLayer> = resolved
                    .layers
                    .into_iter()
                    .map(|l| UnionLayer {
                        target: l.target,
                        target_path: l.target_path,
                        flags: l.flags,
                    })
                    .collect();

                if resolved.relative.is_empty() && layers.len() > 1 {
                    if !self.has_healthy_layer(&layers) {
                        return Start::Ready(Err(String::from("no healthy target for mount")));
                    }
                    let union_qid = match self.qids.union_dir_qid(&attach_path) {
                        Ok(q) => q,
                        Err(err) => return Start::Ready(Err(err.to_string())),
                    };
                    let fid_id = match self.alloc_fid_id() {
                        Ok(id) => id,
                        Err(err) => return Start::Ready(Err(err)),
                    };
                    let read_only = layers.iter().all(|l| l.flags.read_only);
                    let ns_fid = NamespaceFid {
                        id: fid_id,
                        path: attach_path,
                        mount_point: resolved.mount_point,
                        qid: union_qid.clone(),
                        read_only,
                        flags: MountFlags::new(
                            layers.iter().any(|l| l.flags.create && !l.flags.read_only),
                            read_only,
                        ),
                        kind: FidKind::Union { layers },
                    };
                    return Start::Ready(Ok(BackendReply {
                        reply: Reply::Attach { qid: union_qid },
                        replacement: Some(ns_fid),
                    }));
                }

                self.start_state(PendingState::Attach(AttachState {
                    path: attach_path,
                    mount_point: resolved.mount_point,
                    layers,
                    layer_idx: 0,
                    cursor: None,
                    last_error: None,
                    ctx: target_ctx,
                }))
            }
            Request::Walk { fid, newfid, names } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                let source = entry.value.clone();

                for name in names {
                    if let Err(err) = validate_wname(name) {
                        return Start::Ready(Err(err.to_string()));
                    }
                }

                if names.is_empty() {
                    if fid == newfid {
                        return Start::Ready(Ok(BackendReply {
                            reply: Reply::Walk { qids: Vec::new() },
                            replacement: None,
                        }));
                    }
                    match &source.kind {
                        FidKind::Union { .. } => {
                            let fid_id = match self.alloc_fid_id() {
                                Ok(id) => id,
                                Err(err) => return Start::Ready(Err(err)),
                            };
                            let mut cloned = source;
                            cloned.id = fid_id;
                            return Start::Ready(Ok(BackendReply {
                                reply: Reply::Walk { qids: Vec::new() },
                                replacement: Some(cloned),
                            }));
                        }
                        FidKind::Concrete { target, target_fid } => {
                            let target_id = *target;
                            let tfid = *target_fid;
                            let Some(t) = self.targets.get_mut(&target_id) else {
                                return Start::Ready(Err(String::from("target unavailable")));
                            };
                            if !t.is_healthy() {
                                return Start::Ready(Err(String::from("target unhealthy")));
                            }
                            return match t.start(
                                target_ctx,
                                TargetRequest::Walk {
                                    base: Some(tfid),
                                    names: Vec::new(),
                                },
                            ) {
                                TargetStart::Ready(res) => {
                                    Start::Ready(self.finish_clone_fid(&source, target_id, res))
                                }
                                TargetStart::Pending(op) => {
                                    if self.active_pending >= self.limits.max_pending {
                                        t.hard_retire_op(
                                            op,
                                            RetireReason::Closed(
                                                ninep_server::CloseReason::Capacity,
                                            ),
                                        );
                                        return Start::Ready(Err(String::from(
                                            "namespace pending operation limit reached",
                                        )));
                                    }
                                    self.active_pending += 1;
                                    Start::Pending(NamespacePending {
                                        cancelling: false,
                                        finished: false,
                                        state: PendingState::CloneFid {
                                            source,
                                            target: target_id,
                                            op,
                                        },
                                    })
                                }
                            };
                        }
                    }
                }

                let pos = match source.kind {
                    FidKind::Concrete { target, target_fid } => WalkPosition::Concrete {
                        target,
                        target_fid,
                        qid: source.qid,
                        flags: source.flags,
                        owned_temp: false,
                    },
                    FidKind::Union { layers } => WalkPosition::Union {
                        layers,
                        qid: source.qid,
                    },
                };

                self.start_state(PendingState::Walk(WalkState {
                    names: names.clone(),
                    step_idx: 0,
                    current_path: source.path,
                    current_mount_point: source.mount_point,
                    pos,
                    collected_qids: Vec::with_capacity(names.len()),
                    probe: None,
                    ctx: target_ctx,
                }))
            }
            Request::Open { fid, mode } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                let old_fid = entry.value.clone();
                if old_fid.read_only && open_mode_is_mutating(*mode) {
                    return Start::Ready(Err(String::from("read-only mount")));
                }

                match &old_fid.kind {
                    FidKind::Union { .. } => {
                        if open_mode_is_mutating(*mode) {
                            return Start::Ready(Err(String::from(
                                "cannot open union directory for writing",
                            )));
                        }
                        let new_id = match self.alloc_fid_id() {
                            Ok(id) => id,
                            Err(err) => return Start::Ready(Err(err)),
                        };
                        let qid = old_fid.qid.clone();
                        let mut opened = old_fid;
                        opened.id = new_id;
                        Start::Ready(Ok(BackendReply {
                            reply: Reply::Open { qid, iounit: 0 },
                            replacement: Some(opened),
                        }))
                    }
                    FidKind::Concrete { target, target_fid } => {
                        let target_id = *target;
                        let tfid = *target_fid;
                        let Some(t) = self.targets.get_mut(&target_id) else {
                            return Start::Ready(Err(String::from("target unavailable")));
                        };
                        if !t.is_healthy() {
                            return Start::Ready(Err(String::from("target unhealthy")));
                        }
                        match t.start(
                            target_ctx,
                            TargetRequest::Open {
                                fid: tfid,
                                mode: *mode,
                            },
                        ) {
                            TargetStart::Ready(res) => {
                                Start::Ready(self.finish_open_concrete(&old_fid, target_id, res))
                            }
                            TargetStart::Pending(op) => {
                                if self.active_pending >= self.limits.max_pending {
                                    t.hard_retire_op(
                                        op,
                                        RetireReason::Closed(ninep_server::CloseReason::Capacity),
                                    );
                                    return Start::Ready(Err(String::from(
                                        "namespace pending operation limit reached",
                                    )));
                                }
                                self.active_pending += 1;
                                Start::Pending(NamespacePending {
                                    cancelling: false,
                                    finished: false,
                                    state: PendingState::OpenConcrete {
                                        old_fid,
                                        target: target_id,
                                        op,
                                    },
                                })
                            }
                        }
                    }
                }
            }
            Request::Create {
                fid,
                name,
                perm,
                mode,
            } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                let old_fid = entry.value.clone();
                if let Err(err) = validate_wname(name) {
                    return Start::Ready(Err(err.to_string()));
                }
                if name == ".." {
                    return Start::Ready(Err(String::from("invalid create name")));
                }
                if old_fid.read_only {
                    return Start::Ready(Err(String::from("read-only mount")));
                }

                match &old_fid.kind {
                    FidKind::Union { layers } => {
                        let Some(chosen) =
                            layers.iter().find(|l| l.flags.create && !l.flags.read_only)
                        else {
                            return Start::Ready(Err(String::from("create not permitted")));
                        };
                        let names = match split_wnames(&chosen.target_path) {
                            Ok(parts) => parts.into_iter().map(String::from).collect(),
                            Err(err) => return Start::Ready(Err(err.to_string())),
                        };
                        let cursor = TargetWalkCursor::from_root(chosen.target, names);
                        self.start_state(PendingState::CreateUnion(UnionCreateState {
                            parent_path: old_fid.path,
                            mount_point: old_fid.mount_point,
                            target: chosen.target,
                            flags: chosen.flags,
                            name: name.clone(),
                            perm: *perm,
                            mode: *mode,
                            ctx: target_ctx,
                            phase: UnionCreatePhase::Walking(cursor),
                        }))
                    }
                    FidKind::Concrete { target, target_fid } => {
                        if !old_fid.flags.create {
                            return Start::Ready(Err(String::from("create not permitted")));
                        }
                        let target_id = *target;
                        let tfid = *target_fid;
                        let Some(t) = self.targets.get_mut(&target_id) else {
                            return Start::Ready(Err(String::from("target unavailable")));
                        };
                        if !t.is_healthy() {
                            return Start::Ready(Err(String::from("target unhealthy")));
                        }
                        match t.start(
                            target_ctx,
                            TargetRequest::Create {
                                fid: tfid,
                                name: name.clone(),
                                perm: *perm,
                                mode: *mode,
                            },
                        ) {
                            TargetStart::Ready(res) => Start::Ready(
                                self.finish_create_concrete(&old_fid, name, target_id, res),
                            ),
                            TargetStart::Pending(op) => {
                                if self.active_pending >= self.limits.max_pending {
                                    t.hard_retire_op(
                                        op,
                                        RetireReason::Closed(ninep_server::CloseReason::Capacity),
                                    );
                                    return Start::Ready(Err(String::from(
                                        "namespace pending operation limit reached",
                                    )));
                                }
                                self.active_pending += 1;
                                Start::Pending(NamespacePending {
                                    cancelling: false,
                                    finished: false,
                                    state: PendingState::CreateConcrete {
                                        old_fid,
                                        name: name.clone(),
                                        target: target_id,
                                        op,
                                    },
                                })
                            }
                        }
                    }
                }
            }
            Request::Read { fid, offset, count } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                let ns_fid = entry.value.clone();
                let upstream_cap = context.read_capacity as usize;

                match ns_fid.kind {
                    FidKind::Union { layers } => {
                        if *offset > 0 {
                            let Some(reader) = self.union_readers.get_mut(&ns_fid.id) else {
                                return Start::Ready(Err(String::from(
                                    "invalid directory read offset",
                                )));
                            };
                            return match reader.read(*offset, upstream_cap) {
                                Ok(data) => Start::Ready(Ok(BackendReply {
                                    reply: Reply::Read { data },
                                    replacement: None,
                                })),
                                Err(err) => Start::Ready(Err(err.to_string())),
                            };
                        }

                        let builder = match UnionDirBuilder::new(self.limits.union_limits) {
                            Ok(b) => b,
                            Err(err) => return Start::Ready(Err(err.to_string())),
                        };
                        let downstream_ctx = TargetContext {
                            msize: context.msize,
                            read_capacity: context.msize.saturating_sub(11).max(1),
                        };
                        self.start_state(PendingState::ReadUnion(UnionReadState {
                            fid_id: ns_fid.id,
                            layers,
                            layer_idx: 0,
                            succeeded_layers: 0,
                            last_error: None,
                            builder,
                            upstream_read_capacity: upstream_cap,
                            downstream_ctx,
                            phase: UnionReadPhase::NextLayer,
                        }))
                    }
                    FidKind::Concrete { target, target_fid } => {
                        let is_dir = ns_fid.qid.kind & 0x80 != 0;
                        let Some(t) = self.targets.get_mut(&target) else {
                            return Start::Ready(Err(String::from("target unavailable")));
                        };
                        if !t.is_healthy() {
                            return Start::Ready(Err(String::from("target unhealthy")));
                        }
                        match t.start(
                            target_ctx,
                            TargetRequest::Read {
                                fid: target_fid,
                                offset: *offset,
                                count: (*count).min(context.read_capacity),
                            },
                        ) {
                            TargetStart::Ready(res) => Start::Ready(self.finish_read_concrete(
                                target,
                                is_dir,
                                context.read_capacity,
                                res,
                            )),
                            TargetStart::Pending(op) => {
                                if self.active_pending >= self.limits.max_pending {
                                    t.hard_retire_op(
                                        op,
                                        RetireReason::Closed(ninep_server::CloseReason::Capacity),
                                    );
                                    return Start::Ready(Err(String::from(
                                        "namespace pending operation limit reached",
                                    )));
                                }
                                self.active_pending += 1;
                                Start::Pending(NamespacePending {
                                    cancelling: false,
                                    finished: false,
                                    state: PendingState::ReadConcrete {
                                        target,
                                        is_dir,
                                        read_capacity: context.read_capacity,
                                        op,
                                    },
                                })
                            }
                        }
                    }
                }
            }
            Request::Write { fid, offset, data } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                if entry.value.read_only {
                    return Start::Ready(Err(String::from("read-only mount")));
                }
                let FidKind::Concrete { target, target_fid } = entry.value.kind else {
                    return Start::Ready(Err(String::from("cannot write to union directory")));
                };
                let write_len = match u32::try_from(data.len()) {
                    Ok(n) => n,
                    Err(_) => return Start::Ready(Err(String::from("write too large"))),
                };
                let Some(t) = self.targets.get_mut(&target) else {
                    return Start::Ready(Err(String::from("target unavailable")));
                };
                if !t.is_healthy() {
                    return Start::Ready(Err(String::from("target unhealthy")));
                }
                match t.start(
                    target_ctx,
                    TargetRequest::Write {
                        fid: target_fid,
                        offset: *offset,
                        data: data.clone(),
                    },
                ) {
                    TargetStart::Ready(res) => Start::Ready(finish_write_concrete(write_len, res)),
                    TargetStart::Pending(op) => {
                        if self.active_pending >= self.limits.max_pending {
                            t.hard_retire_op(
                                op,
                                RetireReason::Closed(ninep_server::CloseReason::Capacity),
                            );
                            return Start::Ready(Err(String::from(
                                "namespace pending operation limit reached",
                            )));
                        }
                        self.active_pending += 1;
                        Start::Pending(NamespacePending {
                            cancelling: false,
                            finished: false,
                            state: PendingState::WriteConcrete {
                                target,
                                write_len,
                                op,
                            },
                        })
                    }
                }
            }
            Request::Stat { fid } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                let ns_fid = entry.value.clone();
                match ns_fid.kind {
                    FidKind::Union { layers } => {
                        self.start_state(PendingState::StatUnion(UnionStatState {
                            union_qid: ns_fid.qid,
                            layers,
                            layer_idx: 0,
                            last_error: None,
                            ctx: target_ctx,
                            phase: UnionStatPhase::NextLayer,
                        }))
                    }
                    FidKind::Concrete { target, target_fid } => {
                        let Some(t) = self.targets.get_mut(&target) else {
                            return Start::Ready(Err(String::from("target unavailable")));
                        };
                        if !t.is_healthy() {
                            return Start::Ready(Err(String::from("target unhealthy")));
                        }
                        match t.start(target_ctx, TargetRequest::Stat { fid: target_fid }) {
                            TargetStart::Ready(res) => {
                                Start::Ready(self.finish_stat_concrete(target, res))
                            }
                            TargetStart::Pending(op) => {
                                if self.active_pending >= self.limits.max_pending {
                                    t.hard_retire_op(
                                        op,
                                        RetireReason::Closed(ninep_server::CloseReason::Capacity),
                                    );
                                    return Start::Ready(Err(String::from(
                                        "namespace pending operation limit reached",
                                    )));
                                }
                                self.active_pending += 1;
                                Start::Pending(NamespacePending {
                                    cancelling: false,
                                    finished: false,
                                    state: PendingState::StatConcrete { target, op },
                                })
                            }
                        }
                    }
                }
            }
            Request::Wstat { fid, stat } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                if entry.value.read_only {
                    return Start::Ready(Err(String::from("read-only mount")));
                }
                let FidKind::Concrete { target, target_fid } = entry.value.kind else {
                    return Start::Ready(Err(String::from("cannot wstat union mount point")));
                };
                let Some(t) = self.targets.get_mut(&target) else {
                    return Start::Ready(Err(String::from("target unavailable")));
                };
                if !t.is_healthy() {
                    return Start::Ready(Err(String::from("target unhealthy")));
                }
                match t.start(
                    target_ctx,
                    TargetRequest::Wstat {
                        fid: target_fid,
                        stat: stat.clone(),
                    },
                ) {
                    TargetStart::Ready(res) => Start::Ready(finish_wstat_concrete(res)),
                    TargetStart::Pending(op) => {
                        if self.active_pending >= self.limits.max_pending {
                            t.hard_retire_op(
                                op,
                                RetireReason::Closed(ninep_server::CloseReason::Capacity),
                            );
                            return Start::Ready(Err(String::from(
                                "namespace pending operation limit reached",
                            )));
                        }
                        self.active_pending += 1;
                        Start::Pending(NamespacePending {
                            cancelling: false,
                            finished: false,
                            state: PendingState::WstatConcrete { target, op },
                        })
                    }
                }
            }
            Request::Remove { fid } => {
                let Some(entry) = fids.get(*fid) else {
                    return Start::Ready(Err(String::from("unknown fid")));
                };
                if entry.value.read_only {
                    return Start::Ready(Err(String::from("read-only mount")));
                }
                let old_fid_id = entry.value.id;
                let FidKind::Concrete { target, target_fid } = entry.value.kind else {
                    return Start::Ready(Err(String::from("cannot remove union mount point")));
                };
                let Some(t) = self.targets.get_mut(&target) else {
                    return Start::Ready(Err(String::from("target unavailable")));
                };
                if !t.is_healthy() {
                    return Start::Ready(Err(String::from("target unhealthy")));
                }
                match t.start(target_ctx, TargetRequest::Remove { fid: target_fid }) {
                    TargetStart::Ready(res) => {
                        // Target already retired `target_fid` even on Err.
                        self.owned_target_fids.remove(&old_fid_id);
                        Start::Ready(finish_remove_concrete(res))
                    }
                    TargetStart::Pending(op) => {
                        if self.active_pending >= self.limits.max_pending {
                            t.hard_retire_op(
                                op,
                                RetireReason::Closed(ninep_server::CloseReason::Capacity),
                            );
                            return Start::Ready(Err(String::from(
                                "namespace pending operation limit reached",
                            )));
                        }
                        self.active_pending += 1;
                        Start::Pending(NamespacePending {
                            cancelling: false,
                            finished: false,
                            state: PendingState::RemoveConcrete {
                                old_fid_id,
                                target,
                                op,
                            },
                        })
                    }
                }
            }
            Request::Clunk { .. } => Start::Ready(Ok(BackendReply {
                reply: Reply::Clunk,
                replacement: None,
            })),
            Request::Version { .. } | Request::Flush { .. } => {
                Start::Ready(Err(String::from("core-managed request reached backend")))
            }
        }
    }

    fn poll(&mut self, _context: Context, pending: &mut Self::Pending) -> BackendEvent<Self::Fid> {
        if pending.finished {
            return BackendEvent::Pending;
        }
        match self.step_state(&mut pending.state, pending.cancelling) {
            BackendEvent::Pending => BackendEvent::Pending,
            BackendEvent::CancelAcknowledged => {
                pending.finished = true;
                self.active_pending = self.active_pending.saturating_sub(1);
                BackendEvent::CancelAcknowledged
            }
            BackendEvent::Reply(result) => {
                pending.finished = true;
                self.active_pending = self.active_pending.saturating_sub(1);
                BackendEvent::Reply(result)
            }
        }
    }

    fn cancel(&mut self, _context: Context, pending: &mut Self::Pending) -> CancelDisposition {
        if pending.finished {
            return CancelDisposition::Acknowledged;
        }
        let disp = self.cancel_state(&mut pending.state);
        match disp {
            CancelDisposition::Acknowledged => {
                pending.finished = true;
                self.active_pending = self.active_pending.saturating_sub(1);
            }
            CancelDisposition::Pending => {
                pending.cancelling = true;
            }
            CancelDisposition::FinishOriginal => {}
        }
        disp
    }

    fn hard_retire(&mut self, pending: Self::Pending, reason: RetireReason) {
        if !pending.finished {
            self.active_pending = self.active_pending.saturating_sub(1);
            self.hard_retire_state(pending.state, reason);
        }
    }

    fn close_fid(&mut self, fid: Self::Fid) {
        self.union_readers.remove(&fid.id);
        if let Some((target_id, tfid)) = self.owned_target_fids.remove(&fid.id) {
            self.clunk_target_fid(target_id, tfid);
        }
    }

    fn retire_epoch(&mut self, _epoch: u64, reason: RetireReason) {
        let remaining = core::mem::take(&mut self.owned_target_fids);
        for (_, (target_id, tfid)) in remaining {
            self.clunk_target_fid(target_id, tfid);
        }
        self.union_readers.clear();
        self.active_pending = 0;
        for target in self.targets.values_mut() {
            target.retire_all(reason);
        }
    }
}

fn open_mode_is_mutating(mode: u8) -> bool {
    let access = mode & 0x03;
    access == 1 || access == 2 || (mode & 0x10) != 0 || (mode & 0x40) != 0
}

fn stat_strings_valid(stat: &Stat) -> bool {
    [&stat.name, &stat.uid, &stat.gid, &stat.muid]
        .iter()
        .all(|s| !s.contains('\0'))
}

fn finish_write_concrete(
    write_len: u32,
    res: Result<TargetReply, String>,
) -> Result<BackendReply<NamespaceFid>, String> {
    match res {
        Ok(TargetReply::Write { count }) => {
            if count > write_len {
                return Err(String::from("target write exceeded payload length"));
            }
            Ok(BackendReply {
                reply: Reply::Write { count },
                replacement: None,
            })
        }
        Ok(_) => Err(String::from("unexpected target reply for write")),
        Err(msg) => Err(sanitize_error(msg)),
    }
}

fn finish_wstat_concrete(
    res: Result<TargetReply, String>,
) -> Result<BackendReply<NamespaceFid>, String> {
    match res {
        Ok(TargetReply::Wstat) => Ok(BackendReply {
            reply: Reply::Wstat,
            replacement: None,
        }),
        Ok(_) => Err(String::from("unexpected target reply for wstat")),
        Err(msg) => Err(sanitize_error(msg)),
    }
}

fn finish_remove_concrete(
    res: Result<TargetReply, String>,
) -> Result<BackendReply<NamespaceFid>, String> {
    match res {
        Ok(TargetReply::Remove) => Ok(BackendReply {
            reply: Reply::Remove,
            replacement: None,
        }),
        Ok(_) => Err(String::from("unexpected target reply for remove")),
        Err(msg) => Err(sanitize_error(msg)),
    }
}

fn finish_union_stat(
    union_qid: &Qid,
    res: Result<TargetReply, String>,
) -> Result<BackendReply<NamespaceFid>, String> {
    match res {
        Ok(TargetReply::Stat { mut stat }) => {
            if !stat_strings_valid(&stat) {
                return Err(String::from("invalid stat string"));
            }
            stat.qid = union_qid.clone();
            stat.mode |= DMDIR;
            Ok(BackendReply {
                reply: Reply::Stat { stat },
                replacement: None,
            })
        }
        Ok(_) => Err(String::from("unexpected target reply for stat")),
        Err(msg) => Err(sanitize_error(msg)),
    }
}

fn sanitize_error(mut msg: String) -> String {
    if msg.contains('\0') {
        msg = msg.replace('\0', " ");
    }
    if msg.is_empty() {
        return String::from("target error");
    }
    msg
}
