//! Bounded per-client Plan 9 mount/bind table (`Namespace`).

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;

use crate::path::PathError;
use crate::path::cleanname;
use crate::path::split_wnames;

/// Opaque identifier of a mounted backend target.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TargetId(pub u64);

/// Monotonically allocated identifier of an active mount entry within a [`Namespace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MountId(pub u64);

/// Plan 9 mount/bind placement mode (`MREPL`, `MBEFORE`, `MAFTER`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MountMode {
    /// Replace all existing bindings at the exact mount point (`MREPL`).
    Replace,
    /// Prepend ahead of existing bindings at the mount point (`MBEFORE`).
    Before,
    /// Append behind existing bindings at the mount point (`MAFTER`).
    After,
}

/// Mount/bind capability flags (`MCREATE` and read-only enforcement).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MountFlags {
    /// Permit file/directory creation in this layer (`MCREATE`).
    pub create: bool,
    /// Restrict this layer to read-only operations.
    pub read_only: bool,
}

impl MountFlags {
    /// Constructs flags from explicit `create` and `read_only` booleans.
    pub const fn new(create: bool, read_only: bool) -> Self {
        Self { create, read_only }
    }

    /// Read-write mount without creation enabled.
    pub const fn read_write() -> Self {
        Self {
            create: false,
            read_only: false,
        }
    }

    /// Read-write mount with creation enabled (`MCREATE`).
    pub const fn create() -> Self {
        Self {
            create: true,
            read_only: false,
        }
    }

    /// Read-only mount (creation disabled).
    pub const fn read_only() -> Self {
        Self {
            create: false,
            read_only: true,
        }
    }

    /// Returns `true` if the flag combination is valid (`create` and `read_only` are not both set).
    pub const fn is_valid(self) -> bool {
        !(self.create && self.read_only)
    }
}

/// Active mount table entry stored in a [`Namespace`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountSpec {
    /// Unique identifier assigned to this entry.
    pub id: MountId,
    /// Canonical rooted mount point path.
    pub path: String,
    /// Mounted backend target identifier.
    pub target: TargetId,
    /// Canonical rooted subtree within `target`.
    pub subtree: String,
    /// Placement mode originally used to install this entry.
    pub mode: MountMode,
    /// Effective capability flags for this entry.
    pub flags: MountFlags,
}

/// Resource bounds enforced by a [`Namespace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NamespaceLimits {
    /// Maximum total number of active mount entries across all mount points.
    pub max_mounts: usize,
    /// Maximum number of union layers allowed at any single mount point.
    pub max_union_depth: usize,
    /// Maximum byte length allowed for any cleaned or resolved path.
    pub max_path_bytes: usize,
    /// Maximum number of path components allowed in any cleaned or resolved path.
    pub max_components: usize,
}

impl Default for NamespaceLimits {
    fn default() -> Self {
        Self {
            max_mounts: 128,
            max_union_depth: 16,
            max_path_bytes: 4096,
            max_components: 64,
        }
    }
}

impl NamespaceLimits {
    /// Validates that every configured bound is strictly non-zero.
    pub fn validate(&self) -> Result<(), NamespaceError> {
        if self.max_mounts == 0
            || self.max_union_depth == 0
            || self.max_path_bytes == 0
            || self.max_components == 0
        {
            return Err(NamespaceError::InvalidLimits);
        }
        Ok(())
    }
}

/// A single backend layer resolved for a namespace path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedLayer {
    /// Identifier of the mount entry providing this layer.
    pub mount_id: MountId,
    /// Canonical rooted mount point matched by resolution.
    pub mount_point: String,
    /// Backend target identifier.
    pub target: TargetId,
    /// Canonical rooted path within `target` (`subtree` joined with the relative suffix).
    pub target_path: String,
    /// Effective capability flags for this layer.
    pub flags: MountFlags,
}

/// Resolution result for a rooted path against a [`Namespace`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedPath {
    /// Cleaned canonical rooted path that was resolved.
    pub cleaned: String,
    /// Longest matching mount point covering `cleaned`.
    pub mount_point: String,
    /// Relative suffix beneath `mount_point` (`""` when `cleaned == mount_point`).
    pub relative: String,
    /// Union layers covering `cleaned` in priority order (highest priority first).
    pub layers: Vec<ResolvedLayer>,
}

/// Errors produced by [`Namespace`] operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamespaceError {
    /// One or more [`NamespaceLimits`] fields were zero.
    InvalidLimits,
    /// Path failed normalization or `wname` validation.
    InvalidPath(PathError),
    /// A relative path was supplied where a rooted (`"/..."`) path is required.
    RelativePath,
    /// A path exceeded [`NamespaceLimits::max_components`].
    TooManyComponents {
        /// Observed component count.
        count: usize,
        /// Configured maximum component count.
        max: usize,
    },
    /// Invalid flag combination (`create && read_only`).
    InvalidFlags,
    /// `bind` attempted to drop `read_only` from a read-only source layer.
    ReadOnlyEscalation,
    /// Operation would exceed [`NamespaceLimits::max_mounts`].
    TooManyMounts {
        /// Resulting mount count that would have been produced.
        count: usize,
        /// Configured maximum mount count.
        max: usize,
    },
    /// Operation would exceed [`NamespaceLimits::max_union_depth`].
    UnionTooDeep {
        /// Resulting union depth that would have been produced.
        depth: usize,
        /// Configured maximum union depth.
        max: usize,
    },
    /// The 64-bit [`MountId`] space has been exhausted.
    MountIdExhausted,
    /// No mount point covers the requested path.
    NotFound,
}

impl From<PathError> for NamespaceError {
    fn from(err: PathError) -> Self {
        Self::InvalidPath(err)
    }
}

impl fmt::Display for NamespaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => f.write_str("all namespace limits must be non-zero"),
            Self::InvalidPath(err) => write!(f, "invalid path: {err}"),
            Self::RelativePath => f.write_str("namespace path must be rooted (start with '/')"),
            Self::TooManyComponents { count, max } => {
                write!(f, "path has {count} components, exceeding limit of {max}")
            }
            Self::InvalidFlags => f.write_str("cannot enable create flag on a read-only mount"),
            Self::ReadOnlyEscalation => {
                f.write_str("cannot bind a read-only source layer without read_only flag")
            }
            Self::TooManyMounts { count, max } => {
                write!(f, "mount count {count} exceeds namespace limit of {max}")
            }
            Self::UnionTooDeep { depth, max } => {
                write!(f, "union depth {depth} exceeds namespace limit of {max}")
            }
            Self::MountIdExhausted => f.write_str("mount identifier space exhausted"),
            Self::NotFound => f.write_str("no mount covers the requested path"),
        }
    }
}

impl Error for NamespaceError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidPath(err) => Some(err),
            _ => None,
        }
    }
}

/// Bounded per-client Plan 9 mount/bind table.
///
/// Cloning a `Namespace` implements Plan 9 `rfork(RFNAMEG)`: the clone starts with an
/// independent snapshot of the mount table, and mutations on either copy never affect the other.
///
/// # Examples
///
/// ```
/// use ninep_ns::mount::MountFlags;
/// use ninep_ns::mount::MountMode;
/// use ninep_ns::mount::Namespace;
/// use ninep_ns::mount::NamespaceLimits;
/// use ninep_ns::mount::TargetId;
///
/// let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
/// ns.mount("/", TargetId(1), "/", MountMode::Replace, MountFlags::read_write())
///     .unwrap();
/// ns.mount("/bin", TargetId(2), "/usr/bin", MountMode::Before, MountFlags::read_only())
///     .unwrap();
///
/// let resolved = ns.resolve("/bin/sh").unwrap();
/// assert_eq!(resolved.mount_point, "/bin");
/// assert_eq!(resolved.relative, "sh");
/// assert_eq!(resolved.layers[0].target, TargetId(2));
/// assert_eq!(resolved.layers[0].target_path, "/usr/bin/sh");
/// ```
#[derive(Clone, Debug)]
pub struct Namespace {
    limits: NamespaceLimits,
    next_id: Option<u64>,
    total_mounts: usize,
    entries: BTreeMap<String, Vec<MountSpec>>,
}

impl Default for Namespace {
    fn default() -> Self {
        Self {
            limits: NamespaceLimits::default(),
            next_id: Some(1),
            total_mounts: 0,
            entries: BTreeMap::new(),
        }
    }
}

impl Namespace {
    /// Creates a new empty namespace enforcing `limits`.
    ///
    /// Fails with [`NamespaceError::InvalidLimits`] if any limit field is zero.
    pub fn new(limits: NamespaceLimits) -> Result<Self, NamespaceError> {
        limits.validate()?;
        Ok(Self {
            limits,
            next_id: Some(1),
            total_mounts: 0,
            entries: BTreeMap::new(),
        })
    }

    /// Returns the configured [`NamespaceLimits`].
    pub fn limits(&self) -> NamespaceLimits {
        self.limits
    }

    /// Returns the total number of active mount entries across all mount points.
    pub fn mount_count(&self) -> usize {
        self.total_mounts
    }

    /// Returns all active mount entries ordered deterministically by mount point,
    /// and in priority order (highest priority first) within each mount point.
    pub fn mounts(&self) -> Vec<MountSpec> {
        let mut out = Vec::with_capacity(self.total_mounts);
        for layers in self.entries.values() {
            out.extend(layers.iter().cloned());
        }
        out
    }

    /// Mounts `target`'s `subtree` at `path` according to `mode` and `flags`.
    ///
    /// All path, flag, limit, and ID checks are validated atomically before mutating.
    pub fn mount(
        &mut self,
        path: &str,
        target: TargetId,
        subtree: &str,
        mode: MountMode,
        flags: MountFlags,
    ) -> Result<MountId, NamespaceError> {
        if !flags.is_valid() {
            return Err(NamespaceError::InvalidFlags);
        }

        let mount_path = self.canonicalize_rooted(path)?;
        let mount_subtree = self.canonicalize_rooted(subtree)?;

        let existing_len = self.entries.get(&mount_path).map_or(0, Vec::len);
        let (new_depth, new_total) = self.check_capacity(existing_len, 1, mode)?;
        let _ = new_depth;

        let (first_id, next_after) = self.plan_ids(1)?;
        let id = MountId(first_id);
        let spec = MountSpec {
            id,
            path: mount_path.clone(),
            target,
            subtree: mount_subtree,
            mode,
            flags,
        };

        self.next_id = next_after;
        self.total_mounts = new_total;
        match mode {
            MountMode::Replace => {
                self.entries.insert(mount_path, vec![spec]);
            }
            MountMode::Before => {
                self.entries.entry(mount_path).or_default().insert(0, spec);
            }
            MountMode::After => {
                self.entries.entry(mount_path).or_default().push(spec);
            }
        }

        Ok(id)
    }

    /// Snapshots all layers currently resolving `old_path` and binds them at `new_path`
    /// in priority order.
    ///
    /// Enforces `read_only` narrowing: if any resolved source layer has `read_only == true`
    /// and `flags.read_only == false`, returns [`NamespaceError::ReadOnlyEscalation`].
    /// All checks are performed atomically before mutating.
    pub fn bind(
        &mut self,
        new_path: &str,
        old_path: &str,
        mode: MountMode,
        flags: MountFlags,
    ) -> Result<Vec<MountId>, NamespaceError> {
        if !flags.is_valid() {
            return Err(NamespaceError::InvalidFlags);
        }

        let dest_path = self.canonicalize_rooted(new_path)?;
        let resolved = self.resolve(old_path)?;

        for layer in &resolved.layers {
            if layer.flags.read_only && !flags.read_only {
                return Err(NamespaceError::ReadOnlyEscalation);
            }
        }

        let added = resolved.layers.len();
        let existing_len = self.entries.get(&dest_path).map_or(0, Vec::len);
        let (_new_depth, new_total) = self.check_capacity(existing_len, added, mode)?;
        let (first_id, next_after) = self.plan_ids(added)?;

        let mut ids = Vec::with_capacity(added);
        let mut new_specs = Vec::with_capacity(added);
        for (offset, layer) in resolved.layers.into_iter().enumerate() {
            let id = MountId(first_id + offset as u64);
            ids.push(id);
            new_specs.push(MountSpec {
                id,
                path: dest_path.clone(),
                target: layer.target,
                subtree: layer.target_path,
                mode,
                flags,
            });
        }

        self.next_id = next_after;
        self.total_mounts = new_total;
        match mode {
            MountMode::Replace => {
                self.entries.insert(dest_path, new_specs);
            }
            MountMode::Before => {
                let entry = self.entries.entry(dest_path).or_default();
                entry.splice(0..0, new_specs);
            }
            MountMode::After => {
                self.entries.entry(dest_path).or_default().extend(new_specs);
            }
        }

        Ok(ids)
    }

    /// Removes mount entries at the exact mount point `path`, returning how many entries were
    /// removed.
    ///
    /// If `target` is `None`, all entries at `path` are removed. If `target` is `Some(t)`,
    /// only entries matching `t` are removed. When the last entry at `path` is removed, any
    /// underlying parent mount is exposed cleanly.
    pub fn unmount(
        &mut self,
        path: &str,
        target: Option<TargetId>,
    ) -> Result<usize, NamespaceError> {
        let mount_path = self.canonicalize_rooted(path)?;
        let Some(layers) = self.entries.get_mut(&mount_path) else {
            return Ok(0);
        };

        let removed = match target {
            None => {
                let count = layers.len();
                self.entries.remove(&mount_path);
                count
            }
            Some(target_id) => {
                let before = layers.len();
                layers.retain(|spec| spec.target != target_id);
                let count = before - layers.len();
                if layers.is_empty() {
                    self.entries.remove(&mount_path);
                }
                count
            }
        };

        self.total_mounts -= removed;
        Ok(removed)
    }

    /// Resolves a rooted path against the namespace using longest-prefix matching on
    /// path component boundaries.
    ///
    /// Returns [`NamespaceError::NotFound`] if no active mount covers `path`.
    pub fn resolve(&self, path: &str) -> Result<ResolvedPath, NamespaceError> {
        let cleaned = self.canonicalize_rooted(path)?;
        let (mount_point, specs) = self
            .find_longest_mount(&cleaned)
            .ok_or(NamespaceError::NotFound)?;
        let relative = strip_mount_prefix(&cleaned, mount_point).ok_or(NamespaceError::NotFound)?;

        let mut layers = Vec::with_capacity(specs.len());
        for spec in specs {
            let target_path = join_target_path(&spec.subtree, relative, self.limits)?;
            layers.push(ResolvedLayer {
                mount_id: spec.id,
                mount_point: spec.path.clone(),
                target: spec.target,
                target_path,
                flags: spec.flags,
            });
        }

        let relative = String::from(relative);
        Ok(ResolvedPath {
            cleaned,
            mount_point: String::from(mount_point),
            relative,
            layers,
        })
    }

    fn canonicalize_rooted(&self, path: &str) -> Result<String, NamespaceError> {
        let cleaned = cleanname(path, self.limits.max_path_bytes)?;
        if !cleaned.starts_with('/') {
            return Err(NamespaceError::RelativePath);
        }
        let components = split_wnames(&cleaned)?;
        if components.len() > self.limits.max_components {
            return Err(NamespaceError::TooManyComponents {
                count: components.len(),
                max: self.limits.max_components,
            });
        }
        Ok(cleaned)
    }

    fn check_capacity(
        &self,
        existing_len: usize,
        added: usize,
        mode: MountMode,
    ) -> Result<(usize, usize), NamespaceError> {
        let (new_depth, new_total) = match mode {
            MountMode::Replace => {
                let total = (self.total_mounts - existing_len)
                    .checked_add(added)
                    .ok_or(NamespaceError::TooManyMounts {
                        count: usize::MAX,
                        max: self.limits.max_mounts,
                    })?;
                (added, total)
            }
            MountMode::Before | MountMode::After => {
                let depth =
                    existing_len
                        .checked_add(added)
                        .ok_or(NamespaceError::UnionTooDeep {
                            depth: usize::MAX,
                            max: self.limits.max_union_depth,
                        })?;
                let total =
                    self.total_mounts
                        .checked_add(added)
                        .ok_or(NamespaceError::TooManyMounts {
                            count: usize::MAX,
                            max: self.limits.max_mounts,
                        })?;
                (depth, total)
            }
        };

        if new_depth > self.limits.max_union_depth {
            return Err(NamespaceError::UnionTooDeep {
                depth: new_depth,
                max: self.limits.max_union_depth,
            });
        }
        if new_total > self.limits.max_mounts {
            return Err(NamespaceError::TooManyMounts {
                count: new_total,
                max: self.limits.max_mounts,
            });
        }

        Ok((new_depth, new_total))
    }

    fn plan_ids(&self, count: usize) -> Result<(u64, Option<u64>), NamespaceError> {
        debug_assert!(count > 0);
        let first = self.next_id.ok_or(NamespaceError::MountIdExhausted)?;
        let count_u64 = u64::try_from(count).map_err(|_| NamespaceError::MountIdExhausted)?;
        let last = first
            .checked_add(count_u64 - 1)
            .ok_or(NamespaceError::MountIdExhausted)?;
        Ok((first, last.checked_add(1)))
    }

    fn find_longest_mount<'a>(&'a self, cleaned: &str) -> Option<(&'a str, &'a [MountSpec])> {
        let mut prefix = cleaned;
        loop {
            if let Some((key, specs)) = self.entries.get_key_value(prefix) {
                return Some((key.as_str(), specs.as_slice()));
            }
            if prefix == "/" {
                return None;
            }
            match prefix.rfind('/') {
                Some(0) => prefix = "/",
                Some(idx) => prefix = &prefix[..idx],
                None => return None,
            }
        }
    }
}

fn strip_mount_prefix<'a>(cleaned: &'a str, mount_point: &str) -> Option<&'a str> {
    if mount_point == "/" {
        return cleaned.strip_prefix('/');
    }
    if cleaned == mount_point {
        return Some("");
    }
    cleaned
        .strip_prefix(mount_point)
        .and_then(|rest| rest.strip_prefix('/'))
}

fn component_count_rooted(path: &str) -> usize {
    if path == "/" {
        0
    } else {
        path[1..].split('/').count()
    }
}

fn component_count_relative(relative: &str) -> usize {
    if relative.is_empty() {
        0
    } else {
        relative.split('/').count()
    }
}

fn join_target_path(
    subtree: &str,
    relative: &str,
    limits: NamespaceLimits,
) -> Result<String, NamespaceError> {
    if relative.is_empty() {
        if subtree.len() > limits.max_path_bytes {
            return Err(NamespaceError::InvalidPath(PathError::TooLong {
                len: subtree.len(),
                max: limits.max_path_bytes,
            }));
        }
        let total_components = component_count_rooted(subtree);
        if total_components > limits.max_components {
            return Err(NamespaceError::TooManyComponents {
                count: total_components,
                max: limits.max_components,
            });
        }
        return Ok(String::from(subtree));
    }

    let needed = if subtree == "/" {
        relative.len().checked_add(1)
    } else {
        subtree
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(relative.len()))
    };
    let len = match needed {
        Some(len) if len <= limits.max_path_bytes => len,
        Some(len) => {
            return Err(NamespaceError::InvalidPath(PathError::TooLong {
                len,
                max: limits.max_path_bytes,
            }));
        }
        None => {
            return Err(NamespaceError::InvalidPath(PathError::TooLong {
                len: usize::MAX,
                max: limits.max_path_bytes,
            }));
        }
    };

    let total_components =
        component_count_rooted(subtree).saturating_add(component_count_relative(relative));
    if total_components > limits.max_components {
        return Err(NamespaceError::TooManyComponents {
            count: total_components,
            max: limits.max_components,
        });
    }

    let mut out = String::with_capacity(len);
    out.push_str(subtree);
    if subtree != "/" {
        out.push('/');
    }
    out.push_str(relative);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::MountFlags;
    use super::MountId;
    use super::MountMode;
    use super::Namespace;
    use super::NamespaceError;
    use super::NamespaceLimits;
    use super::TargetId;

    #[test]
    fn mount_id_exhaustion_is_atomic_and_never_wraps() {
        let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
        ns.next_id = Some(u64::MAX - 1);

        let id1 = ns
            .mount(
                "/",
                TargetId(1),
                "/",
                MountMode::Replace,
                MountFlags::read_write(),
            )
            .unwrap();
        assert_eq!(id1, MountId(u64::MAX - 1));

        // Multi-layer bind requiring 2 IDs when only 1 remains must fail atomically.
        ns.mount(
            "/a",
            TargetId(2),
            "/",
            MountMode::Before,
            MountFlags::read_write(),
        )
        .unwrap();
        // Now next_id is None (u64::MAX was consumed).
        assert_eq!(ns.next_id, None);
        let before = ns.mounts();

        let err = ns
            .mount(
                "/b",
                TargetId(3),
                "/",
                MountMode::Replace,
                MountFlags::read_write(),
            )
            .unwrap_err();
        assert_eq!(err, NamespaceError::MountIdExhausted);
        assert_eq!(ns.mounts(), before);

        // Multi-layer bind needing 2 IDs when only 1 remains.
        let mut ns2 = Namespace::new(NamespaceLimits::default()).unwrap();
        ns2.mount(
            "/u",
            TargetId(1),
            "/s1",
            MountMode::Before,
            MountFlags::read_write(),
        )
        .unwrap();
        ns2.mount(
            "/u",
            TargetId(2),
            "/s2",
            MountMode::After,
            MountFlags::read_write(),
        )
        .unwrap();
        ns2.next_id = Some(u64::MAX);
        let snapshot = ns2.mounts();

        let err = ns2
            .bind("/v", "/u", MountMode::Replace, MountFlags::read_write())
            .unwrap_err();
        assert_eq!(err, NamespaceError::MountIdExhausted);
        assert_eq!(ns2.mounts(), snapshot);
        assert_eq!(ns2.mount_count(), 2);
        // Single mount can still use u64::MAX itself.
        let last = ns2
            .mount(
                "/w",
                TargetId(3),
                "/",
                MountMode::Replace,
                MountFlags::read_write(),
            )
            .unwrap();
        assert_eq!(last, MountId(u64::MAX));
        assert_eq!(
            ns2.mount(
                "/x",
                TargetId(4),
                "/",
                MountMode::Replace,
                MountFlags::read_write()
            ),
            Err(NamespaceError::MountIdExhausted)
        );
    }
}
