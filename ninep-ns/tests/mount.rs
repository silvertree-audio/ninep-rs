use std::collections::BTreeMap;

use ninep_ns::mount::MountFlags;
use ninep_ns::mount::MountId;
use ninep_ns::mount::MountMode;
use ninep_ns::mount::Namespace;
use ninep_ns::mount::NamespaceError;
use ninep_ns::mount::NamespaceLimits;
use ninep_ns::mount::TargetId;
use ninep_ns::path::PathError;
use ninep_ns::path::cleanname;
use ninep_ns::path::split_wnames;

#[test]
fn namespace_limits_reject_zero() {
    let base = NamespaceLimits::default();
    assert!(Namespace::new(base).is_ok());

    let bad_cases = [
        NamespaceLimits {
            max_mounts: 0,
            ..base
        },
        NamespaceLimits {
            max_union_depth: 0,
            ..base
        },
        NamespaceLimits {
            max_path_bytes: 0,
            ..base
        },
        NamespaceLimits {
            max_components: 0,
            ..base
        },
    ];
    for limits in bad_cases {
        assert_eq!(
            Namespace::new(limits).unwrap_err(),
            NamespaceError::InvalidLimits
        );
    }
}

#[test]
fn mount_validates_paths_flags_and_bounds() {
    let limits = NamespaceLimits {
        max_mounts: 4,
        max_union_depth: 2,
        max_path_bytes: 12,
        max_components: 2,
    };
    let mut ns = Namespace::new(limits).unwrap();
    assert_eq!(ns.limits(), limits);
    assert_eq!(ns.mount_count(), 0);
    assert!(ns.mounts().is_empty());

    // create && read_only rejected.
    assert_eq!(
        ns.mount(
            "/",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::new(true, true)
        ),
        Err(NamespaceError::InvalidFlags)
    );

    // Relative mount point or subtree rejected.
    assert_eq!(
        ns.mount(
            "bin",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::RelativePath)
    );
    assert_eq!(
        ns.mount(
            "",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::RelativePath)
    );
    assert_eq!(
        ns.mount(
            "/bin",
            TargetId(1),
            "sub",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::RelativePath)
    );

    // NUL byte rejected.
    assert_eq!(
        ns.mount(
            "/a\0b",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::InvalidPath(PathError::NulByte))
    );

    // Too long path rejected.
    assert_eq!(
        ns.mount(
            "/abcdefghijklm",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::InvalidPath(PathError::TooLong {
            len: 14,
            max: 12,
        }))
    );

    // Too many components rejected.
    assert_eq!(
        ns.mount(
            "/a/b/c",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::TooManyComponents { count: 3, max: 2 })
    );

    // Canonicalization works on valid rooted paths.
    let id = ns
        .mount(
            "/a//b/",
            TargetId(1),
            "/x/../s/",
            MountMode::Replace,
            MountFlags::create(),
        )
        .unwrap();
    assert_eq!(id, MountId(1));
    assert_eq!(ns.mount_count(), 1);
    let mounts = ns.mounts();
    assert_eq!(mounts.len(), 1);
    assert_eq!(mounts[0].path, "/a/b");
    assert_eq!(mounts[0].subtree, "/s");
    assert_eq!(mounts[0].flags, MountFlags::create());

    // Resolving a path whose joined target_path exceeds max_components or max_path_bytes fails cleanly.
    assert_eq!(
        ns.resolve("/a/b/c"),
        Err(NamespaceError::TooManyComponents { count: 3, max: 2 })
    );
    ns.mount(
        "/p",
        TargetId(2),
        "/1234567890",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();
    assert_eq!(
        ns.resolve("/p/xyz"),
        Err(NamespaceError::InvalidPath(PathError::TooLong {
            len: 15,
            max: 12,
        }))
    );
}

#[test]
fn longest_prefix_respects_component_boundaries() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/",
        TargetId(1),
        "/root",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(2),
        "/alpha",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/a/b",
        TargetId(3),
        "/beta",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();

    let r_a = ns.resolve("/a").unwrap();
    assert_eq!(r_a.cleaned, "/a");
    assert_eq!(r_a.mount_point, "/a");
    assert_eq!(r_a.relative, "");
    assert_eq!(r_a.layers[0].target, TargetId(2));
    assert_eq!(r_a.layers[0].target_path, "/alpha");

    let r_ac = ns.resolve("/a/c/d").unwrap();
    assert_eq!(r_ac.mount_point, "/a");
    assert_eq!(r_ac.relative, "c/d");
    assert_eq!(r_ac.layers[0].target, TargetId(2));
    assert_eq!(r_ac.layers[0].target_path, "/alpha/c/d");

    // /ab MUST NOT match /a!
    let r_ab = ns.resolve("/ab").unwrap();
    assert_eq!(r_ab.mount_point, "/");
    assert_eq!(r_ab.relative, "ab");
    assert_eq!(r_ab.layers[0].target, TargetId(1));
    assert_eq!(r_ab.layers[0].target_path, "/root/ab");

    let r_abc = ns.resolve("/ab/c").unwrap();
    assert_eq!(r_abc.mount_point, "/");
    assert_eq!(r_abc.relative, "ab/c");
    assert_eq!(r_abc.layers[0].target, TargetId(1));
    assert_eq!(r_abc.layers[0].target_path, "/root/ab/c");

    // Without root mount, /ab must return NotFound even when /a is mounted.
    ns.unmount("/", None).unwrap();
    assert_eq!(ns.resolve("/ab"), Err(NamespaceError::NotFound));
    assert_eq!(ns.resolve("/"), Err(NamespaceError::NotFound));
    assert_eq!(
        ns.resolve("/a/b/file").unwrap().layers[0].target,
        TargetId(3)
    );
}

#[test]
fn union_ordering_replace_and_unmount_parent_exposure() {
    let limits = NamespaceLimits {
        max_mounts: 3,
        max_union_depth: 3,
        max_path_bytes: 256,
        max_components: 16,
    };
    let mut ns = Namespace::new(limits).unwrap();

    ns.mount(
        "/",
        TargetId(1),
        "/",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/bin",
        TargetId(2),
        "/b1",
        MountMode::Before,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/bin",
        TargetId(3),
        "/b2",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();
    assert_eq!(ns.mount_count(), 3);

    // At max_mounts == 3, adding a 4th layer fails atomically.
    let snap = ns.mounts();
    assert_eq!(
        ns.mount(
            "/bin",
            TargetId(4),
            "/b3",
            MountMode::Before,
            MountFlags::read_write()
        ),
        Err(NamespaceError::TooManyMounts { count: 4, max: 3 })
    );
    assert_eq!(ns.mounts(), snap);

    // Priority order at /bin is [T2, T3].
    let resolved = ns.resolve("/bin/ls").unwrap();
    assert_eq!(
        resolved
            .layers
            .iter()
            .map(|l| (l.target, l.target_path.as_str()))
            .collect::<Vec<_>>(),
        vec![(TargetId(2), "/b1/ls"), (TargetId(3), "/b2/ls")]
    );

    // Replace at /bin discards both prior /bin layers, freeing slots (3 - 2 + 1 = 2 <= 3)!
    ns.mount(
        "/bin",
        TargetId(4),
        "/b3",
        MountMode::Replace,
        MountFlags::create(),
    )
    .unwrap();
    assert_eq!(ns.mount_count(), 2);
    let resolved = ns.resolve("/bin/ls").unwrap();
    assert_eq!(resolved.layers.len(), 1);
    assert_eq!(resolved.layers[0].target, TargetId(4));
    assert_eq!(resolved.layers[0].target_path, "/b3/ls");

    // Prepend T5 before T4 at /bin -> [T5, T4].
    ns.mount(
        "/bin",
        TargetId(5),
        "/b4",
        MountMode::Before,
        MountFlags::read_write(),
    )
    .unwrap();
    assert_eq!(ns.mount_count(), 3);
    assert_eq!(
        ns.resolve("/bin/x")
            .unwrap()
            .layers
            .iter()
            .map(|l| l.target)
            .collect::<Vec<_>>(),
        vec![TargetId(5), TargetId(4)]
    );

    // Unmount specific target T5 leaves T4.
    assert_eq!(ns.unmount("/bin", Some(TargetId(99))), Ok(0));
    assert_eq!(ns.unmount("/bin", Some(TargetId(5))), Ok(1));
    assert_eq!(ns.mount_count(), 2);
    assert_eq!(ns.resolve("/bin/x").unwrap().layers[0].target, TargetId(4));

    // Unmount remaining /bin entry exposes parent mount "/".
    assert_eq!(ns.unmount("/bin", None), Ok(1));
    assert_eq!(ns.mount_count(), 1);
    let exposed = ns.resolve("/bin/x").unwrap();
    assert_eq!(exposed.mount_point, "/");
    assert_eq!(exposed.relative, "bin/x");
    assert_eq!(exposed.layers[0].target, TargetId(1));
    assert_eq!(exposed.layers[0].target_path, "/bin/x");
}

#[test]
fn bind_snapshots_multi_layer_unions_and_enforces_read_only_narrowing() {
    let mut ns = Namespace::new(NamespaceLimits::default()).unwrap();
    ns.mount(
        "/src",
        TargetId(1),
        "/s1",
        MountMode::Before,
        MountFlags::create(),
    )
    .unwrap();
    ns.mount(
        "/src",
        TargetId(2),
        "/s2",
        MountMode::After,
        MountFlags::read_write(),
    )
    .unwrap();

    // Existing mount at /dst to verify Before preserves source layer priority order.
    ns.mount(
        "/dst",
        TargetId(9),
        "/existing",
        MountMode::Replace,
        MountFlags::read_write(),
    )
    .unwrap();

    // Bind /src/sub ahead of /dst: resulting order must be [T1:/s1/sub, T2:/s2/sub, T9:/existing].
    let ids = ns
        .bind(
            "/dst",
            "/src/sub",
            MountMode::Before,
            MountFlags::read_only(),
        )
        .unwrap();
    assert_eq!(ids.len(), 2);

    // Mutating /src afterward must NOT affect /dst (snapshot semantics).
    ns.unmount("/src", None).unwrap();

    let resolved = ns.resolve("/dst/file").unwrap();
    let summary: Vec<_> = resolved
        .layers
        .iter()
        .map(|l| (l.target, l.target_path.as_str(), l.flags))
        .collect();
    assert_eq!(
        summary,
        vec![
            (TargetId(1), "/s1/sub/file", MountFlags::read_only()),
            (TargetId(2), "/s2/sub/file", MountFlags::read_only()),
            (TargetId(9), "/existing/file", MountFlags::read_write()),
        ]
    );

    // /dst has read-only layers; trying to bind /dst without read_only MUST fail with ReadOnlyEscalation!
    let before = ns.mounts();
    assert_eq!(
        ns.bind("/esc", "/dst", MountMode::Replace, MountFlags::read_write()),
        Err(NamespaceError::ReadOnlyEscalation)
    );
    assert_eq!(
        ns.bind("/esc", "/dst", MountMode::Replace, MountFlags::create()),
        Err(NamespaceError::ReadOnlyEscalation)
    );
    assert_eq!(ns.mounts(), before);

    // Binding /dst with read_only == true succeeds and preserves all 3 layers.
    let bound_ro = ns
        .bind(
            "/ro_copy",
            "/dst",
            MountMode::Replace,
            MountFlags::read_only(),
        )
        .unwrap();
    assert_eq!(bound_ro.len(), 3);
    assert_eq!(
        ns.resolve("/ro_copy/file")
            .unwrap()
            .layers
            .iter()
            .map(|l| (l.target, l.target_path.as_str(), l.flags))
            .collect::<Vec<_>>(),
        vec![
            (TargetId(1), "/s1/sub/file", MountFlags::read_only()),
            (TargetId(2), "/s2/sub/file", MountFlags::read_only()),
            (TargetId(9), "/existing/file", MountFlags::read_only()),
        ]
    );

    // Mixed source where only the LAST layer is read_only still triggers ReadOnlyEscalation.
    ns.mount(
        "/mix",
        TargetId(10),
        "/rw",
        MountMode::Before,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/mix",
        TargetId(11),
        "/ro",
        MountMode::After,
        MountFlags::read_only(),
    )
    .unwrap();
    assert_eq!(
        ns.bind(
            "/mix_esc",
            "/mix",
            MountMode::Replace,
            MountFlags::read_write()
        ),
        Err(NamespaceError::ReadOnlyEscalation)
    );

    // Self-bind can narrow a writable mount to read-only via Replace.
    ns.mount(
        "/self",
        TargetId(20),
        "/data",
        MountMode::Replace,
        MountFlags::create(),
    )
    .unwrap();
    ns.bind(
        "/self",
        "/self",
        MountMode::Replace,
        MountFlags::read_only(),
    )
    .unwrap();
    let r_self = ns.resolve("/self/k").unwrap();
    assert_eq!(r_self.layers.len(), 1);
    assert_eq!(r_self.layers[0].flags, MountFlags::read_only());
    assert_eq!(r_self.layers[0].target_path, "/data/k");
}

#[test]
fn bind_limit_checks_are_atomic() {
    let limits = NamespaceLimits {
        max_mounts: 4,
        max_union_depth: 3,
        max_path_bytes: 256,
        max_components: 16,
    };
    let mut ns = Namespace::new(limits).unwrap();
    ns.mount(
        "/a",
        TargetId(1),
        "/s1",
        MountMode::Before,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/a",
        TargetId(2),
        "/s2",
        MountMode::After,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/b",
        TargetId(3),
        "/s3",
        MountMode::Before,
        MountFlags::read_write(),
    )
    .unwrap();
    ns.mount(
        "/b",
        TargetId(4),
        "/s4",
        MountMode::After,
        MountFlags::read_write(),
    )
    .unwrap();
    assert_eq!(ns.mount_count(), 4);

    // Binding 2 layers onto /b (2 layers) with After would need depth 4 > 3.
    let snapshot = ns.mounts();
    assert_eq!(
        ns.bind("/b", "/a", MountMode::After, MountFlags::read_write()),
        Err(NamespaceError::UnionTooDeep { depth: 4, max: 3 })
    );
    assert_eq!(ns.mounts(), snapshot);
    assert_eq!(ns.mount_count(), 4);

    // Binding 2 layers onto /c (0 layers) with Replace would need total 6 > 4.
    assert_eq!(
        ns.bind("/c", "/a", MountMode::Replace, MountFlags::read_write()),
        Err(NamespaceError::TooManyMounts { count: 6, max: 4 })
    );
    assert_eq!(ns.mounts(), snapshot);
    assert_eq!(ns.mount_count(), 4);

    // Replacing /b (2 layers) with /a (2 layers) keeps total == 4 and depth == 2 -> succeeds!
    ns.bind("/b", "/a", MountMode::Replace, MountFlags::read_write())
        .unwrap();
    assert_eq!(ns.mount_count(), 4);
    assert_eq!(
        ns.resolve("/b/x")
            .unwrap()
            .layers
            .iter()
            .map(|l| (l.target, l.target_path.as_str()))
            .collect::<Vec<_>>(),
        vec![(TargetId(1), "/s1/x"), (TargetId(2), "/s2/x")]
    );
}

#[test]
fn clone_provides_rfork_rfnameg_isolation() {
    let mut parent = Namespace::new(NamespaceLimits::default()).unwrap();
    parent
        .mount(
            "/",
            TargetId(1),
            "/",
            MountMode::Replace,
            MountFlags::read_write(),
        )
        .unwrap();
    parent
        .mount(
            "/bin",
            TargetId(2),
            "/bin1",
            MountMode::Before,
            MountFlags::read_only(),
        )
        .unwrap();

    let mut child = parent.clone();
    assert_eq!(child.mounts(), parent.mounts());

    // Mutate child: replace /bin and mount /tmp.
    child
        .mount(
            "/bin",
            TargetId(3),
            "/bin2",
            MountMode::Replace,
            MountFlags::read_write(),
        )
        .unwrap();
    child
        .mount(
            "/tmp",
            TargetId(4),
            "/tmp",
            MountMode::Replace,
            MountFlags::create(),
        )
        .unwrap();

    // Parent must be completely unaffected.
    assert_eq!(parent.mount_count(), 2);
    assert_eq!(
        parent.resolve("/bin/sh").unwrap().layers[0].target,
        TargetId(2)
    );
    assert_eq!(
        parent.resolve("/tmp/f").unwrap().layers[0].target,
        TargetId(1)
    );

    // Mutate parent: unmount /bin.
    parent.unmount("/bin", None).unwrap();

    // Child must be completely unaffected.
    assert_eq!(child.mount_count(), 3);
    assert_eq!(
        child.resolve("/bin/sh").unwrap().layers[0].target,
        TargetId(3)
    );
    assert_eq!(
        child.resolve("/tmp/f").unwrap().layers[0].target,
        TargetId(4)
    );

    // NamespaceError implements Display and core::error::Error.
    let err: &dyn core::error::Error = &NamespaceError::ReadOnlyEscalation;
    assert!(!err.to_string().is_empty());
}

// ---------------------------------------------------------------------------
// Deterministic reference-model differential test
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    fn next_u64(&mut self) -> u64 {
        // SplitMix64 for fast, high-quality deterministic pseudo-random numbers.
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn pick<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        let idx = (self.next_u64() as usize) % slice.len();
        &slice[idx]
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RefLayer {
    mount_point: String,
    target: TargetId,
    target_path: String,
    flags: MountFlags,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RefResolved {
    cleaned: String,
    mount_point: String,
    relative: String,
    layers: Vec<RefLayer>,
}

/// Intentionally simple, naive reference model storing flat entries in a `Vec`.
#[derive(Clone, Debug)]
struct RefNamespace {
    limits: NamespaceLimits,
    /// Flat list of `(mount_point, target, subtree, flags)`.
    /// Relative order among entries sharing the same `mount_point` is their priority order.
    entries: Vec<(String, TargetId, String, MountFlags)>,
}

impl RefNamespace {
    fn new(limits: NamespaceLimits) -> Self {
        Self {
            limits,
            entries: Vec::new(),
        }
    }

    fn canonicalize(&self, path: &str) -> Result<String, NamespaceError> {
        let cleaned = cleanname(path, self.limits.max_path_bytes)?;
        if !cleaned.starts_with('/') {
            return Err(NamespaceError::RelativePath);
        }
        let comps = split_wnames(&cleaned)?;
        if comps.len() > self.limits.max_components {
            return Err(NamespaceError::TooManyComponents {
                count: comps.len(),
                max: self.limits.max_components,
            });
        }
        Ok(cleaned)
    }

    fn depth_at(&self, mount_point: &str) -> usize {
        self.entries.iter().filter(|e| e.0 == mount_point).count()
    }

    fn mount(
        &mut self,
        path: &str,
        target: TargetId,
        subtree: &str,
        mode: MountMode,
        flags: MountFlags,
    ) -> Result<(), NamespaceError> {
        if !flags.is_valid() {
            return Err(NamespaceError::InvalidFlags);
        }
        let mp = self.canonicalize(path)?;
        let st = self.canonicalize(subtree)?;
        let existing = self.depth_at(&mp);
        let (new_depth, new_total) = match mode {
            MountMode::Replace => (1, self.entries.len() - existing + 1),
            MountMode::Before | MountMode::After => (existing + 1, self.entries.len() + 1),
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
        match mode {
            MountMode::Replace => {
                self.entries.retain(|e| e.0 != mp);
                self.entries.push((mp, target, st, flags));
            }
            MountMode::Before => {
                self.entries.insert(0, (mp, target, st, flags));
            }
            MountMode::After => {
                self.entries.push((mp, target, st, flags));
            }
        }
        Ok(())
    }

    fn bind(
        &mut self,
        new_path: &str,
        old_path: &str,
        mode: MountMode,
        flags: MountFlags,
    ) -> Result<usize, NamespaceError> {
        if !flags.is_valid() {
            return Err(NamespaceError::InvalidFlags);
        }
        let dest = self.canonicalize(new_path)?;
        let resolved = self.resolve(old_path)?;
        if resolved.layers.iter().any(|l| l.flags.read_only) && !flags.read_only {
            return Err(NamespaceError::ReadOnlyEscalation);
        }
        let added = resolved.layers.len();
        let existing = self.depth_at(&dest);
        let (new_depth, new_total) = match mode {
            MountMode::Replace => (added, self.entries.len() - existing + added),
            MountMode::Before | MountMode::After => (existing + added, self.entries.len() + added),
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
        let new_items: Vec<_> = resolved
            .layers
            .into_iter()
            .map(|l| (dest.clone(), l.target, l.target_path, flags))
            .collect();
        match mode {
            MountMode::Replace => {
                self.entries.retain(|e| e.0 != dest);
                self.entries.extend(new_items);
            }
            MountMode::Before => {
                self.entries.splice(0..0, new_items);
            }
            MountMode::After => {
                self.entries.extend(new_items);
            }
        }
        Ok(added)
    }

    fn unmount(&mut self, path: &str, target: Option<TargetId>) -> Result<usize, NamespaceError> {
        let mp = self.canonicalize(path)?;
        let before = self.entries.len();
        self.entries.retain(|e| {
            if e.0 != mp {
                return true;
            }
            match target {
                None => false,
                Some(t) => e.1 != t,
            }
        });
        Ok(before - self.entries.len())
    }

    fn resolve(&self, path: &str) -> Result<RefResolved, NamespaceError> {
        let cleaned = self.canonicalize(path)?;

        // Linear scan for the longest matching mount point on component boundaries.
        let mut best_mp: Option<&str> = None;
        for (mp, _, _, _) in &self.entries {
            let matches = mp == "/"
                || cleaned == *mp
                || cleaned
                    .strip_prefix(mp.as_str())
                    .is_some_and(|rest| rest.starts_with('/'));
            if matches && best_mp.is_none_or(|cur| mp.len() > cur.len()) {
                best_mp = Some(mp.as_str());
            }
        }

        let mount_point = best_mp.ok_or(NamespaceError::NotFound)?;
        let relative = if mount_point == "/" {
            &cleaned[1..]
        } else if cleaned == mount_point {
            ""
        } else {
            &cleaned[mount_point.len() + 1..]
        };

        let mut layers = Vec::new();
        for (mp, target, subtree, flags) in &self.entries {
            if mp != mount_point {
                continue;
            }
            let joined = if relative.is_empty() {
                subtree.clone()
            } else if subtree == "/" {
                format!("/{relative}")
            } else {
                format!("{subtree}/{relative}")
            };
            let target_path = self.canonicalize(&joined)?;
            layers.push(RefLayer {
                mount_point: mp.clone(),
                target: *target,
                target_path,
                flags: *flags,
            });
        }

        let relative = String::from(relative);
        Ok(RefResolved {
            cleaned,
            mount_point: String::from(mount_point),
            relative,
            layers,
        })
    }
}

fn assert_equivalent(ns: &Namespace, model: &RefNamespace, probes: &[&str]) {
    let limits = ns.limits();
    assert_eq!(ns.mount_count(), model.entries.len());
    assert!(ns.mount_count() <= limits.max_mounts);

    let mounts = ns.mounts();
    assert_eq!(mounts.len(), ns.mount_count());
    let mut per_point: BTreeMap<&str, usize> = BTreeMap::new();
    for m in &mounts {
        *per_point.entry(m.path.as_str()).or_default() += 1;
    }
    for (&mp, &depth) in &per_point {
        assert!(
            depth <= limits.max_union_depth,
            "union depth violated at {mp}"
        );
    }

    for &probe in probes {
        let actual = ns.resolve(probe);
        let expected = model.resolve(probe);
        match (actual, expected) {
            (Ok(a), Ok(e)) => {
                assert_eq!(a.cleaned, e.cleaned, "probe={probe}");
                assert_eq!(a.mount_point, e.mount_point, "probe={probe}");
                assert_eq!(a.relative, e.relative, "probe={probe}");
                let a_layers: Vec<_> = a
                    .layers
                    .into_iter()
                    .map(|l| RefLayer {
                        mount_point: l.mount_point,
                        target: l.target,
                        target_path: l.target_path,
                        flags: l.flags,
                    })
                    .collect();
                assert_eq!(a_layers, e.layers, "probe={probe}");
            }
            (Err(a_err), Err(e_err)) => {
                assert_eq!(a_err, e_err, "probe={probe}");
            }
            (a, e) => panic!("mismatch on probe={probe}: actual={a:?}, expected={e:?}"),
        }
    }
}

#[test]
fn reference_model_differential_equivalence() {
    let mount_paths = [
        "/",
        "/a",
        "/ab",
        "/a/b",
        "/a/b/c",
        "/bin",
        "/usr/bin",
        "/a//b/",
        "/x/../a",
        "relative/bad",
        "/a/b/c/d/e",
        "/very/long/path/that/exceeds/the/byte/limit/easily",
    ];
    let subtrees = [
        "/",
        "/s",
        "/sub/dir",
        "/a/b",
        "/long/subtree/name",
        "bad/rel",
    ];
    let probe_paths = [
        "/",
        "/a",
        "/ab",
        "/ab/file",
        "/a/file",
        "/a/b",
        "/a/b/file",
        "/a/b/c",
        "/a/b/c/d",
        "/bin",
        "/bin/sh",
        "/usr",
        "/usr/bin",
        "/usr/bin/ls",
        "/missing",
        "/a//b/../b/./file",
        "relative",
    ];
    let modes = [MountMode::Replace, MountMode::Before, MountMode::After];
    let flag_choices = [
        MountFlags::read_write(),
        MountFlags::create(),
        MountFlags::read_only(),
        MountFlags::new(true, true),
    ];
    let targets = [
        TargetId(1),
        TargetId(2),
        TargetId(3),
        TargetId(4),
        TargetId(5),
    ];

    let configs = [
        (
            1u64,
            NamespaceLimits {
                max_mounts: 6,
                max_union_depth: 2,
                max_path_bytes: 24,
                max_components: 3,
            },
            800usize,
        ),
        (
            2u64,
            NamespaceLimits {
                max_mounts: 12,
                max_union_depth: 4,
                max_path_bytes: 36,
                max_components: 4,
            },
            1000usize,
        ),
        (
            3u64,
            NamespaceLimits {
                max_mounts: 20,
                max_union_depth: 5,
                max_path_bytes: 64,
                max_components: 6,
            },
            800usize,
        ),
    ];

    for (seed, limits, steps) in configs {
        let mut rng = Rng::new(seed);
        let mut pool: Vec<(Namespace, RefNamespace)> =
            vec![(Namespace::new(limits).unwrap(), RefNamespace::new(limits))];

        for step in 0..steps {
            let slot = rng.range(pool.len());
            let op = rng.range(100);

            match op {
                // 35%: mount
                0..=34 => {
                    let path = *rng.pick(&mount_paths);
                    let target = *rng.pick(&targets);
                    let subtree = *rng.pick(&subtrees);
                    let mode = *rng.pick(&modes);
                    let flags = *rng.pick(&flag_choices);

                    let (ns, model) = &mut pool[slot];
                    let before_mounts = ns.mounts();
                    let before_count = ns.mount_count();

                    let actual = ns.mount(path, target, subtree, mode, flags);
                    let expected = model.mount(path, target, subtree, mode, flags);
                    match (actual, expected) {
                        (Ok(_), Ok(())) => {}
                        (Err(a), Err(e)) => {
                            assert_eq!(a, e, "seed={seed} step={step} mount error mismatch");
                            assert_eq!(ns.mounts(), before_mounts, "mount error mutated state");
                            assert_eq!(ns.mount_count(), before_count);
                        }
                        (a, e) => panic!("seed={seed} step={step} mount mismatch: {a:?} vs {e:?}"),
                    }
                }
                // 30%: bind
                35..=64 => {
                    let new_path = *rng.pick(&mount_paths);
                    let old_path = *rng.pick(&probe_paths);
                    let mode = *rng.pick(&modes);
                    let flags = *rng.pick(&flag_choices);

                    let (ns, model) = &mut pool[slot];
                    let before_mounts = ns.mounts();
                    let before_count = ns.mount_count();

                    let actual = ns.bind(new_path, old_path, mode, flags);
                    let expected = model.bind(new_path, old_path, mode, flags);
                    match (actual, expected) {
                        (Ok(ids), Ok(expected_len)) => {
                            assert_eq!(ids.len(), expected_len, "seed={seed} step={step}");
                        }
                        (Err(a), Err(e)) => {
                            assert_eq!(a, e, "seed={seed} step={step} bind error mismatch");
                            assert_eq!(ns.mounts(), before_mounts, "bind error mutated state");
                            assert_eq!(ns.mount_count(), before_count);
                        }
                        (a, e) => panic!("seed={seed} step={step} bind mismatch: {a:?} vs {e:?}"),
                    }
                }
                // 20%: unmount
                65..=84 => {
                    let path = *rng.pick(&mount_paths);
                    let target = if rng.range(2) == 0 {
                        None
                    } else {
                        Some(*rng.pick(&targets))
                    };

                    let (ns, model) = &mut pool[slot];
                    let before_mounts = ns.mounts();
                    let before_count = ns.mount_count();

                    let actual = ns.unmount(path, target);
                    let expected = model.unmount(path, target);
                    assert_eq!(actual, expected, "seed={seed} step={step} unmount mismatch");
                    if actual.is_err() {
                        assert_eq!(ns.mounts(), before_mounts, "unmount error mutated state");
                        assert_eq!(ns.mount_count(), before_count);
                    }
                }
                // 15%: clone (rfork(RFNAMEG))
                _ => {
                    let cloned = (pool[slot].0.clone(), pool[slot].1.clone());
                    if pool.len() < 4 {
                        pool.push(cloned);
                    } else {
                        let replace_slot = rng.range(pool.len());
                        pool[replace_slot] = cloned;
                    }
                }
            }

            // Check equivalence for every namespace in the pool after each step!
            for (ns, model) in &pool {
                assert_equivalent(ns, model, &probe_paths);
            }
        }
    }
}
