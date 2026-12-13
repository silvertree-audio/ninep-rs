//! Bounded sans-IO Plan 9 namespaces, union directories, and composable 9P2000 proxy backend.
#![no_std]
#![forbid(unsafe_code)]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

pub mod backend;
pub mod local;
pub mod mount;
pub mod path;
pub mod remote;
pub mod target;
pub mod union;

pub use backend::NamespaceBackend;
pub use backend::NamespaceBackendError;
pub use backend::NamespaceBackendLimits;
pub use backend::NamespaceFid;
pub use backend::NamespacePending;
pub use backend::QidMapper;
pub use local::LocalBackendTarget;
pub use local::LocalTargetError;
pub use local::LocalTargetLimits;
pub use mount::MountFlags;
pub use mount::MountId;
pub use mount::MountMode;
pub use mount::MountSpec;
pub use mount::Namespace;
pub use mount::NamespaceError;
pub use mount::NamespaceLimits;
pub use mount::ResolvedLayer;
pub use mount::ResolvedPath;
pub use mount::TargetId;
pub use path::MAX_WALK_ELEMENTS;
pub use path::PathError;
pub use path::chunk_wnames;
pub use path::cleanname;
pub use path::join_wnames;
pub use path::split_wnames;
pub use path::validate_wname;
pub use remote::RemoteClientTarget;
pub use remote::RemoteTargetConfig;
pub use remote::RemoteTargetError;
pub use remote::RemoteTargetState;
pub use target::MountTarget;
pub use target::TargetContext;
pub use target::TargetFid;
pub use target::TargetOpId;
pub use target::TargetPoll;
pub use target::TargetReply;
pub use target::TargetRequest;
pub use target::TargetStart;
pub use union::UnionDirBuilder;
pub use union::UnionDirReader;
pub use union::UnionError;
pub use union::UnionLimits;
pub use union::decode_stat_stream;
