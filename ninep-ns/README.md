# ninep-ns

Zero-dependency, `#![no_std]` (`alloc`-compatible), `#![forbid(unsafe_code)]`
Plan 9 per-client namespaces, bind/mount tables, union directory merging, and a
composable 9P2000 namespace proxy backend.

Its dependencies are `ninep-wire`, `ninep-transport`, `ninep-client`, and
`ninep-server`. All core components compile and pass tests with
`default-features = false`; the default `std` feature forwards `std` and enables
`RemoteClientTarget::pump_io` and `ProtocolPort`.

## Modules

- **`path`**: Lexical Plan 9 path cleaning (`cleanname(2)` semantics) and
  9P2000 `Twalk` `wname` validation, splitting, joining, and `<=16`-element
  chunking (`walk(5)`).
- **`mount`**: Cloneable, bounded Plan 9 mount/bind table (`Namespace` —
  `mount`, `bind`, `unmount`, `resolve`, and `Clone` for `rfork(RFNAMEG)`),
  enforcing `MREPL` discard semantics, longest-prefix component-boundary
  matching, `read_only` narrowing, and `NamespaceLimits`.
- **`union`**: `UnionDirBuilder` and `UnionDirReader` merging multi-layer
  `ninep_wire::Stat` streams in priority order with first-layer deduplication,
  optional bounded whiteout filtering, and Plan 9 `read(5)` record-boundary
  directory chunking and `offset == 0` rewind.
- **`target` / `local` / `remote` / `backend`**: Pluggable sans-IO
  `MountTarget` trait, `LocalBackendTarget<B>` (in-process
  `ninep_server::Backend`), `RemoteClientTarget` (`ninep_client::ClientCore`
  with bounded downstream fid pool and deferred `Tclunk` queue), and
  `NamespaceBackend` implementing `ninep_server::Backend` with collision-free
  `QidMapper`, shallow Plan 9 union lookup, `..` traversal out of mounted
  subtrees, `MCREATE` routing, read-only enforcement, `Tflush` cancellation,
  and per-target fault isolation.

## Design Notes

- **No synthetic ancestor directories**: Attaching `"/"` requires an active
  mount at `"/"`, and reading `"/"` returns only entries from the root target
  (matching Plan 9 semantics). Consumers mounting subtrees such as `/mnt/a`
  should mount a small static read-only directory backend at `"/"` containing
  the stub mount-point directories.
- **Per-session ownership**: `NamespaceBackend` is designed for single-session
  ownership inside `ServerCore` (`retire_epoch` retires all registered targets).
  Multi-client proxies should instantiate one `NamespaceBackend` per upstream
  client connection, with each session's `LocalBackendTarget` wrapping a handle
  into shared service state.

## Verification

From the workspace root:

```sh
cargo test --locked -p ninep-ns --all-targets
cargo test --locked -p ninep-ns --no-default-features --all-targets
cargo test --locked -p ninep-ns --doc
cargo clippy --locked -p ninep-ns --all-targets -- -D warnings
cargo clippy --locked -p ninep-ns --no-default-features --all-targets -- -D warnings
```

OS VFS bridges (FUSE, WinFsp, NFSv3, FSKit), authentication, TLS, and async
runtimes remain outside this crate's scope.
