# ninep-rs

A zero-dependency, `#![no_std]` (`alloc`-compatible) Rust workspace implementing
bounded, sans-IO 9P2000 framing, transport, client, and server protocol state.

## Crates

- [`ninep-wire`](ninep-wire/README.md) — 9P2000 wire framing, primitive
  readers/writers, and typed base request/reply/stat records.
- [`ninep-transport`](ninep-transport/README.md) — bounded incremental frame
  decoding, acknowledged output ownership, and a nonblocking connection driver
  with `TcpIo`, `MemoryIo`, and Unix `UnixIo` adapters.
- [`ninep-client`](ninep-client/README.md) — bounded, synchronous 9P2000 client
  state machine (negotiation, fid ledger, tags, cancellation, completions).
- [`ninep-server`](ninep-server/README.md) — bounded, single-owner 9P2000 server
  core and a read-only `HelloBackend` example.
- [`ninep-ns`](ninep-ns/README.md) — `#![forbid(unsafe_code)]` Plan 9 path
  cleaning, per-client bind/mount namespaces, union directory merging, and a
  composable 9P2000 namespace proxy backend.

Session policy, authentication, TLS, async runtimes, and application filesystem
semantics stay with the consumer.

## Usage

Add the crates you need from Git (pinned to a release tag):

```toml
[dependencies]
ninep-wire = { git = "https://github.com/silvertree-audio/ninep-rs", tag = "v0.2.0" }
ninep-transport = { git = "https://github.com/silvertree-audio/ninep-rs", tag = "v0.2.0" }
ninep-client = { git = "https://github.com/silvertree-audio/ninep-rs", tag = "v0.2.0" }
ninep-server = { git = "https://github.com/silvertree-audio/ninep-rs", tag = "v0.2.0" }
ninep-ns = { git = "https://github.com/silvertree-audio/ninep-rs", tag = "v0.2.0" }
```

## `no_std` Support

All four crates are `#![no_std]` (requiring `alloc`) with `default = ["std"]`:

- `ninep-wire`: full wire framing and typed codecs in `no_std`; `std` adds
  `From<ninep_wire::Error> for std::io::Error`.
- `ninep-transport`: `FrameDecoder` and `OutputQueue` work in `no_std`; `std`
  enables `Connection`, `ProtocolPort`, `NonblockingIo`, `TcpIo`, `MemoryIo`,
  and (on Unix) `UnixIo`.
- `ninep-client` and `ninep-server`: full protocol cores work in `no_std`; `std`
  enables their `ProtocolPort` adapters.
- `ninep-ns`: `cleanname`, `Namespace`, `UnionDirReader`, `MountTarget`,
  `LocalBackendTarget`, `RemoteClientTarget`, and `NamespaceBackend` all work
  in `no_std`; `std` enables `RemoteClientTarget::pump_io` and `ProtocolPort`.

To use without `std`, pass `default-features = false` on each crate dependency.

## MSRV

Rust **1.100** (Edition 2024, Cargo resolver 3).

## Development

Run the workspace test suite, doctests, lints, docs, and formatting check from
the repository root:

```sh
cargo test --locked --workspace --all-targets
cargo test --locked --workspace --no-default-features --all-targets
cargo test --locked --workspace --doc
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
cargo +"$(cat rustfmt-toolchain)" fmt --all --check
```

## License

Licensed under the [MIT License](LICENSE).
