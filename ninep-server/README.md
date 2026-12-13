# ninep-server

A zero-dependency, `#![no_std]` (`alloc`), single-owner, sans-IO 9P2000 server
core and a real read-only hello backend. Its dependencies are `ninep-wire` and
`ninep-transport`; the default `std` feature enables its `ProtocolPort` adapter.
It contains no GUI, JSON, authentication implementation or async runtime.

`ServerCore<B>` owns negotiation, request tags, bounded ordinary/control records,
fid transitions, output reservations and acknowledged frames. `receive(Packet)`
admits a complete validated packet; `poll_backend(budget)` performs at most that
many nonblocking polls/deferred fid closes. `front()` only borrows output;
`written(FrameId,count)` acknowledges positive front-only progress. Only final
write acknowledgement releases a frame/tag/barrier. `ProtocolPort` is implemented
for the shared one-owner driver. Status distinguishes unversioned, version
pending, ready, unsupported-version draining and terminal closed.

Backend start borrows the complete Request once. Thereafter the core keeps only
fixed kind/count/mode/Qid/qualified-fid metadata. Write data, Wstat strings and
attach/walk text are not retained in operation records. Backend Pending values
and their allocations need a separate backend resource contract.

Backend `start`, `poll`, `cancel`, `hard_retire`, `close_fid`, `retire_epoch` and
Pending/Fid destructors must be nonblocking. Each poll result belongs to the
supplied Pending and its Context epoch/operation. A worker adapter must reject or
dispose its own retired callbacks; it cannot route them to a new Pending.
Acknowledged cancellation guarantees safe suppression. Pending may emit a normal
reply before later acknowledgement: the original reply remains visible and the
token remains owned by its control barrier. FinishOriginal emits its normal
response before Rflush. Every repeated/nested flush gets its own acknowledged
response, with F preceding G and H for A;F(A);G(F);H(A).

Each returned replacement fid is independently owned. The core closes the old
value when replacing it; backend values may share reference-counted resources
but must not double-own a raw resource. A token may borrow a fid identity. Received
Clunk/Remove retires the wire binding even on preparation Rerror. Old pending
borrowers can keep its value in the charged retired ledger; late normal results
are still visible, but acquired replacements for that retired incarnation are
disposed rather than installed into a reused raw fid. Busy/reservation cleanup is
also incarnation-qualified. The public FidTable helper's raw u32 keys are not an
opaque caller-generation API.

Defaults are 32 ordinary slots, 32 controls, 128 live/reserved/retired fid slots,
65,536 maximum frame bytes and 4MiB outgoing reservation capacity. Ordinary
admission reserves the maximum negotiated reply before backend start; a flush
reserves seven response bytes before cancellation. Reservations transfer to
actual retained frame length and survive partial writes. A fully-written original
with Pending cancellation releases its ordinary charge while the control retains
its token. Hard exhaustion closes only this core; valid Tflush never gets Rerror.

Fixed metadata is separately bounded by these counts, including at most 64
operation/token records, at most one queued response per record, and at most two
normal owned-value closes deferred across a backend budget boundary. Retired
logical fid ownership remains charged until the actual close hook. One caller Packet plus one bounded typed Request may coexist while decoding;
one bounded encoded Packet is temporary scratch before the acknowledged queue
copy. These are not retained request state; caller/backend buffers and backend allocations have their
own contracts. These are length/capacity/count limits, not an RSS theorem.

Reset hard-retires old pending tokens, drains old fid ownership and notifies the
old backend epoch once. Wholly unsent frames are removed; any partial old frame
keeps its original full charge/identity and finishes before Rversion, including
when new msize is smaller. Unsupported versions return Rversion `unknown`, drain
it completely and close; no ordinary request is admitted during that drain.
Fatal close discards output and is idempotent. There is no automatic effect retry.

`HelloBackend` accepts NOFID attach with opaque username and empty or `/` context.
Root contains one stable `hello` file with exact bytes `hello world\n`, full Qid/
Stat records, byte offsets and whole-record directory reads. Auth reports that it
is not required. Open is read-only; create/write/remove/wstat return explicit
read-only errors. The core still retires a Remove fid on its error. iounit does
not cause the server to reject otherwise legal IO; effective read capacity is
min(request count, msize-11).

Run from the workspace root:

```sh
cargo test --locked -p ninep-server --all-targets
cargo clippy --locked -p ninep-server --all-targets -- -D warnings
cargo +"$(cat rustfmt-toolchain)" fmt --all --check
```

The test suite exercises literal output, controlled pending operations, real
fid ownership, pressure, and injected finite identity boundaries. Authentication,
TLS, external 9P client interoperability, and application-specific policy remain
outside this crate's scope.


The owned demo listener is bounded to 16 connections and eight accepts per turn,
with round-robin nonblocking connection polls:

```sh
cargo run --offline --locked -p ninep-server --example hello_tcp -- --bind 127.0.0.1:0
```

It defaults to an ephemeral loopback address and prints and flushes `LISTENING addr`.
Per-connection setup/protocol failures dispose that owned connection. The separate
`tcp_pending` target uses actual ephemeral TCP, the real driver/core and a
controllable backend to observe multiple blocked reads, writes, F/G/H ordering,
another live connection and exact pending-token retirement on disconnect. Its
marker is `PASS: real server core pending reads and unrelated TCP progress`.
External 9P client interoperability remains outside this crate's scope.
