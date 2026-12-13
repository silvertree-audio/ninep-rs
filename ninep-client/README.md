# ninep-client

Bounded, synchronous 9P2000 client state without IO, OS, or async
dependencies. It is `#![no_std]` (requiring `alloc`) with an optional default
`std` feature for `ProtocolPort`, depending only on `ninep-wire` and
`ninep-transport`. It owns request/fid/tag/completion/output state;
a single connection owner supplies ordered writes, decoded reply packets and
transport closure. It does not retry mutations or implement path/chunk helpers.

The public entry points are:

```
ClientCore::new(Limits) -> Result<ClientCore, AdmissionError>
begin_version(msize: u32) -> Result<RequestId, AdmissionError>
submit(&Request) -> Result<RequestId, AdmissionError>
cancel(RequestId) -> Result<CancelId, AdmissionError>
front() -> Option<(FrameId, &[u8])>
written(FrameId, count: usize) -> Result<Option<FrameId>, ninep_transport::Error>
receive(Packet) -> Result<(), ProtocolError>
completion() -> Option<Completion>
disconnect(CloseReason)
status(), negotiated_msize(), max_frame(), close_reason(), usage(), fid(u32)
```

`begin_version` publishes only Tversion with NOTAG. No ordinary request is
admitted until a valid Rversion accepts `9P2000`. A legal `unknown` reply is
preserved as Replied and closes with VersionDeclined; it is not malformed.
Only initial negotiation is exposed. Reconnection requires a fresh ClientCore,
whose process-unique owner prevents old RequestId/CancelId values selecting its
operations. Owner, initial epoch and shared logical sequence increments are
checked and never wrap. IDs are opaque and include the entire local lifetime.

`submit` borrows all base non-Version/non-Flush typed requests, with explicit
caller uname/aname/afid/fids/mode/offset/count. Local errors publish no frame,
consume no logical ID and leave fid/reservation state unchanged. Raw Version
and Flush submissions are rejected; managed `cancel` is the cancellation entry.
After local capacity, identity and fid checks, allocation-free encoded length
validation rejects requests above negotiated msize before constructing their
wire buffer. Full Qid/iounit/stat records and short read/write results are preserved.
Remote Rerror is returned as a normal `Completion::Replied { reply: Error }`,
distinct from local admission failure or connection protocol failure.

Fids are raw caller-selected numbers with a bounded ledger. Auth files permit
Read/Write without Open. Attach and full/zero Walk install unopened fids;
partial Walk unreserves newfid and preserves the source/in-place binding.
An empty Rwalk is legal only for a zero-name clone; a nonempty request's first
failed element must receive Rerror. Invalid reply counts close the connection.
Opened fids cannot walk. Open/Create adopt opened Qid/iounit. Clunk/Remove retire
their fid even when their received normal response is Rerror. The raw-number
API cannot detect a caller's stale u32 handle after legal reuse.

Independent Read/Write/Stat/Wstat operations share a fid without a blanket
one-operation lock. Conflicting identity changes are serialized: in particular,
Clunk/Remove return local FidBusy while a shared use or identity transition is
pending, publishing no Tclunk/Tremove. Let conflicting work complete, or cancel
and settle it before retirement; use disconnect for connection teardown. This
client restriction does not permit a server to keep a binding after it actually
receives and answers Clunk/Remove with Rerror.

Tread count may exceed `msize - 11`; the actual Rread must fit both the request
count and that frame capacity. Twrite payload fits `msize - 23`. A nonzero
iounit additionally bounds this client's requested Read count or Write payload
as an explicit conservative atomic-IO policy; iounit zero adds no constraint.
It is not a requirement that servers reject otherwise legal larger IO.
Short results are surfaced without retry or device-message splitting.

An admitted cancellation publishes at most one Tflush and reserves one
settlement. Repeated cancel calls return the same CancelId while the barrier
exists, even after consuming a normal original completion. Normal replies
before Rflush remain Replied and reconcile their fid effects. The old tag stays
quarantined through Rflush while independent tags progress. With no old reply,
Rflush restores/unreserves the original fid transition and yields Cancelled;
this does not promise rollback of external effects. CancelSettled is a separate
event, exactly once. Old local IDs cannot cancel a reused tag's newer request.
Wire replies have no generation: an identically shaped stale reply after legal
tag reuse cannot be distinguished from a compliant new reply. Peer flush order
is assumed; detectable free-tag/duplicate/wrong-kind/count cases are rejected.

`front` only borrows bytes. Only valid positive front-frame `written` calls
advance transmission state; the driver must publish each write acknowledgement
before later reply ingress. Invalid acknowledgements leave the core unchanged.
Replies to not-fully-written requests are protocol failures. `receive` checks
directly constructed Packet lengths as well as typed reply shape/counts.
Fatal closure drops all output and the fid namespace and settles still-owned
outcomes once. Previously received outcomes remain intact. Failed and lost
cancellation outcomes distinguish NeverWritten from PossiblyDelivered according
to acknowledged write progress; neither means an automatic effect retry is safe.

Default limits are 65,536 frame bytes, 32 regular slots, 32 control slots,
128 fid slots, 64 completion slots and 4 MiB each for output and completion
budgets. Regular/control slots include retained original/settlement events until
consumed; version management shares the control and completion ledger. Each
admission reserves one maximum negotiated-frame completion budget, transferred
to the owned Reply's actual heap capacities on completion. Output charges full
encoded buffers until final write acknowledgement, including written prefixes.
Metadata counts are bounded separately; codec temporaries, caller-owned buffers,
allocator overhead and RSS are not a generic memory theorem. `usage` reports
these retained/reserved facts; `fid` exposes the local ledger, not authoritative
current filesystem metadata. Configuration and all ledger/identity sums are
checked before publication.

From the workspace root:

```sh
cargo test --locked -p ninep-client --all-targets
```

Authentication, TLS, external 9P server interoperability, and application-level
session policy remain outside this crate's scope.


`ClientCore` implements `ninep_transport::ProtocolPort`. Its VersionPending and
Ready states accept replies; the adapter delegates front-frame acknowledgements
to the existing client delivery ledger and reports zero backend work. Use one
`Connection<TcpIo, ClientCore>` as the IO owner, mutating the core through
`port_mut()` and consuming its completions. Transport closure preserves an
already recorded core protocol/version reason.

The separate `tcp_hello` example connects to the deterministic no-auth
`ninep-server` hello fixture. It compares full Qid/Stat records, exact hello and
directory bytes and EOF, then clunks its own fids. It uses bounded application
waits and does not read credentials or user filesystem/session state:

```sh
cargo run --locked -p ninep-client --example tcp_hello -- 127.0.0.1:PORT
cargo test --locked -p ninep-client --test tcp_pending -- --nocapture
```

The `tcp_pending` test uses actual client and server cores, the transport driver,
and owned ephemeral TCP sockets. Pending reads stay active while another
operation and a second connection make progress, and normal-before-flush and
absent-original cancellation settle separately. `ninep-server` is a dev-only
dependency for these integration tests; production consumers depend only on
`ninep-client`, `ninep-transport`, and `ninep-wire`.
