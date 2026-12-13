# ninep-transport

Portable bounded 9P framing, output ownership and a nonblocking connection
driver. The only dependency is `ninep-wire`. `FrameDecoder` and `OutputQueue`
are `#![no_std]` (requiring `alloc`); `Connection`, `ProtocolPort`,
`NonblockingIo`, `TcpIo`, `MemoryIo`, and (on Unix) `UnixIo` are enabled by the
default `std` feature.
Protocol cores supply semantic state through `ProtocolPort`; this crate has no
editor, authentication, TLS or async runtime dependency. It includes owned
nonblocking `TcpIo`, `MemoryIo`, and Unix `UnixIo` adapters, not a listener or
protocol client/server.

`FrameDecoder::new(max_frame)` accepts `7..=ninep_wire::MAX_FRAME`. The protocol
negotiation minimum of 256 is a separate connection policy. `feed(&[u8])`
returns newly consumed bytes and at most one owned `Packet`; it stops at that
frame even if the input contains more frames. Call again with the unconsumed
suffix. Empty feeds are harmless. Decode failures report their consumed prefix,
discard partial storage and poison the decoder permanently; replace it to start
a new stream. `set_max_frame` validates its limit and succeeds only while idle.

The four-byte size is checked before allocating payload storage. Seven header
bytes live inline; `buffered_bytes()` counts header/payload bytes received for
the current frame, and `allocated_bytes()` reports retained payload capacity.
Both return to zero after Packet ownership transfers. The returned Packet's
heap storage belongs to the caller, outside the decoder's retained-byte bound.
No application meaning is assigned to a packet kind or payload.

`OutputQueue::new(QueueLimits)` bounds each complete frame, the number of frames
and retained encoded-buffer bytes. `max_frames` must be positive, `max_bytes`
at least seven and representable within `isize::MAX`; the metadata count must
also fit an addressable array of internal frame records. Construction validates
without allocating frame storage. A smaller byte budget than `max_frame` is
permitted: it still allows smaller frames.

`enqueue(&Packet)` checks every bound and identity before allocating/copying.
Borrowed Packet spare capacity is not adopted. Encoded frames use boxed slices,
so their full retained capacities equal their lengths. `retained_bytes()`
charges the complete frames, including written prefixes; `remaining_bytes()`
counts only bytes still to be acknowledged. Metadata count is bounded separately
by `max_frames`; allocator overhead and process RSS are outside these facts.

`front()` borrows `(FrameId, remaining_bytes)` without advancing anything.
`written(id, count)` accepts only the current head and a positive count no
larger than its remaining bytes. Invalid acknowledgements change nothing.
A partial write returns `None`; completion returns `Some(id)` and releases
that frame's entire retained charge. Queue order never changes. `clear()` drops
all full/partial frames and byte charges, but preserves the identity counter.
The connection owner decides when clearing must also close its transport.

Frame IDs carry a process-unique queue lifetime and a checked local sequence.
Foreign live and retired/replacement queue IDs cannot acknowledge this queue's
head, even when their local sequence numbers match. Queue lifetime allocation
uses a fixed process-wide checked atomic counter; constructor validation happens
before consuming a lifetime. An exhausted lifetime counter rejects construction
with `IdentityExhausted`. No owner value wraps or repeats within the process.

Local sequences start at one and never repeat, including after `clear()`. The
final local `u64::MAX` sequence is valid; later admissions fail with
`IdentityExhausted`. `FrameId::get()` exposes only that local sequence for
diagnostics; retain the complete opaque FrameId for acknowledgements. These
identities do not replace higher-level protocol connection epochs or provide a
cross-process identity namespace.

From the workspace root:

```sh
cargo test --locked -p ninep-transport
```

`Connection::new(io, port, DriverLimits::default())` owns the only IO writer and
reader. `NonblockingIo` requires prompt WouldBlock behavior and explicit bounded
close. `TcpIo::new(stream)` sets nonblocking mode and exposes no stream clone.
`poll(now)` takes an injected monotonic `Instant`, returns a `PollReport` and
never waits for readiness. Inspect `termination()` for a typed transport or core
failure and `close_error()` for a secondary cleanup error. Explicit close and
Drop dispose the core and IO once. `port()`/`port_mut()` expose only core state;
mutations become observable to driver clocks at the next poll boundary.

The default normal budget is 64 work units and 262,144 combined IO bytes. Each
IO syscall costs one unit, even on WouldBlock/Interrupted. Frame delivery costs
three conservative units, plus a separately charged bounded header observation.
Backend polling reports actual work within a one-unit opportunity; persistent
round-robin turns preserve IO opportunity even at the minimum three-unit budget.
Bulk hard retirement is a separate configured bounded cleanup allowance.

The driver retains a fixed 4096-byte receive carry and at most one decoder
frame. It does not copy arbitrary input or resynchronize malformed data. Positive
writes are acknowledged to the core before any later input. Paused cores retain
bounded carry while output/backend work proceeds; draining cores finish output
and close without admitting further input. Fatal closure discards all output.

Assembly timing starts on the first accepted byte and applies only while the
current owned frame is incomplete. Complete carry waiting for admission or a
poll budget has no assembly timeout. A bounded current-head length observation
does not execute paused frames or adopt a future epoch's negotiated limit.
Incomplete successors retain their original carry arrival time. Write-stall
timing begins at the first observed head and resets only on positive progress;
WouldBlock and incoming trickles do not extend deadlines. Default assembly and
stall durations are 30 seconds. Idle device reads have no operation timeout.

Deterministic IO/deadline tests and loopback adapter checks verify framing,
backpressure, and timeout mechanics; external 9P client interoperability,
authentication, TLS, and higher-level application semantics remain outside this
crate's scope.
