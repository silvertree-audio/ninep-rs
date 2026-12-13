# ninep-wire

Application-independent 9P2000 packet framing, primitive readers/writers and owned
base protocol records. It is `#![no_std]` (requiring `alloc`) with zero external
dependencies; the default `std` feature adds `From<Error> for std::io::Error`.
Transport IO, negotiated msize enforcement, authentication, request lifecycle,
filesystem behavior and editor-specific Qid/stat policy remain in adapters.

`Request` covers all 13 base requests and `Reply` all 14 base replies, including
`Rerror`. Their `to_packet(tag)` and `from_packet(&Packet)` methods validate
counts, UTF-8/NUL string rules, directions, exact consumption and the absolute
`MAX_FRAME` bound. Encoding errors use `InvalidInput`; malformed typed input uses
`InvalidData`. Raw numeric bits and protocol strings remain opaque to filesystem
policy. Extensions and reserved `Terror` are unsupported.

`Qid` and `Stat` preserve complete wire fields. `Stat::encode` and
`Stat::from_bytes` exchange exactly one size-prefixed record, from 49 through 65,537
bytes. Packet embedding has separate outer-count and frame bounds: the largest
Stat in `Rstat` is 65,527 bytes and in `Twstat` is 65,523 bytes. Encoders check all
lengths before allocating their output; embedded Stat is written directly.

The legacy `Message` request subset remains available alongside the typed
`Request`/`Reply` API. `Writer::string` retains its 16-bit length assertion.
`ninep-wire` has no filesystem `Node` type or application dependency.
