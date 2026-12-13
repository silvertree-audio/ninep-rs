#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Packet;
use ninep_wire::Request;
use pending::Probe;
use support::*;
#[test]
fn version_decline_drains_before_one_unsupported_retirement() {
    let (b, h) = Probe::new();
    let mut s = ServerCore::new(b, Limits::default()).unwrap();
    ready(&mut s, 256);
    attach(&mut s, 0);
    s.receive(
        Request::Version {
            msize: 256,
            version: "9P2000.u".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(s.status(), Status::ClosingVersion);
    assert_eq!(h.borrow().epochs, [(1, RetireReason::Reset)]);
    let (id, bytes) = s.front().unwrap();
    assert_eq!(
        bytes,
        [
            20, 0, 0, 0, 101, 255, 255, 0, 1, 0, 0, 7, 0, b'u', b'n', b'k', b'n', b'o', b'w', b'n'
        ]
    );
    s.written(id, 1).unwrap();
    assert_eq!(s.status(), Status::ClosingVersion);
    assert_eq!(h.borrow().epochs, [(1, RetireReason::Reset)]);
    let (id, bytes) = s.front().unwrap();
    let remaining = bytes.len();
    s.written(id, remaining).unwrap();
    assert_eq!(
        s.close_reason(),
        Some(CloseReason::UnsupportedVersion),
        "a fully acknowledged version decline must preserve its specific core reason"
    );
    assert_eq!(
        h.borrow().epochs,
        [
            (1, RetireReason::Reset),
            (2, RetireReason::Closed(CloseReason::UnsupportedVersion))
        ]
    );
    s.close(CloseReason::PeerClosed);
    assert_eq!(h.borrow().epochs.len(), 2);
    assert!(s.front().is_none());
}
#[test]
fn malformed_version_keeps_protocol_classification() {
    let (b, h) = Probe::new();
    let mut s = ServerCore::new(b, Limits::default()).unwrap();
    ready(&mut s, 256);
    assert_eq!(
        s.receive(Packet {
            kind: 100,
            tag: u16::MAX,
            data: vec![]
        }),
        Err(CloseReason::Protocol)
    );
    assert_eq!(
        h.borrow().epochs,
        [(1, RetireReason::Closed(CloseReason::Protocol))]
    );
}
