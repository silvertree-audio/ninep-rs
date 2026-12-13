#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
#[test]
fn reset_retires_pending_epoch_preserves_large_partial_frame_and_drops_unsent_tail() {
    let (backend, h) = Probe::new();
    let mut s = ServerCore::new(backend, Limits::default()).unwrap();
    ready(&mut s, 512);
    attach(&mut s, 0);
    send(
        &mut s,
        2,
        Request::Walk {
            fid: 0,
            newfid: 1,
            names: vec!["file".into()],
        },
    );
    send(&mut s, 3, Request::Open { fid: 1, mode: 2 });
    h.borrow_mut().closed.clear();
    let old_fids = [
        s.fids().get(0).unwrap().value.resource,
        s.fids().get(1).unwrap().value.resource,
    ];
    read(&mut s, 10);
    let completed = last(&h);
    event(&h, completed, Event::FullRead);
    s.poll_backend(1);
    let (id, bytes) = s.front().unwrap();
    assert_eq!(bytes.len(), 512);
    let tail = bytes[1..].to_vec();
    s.written(id, 1).unwrap();
    read(&mut s, 11);
    let retired = last(&h);
    s.receive(Request::Stat { fid: 1 }.to_packet(12).unwrap())
        .unwrap();
    let old_context = h.borrow().starts.last().unwrap().2;
    s.receive(
        Request::Version {
            msize: 256,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(s.negotiated_msize(), 256);
    assert_eq!(s.status(), Status::VersionPending);
    assert!(s.fids().is_empty());
    assert_eq!(s.reserved_bytes(), 512 + 19);
    assert_eq!(s.front().unwrap().1, tail);
    assert_eq!(
        h.borrow().retired.iter().map(|r| r.0).collect::<Vec<_>>(),
        [retired]
    );
    for fid in old_fids {
        assert_eq!(h.borrow().closed.iter().filter(|f| **f == fid).count(), 1);
    }
    event(&h, retired, Event::Normal);
    assert_eq!(s.poll_backend(10), 0);
    assert!(!h.borrow().polls.contains(&retired));
    let (id, bytes) = s.front().unwrap();
    let remaining = bytes.len();
    s.written(id, remaining).unwrap();
    assert_eq!(
        take(&mut s),
        Some((
            u16::MAX,
            Reply::Version {
                msize: 256,
                version: "9P2000".into()
            }
        ))
    );
    assert_eq!(s.reserved_bytes(), 0);
    assert_eq!(s.status(), Status::Ready);
    attach(&mut s, 0);
    let new_fid = s.fids().get(0).unwrap().value.resource;
    let new_context = h.borrow().starts.last().unwrap().2;
    assert!(new_context.epoch > old_context.epoch);
    assert!(new_context.operation > old_context.operation);
    assert!(!h.borrow().closed.contains(&new_fid));
    assert_eq!(h.borrow().epochs, [(1, RetireReason::Reset)]);
    s.close(CloseReason::PeerClosed);
    s.close(CloseReason::PeerClosed);
    assert_eq!(h.borrow().epochs.len(), 2);
    assert_eq!(
        h.borrow().closed.iter().filter(|f| **f == new_fid).count(),
        1
    );
}
#[test]
fn repeated_reset_keeps_only_partial_version_then_new_version() {
    let (mut s, h) = setup(Limits::default());
    s.receive(
        Request::Version {
            msize: 512,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    let (id, bytes) = s.front().unwrap();
    let old_tail = bytes[1..].to_vec();
    s.written(id, 1).unwrap();
    s.receive(
        Request::Version {
            msize: 256,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(s.front().unwrap().1, old_tail);
    let (id, bytes) = s.front().unwrap();
    let n = bytes.len();
    s.written(id, n).unwrap();
    let (_, bytes) = s.front().unwrap();
    let p = Packet::decode(bytes).unwrap();
    assert_eq!(p.tag, u16::MAX);
    assert_eq!(
        Reply::from_packet(&p).unwrap(),
        Reply::Version {
            msize: 256,
            version: "9P2000".into()
        }
    );
    take(&mut s);
    assert_eq!(s.status(), Status::Ready);
    assert_eq!(
        h.borrow().epochs,
        [(1, RetireReason::Reset), (2, RetireReason::Reset)]
    );
}
#[test]
fn one_unit_backend_budget_defers_replaced_owned_fid_close() {
    let (backend, h) = Probe::new();
    let mut s = ServerCore::new(backend, Limits::default()).unwrap();
    ready(&mut s, 256);
    attach(&mut s, 0);
    send(
        &mut s,
        2,
        Request::Walk {
            fid: 0,
            newfid: 1,
            names: vec!["file".into()],
        },
    );
    let old = s.fids().get(1).unwrap().value.resource;
    h.borrow_mut().open_pending = true;
    s.receive(Request::Open { fid: 1, mode: 2 }.to_packet(10).unwrap())
        .unwrap();
    let token = last(&h);
    event(&h, token, Event::Normal);
    assert_eq!(s.poll_backend(1), 1);
    assert!(!h.borrow().closed.contains(&old));
    assert_eq!(s.fids().get(1).unwrap().state, FidState::Opened);
    assert_eq!(s.poll_backend(1), 1);
    assert_eq!(h.borrow().closed.iter().filter(|f| **f == old).count(), 1);
    assert_eq!(s.poll_backend(1), 0);
}
