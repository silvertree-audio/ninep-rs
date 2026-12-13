#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
#[test]
fn multiple_blocked_reads_do_not_block_write_or_unrelated_control() {
    let (mut s, h) = setup(Limits::default());
    read(&mut s, 10);
    let a = last(&h);
    read(&mut s, 11);
    let b = last(&h);
    assert_ne!(a, b);
    assert_eq!(
        send(
            &mut s,
            12,
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![0, 255, 1]
            }
        ),
        Reply::Write { count: 3 }
    );
    assert_eq!(h.borrow().effects, [vec![0, 255, 1]]);
    assert_eq!(
        send(&mut s, 13, Request::Flush { oldtag: 99 }),
        Reply::Flush
    );
    assert!(s.poll_backend(1) <= 1);
    assert_eq!(h.borrow().polls.len(), 1);
    event(&h, b, Event::Normal);
    s.poll_backend(2);
    assert!(matches!(take(&mut s), Some((11, Reply::Read { .. }))));
    assert!(s.front().is_none());
    assert!(!h.borrow().dropped.contains(&a));
}
#[test]
fn pending_normal_result_keeps_token_until_ack_and_settles_every_nested_flush() {
    let (mut s, h) = setup(Limits::default());
    read(&mut s, 100);
    let a = last(&h);
    flush(&mut s, 200, 100);
    flush(&mut s, 201, 200);
    flush(&mut s, 202, 100);
    assert_eq!(h.borrow().cancels, [a]);
    event(&h, a, Event::Normal);
    assert_eq!(s.poll_backend(1), 1);
    assert!(matches!(take(&mut s), Some((100, Reply::Read { .. }))));
    assert!(s.front().is_none());
    assert!(!h.borrow().dropped.contains(&a));
    event(&h, a, Event::Ack);
    s.poll_backend(1);
    let mut tags = vec![];
    while let Some((tag, r)) = take(&mut s) {
        assert_eq!(r, Reply::Flush);
        tags.push(tag);
    }
    assert_eq!(tags, [200, 201, 202]);
    assert_eq!(h.borrow().dropped.iter().filter(|id| **id == a).count(), 1);
    assert!(h.borrow().retired.is_empty());
    assert!(matches!(
        send(&mut s, 100, Request::Stat { fid: 1 }),
        Reply::Stat { .. }
    ));
}
#[test]
fn acknowledged_cancellation_restores_open_fid_then_releases_tag_only_after_write() {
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
    h.borrow_mut().disposition = Some(CancelDisposition::Acknowledged);
    s.receive(Request::Open { fid: 1, mode: 2 }.to_packet(10).unwrap())
        .unwrap();
    let a = last(&h);
    flush(&mut s, 20, 10);
    assert_eq!(s.fids().get(1).unwrap().state, FidState::Unopened);
    assert_eq!(s.fids().get(1).unwrap().value.resource, old);
    assert_eq!(h.borrow().dropped, [a]);
    let (id, bytes) = s.front().unwrap();
    assert_eq!(bytes.len(), 7);
    s.written(id, 1).unwrap();
    assert!(
        s.receive(Request::Stat { fid: 1 }.to_packet(10).unwrap())
            .is_err()
    );
    assert_eq!(s.close_reason(), Some(CloseReason::Protocol));
}
#[test]
fn cancelled_open_can_be_retried_after_fully_written_barrier() {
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
    h.borrow_mut().open_pending = true;
    h.borrow_mut().disposition = Some(CancelDisposition::Acknowledged);
    s.receive(Request::Open { fid: 1, mode: 2 }.to_packet(10).unwrap())
        .unwrap();
    flush(&mut s, 20, 10);
    assert_eq!(take(&mut s), Some((20, Reply::Flush)));
    h.borrow_mut().open_pending = false;
    assert!(matches!(
        send(&mut s, 10, Request::Open { fid: 1, mode: 2 }),
        Reply::Open { .. }
    ));
}
#[test]
fn partial_queued_original_is_finished_before_flush_without_backend_cancel() {
    let (mut s, h) = setup(Limits::default());
    s.receive(Request::Stat { fid: 1 }.to_packet(10).unwrap())
        .unwrap();
    let (id, _) = s.front().unwrap();
    s.written(id, 1).unwrap();
    flush(&mut s, 20, 10);
    assert!(h.borrow().cancels.is_empty());
    let (id, bytes) = s.front().unwrap();
    let remaining = bytes.len();
    s.written(id, remaining).unwrap();
    assert_eq!(take(&mut s), Some((20, Reply::Flush)));
}
#[test]
fn pending_cancel_token_transfers_regular_charge_after_normal_written() {
    let limits = Limits {
        regular_slots: 1,
        ..Limits::default()
    };
    let (mut s, h) = setup(limits);
    read(&mut s, 10);
    let old = last(&h);
    flush(&mut s, 20, 10);
    event(&h, old, Event::Normal);
    s.poll_backend(1);
    take(&mut s).unwrap();
    read(&mut s, 11);
    let new = last(&h);
    assert_ne!(old, new);
    assert!(!h.borrow().dropped.contains(&old));
    event(&h, old, Event::Ack);
    s.poll_backend(2);
    assert_eq!(take(&mut s), Some((20, Reply::Flush)));
    s.close(CloseReason::PeerClosed);
    assert_eq!(
        h.borrow().retired.iter().map(|r| r.0).collect::<Vec<_>>(),
        [new]
    );
}

#[test]
fn finish_original_pending_disposition_waits_for_normal_output() {
    let (mut s, h) = setup(Limits::default());
    h.borrow_mut().disposition = Some(CancelDisposition::FinishOriginal);
    read(&mut s, 10);
    let token = last(&h);
    flush(&mut s, 20, 10);
    assert!(s.front().is_none());
    event(&h, token, Event::Normal);
    s.poll_backend(1);
    let (id, bytes) = s.front().unwrap();
    assert_eq!(bytes[4], 117);
    s.written(id, 1).unwrap();
    let (id, bytes) = s.front().unwrap();
    let n = bytes.len();
    s.written(id, n).unwrap();
    assert_eq!(take(&mut s), Some((20, Reply::Flush)));
    assert_eq!(
        h.borrow().dropped.iter().filter(|id| **id == token).count(),
        1
    );
    assert!(h.borrow().retired.is_empty());
}

#[test]
fn duplicate_normal_result_during_pending_cancel_is_terminal_not_second_completion() {
    let (mut s, h) = setup(Limits::default());
    read(&mut s, 10);
    let id = last(&h);
    flush(&mut s, 20, 10);
    event(&h, id, Event::Normal);
    s.poll_backend(1);
    assert!(matches!(take(&mut s), Some((10, Reply::Read { .. }))));
    event(&h, id, Event::Normal);
    s.poll_backend(1);
    assert_eq!(s.close_reason(), Some(CloseReason::BackendContract));
    assert!(s.front().is_none());
    assert_eq!(h.borrow().retired.iter().filter(|r| r.0 == id).count(), 1);
    assert_eq!(h.borrow().dropped.iter().filter(|i| **i == id).count(), 1);
}
