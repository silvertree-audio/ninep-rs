#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
#[test]
fn maximum_write_results_release_request_heaps_while_cancel_tokens_remain_bounded() {
    let (mut s, h) = setup_size(Limits::default(), 65536);
    h.borrow_mut().write_pending = true;
    let mut old = vec![];
    for offset in 0..32 {
        s.receive(
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![7; 65536 - 23],
            }
            .to_packet(100 + offset)
            .unwrap(),
        )
        .unwrap();
        old.push(last(&h));
        h.borrow_mut().starts.clear();
    }
    for offset in 0..32 {
        flush(&mut s, 200 + offset, 100 + offset);
    }
    for id in &old {
        event(&h, *id, Event::Normal);
    }
    assert_eq!(s.poll_backend(32), 32);
    for offset in 0..32 {
        assert_eq!(
            take(&mut s),
            Some((100 + offset, Reply::Write { count: 65536 - 23 }))
        );
    }
    assert!(h.borrow().dropped.is_empty());
    h.borrow_mut().effects.clear();
    assert_eq!(s.usage().regular, 0);
    assert_eq!(s.usage().controls, 32);
    assert_eq!(s.usage().pending_tokens, 32);
    assert_eq!(s.reserved_bytes(), 32 * 7);
    for offset in 0..32 {
        s.receive(
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![8; 65536 - 23],
            }
            .to_packet(300 + offset)
            .unwrap(),
        )
        .unwrap();
        h.borrow_mut().starts.clear();
    }
    assert_eq!(s.usage().regular, 32);
    assert_eq!(s.usage().controls, 32);
    assert_eq!(s.usage().pending_tokens, 64);
    assert_eq!(s.reserved_bytes(), 32 * 65536 + 32 * 7);
    assert_eq!(
        s.receive(Request::Flush { oldtag: 100 }.to_packet(400).unwrap()),
        Err(CloseReason::Capacity)
    );
    assert_eq!(h.borrow().retired.len(), 64);
    assert_eq!(s.usage().pending_tokens, 0);
    assert!(s.front().is_none());
}
