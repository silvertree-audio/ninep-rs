mod tcp_support;
use ninep_client::CancelOutcome;
use ninep_client::Completion;
use ninep_client::FidState;
use ninep_server::BackendEvent;
use ninep_server::BackendReply;
use ninep_wire::Reply;
use ninep_wire::Request;
use tcp_support::Rig;

#[test]
fn real_client_pending_reads_write_and_managed_flush_over_owned_tcp() {
    let mut rig = Rig::new();
    let first = rig.connect();
    rig.ready(first);
    let a = rig.clients[first]
        .port_mut()
        .submit(&Request::Read {
            fid: 1,
            offset: 10,
            count: 4,
        })
        .unwrap();
    let b = rig.clients[first]
        .port_mut()
        .submit(&Request::Read {
            fid: 1,
            offset: 20,
            count: 4,
        })
        .unwrap();
    rig.until(|r| r.state.lock().unwrap().reads == [10, 20]);
    assert!(
        rig.events[first].is_empty(),
        "both device reads must actually remain pending"
    );
    assert_eq!(rig.clients[first].port().fid(1).unwrap().active_uses, 2);
    assert_eq!(
        rig.call(
            first,
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![0, 255, 127]
            }
        ),
        Reply::Write { count: 3 }
    );
    assert!(
        rig.events[first].is_empty(),
        "unrelated write must finish while both reads remain pending"
    );

    let second = rig.connect();
    rig.ready(second);
    assert_eq!(
        rig.call(
            second,
            Request::Write {
                fid: 1,
                offset: 0,
                data: b"second peer".to_vec()
            }
        ),
        Reply::Write { count: 11 }
    );
    assert!(
        rig.events[first].is_empty(),
        "second real client must progress without completing first client's reads"
    );

    let cancel_a = rig.clients[first].port_mut().cancel(a).unwrap();
    let cancel_b = rig.clients[first].port_mut().cancel(b).unwrap();
    rig.until(|r| r.state.lock().unwrap().cancels == [10, 20]);
    assert_eq!(rig.clients[first].port_mut().cancel(a), Ok(cancel_a));
    assert!(
        rig.events[first].is_empty(),
        "pending backend cancellation must not fabricate settlement"
    );
    rig.event(
        10,
        BackendEvent::Reply(Ok(BackendReply {
            reply: Reply::Read { data: vec![0, 255] },
            replacement: None,
        })),
    );
    assert_eq!(rig.reply(first, a), Reply::Read { data: vec![0, 255] });
    assert_eq!(
        rig.clients[first].port_mut().cancel(a),
        Ok(cancel_a),
        "consumed normal original keeps idempotent cancel identity until Rflush"
    );
    assert_eq!(rig.clients[first].port().fid(1).unwrap().active_uses, 1);
    assert!(rig.events[first].is_empty());

    rig.event(10, BackendEvent::CancelAcknowledged);
    let settled_a = rig.take(
        first,
        |e| matches!(e, Completion::CancelSettled { id, .. } if *id == cancel_a),
    );
    assert_eq!(
        settled_a,
        Completion::CancelSettled {
            id: cancel_a,
            request: a,
            outcome: CancelOutcome::Acknowledged
        }
    );
    assert_eq!(
        rig.clients[first].port().fid(1).unwrap().active_uses,
        1,
        "late barrier must preserve other pending use"
    );
    rig.event(20, BackendEvent::CancelAcknowledged);
    assert_eq!(
        rig.take(
            first,
            |e| matches!(e, Completion::Cancelled { id } if *id == b)
        ),
        Completion::Cancelled { id: b }
    );
    assert_eq!(
        rig.take(
            first,
            |e| matches!(e, Completion::CancelSettled { id, .. } if *id == cancel_b)
        ),
        Completion::CancelSettled {
            id: cancel_b,
            request: b,
            outcome: CancelOutcome::Acknowledged
        }
    );
    let fid = rig.clients[first].port().fid(1).unwrap();
    assert_eq!(fid.state, FidState::Opened);
    assert_eq!(fid.active_uses, 0);
    assert_eq!(rig.clients[first].port().usage().active_tags, 0);
    assert_eq!(rig.clients[first].port().usage().completion_slots, 0);
    for _ in 0..10 {
        rig.pump();
    }
    assert!(
        rig.events.iter().all(Vec::is_empty),
        "terminal original and settlement events must not repeat"
    );
    assert!(rig.state.lock().unwrap().polls > 0);
    assert_eq!(
        rig.call(
            first,
            Request::Write {
                fid: 1,
                offset: 3,
                data: b"still live".to_vec()
            }
        ),
        Reply::Write { count: 10 }
    );
    println!("PASS: real client core pending reads write and managed flush over TCP");
}
