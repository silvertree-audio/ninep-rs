mod support;
use ninep_client::CancelOutcome;
use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::FidState;
use ninep_client::Limits;
use ninep_wire::Reply;
use ninep_wire::Request;
use support::*;

#[test]
fn retired_fid_reuse_before_old_barrier_is_not_clobbered_by_its_late_settlement() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core.submit(&Request::Clunk { fid: 1 }).unwrap();
    let old = write_one(&mut core);
    let cancel = core.cancel(id).unwrap();
    let reply = Reply::Error {
        ename: "retired despite error".into(),
    };
    core.receive(reply.to_packet(old.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert!(core.fid(1).is_none());
    let fresh = core
        .submit(&Request::Attach {
            fid: 1,
            afid: u32::MAX,
            uname: "fresh".into(),
            aname: "tree".into(),
        })
        .unwrap();
    let flush = write_one(&mut core);
    let new_frame = write_one(&mut core);
    core.receive(Reply::Flush.to_packet(flush.tag).unwrap())
        .unwrap();
    assert_eq!(
        core.completion(),
        Some(Completion::CancelSettled {
            id: cancel,
            request: id,
            outcome: CancelOutcome::Acknowledged
        })
    );
    assert_eq!(core.fid(1).unwrap().state, FidState::Reserved);
    let reply = Reply::Attach { qid: qid(99) };
    core.receive(reply.to_packet(new_frame.tag).unwrap())
        .unwrap();
    assert_eq!(
        core.completion(),
        Some(Completion::Replied { id: fresh, reply })
    );
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(99)));
}

#[test]
fn foreign_frame_acknowledgement_does_not_change_client_delivery() {
    let mut a = ClientCore::new(Limits::default()).unwrap();
    let mut b = ClientCore::new(Limits::default()).unwrap();
    let id = a.begin_version(8192).unwrap();
    b.begin_version(8192).unwrap();
    let (foreign, _) = b.front().unwrap();
    let before = a.usage();
    assert_eq!(
        a.written(foreign, 1),
        Err(ninep_transport::Error::InvalidAcknowledgement)
    );
    assert_eq!(a.usage(), before);
    a.disconnect(CloseReason::Transport);
    assert_eq!(
        a.completion(),
        Some(Completion::Failed {
            id,
            delivery: Delivery::NeverWritten,
            reason: CloseReason::Transport
        })
    );
}

#[test]
fn disconnect_preserves_already_received_outcome_and_retires_only_live_namespace() {
    let mut core = ready(Limits::default());
    let id = core
        .submit(&Request::Attach {
            fid: 1,
            afid: u32::MAX,
            uname: "u".into(),
            aname: "a".into(),
        })
        .unwrap();
    let frame = write_one(&mut core);
    let reply = Reply::Attach { qid: qid(10) };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    core.disconnect(CloseReason::Disconnected);
    assert!(core.fid(1).is_none());
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert!(core.completion().is_none());
    assert_eq!(core.usage().completion_slots, 0);
}
