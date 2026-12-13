mod support;
use ninep_client::CancelOutcome;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::Limits;
use ninep_client::ProtocolError;
use ninep_client::Status;
use ninep_client::Usage;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use support::*;

fn reject_empty_nonzero_walk(target: u32, with_cancel: bool) {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core
        .submit(&Request::Walk {
            fid: 1,
            newfid: target,
            names: vec!["one".into()],
        })
        .unwrap();
    let original = write_one(&mut core);
    let cancel = with_cancel.then(|| {
        let cancel = core.cancel(id).unwrap();
        write_one(&mut core);
        cancel
    });
    // An empty standalone Rwalk is valid wire data: only the request-aware
    // client knows that this response cannot answer a nonzero-name Twalk.
    let mut bytes = [9, 0, 0, 0, 111, 0, 0, 0, 0];
    bytes[5..7].copy_from_slice(&original.tag.to_le_bytes());
    let empty = Packet::decode(&bytes).unwrap();
    assert_eq!(
        Reply::from_packet(&empty).unwrap(),
        Reply::Walk { qids: vec![] }
    );
    assert_eq!(
        core.receive(empty),
        Err(ProtocolError::Count),
        "a nonempty Twalk cannot complete with zero Qids"
    );
    let reason = CloseReason::Protocol(ProtocolError::Count);
    assert_eq!(core.status(), Status::Closed);
    assert_eq!(core.close_reason(), Some(reason));
    assert!(core.fid(1).is_none());
    assert!(core.fid(target).is_none());
    assert!(core.front().is_none());
    assert_eq!(
        core.completion(),
        Some(Completion::Failed {
            id,
            delivery: Delivery::PossiblyDelivered,
            reason
        })
    );
    if let Some(cancel) = cancel {
        assert_eq!(
            core.completion(),
            Some(Completion::CancelSettled {
                id: cancel,
                request: id,
                outcome: CancelOutcome::Lost {
                    delivery: Delivery::PossiblyDelivered,
                    reason
                },
            })
        );
    }
    assert!(core.completion().is_none());
    assert_eq!(core.usage(), Usage::default());
    core.disconnect(CloseReason::Transport);
    assert_eq!(core.close_reason(), Some(reason));
    assert!(core.completion().is_none());
}

#[test]
fn empty_nonzero_newfid_walk_is_terminal_count_error_once() {
    reject_empty_nonzero_walk(2, false);
}

#[test]
fn empty_nonzero_in_place_walk_is_terminal_count_error_once() {
    reject_empty_nonzero_walk(1, false);
}

#[test]
fn empty_nonzero_walk_retires_the_pending_cancel_settlement_once() {
    reject_empty_nonzero_walk(2, true);
}

#[test]
fn zero_name_clone_and_positive_partial_walk_remain_legal_controls() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![],
        },
        Reply::Walk { qids: vec![] },
    );
    assert_eq!(core.fid(2).unwrap().qid, Some(qid(10)));
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 3,
            names: vec!["one".into(), "two".into()],
        },
        Reply::Walk {
            qids: vec![qid(11)],
        },
    );
    assert!(core.fid(3).is_none());
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(10)));
    assert_eq!(core.status(), Status::Ready);
    assert_eq!(core.usage().completion_slots, 0);
}
