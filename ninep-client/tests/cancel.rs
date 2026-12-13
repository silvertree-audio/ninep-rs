mod support;
use ninep_client::AdmissionError;
use ninep_client::CancelOutcome;
use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::FidState;
use ninep_client::Limits;
use ninep_client::ProtocolError;
use ninep_wire::Reply;
use ninep_wire::Request;
use support::*;

#[test]
fn old_reply_is_honored_and_consumed_completion_does_not_lose_cancel_identity() {
    let limits = Limits {
        regular_slots: 1,
        control_slots: 1,
        completion_slots: 2,
        ..Limits::default()
    };
    let mut core = ready(limits);
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(11),
            iounit: 0,
        },
    );
    let request = Request::Read {
        fid: 1,
        offset: 0,
        count: 8,
    };
    let id = core.submit(&request).unwrap();
    let original = write_one(&mut core);
    let cancelled = core.cancel(id);
    assert!(
        cancelled.is_ok(),
        "feature assertion: managed cancellation must reserve and publish one Tflush: {cancelled:?}"
    );
    let cancel = cancelled.unwrap();
    assert_eq!(core.front().unwrap().1, [9, 0, 0, 0, 108, 1, 0, 0, 0]);
    let old_reply = Reply::Read { data: vec![0, 255] };
    core.receive(old_reply.to_packet(original.tag).unwrap())
        .unwrap();
    assert_eq!(
        core.completion(),
        Some(Completion::Replied {
            id,
            reply: old_reply
        })
    );
    let before = core.usage();
    assert_eq!(core.cancel(id), Ok(cancel));
    assert_eq!(core.usage(), before);
    let next = core.submit(&request).unwrap();
    let flush = write_one(&mut core);
    let next_frame = write_one(&mut core);
    assert_eq!(flush.kind, 108);
    assert_ne!(next_frame.tag, original.tag, "old tag remains quarantined");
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
    assert!(core.completion().is_none());
    let reply = Reply::Read { data: vec![7] };
    core.receive(reply.to_packet(next_frame.tag).unwrap())
        .unwrap();
    assert_eq!(
        core.completion(),
        Some(Completion::Replied { id: next, reply })
    );
    let newer = core.submit(&request).unwrap();
    let reused = write_one(&mut core);
    assert_eq!(reused.tag, original.tag);
    assert_ne!(newer, id);
    let before = core.usage();
    assert_eq!(core.cancel(id), Err(AdmissionError::NotPending));
    assert_eq!(core.usage(), before);
}

fn cancelled(core: &mut ClientCore, request: &Request) {
    let id = core.submit(request).unwrap();
    write_one(core);
    let cancel = core.cancel(id).unwrap();
    let before = core.usage();
    assert_eq!(core.cancel(id), Ok(cancel));
    assert_eq!(core.usage(), before);
    let flush = write_one(core);
    core.receive(Reply::Flush.to_packet(flush.tag).unwrap())
        .unwrap();
    assert_eq!(core.completion(), Some(Completion::Cancelled { id }));
    assert_eq!(
        core.completion(),
        Some(Completion::CancelSettled {
            id: cancel,
            request: id,
            outcome: CancelOutcome::Acknowledged
        })
    );
    assert!(core.completion().is_none());
    assert_eq!(
        (
            core.usage().regular_slots,
            core.usage().control_slots,
            core.usage().active_tags
        ),
        (0, 0, 0)
    );
}

#[test]
fn absent_original_rflush_unreserves_new_fids_and_restores_identity_transitions() {
    for request in [
        Request::Auth {
            afid: 2,
            uname: "u".into(),
            aname: "a".into(),
        },
        Request::Attach {
            fid: 2,
            afid: u32::MAX,
            uname: "u".into(),
            aname: "a".into(),
        },
        Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec!["next".into()],
        },
        Request::Walk {
            fid: 1,
            newfid: 1,
            names: vec!["next".into()],
        },
        Request::Open { fid: 1, mode: 2 },
        Request::Create {
            fid: 1,
            name: "new".into(),
            perm: 0o600,
            mode: 2,
        },
        Request::Clunk { fid: 1 },
        Request::Remove { fid: 1 },
    ] {
        let mut core = ready(Limits::default());
        attach(&mut core, 1);
        let original = core.fid(1).unwrap();
        cancelled(&mut core, &request);
        assert!(core.fid(2).is_none());
        assert_eq!(core.fid(1), Some(original), "{request:?}");
    }
}

#[test]
fn absent_original_cancel_preserves_opened_io_fid_and_releases_shared_uses() {
    for request in [
        Request::Read {
            fid: 1,
            offset: 0,
            count: 1024,
        },
        Request::Write {
            fid: 1,
            offset: 0,
            data: vec![0, 255],
        },
        Request::Stat { fid: 1 },
        Request::Clunk { fid: 1 },
        Request::Remove { fid: 1 },
    ] {
        let mut core = ready(Limits::default());
        attach(&mut core, 1);
        roundtrip(
            &mut core,
            &Request::Open { fid: 1, mode: 2 },
            Reply::Open {
                qid: qid(20),
                iounit: 0,
            },
        );
        let original = core.fid(1).unwrap();
        cancelled(&mut core, &request);
        assert_eq!(core.fid(1), Some(original), "{request:?}");
    }
    let mut core = ready(Limits::default());
    roundtrip(
        &mut core,
        &Request::Auth {
            afid: 9,
            uname: "auth".into(),
            aname: "tree".into(),
        },
        Reply::Auth { aqid: qid(9) },
    );
    cancelled(
        &mut core,
        &Request::Attach {
            fid: 1,
            afid: 9,
            uname: "caller".into(),
            aname: "tree".into(),
        },
    );
    assert_eq!(core.fid(9).unwrap().active_uses, 0);
    assert!(core.fid(1).is_none());
}

#[test]
fn normal_identity_effects_before_rflush_are_never_rolled_back() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    for (request, reply) in [
        (
            Request::Open { fid: 1, mode: 2 },
            Reply::Open {
                qid: qid(77),
                iounit: 23,
            },
        ),
        (
            Request::Remove { fid: 1 },
            Reply::Error {
                ename: "retired even on error".into(),
            },
        ),
    ] {
        let id = core.submit(&request).unwrap();
        let old = write_one(&mut core);
        let cancel = core.cancel(id).unwrap();
        core.receive(reply.to_packet(old.tag).unwrap()).unwrap();
        assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
        assert_eq!(core.cancel(id), Ok(cancel));
        let before = core.fid(1);
        let flush = write_one(&mut core);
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
        assert_eq!(core.fid(1), before);
        assert!(core.completion().is_none());
        if let Some(info) = before {
            assert_eq!((info.state, info.iounit), (FidState::Opened, 23));
        }
    }
    assert!(core.fid(1).is_none());
}

#[test]
fn request_and_cancel_ids_cannot_select_another_client_instances_operation() {
    let mut a = ready(Limits::default());
    let mut b = ready(Limits::default());
    attach(&mut a, 1);
    attach(&mut b, 1);
    let request = Request::Stat { fid: 1 };
    let first = a.submit(&request).unwrap();
    let second = b.submit(&request).unwrap();
    assert_ne!(first, second);
    let before = b.usage();
    assert_eq!(b.cancel(first), Err(AdmissionError::NotPending));
    assert_eq!(b.usage(), before);
    assert_ne!(a.cancel(first).unwrap(), b.cancel(second).unwrap());
}

#[test]
fn disconnect_settles_original_and_cancel_once_with_independent_delivery_facts() {
    for bytes in [0, 1] {
        let mut core = ready(Limits::default());
        attach(&mut core, 1);
        let id = core.submit(&Request::Stat { fid: 1 }).unwrap();
        if bytes != 0 {
            let (frame, _) = core.front().unwrap();
            core.written(frame, bytes).unwrap();
        }
        let cancel = core.cancel(id).unwrap();
        core.disconnect(CloseReason::Disconnected);
        core.disconnect(CloseReason::Transport);
        assert_eq!(core.close_reason(), Some(CloseReason::Disconnected));
        assert_eq!(
            core.completion(),
            Some(Completion::Failed {
                id,
                delivery: if bytes == 0 {
                    Delivery::NeverWritten
                } else {
                    Delivery::PossiblyDelivered
                },
                reason: CloseReason::Disconnected
            })
        );
        assert_eq!(
            core.completion(),
            Some(Completion::CancelSettled {
                id: cancel,
                request: id,
                outcome: CancelOutcome::Lost {
                    delivery: Delivery::NeverWritten,
                    reason: CloseReason::Disconnected
                }
            })
        );
        assert!(core.completion().is_none());
        assert!(core.front().is_none());
        assert!(core.fid(1).is_none());
        assert_eq!(
            (
                core.usage().completion_slots,
                core.usage().completion_bytes,
                core.usage().active_tags
            ),
            (0, 0, 0)
        );
    }
}

#[test]
fn disconnect_after_consumed_normal_reply_emits_only_the_remaining_settlement() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core.submit(&Request::Stat { fid: 1 }).unwrap();
    let old = write_one(&mut core);
    let cancel = core.cancel(id).unwrap();
    let reply = Reply::Error {
        ename: "remote ordinary failure".into(),
    };
    core.receive(reply.to_packet(old.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    core.disconnect(CloseReason::Transport);
    assert_eq!(
        core.completion(),
        Some(Completion::CancelSettled {
            id: cancel,
            request: id,
            outcome: CancelOutcome::Lost {
                delivery: Delivery::NeverWritten,
                reason: CloseReason::Transport
            }
        })
    );
    assert!(core.completion().is_none());
    assert_eq!(core.usage().completion_bytes, 0);
}

#[test]
fn rerror_for_flush_and_detectable_post_barrier_original_reply_are_protocol_failures() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core.submit(&Request::Stat { fid: 1 }).unwrap();
    write_one(&mut core);
    core.cancel(id).unwrap();
    let flush = write_one(&mut core);
    assert_eq!(
        core.receive(
            Reply::Error {
                ename: "not a valid flush response".into()
            }
            .to_packet(flush.tag)
            .unwrap()
        ),
        Err(ProtocolError::WrongKind)
    );
    assert_eq!(
        core.close_reason(),
        Some(CloseReason::Protocol(ProtocolError::WrongKind))
    );
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core.submit(&Request::Stat { fid: 1 }).unwrap();
    let old = write_one(&mut core);
    core.cancel(id).unwrap();
    let flush = write_one(&mut core);
    core.receive(Reply::Flush.to_packet(flush.tag).unwrap())
        .unwrap();
    core.completion().unwrap();
    core.completion().unwrap();
    assert_eq!(
        core.receive(
            Reply::Error {
                ename: "stale on a free tag".into()
            }
            .to_packet(old.tag)
            .unwrap()
        ),
        Err(ProtocolError::FreeTag)
    );
}
