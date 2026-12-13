mod support;
use ninep_client::AdmissionError;
use ninep_client::Capacity;
use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_wire::Reply;
use ninep_wire::Request;
use support::*;

fn opened(limits: Limits) -> ClientCore {
    let mut core = ready(limits);
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(20),
            iounit: 0,
        },
    );
    core
}

#[test]
fn original_and_cancel_reservations_and_retained_completions_share_exact_caps() {
    let limits = Limits {
        max_frame: 256,
        regular_slots: 2,
        control_slots: 2,
        completion_slots: 4,
        completion_bytes: 1024,
        ..Limits::default()
    };
    let mut core = opened(limits);
    let request = Request::Read {
        fid: 1,
        offset: 0,
        count: 1000,
    };
    let a = core.submit(&request).unwrap();
    write_one(&mut core);
    let b = core.submit(&request).unwrap();
    write_one(&mut core);
    let before = core.usage();
    assert_eq!(
        core.submit(&request),
        Err(AdmissionError::Capacity(Capacity::Regular))
    );
    assert_eq!(core.usage(), before);
    let ca = core.cancel(a).unwrap();
    let cb = core.cancel(b).unwrap();
    assert_ne!(ca, cb);
    assert_eq!(
        (
            core.usage().regular_slots,
            core.usage().control_slots,
            core.usage().completion_slots,
            core.usage().completion_bytes
        ),
        (2, 2, 4, 1024)
    );
    let before = core.usage();
    assert_eq!(core.cancel(a), Ok(ca));
    assert_eq!(core.usage(), before);
    let first = write_one(&mut core);
    let second = write_one(&mut core);
    core.receive(Reply::Flush.to_packet(first.tag).unwrap())
        .unwrap();
    core.receive(Reply::Flush.to_packet(second.tag).unwrap())
        .unwrap();
    assert_eq!(core.usage().completion_bytes, 0);
    assert_eq!(
        core.submit(&request),
        Err(AdmissionError::Capacity(Capacity::Regular))
    );
    assert!(matches!(core.completion(), Some(Completion::Cancelled { id }) if id == a));
    assert!(
        core.submit(&request).is_ok(),
        "consuming one original releases exactly its slot"
    );
    assert_eq!(core.usage().completion_slots, 4);
}

#[test]
fn retained_version_completion_prevents_over_admitting_cancel_events() {
    let limits = Limits {
        max_frame: 256,
        regular_slots: 2,
        control_slots: 2,
        completion_slots: 2,
        ..Limits::default()
    };
    let mut core = ClientCore::new(limits).unwrap();
    core.begin_version(256).unwrap();
    write_one(&mut core);
    core.receive(
        Reply::Version {
            msize: 256,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    let id = core
        .submit(&Request::Auth {
            afid: 1,
            uname: "u".into(),
            aname: "a".into(),
        })
        .unwrap();
    let before = core.usage();
    assert_eq!(
        core.cancel(id),
        Err(AdmissionError::Capacity(Capacity::Completions))
    );
    assert_eq!(core.usage(), before);
    assert!(matches!(
        core.completion(),
        Some(Completion::Replied {
            reply: Reply::Version { .. },
            ..
        })
    ));
    assert!(core.cancel(id).is_ok());
    assert_eq!(core.usage().completion_slots, 2);
}

#[test]
fn pending_reply_reservation_transfers_to_actual_retained_capacity() {
    let limits = Limits {
        max_frame: 512,
        regular_slots: 3,
        control_slots: 2,
        completion_slots: 5,
        completion_bytes: 1024,
        ..Limits::default()
    };
    let mut core = opened(limits);
    let request = Request::Read {
        fid: 1,
        offset: 0,
        count: 1000,
    };
    let a = core.submit(&request).unwrap();
    let first = write_one(&mut core);
    core.submit(&request).unwrap();
    write_one(&mut core);
    let before = core.usage();
    assert_eq!(
        core.submit(&request),
        Err(AdmissionError::Capacity(Capacity::CompletionBytes))
    );
    assert_eq!(core.usage(), before);
    let reply = Reply::Read {
        data: vec![1, 2, 3],
    };
    core.receive(reply.to_packet(first.tag).unwrap()).unwrap();
    assert_eq!(core.usage().completion_bytes, 515);
    assert_eq!(
        core.submit(&request),
        Err(AdmissionError::Capacity(Capacity::CompletionBytes))
    );
    assert_eq!(
        core.completion(),
        Some(Completion::Replied { id: a, reply })
    );
    assert_eq!(core.usage().completion_bytes, 512);
    core.submit(&request).unwrap();
    assert_eq!(core.usage().completion_bytes, 1024);
}

#[test]
fn partial_output_progress_does_not_release_full_frame_capacity() {
    let limits = Limits {
        max_frame: 256,
        regular_slots: 4,
        control_slots: 2,
        completion_slots: 6,
        output_bytes: 27,
        ..Limits::default()
    };
    let mut core = opened(limits);
    let request = Request::Stat { fid: 1 };
    core.submit(&request).unwrap();
    core.submit(&request).unwrap();
    assert_eq!(core.usage().output_bytes, 22);
    let (frame, _) = core.front().unwrap();
    core.written(frame, 1).unwrap();
    assert_eq!(core.usage().output_bytes, 22);
    let before = core.usage();
    assert_eq!(
        core.submit(&request),
        Err(AdmissionError::Output(ninep_transport::Error::ByteLimit))
    );
    assert_eq!(core.usage(), before);
    core.written(frame, 10).unwrap();
    assert_eq!(core.usage().output_bytes, 11);
    core.submit(&request).unwrap();
    assert_eq!(core.usage().output_bytes, 22);
}

#[test]
fn fid_slot_pressure_includes_reserved_targets_and_failed_admission_is_atomic() {
    let limits = Limits {
        fid_slots: 1,
        ..Limits::default()
    };
    let mut core = ready(limits);
    let request = Request::Attach {
        fid: 1,
        afid: u32::MAX,
        uname: "u".into(),
        aname: "a".into(),
    };
    core.submit(&request).unwrap();
    let before = core.usage();
    assert_eq!(
        core.submit(&Request::Attach {
            fid: 2,
            afid: u32::MAX,
            uname: "u".into(),
            aname: "a".into()
        }),
        Err(AdmissionError::Capacity(Capacity::Fids))
    );
    assert_eq!(core.usage(), before);
    let frame = write_one(&mut core);
    core.receive(
        Reply::Error {
            ename: "attach failed".into(),
        }
        .to_packet(frame.tag)
        .unwrap(),
    )
    .unwrap();
    core.completion().unwrap();
    assert_eq!(core.usage().fids, 0);
    assert!(core.submit(&request).is_ok());
}

#[test]
fn borrowed_write_spare_capacity_is_not_retained_and_exact_payload_bound_is_enforced() {
    let limits = Limits {
        max_frame: 256,
        ..Limits::default()
    };
    let mut core = opened(limits);
    let mut data = Vec::with_capacity(1_048_576);
    data.extend_from_slice(&[0, 255]);
    let request = Request::Write {
        fid: 1,
        offset: 0,
        data,
    };
    let id = core.submit(&request).unwrap();
    assert_eq!(core.usage().output_bytes, 25);
    let frame = write_one(&mut core);
    let reply = Reply::Write { count: 1 };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert!(
        core.front().is_none(),
        "short writes do not trigger automatic retry"
    );
    let exact = Request::Write {
        fid: 1,
        offset: 0,
        data: vec![7; 233],
    };
    core.submit(&exact).unwrap();
    assert_eq!(core.front().unwrap().1.len(), 256);
    let before = core.usage();
    assert_eq!(
        core.submit(&Request::Write {
            fid: 1,
            offset: 0,
            data: vec![7; 234]
        }),
        Err(AdmissionError::Output(
            ninep_transport::Error::FrameTooLarge {
                size: 257,
                limit: 256
            }
        ))
    );
    assert_eq!(core.usage(), before);
}

#[test]
fn invalid_configurations_are_rejected_before_allocating_or_publishing() {
    for limits in [
        Limits {
            max_frame: 255,
            ..Limits::default()
        },
        Limits {
            max_frame: 65_537,
            ..Limits::default()
        },
        Limits {
            regular_slots: 0,
            ..Limits::default()
        },
        Limits {
            control_slots: 0,
            ..Limits::default()
        },
        Limits {
            regular_slots: usize::MAX,
            ..Limits::default()
        },
        Limits {
            regular_slots: 65_535,
            ..Limits::default()
        },
        Limits {
            fid_slots: 0,
            ..Limits::default()
        },
        Limits {
            output_bytes: 18,
            ..Limits::default()
        },
        Limits {
            completion_bytes: 255,
            ..Limits::default()
        },
        Limits {
            completion_slots: 0,
            ..Limits::default()
        },
        Limits {
            completion_slots: usize::MAX,
            ..Limits::default()
        },
    ] {
        assert!(
            matches!(ClientCore::new(limits), Err(AdmissionError::InvalidLimits)),
            "{limits:?}"
        );
    }
}

#[test]
fn independent_control_slot_pressure_rejects_only_the_new_cancel() {
    let limits = Limits {
        regular_slots: 2,
        control_slots: 1,
        completion_slots: 3,
        ..Limits::default()
    };
    let mut core = opened(limits);
    let request = Request::Read {
        fid: 1,
        offset: 0,
        count: 1,
    };
    let a = core.submit(&request).unwrap();
    write_one(&mut core);
    let b = core.submit(&request).unwrap();
    write_one(&mut core);
    let cancel = core.cancel(a).unwrap();
    let before = core.usage();
    let fid_before = core.fid(1);
    assert_eq!(
        core.cancel(b),
        Err(AdmissionError::Capacity(Capacity::Control))
    );
    assert_eq!(core.cancel(a), Ok(cancel));
    assert_eq!(core.usage(), before);
    assert_eq!(core.fid(1), fid_before);
}
