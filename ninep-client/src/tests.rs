use super::*;
use alloc::vec;

fn write_one(core: &mut ClientCore) -> Packet {
    let (frame, bytes) = core.front().unwrap();
    let packet = Packet::decode(bytes).unwrap();
    core.written(frame, bytes.len()).unwrap();
    packet
}
fn ready() -> ClientCore {
    let mut core = ClientCore::new(Limits {
        max_frame: 256,
        ..Limits::default()
    })
    .unwrap();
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
    core.completion().unwrap();
    core
}

#[test]
fn owner_allocation_never_wraps_and_rejected_configuration_consumes_nothing() {
    let counter = AtomicU64::new(u64::MAX - 1);
    assert!(matches!(
        ClientCore::with_owner_counter(
            Limits {
                max_frame: 255,
                ..Limits::default()
            },
            &counter
        ),
        Err(AdmissionError::InvalidLimits)
    ));
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX - 1);
    let last = ClientCore::with_owner_counter(Limits::default(), &counter).unwrap();
    assert_eq!(last.owner, u64::MAX - 1);
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    assert!(matches!(
        ClientCore::with_owner_counter(Limits::default(), &counter),
        Err(AdmissionError::IdentityExhausted)
    ));
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
}

#[test]
fn initial_epoch_overflow_is_a_local_failure_without_publication() {
    let mut core = ClientCore::new(Limits::default()).unwrap();
    core.epoch = u64::MAX;
    let before = core.usage();
    assert_eq!(
        core.begin_version(8192),
        Err(AdmissionError::IdentityExhausted)
    );
    assert_eq!(core.status(), Status::Unversioned);
    assert_eq!(core.usage(), before);
    assert!(core.front().is_none());
}

#[test]
fn request_sequence_exhaustion_does_not_wrap_or_publish_cancel() {
    let mut core = ready();
    core.next_sequence = Some(u64::MAX);
    let id = core
        .submit(&Request::Auth {
            afid: 1,
            uname: "u".into(),
            aname: "a".into(),
        })
        .unwrap();
    assert_eq!(id.sequence, u64::MAX);
    let before = core.usage();
    assert_eq!(core.cancel(id), Err(AdmissionError::IdentityExhausted));
    assert_eq!(core.usage(), before);
    let frame = write_one(&mut core);
    core.receive(
        Reply::Auth {
            aqid: ninep_wire::Qid {
                kind: 8,
                version: 0,
                path: 1,
            },
        }
        .to_packet(frame.tag)
        .unwrap(),
    )
    .unwrap();
    core.completion().unwrap();
    assert_eq!(
        core.submit(&Request::Stat { fid: 1 }),
        Err(AdmissionError::IdentityExhausted)
    );
    assert!(core.front().is_none());
}

#[test]
fn final_cancel_sequence_remains_idempotent_after_counter_exhaustion() {
    let mut core = ready();
    let id = core
        .submit(&Request::Auth {
            afid: 1,
            uname: "u".into(),
            aname: "a".into(),
        })
        .unwrap();
    core.next_sequence = Some(u64::MAX);
    let cancel = core.cancel(id).unwrap();
    assert_eq!(cancel.sequence, u64::MAX);
    let before = core.usage();
    assert_eq!(core.cancel(id), Ok(cancel));
    assert_eq!(core.usage(), before);
    write_one(&mut core);
    let flush = write_one(&mut core);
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
    assert!(core.fid(1).is_none());
    assert_eq!(core.usage(), Usage::default());
}

#[test]
fn negotiated_write_rejection_preserves_identity_and_fid_reservations() {
    let mut core = ready();
    core.submit(&Request::Auth {
        afid: 1,
        uname: "u".into(),
        aname: "a".into(),
    })
    .unwrap();
    let frame = write_one(&mut core);
    core.receive(
        Reply::Auth {
            aqid: ninep_wire::Qid {
                kind: 8,
                version: 0,
                path: 1,
            },
        }
        .to_packet(frame.tag)
        .unwrap(),
    )
    .unwrap();
    core.completion().unwrap();
    let sequence = core.next_sequence;
    let usage = core.usage();
    let fid = core.fid(1);
    assert_eq!(
        core.submit(&Request::Write {
            fid: 1,
            offset: 0,
            data: vec![0; 65000]
        }),
        Err(AdmissionError::Output(
            ninep_transport::Error::FrameTooLarge {
                size: 65023,
                limit: 256
            }
        ))
    );
    assert_eq!(core.next_sequence, sequence);
    assert_eq!(core.usage(), usage);
    assert_eq!(core.fid(1), fid);
    assert!(core.operations.is_empty());
    assert!(core.front().is_none());
}
