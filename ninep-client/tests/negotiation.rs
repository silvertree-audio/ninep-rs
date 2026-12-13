mod support;
use ninep_client::AdmissionError;
use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::Limits;
use ninep_client::ProtocolError;
use ninep_client::Status;
use ninep_wire::Reply;
use support::write_one;

#[test]
fn unknown_version_is_a_preserved_declined_handshake_not_malformed_input() {
    let mut core = ClientCore::new(Limits::default()).unwrap();
    let id = core.begin_version(8192).unwrap();
    write_one(&mut core);
    let reply = Reply::Version {
        msize: 4096,
        version: "unknown".into(),
    };
    assert_eq!(core.receive(reply.to_packet(u16::MAX).unwrap()), Ok(()));
    assert_eq!(core.status(), Status::Closed);
    assert_eq!(core.close_reason(), Some(CloseReason::VersionDeclined));
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert!(core.completion().is_none());
    assert!(core.front().is_none());
    core.disconnect(CloseReason::Disconnected);
    assert_eq!(core.close_reason(), Some(CloseReason::VersionDeclined));
}

#[test]
fn invalid_negotiation_fails_once_with_precise_protocol_reason() {
    for (size, version) in [(255, "9P2000"), (8193, "9P2000"), (8192, "other")] {
        let mut core = ClientCore::new(Limits::default()).unwrap();
        let id = core.begin_version(8192).unwrap();
        write_one(&mut core);
        assert_eq!(
            core.receive(
                Reply::Version {
                    msize: size,
                    version: version.into()
                }
                .to_packet(u16::MAX)
                .unwrap()
            ),
            Err(ProtocolError::Version)
        );
        assert_eq!(
            core.completion(),
            Some(Completion::Failed {
                id,
                delivery: Delivery::PossiblyDelivered,
                reason: CloseReason::Protocol(ProtocolError::Version)
            })
        );
        core.disconnect(CloseReason::Disconnected);
        assert!(core.completion().is_none());
        assert_eq!(core.status(), Status::Closed);
    }
}

#[test]
fn write_acknowledgements_control_delivery_and_unwritten_replies_are_rejected() {
    for written in [0, 1] {
        let mut core = ClientCore::new(Limits::default()).unwrap();
        let id = core.begin_version(8192).unwrap();
        let (frame, _) = core.front().unwrap();
        let before = core.usage();
        assert!(core.written(frame, 0).is_err());
        assert_eq!(core.usage(), before);
        if written != 0 {
            core.written(frame, written).unwrap();
        }
        let reply = Reply::Version {
            msize: 8192,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap();
        assert_eq!(core.receive(reply), Err(ProtocolError::UnwrittenReply));
        assert_eq!(
            core.completion(),
            Some(Completion::Failed {
                id,
                delivery: if written == 0 {
                    Delivery::NeverWritten
                } else {
                    Delivery::PossiblyDelivered
                },
                reason: CloseReason::Protocol(ProtocolError::UnwrittenReply)
            })
        );
        assert!(core.front().is_none());
    }
}

#[test]
fn version_completion_retains_its_control_slot_until_consumed() {
    let mut core = ClientCore::new(Limits::default()).unwrap();
    core.begin_version(8192).unwrap();
    assert_eq!(
        (
            core.usage().control_slots,
            core.usage().completion_slots,
            core.usage().completion_bytes
        ),
        (1, 1, 8192)
    );
    write_one(&mut core);
    core.receive(
        Reply::Version {
            msize: 4096,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (
            core.usage().control_slots,
            core.usage().completion_slots,
            core.usage().completion_bytes
        ),
        (1, 1, 6)
    );
    assert_eq!(
        core.begin_version(4096),
        Err(AdmissionError::AlreadyVersioned)
    );
    core.completion().unwrap();
    assert_eq!(
        (
            core.usage().control_slots,
            core.usage().completion_slots,
            core.usage().completion_bytes
        ),
        (0, 0, 0)
    );
}

#[test]
fn initial_request_ids_are_qualified_across_client_instances() {
    let mut a = ClientCore::new(Limits::default()).unwrap();
    let mut b = ClientCore::new(Limits::default()).unwrap();
    assert_ne!(
        a.begin_version(8192).unwrap(),
        b.begin_version(8192).unwrap()
    );
}
