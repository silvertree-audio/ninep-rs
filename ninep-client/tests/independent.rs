use ninep_client::AdmissionError;
use ninep_client::CancelOutcome;
use ninep_client::Capacity;
use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::FidState;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_client::Usage;
use ninep_transport::FrameId;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;

fn bytes(hex: &str) -> Vec<u8> {
    let text: String = hex.split_whitespace().collect();
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|part| u8::from_str_radix(std::str::from_utf8(part).unwrap(), 16).unwrap())
        .collect()
}
fn receive(core: &mut ClientCore, literal: &str) {
    core.receive(Packet::decode(&bytes(literal)).unwrap())
        .unwrap();
}
fn written(core: &mut ClientCore) -> (FrameId, Vec<u8>) {
    let (id, bytes) = core.front().unwrap();
    let bytes = bytes.to_vec();
    assert_eq!(core.written(id, bytes.len()), Ok(Some(id)));
    (id, bytes)
}
fn read(offset: u64, count: u32) -> Request {
    Request::Read {
        fid: 1,
        offset,
        count,
    }
}
fn ready_auth() -> ClientCore {
    let mut core = ClientCore::new(Limits {
        max_frame: 256,
        regular_slots: 2,
        control_slots: 1,
        fid_slots: 2,
        output_bytes: 768,
        completion_bytes: 768,
        completion_slots: 3,
    })
    .unwrap();
    let version = core.begin_version(256).unwrap();
    assert_eq!(
        written(&mut core).1,
        bytes("13000000 64 ffff 00010000 0600395032303030")
    );
    receive(&mut core, "13000000 65 ffff 00010000 0600395032303030");
    assert!(matches!(core.completion(), Some(Completion::Replied { id, .. }) if id == version));
    let auth = core
        .submit(&Request::Auth {
            afid: 1,
            uname: "u".into(),
            aname: String::new(),
        })
        .unwrap();
    assert_eq!(
        written(&mut core).1,
        bytes("10000000 66 0000 01000000 010075 0000")
    );
    receive(&mut core, "14000000 67 0000 08 07000000 0b00000000000000");
    assert!(
        matches!(core.completion(), Some(Completion::Replied { id, reply: Reply::Auth { .. } }) if id == auth)
    );
    assert_eq!(core.fid(1).unwrap().state, FidState::AuthFile);
    core
}
fn retired_foreign_same_sequence() -> RequestId {
    let mut foreign = ready_auth();
    for _ in 0..2 {
        let id = foreign.submit(&read(0, 1)).unwrap();
        written(&mut foreign);
        receive(&mut foreign, "0b000000 75 0000 00000000");
        assert!(
            matches!(foreign.completion(), Some(Completion::Replied { id: found, .. }) if found == id)
        );
    }
    // The fifth logical operation has a matching local sequence in the target
    // flow; the opaque owner must still forbid selecting that target operation.
    let id = foreign.submit(&read(0, 1)).unwrap();
    foreign.disconnect(CloseReason::Transport);
    id
}

#[test]
fn shared_auth_capacity_and_late_barriers_preserve_current_owners() {
    let mut core = ready_auth();
    let first = core.submit(&read(0, 4)).unwrap();
    let (old_frame, original) = written(&mut core);
    assert_eq!(
        original,
        bytes("17000000 74 0000 01000000 0000000000000000 04000000")
    );
    let first_cancel = core.cancel(first).unwrap();
    let (flush_frame, flush) = written(&mut core);
    assert_eq!(flush, bytes("09000000 6c 0100 0000"));
    receive(&mut core, "0d000000 75 0000 02000000 00ff");
    assert_eq!(
        core.completion(),
        Some(Completion::Replied {
            id: first,
            reply: Reply::Read { data: vec![0, 255] }
        })
    );
    let before = core.usage();
    assert_eq!(core.cancel(first), Ok(first_cancel));
    assert_eq!(core.usage(), before);

    let current = core.submit(&read(2, 1)).unwrap();
    let before = core.usage();
    assert_eq!(
        core.submit(&Request::Clunk { fid: 1 }),
        Err(AdmissionError::FidBusy)
    );
    assert_eq!(
        core.submit(&Request::Remove { fid: 1 }),
        Err(AdmissionError::FidBusy)
    );
    assert_eq!(core.usage(), before);
    let other = core.submit(&read(3, 1)).unwrap();
    assert_eq!(core.fid(1).unwrap().active_uses, 2);
    assert_eq!(core.usage().completion_bytes, 768);
    let before = core.usage();
    assert_eq!(
        core.submit(&read(4, 1)),
        Err(AdmissionError::Capacity(Capacity::Regular))
    );
    assert_eq!(
        core.cancel(current),
        Err(AdmissionError::Capacity(Capacity::Control))
    );
    assert_eq!(core.usage(), before);

    receive(&mut core, "07000000 6d 0100");
    assert_eq!(
        core.fid(1).unwrap().active_uses,
        2,
        "old completed barrier must not unshare current uses"
    );
    assert_eq!(core.cancel(first), Err(AdmissionError::NotPending));
    assert_eq!(
        core.cancel(current),
        Err(AdmissionError::Capacity(Capacity::Control)),
        "retained settlement still owns the control slot"
    );
    assert_eq!(
        core.completion(),
        Some(Completion::CancelSettled {
            id: first_cancel,
            request: first,
            outcome: CancelOutcome::Acknowledged
        })
    );
    assert_eq!(core.usage().completion_bytes, 512);

    let foreign = retired_foreign_same_sequence();
    let before = core.usage();
    assert_eq!(
        core.cancel(foreign),
        Err(AdmissionError::NotPending),
        "foreign retired owner must reject matching local sequence"
    );
    assert_eq!(core.usage(), before);
    let second_cancel = core.cancel(current).unwrap();
    assert_eq!(
        core.written(old_frame, 1),
        Err(ninep_transport::Error::InvalidAcknowledgement)
    );
    let (current_frame, request) = written(&mut core);
    assert_eq!(current_frame.get(), flush_frame.get() + 1);
    assert_eq!(
        request,
        bytes("17000000 74 0200 01000000 0200000000000000 01000000")
    );
    let (other_frame, request) = written(&mut core);
    assert_eq!(other_frame.get(), current_frame.get() + 1);
    assert_eq!(
        request,
        bytes("17000000 74 0300 01000000 0300000000000000 01000000")
    );
    let (cancel_frame, request) = written(&mut core);
    assert_eq!(cancel_frame.get(), other_frame.get() + 1);
    assert_eq!(request, bytes("09000000 6c 0000 0200"));
    receive(&mut core, "07000000 6d 0000");
    assert_eq!(core.fid(1).unwrap().active_uses, 1);
    assert_eq!(
        core.completion(),
        Some(Completion::Cancelled { id: current })
    );
    assert_eq!(
        core.completion(),
        Some(Completion::CancelSettled {
            id: second_cancel,
            request: current,
            outcome: CancelOutcome::Acknowledged
        })
    );
    receive(&mut core, "0c000000 75 0300 01000000 7f");
    assert_eq!(
        core.completion(),
        Some(Completion::Replied {
            id: other,
            reply: Reply::Read { data: vec![127] }
        })
    );
    assert_eq!(core.fid(1).unwrap().active_uses, 0);
    assert_eq!(core.fid(1).unwrap().state, FidState::AuthFile);
    assert_eq!(core.usage().completion_bytes, 0);
    assert!(core.completion().is_none());

    let fresh = core.submit(&read(4, 1)).unwrap();
    assert_eq!(
        &core.front().unwrap().1[5..7],
        &[0, 0],
        "old wire tag is now legally reused"
    );
    assert_eq!(core.cancel(first), Err(AdmissionError::NotPending));
    core.disconnect(CloseReason::Disconnected);
    core.disconnect(CloseReason::Transport);
    assert_eq!(core.close_reason(), Some(CloseReason::Disconnected));
    assert_eq!(
        core.completion(),
        Some(Completion::Failed {
            id: fresh,
            delivery: Delivery::NeverWritten,
            reason: CloseReason::Disconnected
        })
    );
    assert!(core.completion().is_none());
    assert_eq!(core.usage(), Usage::default());
}
