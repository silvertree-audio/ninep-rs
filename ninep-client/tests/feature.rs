use ninep_client::AdmissionError;
use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::Status;
use ninep_wire::Packet;
use ninep_wire::Request;

#[test]
fn initial_version_publishes_literal_frame_and_gates_ordinary_requests() {
    let mut core = ClientCore::new(Limits::default()).unwrap();
    assert_eq!(core.status(), Status::Unversioned);
    let attach = Request::Attach {
        fid: 42,
        afid: u32::MAX,
        uname: "guest".into(),
        aname: "namespace".into(),
    };
    assert_eq!(core.submit(&attach), Err(AdmissionError::NotReady));
    let id = core.begin_version(8192).unwrap();
    assert_eq!(core.status(), Status::VersionPending);
    assert_eq!(
        core.front().map(|(_, bytes)| bytes.to_vec()),
        Some(vec![
            19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0'
        ]),
        "feature assertion: begin_version must publish the exact Tversion"
    );
    assert_eq!(core.submit(&attach), Err(AdmissionError::NotReady));
    let (frame, bytes) = core.front().unwrap();
    core.written(frame, bytes.len()).unwrap();
    let reply = Packet::decode(&[
        19, 0, 0, 0, 101, 255, 255, 0, 16, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
    ])
    .unwrap();
    core.receive(reply).unwrap();
    assert_eq!(core.status(), Status::Ready);
    assert_eq!(core.negotiated_msize(), Some(4096));
    assert!(matches!(core.completion(), Some(Completion::Replied { id: got, .. }) if got == id));
    assert!(core.completion().is_none());
}
