use ninep_server::*;
use ninep_wire::Request;
struct Empty;
impl Backend for Empty {
    type Fid = ();
    type Pending = ();
    fn start(&mut self, _: Context, _: &Request, _: &FidTable<()>) -> Start<(), ()> {
        Start::Ready(Err("unsupported".into()))
    }
    fn poll(&mut self, _: Context, _: &mut ()) -> BackendEvent<()> {
        BackendEvent::Pending
    }
    fn cancel(&mut self, _: Context, _: &mut ()) -> CancelDisposition {
        CancelDisposition::Acknowledged
    }
    fn hard_retire(&mut self, _: (), _: RetireReason) {}
    fn close_fid(&mut self, _: ()) {}
}
#[test]
fn version_response_matches_literal_and_ready_requires_complete_write() {
    let mut server = ServerCore::new(Empty, Limits::default()).unwrap();
    server
        .receive(
            Request::Version {
                msize: 8192,
                version: "9P2000".into(),
            }
            .to_packet(u16::MAX)
            .unwrap(),
        )
        .unwrap();
    assert_eq!(server.status(), Status::VersionPending);
    let (id, bytes) = server
        .front()
        .expect("new feature must produce an actual Rversion");
    assert_eq!(
        bytes,
        [
            19, 0, 0, 0, 101, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0'
        ]
    );
    server.written(id, 1).unwrap();
    assert_eq!(server.status(), Status::VersionPending);
    let (id, bytes) = server.front().unwrap();
    let remaining = bytes.len();
    server.written(id, remaining).unwrap();
    assert_eq!(server.status(), Status::Ready);
    assert_eq!(server.negotiated_msize(), 8192);
}
