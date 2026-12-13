use p9_server::Backend;
use p9_server::ServerCore;
use p9_server::Status;
use p9_wire::Packet;
use p9_wire::Reply;
use p9_wire::Request;
pub fn take<B: Backend>(server: &mut ServerCore<B>) -> Option<(u16, Reply)> {
    let (id, bytes) = server.front()?;
    let bytes = bytes.to_vec();
    let len = bytes.len();
    let packet = Packet::decode(&bytes).unwrap();
    server.written(id, len).unwrap();
    Some((packet.tag, Reply::from_packet(&packet).unwrap()))
}
pub fn send<B: Backend>(server: &mut ServerCore<B>, tag: u16, request: Request) -> Reply {
    server.receive(request.to_packet(tag).unwrap()).unwrap();
    let (got, reply) = take(server).expect("immediate backend reply");
    assert_eq!(got, tag);
    reply
}
pub fn ready<B: Backend>(server: &mut ServerCore<B>, msize: u32) {
    assert_eq!(
        send(
            server,
            u16::MAX,
            Request::Version {
                msize,
                version: "9P2000".into()
            }
        ),
        Reply::Version {
            msize,
            version: "9P2000".into()
        }
    );
    assert_eq!(server.status(), Status::Ready);
}
pub fn attach<B: Backend>(server: &mut ServerCore<B>, fid: u32) {
    assert!(matches!(
        send(
            server,
            1,
            Request::Attach {
                fid,
                afid: u32::MAX,
                uname: "independent-user".into(),
                aname: String::new()
            }
        ),
        Reply::Attach { .. }
    ));
}
