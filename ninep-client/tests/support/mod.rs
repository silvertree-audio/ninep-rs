#![allow(dead_code)]
use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_client::Status;
use ninep_wire::Packet;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;

pub fn write_one(core: &mut ClientCore) -> Packet {
    let (id, bytes) = core.front().expect("published frame");
    let packet = Packet::decode(bytes).unwrap();
    let count = bytes.len();
    assert_eq!(core.written(id, count).unwrap(), Some(id));
    packet
}
pub fn ready(limits: Limits) -> ClientCore {
    let mut core = ClientCore::new(limits).unwrap();
    core.begin_version(limits.max_frame as u32).unwrap();
    write_one(&mut core);
    core.receive(
        Reply::Version {
            msize: limits.max_frame as u32,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(core.status(), Status::Ready);
    core.completion().unwrap();
    core
}

pub fn qid(path: u64) -> Qid {
    Qid {
        kind: 0x80,
        version: 0x1122_3344,
        path,
    }
}
pub fn roundtrip(core: &mut ClientCore, request: &Request, reply: Reply) -> (RequestId, u16) {
    let id = core.submit(request).unwrap();
    let frame = write_one(core);
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    (id, frame.tag)
}
pub fn attach(core: &mut ClientCore, fid: u32) {
    roundtrip(
        core,
        &Request::Attach {
            fid,
            afid: u32::MAX,
            uname: "user".into(),
            aname: "tree".into(),
        },
        Reply::Attach { qid: qid(10) },
    );
}
