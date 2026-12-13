mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use support::*;
fn server() -> ServerCore<HelloBackend> {
    let mut s = ServerCore::new(HelloBackend, Limits::default()).unwrap();
    ready(&mut s, 8192);
    attach(&mut s, 0);
    s
}
fn hello(s: &mut ServerCore<HelloBackend>) {
    assert!(
        matches!(send(s,2,Request::Walk{fid:0,newfid:1,names:vec!["hello".into()]}),Reply::Walk{qids} if qids.len()==1&&qids[0].path==1)
    );
    assert!(matches!(
        send(s, 3, Request::Open { fid: 1, mode: 0 }),
        Reply::Open { iounit: 0, .. }
    ));
}
fn literal(text: &str) -> Vec<u8> {
    let text: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}
#[test]
fn hello_is_exact_bytes_offsets_and_complete_stat() {
    let mut s = server();
    hello(&mut s);
    assert_eq!(
        send(
            &mut s,
            4,
            Request::Read {
                fid: 1,
                offset: 0,
                count: u32::MAX
            }
        ),
        Reply::Read {
            data: b"hello world\n".to_vec()
        }
    );
    assert_eq!(
        send(
            &mut s,
            5,
            Request::Read {
                fid: 1,
                offset: 6,
                count: 5
            }
        ),
        Reply::Read {
            data: b"world".to_vec()
        }
    );
    assert_eq!(
        send(
            &mut s,
            6,
            Request::Read {
                fid: 1,
                offset: u64::MAX,
                count: 1
            }
        ),
        Reply::Read { data: vec![] }
    );
    let Reply::Stat { stat } = send(&mut s, 7, Request::Stat { fid: 1 }) else {
        panic!()
    };
    assert_eq!(stat.length, 12);
    assert_eq!(stat.mode, 0o444);
    assert_eq!(stat.name, "hello");
    assert_eq!(stat.uid, "none");
    assert_eq!(stat.qid.path, 1);
}
#[test]
fn directory_matches_literal_full_record_and_never_splits() {
    let mut s = server();
    assert!(matches!(
        send(&mut s, 2, Request::Open { fid: 0, mode: 0 }),
        Reply::Open { .. }
    ));
    let expected = literal(
        "3c00 0000 00000000 00 00000000 0100000000000000 24010000 00000000 00000000 0c00000000000000 050068656c6c6f 04006e6f6e65 04006e6f6e65 0000",
    );
    assert_eq!(expected.len(), 62);
    assert_eq!(
        send(
            &mut s,
            3,
            Request::Read {
                fid: 0,
                offset: 0,
                count: 61
            }
        ),
        Reply::Read { data: vec![] }
    );
    assert_eq!(
        send(
            &mut s,
            4,
            Request::Read {
                fid: 0,
                offset: 0,
                count: 62
            }
        ),
        Reply::Read {
            data: expected.clone()
        }
    );
    assert_eq!(Stat::from_bytes(&expected).unwrap().length, 12);
    assert_eq!(
        send(
            &mut s,
            5,
            Request::Read {
                fid: 0,
                offset: 62,
                count: 62
            }
        ),
        Reply::Read { data: vec![] }
    );
    assert!(matches!(
        send(
            &mut s,
            6,
            Request::Read {
                fid: 0,
                offset: 1,
                count: 62
            }
        ),
        Reply::Error { .. }
    ));
}
#[test]
fn noauth_readonly_remove_error_retires_and_partial_walk_preserves() {
    let mut s = server();
    assert!(matches!(
        send(
            &mut s,
            2,
            Request::Auth {
                afid: 9,
                uname: "x".into(),
                aname: "".into()
            }
        ),
        Reply::Error { .. }
    ));
    assert!(s.fids().get(9).is_none());
    let q = send(
        &mut s,
        3,
        Request::Walk {
            fid: 0,
            newfid: 1,
            names: vec!["hello".into(), "absent".into()],
        },
    );
    assert!(matches!(q,Reply::Walk{qids}if qids.len()==1));
    assert!(s.fids().get(1).is_none());
    hello(&mut s);
    assert!(matches!(
        send(
            &mut s,
            8,
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![0, 255]
            }
        ),
        Reply::Error { .. }
    ));
    assert!(s.fids().get(1).is_some());
    assert!(matches!(
        send(&mut s, 9, Request::Remove { fid: 1 }),
        Reply::Error { .. }
    ));
    assert!(s.fids().get(1).is_none());
}
#[test]
fn self_unknown_flush_and_unknown_version_drain() {
    let mut s = server();
    assert_eq!(
        send(&mut s, 10, Request::Flush { oldtag: 10 }),
        Reply::Flush
    );
    assert_eq!(
        send(&mut s, 11, Request::Flush { oldtag: 300 }),
        Reply::Flush
    );
    s.receive(
        Request::Version {
            msize: 256,
            version: "9P2000.u".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(s.status(), Status::ClosingVersion);
    assert_eq!(
        take(&mut s).unwrap().1,
        Reply::Version {
            msize: 256,
            version: "unknown".into()
        }
    );
    assert!(matches!(s.status(), Status::Closed(_)));
    assert!(s.front().is_none());
}
