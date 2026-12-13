#[path = "support/records.rs"]
#[allow(dead_code)]
mod fixture;
use ninep_wire::ErrorKind;
use ninep_wire::MAX_FRAME;
use ninep_wire::Message;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use ninep_wire::Writer;

fn stat_length(length: usize) -> Stat {
    let mut stat = fixture::file_stat();
    stat.name = "a".repeat(length - 49);
    stat.uid.clear();
    stat.gid.clear();
    stat.muid.clear();
    stat
}

#[test]
fn data_and_error_frames_accept_exact_fit_and_reject_one_over() {
    let mut request = Request::Write {
        fid: 1,
        offset: u64::MAX,
        data: vec![0; MAX_FRAME - 23],
    };
    let packet = request.to_packet(1).unwrap();
    assert_eq!(packet.encode().unwrap().len(), MAX_FRAME);
    assert_eq!(Request::from_packet(&packet).unwrap(), request);
    if let Request::Write { data, .. } = &mut request {
        data.push(0);
    }
    assert_eq!(
        request.to_packet(1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let mut reply = Reply::Read {
        data: vec![0; MAX_FRAME - 11],
    };
    let packet = reply.to_packet(1).unwrap();
    assert_eq!(packet.encode().unwrap().len(), MAX_FRAME);
    assert_eq!(Reply::from_packet(&packet).unwrap(), reply);
    if let Reply::Read { data } = &mut reply {
        data.push(0);
    }
    assert_eq!(
        reply.to_packet(1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let mut error = Reply::Error {
        ename: "a".repeat(MAX_FRAME - 9),
    };
    let packet = error.to_packet(1).unwrap();
    assert_eq!(packet.encode().unwrap().len(), MAX_FRAME);
    assert_eq!(Reply::from_packet(&packet).unwrap(), error);
    if let Reply::Error { ename } = &mut error {
        ename.push('a');
    }
    assert_eq!(
        error.to_packet(1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Reply::Flush.to_packet(0).unwrap().encode().unwrap().len(),
        7
    );
}

#[test]
fn packet_stat_bounds_are_separate_from_standalone_and_outer_u16_limits() {
    let reply = Reply::Stat {
        stat: stat_length(65_527),
    };
    let packet = reply.to_packet(1).unwrap();
    assert_eq!(packet.encode().unwrap().len(), MAX_FRAME);
    assert_eq!(Reply::from_packet(&packet).unwrap(), reply);
    let request = Request::Wstat {
        fid: 1,
        stat: stat_length(65_523),
    };
    let packet = request.to_packet(1).unwrap();
    assert_eq!(packet.encode().unwrap().len(), MAX_FRAME);
    assert_eq!(Request::from_packet(&packet).unwrap(), request);
    for length in [65_528, 65_535, 65_536, 65_537] {
        let stat = stat_length(length);
        assert_eq!(stat.encode().unwrap().len(), length);
        assert_eq!(
            Reply::Stat { stat }.to_packet(1).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    for length in [65_524, 65_535, 65_536, 65_537] {
        let stat = stat_length(length);
        assert_eq!(stat.encode().unwrap().len(), length);
        assert_eq!(
            Request::Wstat { fid: 1, stat }
                .to_packet(1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[test]
fn each_request_and_reply_string_is_checked_before_legacy_writer() {
    for bad in [
        "bad\0string".to_owned(),
        "a".repeat(65_536),
        "λ".repeat(32_768),
    ] {
        let requests = [
            Request::Version {
                msize: 0,
                version: bad.clone(),
            },
            Request::Auth {
                afid: 0,
                uname: bad.clone(),
                aname: String::new(),
            },
            Request::Auth {
                afid: 0,
                uname: String::new(),
                aname: bad.clone(),
            },
            Request::Attach {
                fid: 0,
                afid: 0,
                uname: bad.clone(),
                aname: String::new(),
            },
            Request::Attach {
                fid: 0,
                afid: 0,
                uname: String::new(),
                aname: bad.clone(),
            },
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec![bad.clone()],
            },
            Request::Create {
                fid: 0,
                name: bad.clone(),
                perm: u32::MAX,
                mode: 255,
            },
        ];
        for request in requests {
            assert_eq!(
                request.to_packet(1).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        for reply in [
            Reply::Version {
                msize: 0,
                version: bad.clone(),
            },
            Reply::Error { ename: bad },
        ] {
            assert_eq!(
                reply.to_packet(1).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
    }
    // Each field fits u16, but their sum cannot fit a packet.
    let auth = Request::Auth {
        afid: 1,
        uname: "a".repeat(40_000),
        aname: "b".repeat(40_000),
    };
    assert_eq!(
        auth.to_packet(1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let walk = Request::Walk {
        fid: 1,
        newfid: 2,
        names: vec!["a".repeat(4_100); 16],
    };
    assert_eq!(
        walk.to_packet(1).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn typed_error_preserves_text_while_legacy_behavior_remains_independent() {
    let text = "界".repeat(129);
    let value = Reply::Error {
        ename: text.clone(),
    };
    assert_eq!(
        Reply::from_packet(&value.to_packet(1).unwrap()).unwrap(),
        value
    );
    let legacy = Packet::error(1, &text);
    assert_eq!(
        ninep_wire::Reader::new(&legacy.data).string().unwrap(),
        "界".repeat(128)
    );
    let unknown = Packet {
        kind: 114,
        tag: 0,
        data: vec![0; MAX_FRAME],
    };
    assert_eq!(Message::decode(&unknown).unwrap(), Message::Unsupported);
    assert_eq!(
        Request::from_packet(&unknown).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let mut legacy_writer = Writer::default();
    legacy_writer.string("\0");
    assert_eq!(legacy_writer.0, [1, 0, 0]);
    assert!(std::panic::catch_unwind(|| Writer::default().string(&"a".repeat(65_536))).is_err());
}
