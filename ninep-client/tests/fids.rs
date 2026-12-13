mod support;
use ninep_client::AdmissionError;
use ninep_client::Completion;
use ninep_client::FidState;
use ninep_client::Limits;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use support::*;

#[test]
fn attach_publishes_caller_context_and_preserves_complete_qid() {
    let mut core = ready(Limits::default());
    let request = Request::Attach {
        fid: 42,
        afid: u32::MAX,
        uname: "guest".into(),
        aname: "namespace".into(),
    };
    let admitted = core.submit(&request);
    assert!(
        admitted.is_ok(),
        "feature assertion: caller-selected attach must be admitted: {admitted:?}"
    );
    let id = admitted.unwrap();
    assert_eq!(core.fid(42).unwrap().state, FidState::Reserved);
    assert_eq!(
        core.front().unwrap().1,
        [
            33, 0, 0, 0, 104, 0, 0, 42, 0, 0, 0, 255, 255, 255, 255, 5, 0, b'g', b'u', b'e', b's',
            b't', 9, 0, b'n', b'a', b'm', b'e', b's', b'p', b'a', b'c', b'e'
        ]
    );
    let frame = write_one(&mut core);
    let reply = Reply::Attach {
        qid: qid(0x0102_0304_0506_0708),
    };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    let info = core.fid(42).unwrap();
    assert_eq!(info.state, FidState::Unopened);
    assert_eq!(info.qid, Some(qid(0x0102_0304_0506_0708)));
    assert!(!info.busy);
}

#[test]
fn auth_file_supports_io_without_open_and_attach_borrows_the_auth_identity() {
    let mut core = ready(Limits::default());
    roundtrip(
        &mut core,
        &Request::Auth {
            afid: 9,
            uname: "auth-user".into(),
            aname: "auth-tree".into(),
        },
        Reply::Auth { aqid: qid(90) },
    );
    assert_eq!(core.fid(9).unwrap().state, FidState::AuthFile);
    roundtrip(
        &mut core,
        &Request::Read {
            fid: 9,
            offset: 0,
            count: 1024,
        },
        Reply::Read {
            data: vec![0, 255, 128],
        },
    );
    roundtrip(
        &mut core,
        &Request::Write {
            fid: 9,
            offset: 0,
            data: vec![255, 0],
        },
        Reply::Write { count: 1 },
    );
    assert_eq!(
        core.submit(&Request::Open { fid: 9, mode: 2 }),
        Err(AdmissionError::InvalidFidState)
    );
    let id = core
        .submit(&Request::Attach {
            fid: 10,
            afid: 9,
            uname: "other".into(),
            aname: "context".into(),
        })
        .unwrap();
    assert_eq!(core.fid(9).unwrap().active_uses, 1);
    assert_eq!(
        core.submit(&Request::Clunk { fid: 9 }),
        Err(AdmissionError::FidBusy)
    );
    let frame = write_one(&mut core);
    let reply = Reply::Attach { qid: qid(100) };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert_eq!(core.fid(9).unwrap().active_uses, 0);
    assert_eq!(core.fid(10).unwrap().state, FidState::Unopened);
}

#[test]
fn zero_full_and_partial_walks_preserve_the_required_source_and_target_states() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![],
        },
        Reply::Walk { qids: vec![] },
    );
    assert_eq!(core.fid(2).unwrap().qid, Some(qid(10)));
    let names = vec!["one".into(), "two".into()];
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 3,
            names: names.clone(),
        },
        Reply::Walk {
            qids: vec![qid(11)],
        },
    );
    assert!(core.fid(3).is_none());
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(10)));
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 1,
            names: names.clone(),
        },
        Reply::Walk {
            qids: vec![qid(12)],
        },
    );
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(10)));
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 1,
            names,
        },
        Reply::Walk {
            qids: vec![qid(12), qid(13)],
        },
    );
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(13)));
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(14),
            iounit: 17,
        },
    );
    assert_eq!(core.fid(1).unwrap().iounit, 17);
    assert_eq!(core.fid(1).unwrap().qid, Some(qid(14)));
    assert_eq!(
        core.submit(&Request::Walk {
            fid: 1,
            newfid: 4,
            names: vec![]
        }),
        Err(AdmissionError::InvalidFidState)
    );
}

#[test]
fn errors_preserve_live_fids_except_clunk_and_remove_which_retire_even_on_error() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 0 },
        Reply::Error {
            ename: "denied".into(),
        },
    );
    assert_eq!(core.fid(1).unwrap().state, FidState::Unopened);
    roundtrip(
        &mut core,
        &Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec!["missing".into()],
        },
        Reply::Error {
            ename: "missing".into(),
        },
    );
    assert!(core.fid(2).is_none());
    for request in [Request::Clunk { fid: 1 }, Request::Remove { fid: 1 }] {
        let id = core.submit(&request).unwrap();
        assert_eq!(core.fid(1).unwrap().state, FidState::Retiring);
        let frame = write_one(&mut core);
        let reply = Reply::Error {
            ename: "remote retirement error".into(),
        };
        core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
        assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
        assert!(core.fid(1).is_none());
        attach(&mut core, 1);
    }
}

#[test]
fn concurrent_device_reads_and_write_progress_without_blanket_fid_locking() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(20),
            iounit: 0,
        },
    );
    let first = core
        .submit(&Request::Read {
            fid: 1,
            offset: 0,
            count: 8,
        })
        .unwrap();
    let a = write_one(&mut core);
    let second = core
        .submit(&Request::Read {
            fid: 1,
            offset: 8,
            count: 8,
        })
        .unwrap();
    let b = write_one(&mut core);
    let write = core
        .submit(&Request::Write {
            fid: 1,
            offset: 0,
            data: vec![1, 2, 3],
        })
        .unwrap();
    let c = write_one(&mut core);
    assert_eq!(core.fid(1).unwrap().active_uses, 3);
    assert_eq!(
        core.submit(&Request::Clunk { fid: 1 }),
        Err(AdmissionError::FidBusy)
    );
    for (id, tag, reply) in [
        (second, b.tag, Reply::Read { data: vec![8] }),
        (write, c.tag, Reply::Write { count: 2 }),
        (first, a.tag, Reply::Read { data: vec![0, 255] }),
    ] {
        core.receive(reply.to_packet(tag).unwrap()).unwrap();
        assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    }
    assert_eq!(core.fid(1).unwrap().active_uses, 0);
    roundtrip(&mut core, &Request::Clunk { fid: 1 }, Reply::Clunk);
    assert!(core.fid(1).is_none());
}

#[test]
fn create_stat_wstat_and_remove_preserve_all_typed_metadata() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Create {
            fid: 1,
            name: "file".into(),
            perm: 0x8765_4321,
            mode: 2,
        },
        Reply::Create {
            qid: qid(u64::MAX),
            iounit: u32::MAX,
        },
    );
    assert_eq!(core.fid(1).unwrap().state, FidState::Opened);
    assert_eq!(core.fid(1).unwrap().iounit, u32::MAX);
    let stat = Stat {
        kind: u16::MAX,
        dev: u32::MAX,
        qid: qid(u64::MAX),
        mode: 0xfeed_beef,
        atime: 17,
        mtime: 18,
        length: u64::MAX,
        name: "λ".into(),
        uid: "owner".into(),
        gid: "group".into(),
        muid: "writer".into(),
    };
    roundtrip(
        &mut core,
        &Request::Stat { fid: 1 },
        Reply::Stat { stat: stat.clone() },
    );
    roundtrip(&mut core, &Request::Wstat { fid: 1, stat }, Reply::Wstat);
    roundtrip(&mut core, &Request::Remove { fid: 1 }, Reply::Remove);
    assert!(core.fid(1).is_none());
}

#[test]
fn local_fid_and_encoding_rejections_are_failure_atomic() {
    let mut core = ready(Limits::default());
    let before = core.usage();
    for request in [
        Request::Attach {
            fid: u32::MAX,
            afid: u32::MAX,
            uname: "user".into(),
            aname: "".into(),
        },
        Request::Attach {
            fid: 1,
            afid: u32::MAX,
            uname: "bad\0user".into(),
            aname: "".into(),
        },
        Request::Read {
            fid: 99,
            offset: 0,
            count: 1,
        },
        Request::Flush { oldtag: 0 },
        Request::Version {
            msize: 4096,
            version: "9P2000".into(),
        },
    ] {
        assert!(core.submit(&request).is_err());
        assert_eq!(core.usage(), before);
        assert!(core.front().is_none());
    }
    attach(&mut core, 1);
    let before = core.usage();
    assert_eq!(
        core.submit(&Request::Attach {
            fid: 1,
            afid: u32::MAX,
            uname: "user".into(),
            aname: "".into()
        }),
        Err(AdmissionError::FidInUse)
    );
    assert_eq!(core.usage(), before);
}
