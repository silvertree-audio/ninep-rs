mod support;
use ninep_client::AdmissionError;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::ProtocolError;
use ninep_client::Status;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use support::*;

#[test]
fn tread_count_may_exceed_frame_capacity_and_short_reads_are_returned_without_retry() {
    let mut core = ready(Limits {
        max_frame: 256,
        ..Limits::default()
    });
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(20),
            iounit: 0,
        },
    );
    let request = Request::Read {
        fid: 1,
        offset: u64::MAX,
        count: u32::MAX,
    };
    let id = core.submit(&request).unwrap();
    let frame = write_one(&mut core);
    assert_eq!(frame.encode().unwrap().len(), 23);
    let reply = Reply::Read {
        data: vec![0xa5; 245],
    };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert!(core.front().is_none());
    roundtrip(&mut core, &request, Reply::Read { data: vec![] });
    assert!(core.front().is_none());
}

#[test]
fn nonzero_iounit_is_an_explicit_conservative_client_atomic_io_policy() {
    let mut core = ready(Limits {
        max_frame: 256,
        ..Limits::default()
    });
    attach(&mut core, 1);
    roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: qid(20),
            iounit: 2,
        },
    );
    let before = core.usage();
    for request in [
        Request::Read {
            fid: 1,
            offset: 0,
            count: 3,
        },
        Request::Write {
            fid: 1,
            offset: 0,
            data: vec![0; 3],
        },
    ] {
        assert_eq!(core.submit(&request), Err(AdmissionError::Iounit));
        assert_eq!(core.usage(), before);
    }
    roundtrip(
        &mut core,
        &Request::Read {
            fid: 1,
            offset: 0,
            count: 2,
        },
        Reply::Read { data: vec![1] },
    );
    roundtrip(
        &mut core,
        &Request::Write {
            fid: 1,
            offset: 0,
            data: vec![1, 2],
        },
        Reply::Write { count: 0 },
    );
}

#[test]
fn mismatched_kind_count_and_malformed_direct_packets_retire_the_connection() {
    for (request, reply, expected) in [
        (
            Request::Read {
                fid: 1,
                offset: 0,
                count: 1,
            },
            Reply::Read { data: vec![1, 2] },
            ProtocolError::Count,
        ),
        (
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![1],
            },
            Reply::Write { count: 2 },
            ProtocolError::Count,
        ),
        (
            Request::Stat { fid: 1 },
            Reply::Clunk,
            ProtocolError::WrongKind,
        ),
    ] {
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
        let id = core.submit(&request).unwrap();
        let frame = write_one(&mut core);
        assert_eq!(
            core.receive(reply.to_packet(frame.tag).unwrap()),
            Err(expected)
        );
        assert_eq!(core.status(), Status::Closed);
        assert_eq!(core.close_reason(), Some(CloseReason::Protocol(expected)));
        assert!(matches!(core.completion(), Some(Completion::Failed { id: got, .. }) if got == id));
        assert!(core.fid(1).is_none());
        assert!(core.front().is_none());
    }
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    core.submit(&Request::Stat { fid: 1 }).unwrap();
    let frame = write_one(&mut core);
    assert_eq!(
        core.receive(Packet {
            kind: 125,
            tag: frame.tag,
            data: vec![0]
        }),
        Err(ProtocolError::Malformed)
    );
}

#[test]
fn excessive_walk_qids_and_oversized_peer_frames_fail_before_fid_adoption() {
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    core.submit(&Request::Walk {
        fid: 1,
        newfid: 2,
        names: vec!["one".into()],
    })
    .unwrap();
    let frame = write_one(&mut core);
    assert_eq!(
        core.receive(
            Reply::Walk {
                qids: vec![qid(2), qid(3)]
            }
            .to_packet(frame.tag)
            .unwrap()
        ),
        Err(ProtocolError::Count)
    );
    assert!(core.fid(2).is_none());
    let mut core = ready(Limits {
        max_frame: 256,
        ..Limits::default()
    });
    attach(&mut core, 1);
    core.submit(&Request::Stat { fid: 1 }).unwrap();
    let frame = write_one(&mut core);
    assert_eq!(
        core.receive(Packet {
            kind: 107,
            tag: frame.tag,
            data: vec![0; 250]
        }),
        Err(ProtocolError::Size)
    );
}

#[test]
fn free_and_duplicate_quarantined_tags_are_detected_without_inventing_wire_generations() {
    let mut core = ready(Limits::default());
    assert_eq!(
        core.receive(Reply::Clunk.to_packet(7).unwrap()),
        Err(ProtocolError::FreeTag)
    );
    let mut core = ready(Limits::default());
    attach(&mut core, 1);
    let id = core.submit(&Request::Stat { fid: 1 }).unwrap();
    let old = write_one(&mut core);
    core.cancel(id).unwrap();
    let reply = Reply::Error {
        ename: "normal original".into(),
    }
    .to_packet(old.tag)
    .unwrap();
    core.receive(reply.clone()).unwrap();
    assert_eq!(core.receive(reply), Err(ProtocolError::DuplicateReply));
    assert!(core.front().is_none());
}

#[test]
fn full_walk_heap_capacity_remains_inside_minimum_frame_reservation() {
    let mut core = ready(Limits {
        max_frame: 256,
        ..Limits::default()
    });
    attach(&mut core, 1);
    let id = core
        .submit(&Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec![String::new(); 16],
        })
        .unwrap();
    let frame = write_one(&mut core);
    let reply = Reply::Walk {
        qids: (0..16).map(qid).collect(),
    };
    core.receive(reply.to_packet(frame.tag).unwrap()).unwrap();
    assert_eq!(
        core.usage().completion_bytes,
        16 * std::mem::size_of::<ninep_wire::Qid>()
    );
    assert_eq!(core.completion(), Some(Completion::Replied { id, reply }));
    assert_eq!(core.usage().completion_bytes, 0);
}
