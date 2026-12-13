#[path = "support/records.rs"]
#[allow(dead_code)]
mod fixture;
use ninep_wire::ErrorKind;
use ninep_wire::MAX_FRAME;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use std::fmt::Debug;

fn invalid_data<T: Debug>(result: ninep_wire::Result<T>) {
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
}

#[test]
fn typed_decoders_reject_every_body_truncation_and_extra_byte() {
    for (_, bytes) in fixture::requests() {
        let packet = Packet::decode(&bytes).unwrap();
        for length in 0..packet.data.len() {
            let mut truncated = packet.clone();
            truncated.data.truncate(length);
            invalid_data(Request::from_packet(&truncated));
        }
        let mut extra = packet;
        extra.data.push(0);
        invalid_data(Request::from_packet(&extra));
    }
    for (_, bytes) in fixture::replies() {
        let packet = Packet::decode(&bytes).unwrap();
        for length in 0..packet.data.len() {
            let mut truncated = packet.clone();
            truncated.data.truncate(length);
            invalid_data(Reply::from_packet(&truncated));
        }
        let mut extra = packet;
        extra.data.push(0);
        invalid_data(Reply::from_packet(&extra));
    }
}

#[test]
fn wrong_directions_reserved_extensions_unknown_and_oversized_packets_fail() {
    for (_, bytes) in fixture::requests() {
        invalid_data(Reply::from_packet(&Packet::decode(&bytes).unwrap()));
    }
    for (_, bytes) in fixture::replies() {
        invalid_data(Request::from_packet(&Packet::decode(&bytes).unwrap()));
    }
    for kind in [0, 98, 99, 106, 128, 255] {
        let packet = Packet {
            kind,
            tag: 1,
            data: vec![],
        };
        invalid_data(Request::from_packet(&packet));
        invalid_data(Reply::from_packet(&packet));
    }
    for kind in [100, 101, 116, 117] {
        let packet = Packet {
            kind,
            tag: 1,
            data: vec![0; MAX_FRAME - 6],
        };
        invalid_data(Request::from_packet(&packet));
        invalid_data(Reply::from_packet(&packet));
    }
}

#[test]
fn string_decode_checks_utf8_nul_and_counts_without_filesystem_policy() {
    let base = Packet::decode(&fixture::requests()[0].1).unwrap();
    for byte in [0, 255] {
        let mut bad = base.clone();
        bad.data[6] = byte;
        invalid_data(Request::from_packet(&bad));
        bad.kind = 101;
        invalid_data(Reply::from_packet(&bad));
    }
    let mut bad = base;
    bad.data[4..6].copy_from_slice(&u16::MAX.to_le_bytes());
    invalid_data(Request::from_packet(&bad));
    let opaque = Request::Attach {
        fid: 0,
        afid: u32::MAX,
        uname: String::new(),
        aname: "/arbitrary/context".into(),
    };
    assert_eq!(
        Request::from_packet(&opaque.to_packet(u16::MAX).unwrap()).unwrap(),
        opaque
    );
    let version = Request::Version {
        msize: 0,
        version: "opaque-version".into(),
    };
    assert_eq!(
        Request::from_packet(&version.to_packet(9).unwrap()).unwrap(),
        version
    );
}

#[test]
fn every_top_level_string_field_rejects_bad_bytes_and_bad_counts() {
    // Offsets are body offsets in the independent fixed-byte fixtures.
    for (kind, offsets) in [
        (100, vec![4]),
        (102, vec![4, 8]),
        (104, vec![8, 12]),
        (110, vec![10, 14]),
        (114, vec![4]),
        (101, vec![4]),
        (107, vec![0]),
    ] {
        let bytes = fixture::requests()
            .into_iter()
            .map(|(_, bytes)| bytes)
            .chain(fixture::replies().into_iter().map(|(_, bytes)| bytes))
            .find(|bytes| bytes[4] == kind)
            .unwrap();
        let packet = Packet::decode(&bytes).unwrap();
        for offset in offsets {
            for byte in [0, 255] {
                let mut bad = packet.clone();
                bad.data[offset + 2] = byte;
                if kind % 2 == 0 {
                    invalid_data(Request::from_packet(&bad));
                } else {
                    invalid_data(Reply::from_packet(&bad));
                }
            }
            for count in [0u16, u16::MAX] {
                let mut bad = packet.clone();
                bad.data[offset..offset + 2].copy_from_slice(&count.to_le_bytes());
                if kind % 2 == 0 {
                    invalid_data(Request::from_packet(&bad));
                } else {
                    invalid_data(Reply::from_packet(&bad));
                }
            }
        }
    }
}

#[test]
fn counted_data_mismatches_are_rejected_in_each_direction() {
    let write = fixture::requests()
        .into_iter()
        .find(|(_, b)| b[4] == 118)
        .unwrap()
        .1;
    let read = fixture::replies()
        .into_iter()
        .find(|(_, b)| b[4] == 117)
        .unwrap()
        .1;
    for count in [2u32, 4, u32::MAX] {
        let mut packet = Packet::decode(&write).unwrap();
        packet.data[12..16].copy_from_slice(&count.to_le_bytes());
        invalid_data(Request::from_packet(&packet));
        let mut packet = Packet::decode(&read).unwrap();
        packet.data[..4].copy_from_slice(&count.to_le_bytes());
        invalid_data(Reply::from_packet(&packet));
    }
}

#[test]
fn stat_inner_and_outer_counts_are_independently_exact() {
    let wstat = fixture::requests()
        .into_iter()
        .find(|(_, b)| b[4] == 126)
        .unwrap()
        .1;
    let stat = fixture::replies()
        .into_iter()
        .find(|(_, b)| b[4] == 125)
        .unwrap()
        .1;
    for count in [52u16, 54] {
        let mut packet = Packet::decode(&wstat).unwrap();
        packet.data[4..6].copy_from_slice(&count.to_le_bytes());
        invalid_data(Request::from_packet(&packet));
        let mut packet = Packet::decode(&stat).unwrap();
        packet.data[..2].copy_from_slice(&count.to_le_bytes());
        invalid_data(Reply::from_packet(&packet));
    }
    for count in [50u16, 52] {
        let mut packet = Packet::decode(&wstat).unwrap();
        packet.data[6..8].copy_from_slice(&count.to_le_bytes());
        invalid_data(Request::from_packet(&packet));
        let mut packet = Packet::decode(&stat).unwrap();
        packet.data[2..4].copy_from_slice(&count.to_le_bytes());
        invalid_data(Reply::from_packet(&packet));
    }
}

#[test]
fn walk_count_zero_and_sixteen_are_legal_but_seventeen_is_not() {
    for count in [0, 16] {
        let request = Request::Walk {
            fid: 1,
            newfid: 2,
            names: vec!["λ".into(); count],
        };
        assert_eq!(
            Request::from_packet(&request.to_packet(0).unwrap()).unwrap(),
            request
        );
        let reply = Reply::Walk {
            qids: vec![fixture::qid(); count],
        };
        assert_eq!(
            Reply::from_packet(&reply.to_packet(0).unwrap()).unwrap(),
            reply
        );
    }
    let request = Request::Walk {
        fid: 1,
        newfid: 2,
        names: vec![String::new(); 17],
    };
    assert_eq!(
        request.to_packet(0).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let reply = Reply::Walk {
        qids: vec![fixture::qid(); 17],
    };
    assert_eq!(
        reply.to_packet(0).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let mut request = Packet {
        kind: 110,
        tag: 1,
        data: vec![0; 10 + 34],
    };
    request.data[8..10].copy_from_slice(&17u16.to_le_bytes());
    invalid_data(Request::from_packet(&request));
    let mut reply = Packet {
        kind: 111,
        tag: 1,
        data: vec![0; 2 + 17 * 13],
    };
    reply.data[..2].copy_from_slice(&17u16.to_le_bytes());
    invalid_data(Reply::from_packet(&reply));
}
