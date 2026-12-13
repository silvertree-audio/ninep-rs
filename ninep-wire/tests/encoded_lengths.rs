#[path = "support/records.rs"]
#[allow(dead_code)]
mod fixture;
use ninep_wire::ErrorKind;
use ninep_wire::MAX_FRAME;
use ninep_wire::Reply;
use ninep_wire::Request;

#[test]
fn checked_lengths_match_every_independent_literal_frame() {
    for (request, bytes) in fixture::requests() {
        assert_eq!(request.encoded_len().unwrap(), bytes.len());
    }
    for (reply, bytes) in fixture::replies() {
        assert_eq!(reply.encoded_len().unwrap(), bytes.len());
    }
    assert_eq!(Reply::Flush.encoded_len().unwrap(), 7);
}

#[test]
fn checked_packet_lengths_enforce_the_same_field_and_global_bounds() {
    let mut request = Request::Write {
        fid: 0,
        offset: 0,
        data: vec![0; MAX_FRAME - 23],
    };
    assert_eq!(request.encoded_len().unwrap(), MAX_FRAME);
    if let Request::Write { data, .. } = &mut request {
        data.push(0);
    }
    assert_eq!(
        request.encoded_len().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let reply = Reply::Read {
        data: vec![0; MAX_FRAME - 10],
    };
    assert_eq!(
        reply.encoded_len().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let request = Request::Attach {
        fid: 0,
        afid: u32::MAX,
        uname: "bad\0name".into(),
        aname: String::new(),
    };
    assert_eq!(
        request.encoded_len().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let reply = Reply::Error {
        ename: "bad\0error".into(),
    };
    assert_eq!(
        reply.encoded_len().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn standalone_stat_length_is_distinct_from_an_enclosing_packet() {
    let mut stat = fixture::file_stat();
    assert_eq!(
        stat.encoded_len().unwrap(),
        fixture::bytes(fixture::FILE_STAT).len()
    );
    stat.name = "a".repeat(65_537 - 49);
    stat.uid.clear();
    stat.gid.clear();
    stat.muid.clear();
    assert_eq!(stat.encoded_len().unwrap(), 65_537);
    assert_eq!(
        Reply::Stat { stat: stat.clone() }
            .encoded_len()
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        Request::Wstat { fid: 0, stat }
            .encoded_len()
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}
