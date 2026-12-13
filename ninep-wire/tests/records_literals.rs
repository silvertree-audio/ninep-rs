#[path = "support/records.rs"]
mod fixture;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

#[test]
fn independent_vectors_have_exact_framing_and_stat_lengths() {
    let requests = fixture::requests();
    let replies = fixture::replies();
    assert_eq!(requests.len(), 13);
    assert_eq!(replies.len(), 14);
    for bytes in requests
        .into_iter()
        .map(|(_, b)| b)
        .chain(replies.into_iter().map(|(_, b)| b))
    {
        let packet = Packet::decode(&bytes).unwrap();
        assert_eq!(packet.tag, 0x2211);
        assert_eq!(packet.encode().unwrap(), bytes);
    }
    for text in [fixture::FILE_STAT, fixture::DIR_STAT] {
        let bytes = fixture::bytes(text);
        assert_eq!(bytes.len(), 53);
        assert_eq!(u16::from_le_bytes([bytes[0], bytes[1]]) as usize, 51);
    }
}

#[test]
fn all_requests_match_independent_full_packet_bytes() {
    for (value, bytes) in fixture::requests() {
        let packet = Packet::decode(&bytes).unwrap();
        assert_eq!(Request::from_packet(&packet).unwrap(), value);
        assert_eq!(value.to_packet(0x2211).unwrap().encode().unwrap(), bytes);
    }
}

#[test]
fn all_replies_match_independent_full_packet_bytes() {
    for (value, bytes) in fixture::replies() {
        let packet = Packet::decode(&bytes).unwrap();
        assert_eq!(Reply::from_packet(&packet).unwrap(), value);
        assert_eq!(value.to_packet(0x2211).unwrap().encode().unwrap(), bytes);
    }
}

#[test]
fn full_file_and_directory_stats_match_independent_records() {
    for (value, text) in [
        (fixture::file_stat(), fixture::FILE_STAT),
        (fixture::directory_stat(), fixture::DIR_STAT),
    ] {
        let bytes = fixture::bytes(text);
        assert_eq!(Stat::from_bytes(&bytes).unwrap(), value);
        assert_eq!(value.encode().unwrap(), bytes);
    }
}
