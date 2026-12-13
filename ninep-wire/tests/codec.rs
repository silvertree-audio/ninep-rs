use ninep_wire::*;
#[test]
fn version_matches_9p2000_little_endian_record() {
    let bytes = vec![
        19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
    ];
    let packet = Packet::decode(&bytes).unwrap();
    assert_eq!(packet.encode().unwrap(), bytes);
    assert_eq!(
        Message::decode(&packet).unwrap(),
        Message::Version {
            msize: 8192,
            version: "9P2000".into()
        }
    );
}
#[test]
fn malformed_lengths_utf8_and_excess_walk_are_rejected() {
    assert!(Packet::decode(&[7, 0, 0, 0, 100, 0]).is_err());
    let mut packet = Packet {
        kind: 100,
        tag: 1,
        data: vec![0, 32, 0, 0, 1, 0, 255],
    };
    assert!(Message::decode(&packet).is_err());
    packet.kind = 110;
    packet.data = vec![0; 8];
    packet.data.extend(17u16.to_le_bytes());
    assert!(Message::decode(&packet).is_err());
    packet.data = vec![0; MAX_FRAME];
    assert!(packet.encode().is_err());
}

#[test]
fn caller_owned_encoding_matches_allocating_encoding_and_checks_capacity_first() {
    for packet in [
        Reply::Flush.to_packet(0xff00).unwrap(),
        Reply::Read {
            data: vec![0, 128, 255],
        }
        .to_packet(4)
        .unwrap(),
    ] {
        let expected = packet.encode().unwrap();
        let mut output = vec![0xa5; expected.len() + 1];
        assert!(
            packet
                .encode_into(&mut output[..expected.len() - 1])
                .is_err()
        );
        assert!(output.iter().all(|byte| *byte == 0xa5));
        assert_eq!(packet.encode_into(&mut output).unwrap(), expected.len());
        assert_eq!(&output[..expected.len()], expected);
        assert_eq!(output[expected.len()], 0xa5);
    }
}
