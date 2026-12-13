use ninep_transport::Error;
use ninep_transport::FrameDecoder;
use ninep_wire::Packet;

const VERSION: [u8; 19] = [
    19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
];
const EMPTY: [u8; 7] = [7, 0, 0, 0, 109, 52, 18];
fn expected() -> Packet {
    Packet {
        kind: 100,
        tag: u16::MAX,
        data: vec![0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0'],
    }
}

#[test]
fn literal_frame_and_every_split_transfer_exactly_one_packet() {
    for split in 0..=VERSION.len() {
        let mut decoder = FrameDecoder::new(19).unwrap();
        let first = decoder.feed(&VERSION[..split]).unwrap();
        assert_eq!(first.consumed, split, "feature assertion: split={split}");
        if split == VERSION.len() {
            assert_eq!(first.packet, Some(expected()));
            assert_eq!(decoder.feed(&[]).unwrap().packet, None);
        } else {
            assert_eq!(first.packet, None);
            let second = decoder.feed(&VERSION[split..]).unwrap();
            assert_eq!(second.consumed, VERSION.len() - split);
            assert_eq!(second.packet, Some(expected()));
        }
        assert_eq!(decoder.buffered_bytes(), 0);
        assert_eq!(
            decoder.allocated_bytes(),
            0,
            "transferred Packet must own its storage"
        );
    }
}

#[test]
fn coalesced_input_stops_without_retaining_the_following_frame() {
    let input = [VERSION.as_slice(), EMPTY.as_slice(), VERSION.as_slice()].concat();
    let mut decoder = FrameDecoder::new(19).unwrap();
    let first = decoder.feed(&input).unwrap();
    assert_eq!(first.consumed, 19);
    assert_eq!(first.packet, Some(expected()));
    assert_eq!(decoder.buffered_bytes(), 0);
    assert_eq!(decoder.allocated_bytes(), 0);
    let second = decoder.feed(&input[first.consumed..]).unwrap();
    assert_eq!(second.consumed, 7);
    assert_eq!(
        second.packet,
        Some(Packet {
            kind: 109,
            tag: 0x1234,
            data: vec![]
        })
    );
    let third = decoder
        .feed(&input[first.consumed + second.consumed..])
        .unwrap();
    assert_eq!(third.packet, Some(expected()));
}

#[test]
fn byte_fragments_report_buffered_and_allocated_storage_bounds() {
    let mut decoder = FrameDecoder::new(19).unwrap();
    for (index, byte) in VERSION.iter().enumerate() {
        let result = decoder.feed(&[*byte]).unwrap();
        assert_eq!(result.consumed, 1);
        assert!(decoder.allocated_bytes() <= 12);
        if index < 3 {
            assert_eq!(decoder.allocated_bytes(), 0);
        }
        if index == 18 {
            assert_eq!(result.packet, Some(expected()));
            assert_eq!(decoder.buffered_bytes(), 0);
            assert_eq!(decoder.allocated_bytes(), 0);
        } else {
            assert_eq!(result.packet, None);
            assert_eq!(decoder.buffered_bytes(), index + 1);
        }
    }
}

#[test]
fn bad_header_consumes_only_its_prefix_and_permanently_poisons() {
    for size in [0u32, 1, 6, 20, u32::MAX] {
        let mut input = vec![0; 1_048_576];
        input[..4].copy_from_slice(&size.to_le_bytes());
        let mut decoder = FrameDecoder::new(19).unwrap();
        let error = decoder.feed(&input).unwrap_err();
        assert_eq!(error.consumed, 4);
        assert!(matches!(
            error.reason,
            Error::InvalidFrame { .. } | Error::FrameTooLarge { .. }
        ));
        assert!(decoder.is_poisoned());
        assert_eq!(decoder.allocated_bytes(), 0);
        let poisoned = decoder.feed(&VERSION).unwrap_err();
        assert_eq!((poisoned.consumed, poisoned.reason), (0, Error::Poisoned));
        assert_eq!(decoder.set_max_frame(19), Err(Error::Poisoned));
    }
}

#[test]
fn fragmented_bad_header_reports_only_newly_consumed_bytes() {
    let mut decoder = FrameDecoder::new(19).unwrap();
    assert_eq!(decoder.feed(&[20]).unwrap().consumed, 1);
    let error = decoder.feed(&[0, 0, 0, 100, 1, 2]).unwrap_err();
    assert_eq!(error.consumed, 3);
    assert_eq!(decoder.allocated_bytes(), 0);
}

#[test]
fn limits_change_only_while_idle_and_invalid_configuration_is_atomic() {
    for invalid in [0, 6, ninep_wire::MAX_FRAME + 1, usize::MAX] {
        assert!(FrameDecoder::new(invalid).is_err());
    }
    for prefix in [1, 4, 7, 18] {
        let mut decoder = FrameDecoder::new(19).unwrap();
        decoder.feed(&VERSION[..prefix]).unwrap();
        assert_eq!(decoder.set_max_frame(7), Err(Error::PartialFrame));
        assert_eq!(decoder.max_frame(), 19);
        assert_eq!(
            decoder.feed(&VERSION[prefix..]).unwrap().packet,
            Some(expected())
        );
        assert_eq!(decoder.set_max_frame(7), Ok(()));
        assert_eq!(decoder.set_max_frame(6), Err(Error::InvalidLimit));
        assert_eq!(decoder.max_frame(), 7);
        assert_eq!(decoder.feed(&EMPTY).unwrap().consumed, 7);
        assert!(decoder.feed(&VERSION).is_err());
    }
}

#[test]
fn absolute_maximum_and_smallest_frame_are_accepted_exactly() {
    let mut bytes = vec![0xa5; ninep_wire::MAX_FRAME];
    bytes[..7].copy_from_slice(&[0, 0, 1, 0, 255, 9, 0]);
    let mut decoder = FrameDecoder::new(ninep_wire::MAX_FRAME).unwrap();
    let result = decoder.feed(&bytes).unwrap();
    assert_eq!(result.consumed, ninep_wire::MAX_FRAME);
    let packet = result.packet.unwrap();
    assert_eq!((packet.kind, packet.tag), (255, 9));
    assert_eq!(packet.data, vec![0xa5; ninep_wire::MAX_FRAME - 7]);
    assert_eq!(decoder.allocated_bytes(), 0);
    assert_eq!(
        FrameDecoder::new(7).unwrap().feed(&EMPTY).unwrap().consumed,
        7
    );
}

#[test]
fn coalesced_frames_split_at_every_network_boundary_leave_no_hidden_carry() {
    let input = [VERSION.as_slice(), EMPTY.as_slice()].concat();
    for split in 0..=input.len() {
        let mut decoder = FrameDecoder::new(19).unwrap();
        let mut packets = Vec::new();
        for chunk in [&input[..split], &input[split..]] {
            let mut consumed = 0;
            while consumed < chunk.len() {
                let result = decoder.feed(&chunk[consumed..]).unwrap();
                assert!(result.consumed > 0);
                consumed = consumed.checked_add(result.consumed).unwrap();
                if let Some(packet) = result.packet {
                    packets.push(packet);
                }
            }
        }
        assert_eq!(
            packets,
            [
                expected(),
                Packet {
                    kind: 109,
                    tag: 0x1234,
                    data: vec![]
                }
            ]
        );
        assert_eq!(
            (decoder.buffered_bytes(), decoder.allocated_bytes()),
            (0, 0)
        );
    }
}

#[test]
fn one_over_absolute_maximum_fails_at_header_before_body_allocation() {
    let mut decoder = FrameDecoder::new(ninep_wire::MAX_FRAME).unwrap();
    let error = decoder.feed(&[1, 0, 1, 0, 255, 9, 0, 1]).unwrap_err();
    assert_eq!(error.consumed, 4);
    assert_eq!(
        error.reason,
        Error::FrameTooLarge {
            size: 65_537,
            limit: 65_536
        }
    );
    assert_eq!(decoder.allocated_bytes(), 0);
}
