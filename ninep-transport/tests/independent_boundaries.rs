use ninep_transport::Error;
use ninep_transport::FrameDecoder;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::MAX_FRAME;
use ninep_wire::Packet;
use std::collections::HashSet;

const VERSION: [u8; 19] = [
    19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
];
const EMPTY: [u8; 7] = [7, 0, 0, 0, 109, 52, 18];
fn empty() -> Packet {
    Packet {
        kind: 109,
        tag: 0x1234,
        data: vec![],
    }
}

#[test]
fn every_three_way_partition_keeps_pipelined_ownership_and_exact_consumption() {
    let input = [VERSION.as_slice(), EMPTY.as_slice()].concat();
    for first in 0..=input.len() {
        for second in first..=input.len() {
            let mut decoder = FrameDecoder::new(19).unwrap();
            let mut packets = vec![];
            let mut consumed = 0;
            for fragment in [&input[..first], &input[first..second], &input[second..]] {
                let mut rest = fragment;
                while !rest.is_empty() {
                    let result = decoder.feed(rest).unwrap();
                    assert!(result.consumed > 0 && result.consumed <= rest.len());
                    consumed += result.consumed;
                    rest = &rest[result.consumed..];
                    if let Some(packet) = result.packet {
                        packets.push(packet);
                    }
                    assert!(decoder.buffered_bytes() <= 19);
                    assert!(decoder.allocated_bytes() <= 12);
                    if decoder.buffered_bytes() < 7 {
                        assert_eq!(decoder.allocated_bytes(), 0);
                    }
                }
                assert_eq!(decoder.feed(&[]).unwrap().consumed, 0);
            }
            assert_eq!(consumed, 26, "partition {first}/{second}");
            assert_eq!(
                packets,
                [
                    Packet {
                        kind: 100,
                        tag: 65535,
                        data: vec![0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0']
                    },
                    empty()
                ]
            );
            assert_eq!(
                (decoder.buffered_bytes(), decoder.allocated_bytes()),
                (0, 0)
            );
        }
    }
    // Raw framing preserves unknown kinds and opaque invalid-UTF8/NUL data.
    let mut decoder = FrameDecoder::new(11).unwrap();
    let raw = [11, 0, 0, 0, 255, 0, 0, 0, 255, 128, 192];
    assert_eq!(
        decoder.feed(&raw).unwrap().packet,
        Some(Packet {
            kind: 255,
            tag: 0,
            data: vec![0, 255, 128, 192]
        })
    );
}

#[test]
fn concurrent_queue_lifetimes_reject_same_sequence_ids_after_drop() {
    let threads: Vec<_> = (0..24)
        .map(|_| {
            std::thread::spawn(|| {
                let mut queue = OutputQueue::new(QueueLimits {
                    max_frame: 7,
                    max_frames: 1,
                    max_bytes: 7,
                })
                .unwrap();
                queue.enqueue(&empty()).unwrap()
            })
        })
        .collect();
    let ids: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert!(ids.iter().all(|id| id.get() == 1));
    assert_eq!(ids.iter().copied().collect::<HashSet<_>>().len(), 24);
    let mut replacement = OutputQueue::new(QueueLimits {
        max_frame: 7,
        max_frames: 1,
        max_bytes: 7,
    })
    .unwrap();
    let fresh = replacement.enqueue(&empty()).unwrap();
    for stale in ids {
        assert_eq!(
            replacement.written(stale, 1),
            Err(Error::InvalidAcknowledgement),
            "foreign queue lifetime must reject identical local sequence"
        );
        assert_eq!(replacement.front(), Some((fresh, EMPTY.as_slice())));
        assert_eq!(
            (
                replacement.len(),
                replacement.retained_bytes(),
                replacement.remaining_bytes()
            ),
            (1, 7, 7)
        );
    }
}

#[test]
fn maximum_frame_partial_charge_and_failed_admission_preserve_all_ownership() {
    let mut queue = OutputQueue::new(QueueLimits {
        max_frame: MAX_FRAME,
        max_frames: 3,
        max_bytes: MAX_FRAME + 7,
    })
    .unwrap();
    let mut data = Vec::with_capacity(1_048_576);
    data.resize(MAX_FRAME - 7, 0xa5);
    let first = queue
        .enqueue(&Packet {
            kind: 255,
            tag: 0x1234,
            data,
        })
        .unwrap();
    let second = queue.enqueue(&empty()).unwrap();
    let (_, bytes) = queue.front().unwrap();
    assert_eq!(&bytes[..7], &[0, 0, 1, 0, 255, 52, 18]);
    assert!(bytes[7..].iter().all(|byte| *byte == 0xa5));
    assert_eq!(queue.retained_bytes(), MAX_FRAME + 7);
    assert_eq!(queue.written(first, MAX_FRAME - 1), Ok(None));
    assert_eq!(
        (queue.retained_bytes(), queue.remaining_bytes()),
        (MAX_FRAME + 7, 8)
    );
    assert_eq!(queue.enqueue(&empty()), Err(Error::ByteLimit));
    assert_eq!(
        queue.written(first, usize::MAX),
        Err(Error::InvalidAcknowledgement)
    );
    assert_eq!(queue.front(), Some((first, [0xa5].as_slice())));
    assert_eq!(
        (queue.retained_bytes(), queue.remaining_bytes()),
        (MAX_FRAME + 7, 8)
    );
    assert_eq!(queue.written(first, 1), Ok(Some(first)));
    let third = queue.enqueue(&empty()).unwrap();
    assert_eq!(third.get(), second.get() + 1);
    assert_eq!(queue.written(first, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.written(second, 7), Ok(Some(second)));
    assert_eq!(queue.written(third, 7), Ok(Some(third)));
    assert_eq!(
        queue.enqueue(&Packet {
            kind: 255,
            tag: 0,
            data: vec![0; MAX_FRAME - 6]
        }),
        Err(Error::FrameTooLarge {
            size: MAX_FRAME + 1,
            limit: MAX_FRAME
        })
    );
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (0, 0, 0)
    );
}
