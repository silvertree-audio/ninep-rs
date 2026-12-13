use ninep_transport::Error;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;

const VERSION: [u8; 19] = [
    19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
];
const EMPTY: [u8; 7] = [7, 0, 0, 0, 109, 52, 18];
fn queue(max_frames: usize, max_bytes: usize) -> OutputQueue {
    OutputQueue::new(QueueLimits {
        max_frame: 19,
        max_frames,
        max_bytes,
    })
    .unwrap()
}

#[test]
fn literal_output_advances_only_on_ack_and_retains_full_capacity_until_complete() {
    let mut queue = queue(2, 26);
    let admitted = queue.enqueue(&Packet::decode(&VERSION).unwrap());
    assert!(
        admitted.is_ok(),
        "feature assertion: bounded literal frame must be admitted: {admitted:?}"
    );
    let first = admitted.unwrap();
    let second = queue.enqueue(&Packet::decode(&EMPTY).unwrap()).unwrap();
    assert_eq!(queue.front(), Some((first, VERSION.as_slice())));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (2, 26, 26)
    );
    assert_eq!(queue.written(first, 5), Ok(None));
    assert_eq!(queue.front(), Some((first, &VERSION[5..])));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (2, 26, 21)
    );
    assert_eq!(queue.written(first, 14), Ok(Some(first)));
    assert_eq!(queue.front(), Some((second, EMPTY.as_slice())));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (1, 7, 7)
    );
    assert_eq!(queue.written(second, 7), Ok(Some(second)));
    assert!(queue.is_empty());
    assert_eq!((queue.retained_bytes(), queue.remaining_bytes()), (0, 0));
}

#[test]
fn wrong_zero_and_oversized_acknowledgements_preserve_the_entire_state() {
    let mut queue = queue(2, 26);
    let first = queue.enqueue(&Packet::decode(&VERSION).unwrap()).unwrap();
    let second = queue.enqueue(&Packet::decode(&EMPTY).unwrap()).unwrap();
    for (id, count) in [(first, 0), (second, 1), (first, 20), (first, usize::MAX)] {
        assert_eq!(queue.written(id, count), Err(Error::InvalidAcknowledgement));
        assert_eq!(queue.front(), Some((first, VERSION.as_slice())));
        assert_eq!(
            (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
            (2, 26, 26)
        );
    }
    queue.written(first, 18).unwrap();
    assert_eq!(queue.written(first, 2), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.front(), Some((first, &VERSION[18..])));
    assert_eq!((queue.retained_bytes(), queue.remaining_bytes()), (26, 8));
    queue.clear();
    assert_eq!(queue.written(first, 1), Err(Error::InvalidAcknowledgement));
}

#[test]
fn pressure_rejections_are_atomic_and_consume_no_identity() {
    let packet = Packet::decode(&VERSION).unwrap();
    for mut queue in [queue(1, 38), queue(2, 37)] {
        let first = queue.enqueue(&packet).unwrap();
        let rejected = queue.enqueue(&packet);
        assert!(matches!(rejected, Err(Error::QueueFull | Error::ByteLimit)));
        assert_eq!(queue.front(), Some((first, VERSION.as_slice())));
        assert_eq!((queue.len(), queue.retained_bytes()), (1, 19));
        queue.written(first, 19).unwrap();
        let next = queue.enqueue(&packet).unwrap();
        assert_eq!(next.get(), first.get() + 1);
    }
}

#[test]
fn clear_discards_partial_bytes_without_reusing_frame_ids() {
    let mut queue = queue(2, 38);
    let packet = Packet::decode(&VERSION).unwrap();
    let first = queue.enqueue(&packet).unwrap();
    queue.written(first, 3).unwrap();
    queue.clear();
    queue.clear();
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (0, 0, 0)
    );
    let next = queue.enqueue(&packet).unwrap();
    assert!(next.get() > first.get());
    assert_eq!(queue.written(first, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.front(), Some((next, VERSION.as_slice())));
}

#[test]
fn frame_bounds_are_checked_before_copying_borrowed_packets() {
    let mut queue = queue(2, 38);
    let oversized = Packet {
        kind: 255,
        tag: 0,
        data: vec![0; 13],
    };
    assert_eq!(
        queue.enqueue(&oversized),
        Err(Error::FrameTooLarge {
            size: 20,
            limit: 19
        })
    );
    assert!(queue.is_empty());
    let packet = Packet {
        kind: 109,
        tag: 0x1234,
        data: Vec::with_capacity(1_048_576),
    };
    let id = queue.enqueue(&packet).unwrap();
    assert_eq!(queue.front(), Some((id, EMPTY.as_slice())));
    assert_eq!(
        queue.retained_bytes(),
        7,
        "borrowed Packet spare capacity is not retained"
    );
}

#[test]
fn impossible_configurations_are_rejected_without_allocating_queue_storage() {
    for limits in [
        QueueLimits {
            max_frame: 6,
            max_frames: 1,
            max_bytes: 19,
        },
        QueueLimits {
            max_frame: ninep_wire::MAX_FRAME + 1,
            max_frames: 1,
            max_bytes: 19,
        },
        QueueLimits {
            max_frame: 19,
            max_frames: 0,
            max_bytes: 19,
        },
        QueueLimits {
            max_frame: 19,
            max_frames: 1,
            max_bytes: 6,
        },
        QueueLimits {
            max_frame: 19,
            max_frames: usize::MAX,
            max_bytes: 19,
        },
        QueueLimits {
            max_frame: 19,
            max_frames: 1,
            max_bytes: usize::MAX,
        },
    ] {
        assert!(OutputQueue::new(limits).is_err(), "{limits:?}");
    }
}
