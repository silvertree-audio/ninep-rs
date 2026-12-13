use ninep_transport::Error;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;

const FIRST: [u8; 10] = [10, 0, 0, 0, 255, 52, 18, 0, 255, 128];
const SECOND: [u8; 7] = [7, 0, 0, 0, 109, 9, 0];
fn queue() -> OutputQueue {
    OutputQueue::new(QueueLimits {
        max_frame: 10,
        max_frames: 3,
        max_bytes: 27,
    })
    .unwrap()
}

#[test]
fn reset_prunes_unsent_tail_but_preserves_partial_head_and_full_charge() {
    let mut queue = queue();
    let first = queue.enqueue(&Packet::decode(&FIRST).unwrap()).unwrap();
    let second = queue.enqueue(&Packet::decode(&SECOND).unwrap()).unwrap();
    assert_eq!(queue.written(first, 4), Ok(None));
    assert_eq!(queue.discard_unsent(), Some(first));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (1, 10, 6)
    );
    assert_eq!(queue.front(), Some((first, &FIRST[4..])));
    assert_eq!(queue.written(second, 1), Err(Error::InvalidAcknowledgement));
    let third = queue.enqueue(&Packet::decode(&SECOND).unwrap()).unwrap();
    assert_eq!(third.get(), second.get() + 1);
    assert_eq!(queue.discard_unsent(), Some(first));
    assert_eq!(queue.front(), Some((first, &FIRST[4..])));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (1, 10, 6)
    );
    assert_eq!(queue.written(third, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.written(first, 6), Ok(Some(first)));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (0, 0, 0)
    );
    assert_eq!(queue.discard_unsent(), None);
    let fourth = queue.enqueue(&Packet::decode(&SECOND).unwrap()).unwrap();
    assert_eq!(fourth.get(), third.get() + 1);
}

#[test]
fn reset_without_partial_head_clears_all_frames_without_reusing_ids() {
    let mut queue = queue();
    let first = queue.enqueue(&Packet::decode(&FIRST).unwrap()).unwrap();
    let second = queue.enqueue(&Packet::decode(&SECOND).unwrap()).unwrap();
    assert_eq!(queue.discard_unsent(), None);
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (0, 0, 0)
    );
    assert_eq!(queue.front(), None);
    let next = queue.enqueue(&Packet::decode(&SECOND).unwrap()).unwrap();
    assert_eq!(next.get(), second.get() + 1);
    assert_eq!(queue.written(first, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.written(second, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.front(), Some((next, SECOND.as_slice())));
}
