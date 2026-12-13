use ninep_transport::Error;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;

const LONG: [u8; 10] = [10, 0, 0, 0, 255, 52, 18, 0, 255, 128];
const SHORT: [u8; 7] = [7, 0, 0, 0, 109, 9, 0];

#[test]
fn reset_after_head_turnover_drops_two_tails_and_preserves_new_partial_owner() {
    let mut queue = OutputQueue::new(QueueLimits {
        max_frame: 10,
        max_frames: 4,
        max_bytes: 34,
    })
    .unwrap();
    let long = Packet::decode(&LONG).unwrap();
    let short = Packet::decode(&SHORT).unwrap();
    let first = queue.enqueue(&long).unwrap();
    let partial = queue.enqueue(&short).unwrap();
    let third = queue.enqueue(&long).unwrap();
    assert_eq!(queue.written(first, 10), Ok(Some(first)));
    assert_eq!(queue.written(partial, 2), Ok(None));
    let fourth = queue.enqueue(&short).unwrap();
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (3, 24, 22)
    );
    assert_eq!(queue.discard_unsent(), Some(partial));
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (1, 7, 5)
    );
    assert_eq!(queue.front(), Some((partial, &SHORT[2..])));
    for discarded in [first, third, fourth] {
        assert_eq!(
            queue.written(discarded, 1),
            Err(Error::InvalidAcknowledgement)
        );
        assert_eq!(queue.front(), Some((partial, &SHORT[2..])));
    }
    let fifth = queue.enqueue(&long).unwrap();
    assert_eq!(fifth.get(), fourth.get() + 1);
    assert_eq!(queue.discard_unsent(), Some(partial));
    assert_eq!(queue.written(fifth, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.written(partial, 5), Ok(Some(partial)));
    let sixth = queue.enqueue(&short).unwrap();
    assert_eq!(sixth.get(), fifth.get() + 1);
    assert_eq!(queue.discard_unsent(), None);
    assert_eq!(
        (queue.len(), queue.retained_bytes(), queue.remaining_bytes()),
        (0, 0, 0)
    );
    let seventh = queue.enqueue(&short).unwrap();
    assert_eq!(seventh.get(), sixth.get() + 1);
    assert_eq!(queue.written(sixth, 1), Err(Error::InvalidAcknowledgement));
    assert_eq!(queue.front(), Some((seventh, SHORT.as_slice())));
}
