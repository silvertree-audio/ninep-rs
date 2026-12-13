use ninep_transport::Error;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;

fn queue() -> OutputQueue {
    OutputQueue::new(QueueLimits {
        max_frame: 7,
        max_frames: 1,
        max_bytes: 7,
    })
    .unwrap()
}
fn packet() -> Packet {
    Packet::decode(&[7, 0, 0, 0, 109, 52, 18]).unwrap()
}

#[test]
fn another_live_queues_id_cannot_acknowledge_this_queues_front() {
    let mut first = queue();
    let first_id = first.enqueue(&packet()).unwrap();
    let mut second = queue();
    let second_id = second.enqueue(&packet()).unwrap();
    assert_eq!(
        second.written(first_id, 1),
        Err(Error::InvalidAcknowledgement),
        "feature assertion: a local sequence must not authorize another queue"
    );
    assert_ne!(first_id, second_id);
    assert_eq!(
        second.front(),
        Some((second_id, [7, 0, 0, 0, 109, 52, 18].as_slice()))
    );
    assert_eq!((second.retained_bytes(), second.remaining_bytes()), (7, 7));
}

#[test]
fn retired_queues_id_cannot_acknowledge_its_replacements_front() {
    let stale = {
        let mut old = queue();
        old.enqueue(&packet()).unwrap()
    };
    let mut replacement = queue();
    let fresh = replacement.enqueue(&packet()).unwrap();
    assert_eq!(
        replacement.written(stale, 7),
        Err(Error::InvalidAcknowledgement),
        "feature assertion: a replacement queue must reject stale ownership"
    );
    assert_ne!(stale, fresh);
    assert_eq!(
        replacement.front(),
        Some((fresh, [7, 0, 0, 0, 109, 52, 18].as_slice()))
    );
    assert_eq!(
        (
            replacement.len(),
            replacement.retained_bytes(),
            replacement.remaining_bytes()
        ),
        (1, 7, 7)
    );
}
