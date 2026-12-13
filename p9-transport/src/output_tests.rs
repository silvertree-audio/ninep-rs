use super::*;
use alloc::vec;

#[test]
fn identity_exhaustion_never_wraps_or_consumes_an_id_on_failed_admission() {
    let mut queue = OutputQueue::new(QueueLimits {
        max_frame: 7,
        max_frames: 1,
        max_bytes: 7,
    })
    .unwrap();
    // Boundary initialization is confined to private tests, without widening
    // production API or attempting an infeasible u64::MAX enqueue loop.
    queue.next_id = Some(u64::MAX);
    let packet = Packet {
        kind: 109,
        tag: 0,
        data: vec![],
    };
    assert_eq!(
        queue.enqueue(&Packet {
            data: vec![0],
            ..packet.clone()
        }),
        Err(Error::FrameTooLarge { size: 8, limit: 7 })
    );
    let final_id = queue.enqueue(&packet).unwrap();
    assert_eq!(final_id.get(), u64::MAX);
    queue.clear();
    assert_eq!(queue.enqueue(&packet), Err(Error::IdentityExhausted));
    assert!(queue.front().is_none());
    assert_eq!(queue.retained_bytes(), 0);
}

#[test]
fn queue_lifetime_allocation_is_checked_and_constructor_failure_is_atomic() {
    let counter = AtomicU64::new(u64::MAX - 1);
    let limits = QueueLimits {
        max_frame: 7,
        max_frames: 1,
        max_bytes: 7,
    };
    assert!(matches!(
        OutputQueue::with_owner_counter(
            QueueLimits {
                max_frames: 0,
                ..limits
            },
            &counter
        ),
        Err(Error::InvalidLimit)
    ));
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX - 1);
    let last = OutputQueue::with_owner_counter(limits, &counter).unwrap();
    assert_eq!(last.owner, u64::MAX - 1);
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
    assert!(matches!(
        OutputQueue::with_owner_counter(limits, &counter),
        Err(Error::IdentityExhausted)
    ));
    assert_eq!(counter.load(Ordering::Relaxed), u64::MAX);
}
