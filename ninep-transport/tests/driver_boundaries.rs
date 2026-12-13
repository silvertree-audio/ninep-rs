#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::Error;
use ninep_transport::Termination;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn configuration_rejection_closes_owned_resources_without_any_io() {
    for limits in [
        DriverLimits {
            work_units: 2,
            ..DriverLimits::default()
        },
        DriverLimits {
            work_units: 65,
            ..DriverLimits::default()
        },
        DriverLimits {
            io_bytes: 0,
            ..DriverLimits::default()
        },
        DriverLimits {
            io_bytes: 262_145,
            ..DriverLimits::default()
        },
        DriverLimits {
            assembly_timeout: Duration::ZERO,
            ..DriverLimits::default()
        },
        DriverLimits {
            write_stall_timeout: Duration::ZERO,
            ..DriverLimits::default()
        },
    ] {
        let shared = Rc::new(RefCell::new(IoState::default()));
        let port = FakePort::new(shared.clone());
        assert!(matches!(
            Connection::new(FakeIo(shared.clone()), port, limits),
            Err(Error::InvalidLimit)
        ));
        let state = shared.borrow();
        assert_eq!(
            (state.read_calls, state.write_calls, state.closes),
            (0, 0, 1)
        );
        assert!(
            state
                .events
                .contains(&Event::PortClosed(CloseCause::InvalidConfiguration))
        );
    }
}

#[test]
fn interrupted_io_is_retryable_but_every_attempt_still_uses_the_work_budget() {
    let (mut driver, shared) = connection(DriverLimits::default());
    for _ in 0..80 {
        shared
            .borrow_mut()
            .reads
            .push_back(ReadStep::Error(io::ErrorKind::Interrupted));
    }
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    let now = Instant::now();
    let first = driver.poll(now);
    assert_eq!(
        (first.work_units, first.read_bytes, first.received_packets),
        (64, 0, 0)
    );
    assert_eq!(shared.borrow().read_calls, 64);
    assert!(driver.termination().is_none());
    assert_eq!(driver.poll(now).received_packets, 1);
}

#[test]
fn a_partial_old_decoder_frame_retains_its_limit_until_the_idle_boundary() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().max_frame = 19;
    shared
        .borrow_mut()
        .reads
        .extend([ReadStep::Data(VERSION[..8].to_vec()), ReadStep::Block]);
    let now = Instant::now();
    driver.poll(now);
    assert_eq!(driver.buffered_input_bytes(), 8);
    driver.port_mut().max_frame = 7;
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data([&VERSION[8..], FRAME.as_slice()].concat()));
    driver.poll(now);
    assert_eq!(driver.port().incoming.len(), 2);
    assert_eq!(driver.port().incoming[0].kind, 100);
    assert_eq!(driver.port().incoming[1].kind, 109);
    assert!(driver.termination().is_none());
}

#[test]
fn paused_raw_completeness_does_not_adopt_the_future_negotiated_limit() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().mode = Mode::VersionPause(7);
    let following = [9, 0, 0, 0, 108, 1, 0, 0, 0];
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), following.as_slice()].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    assert!(!driver.poll(now).closed);
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(driver.poll(now).closed);
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(
        matches!(driver.termination(), Some(Termination::Decode(error))
        if error.reason == Error::FrameTooLarge { size: 9, limit: 7 })
    );
}

#[test]
fn next_head_stall_clock_starts_when_the_previous_frame_finishes() {
    let limits = DriverLimits {
        write_stall_timeout: Duration::from_millis(10),
        ..DriverLimits::default()
    };
    let (mut driver, shared) = connection(limits);
    driver.port_mut().enqueue(&FRAME);
    driver.port_mut().enqueue(&FRAME);
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(1), WriteStep::Block]);
    let now = Instant::now();
    driver.poll(now);
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(6), WriteStep::Block]);
    driver.poll(now + Duration::from_millis(9));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    assert!(!driver.poll(now + Duration::from_millis(10)).closed);
    assert!(driver.poll(now + Duration::from_millis(19)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::WriteDeadline
    );
    assert_eq!(shared.borrow().output, FRAME);
}
