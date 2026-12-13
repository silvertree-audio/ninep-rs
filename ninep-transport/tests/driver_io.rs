#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::DriverLimits;
use ninep_transport::PortState;
use ninep_transport::Termination;
use std::io;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn short_write_acknowledgement_precedes_ingress_and_would_block_is_directional() {
    let (mut driver, shared) = connection(DriverLimits::default());
    let id = driver.port_mut().enqueue(&FRAME);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(2), WriteStep::Block]);
    let now = Instant::now();
    let first = driver.poll(now);
    assert_eq!((first.written_bytes, first.received_packets), (2, 1));
    assert_eq!(driver.port().output.front(), Some((id, &FRAME[2..])));
    assert_eq!(
        (
            driver.port().output.retained_bytes(),
            driver.port().output.remaining_bytes()
        ),
        (7, 5)
    );
    for pair in shared.borrow().events.windows(2) {
        if let Event::Written(count) = pair[0] {
            assert_eq!(pair[1], Event::Acknowledged(count));
        }
    }
    assert_eq!(driver.poll(now + Duration::from_millis(1)).written_bytes, 5);
    assert_eq!(shared.borrow().output, FRAME);
    assert!(driver.port().output.is_empty());
}

#[test]
fn permanently_pending_backends_do_not_consume_the_io_opportunity() {
    let limits = DriverLimits {
        work_units: 3,
        ..DriverLimits::default()
    };
    let (mut driver, shared) = connection(limits);
    driver.port_mut().backend_pending = 32;
    for _ in 0..32 {
        driver.port_mut().enqueue(&FRAME);
    }
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    let now = Instant::now();
    for tick in 0..12 {
        let report = driver.poll(now + Duration::from_millis(tick));
        assert!(report.work_units <= 3 && report.io_bytes <= 262_144);
    }
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(!shared.borrow().output.is_empty());
    assert!(!driver.port().backend_seen.is_empty());
    assert!(
        !driver.port().output.is_empty(),
        "output stayed ready throughout the bounded competition"
    );
    assert!(driver.termination().is_none());
}

#[test]
fn fixed_carry_and_one_byte_io_budgets_preserve_round_robin_progress() {
    let limits = DriverLimits {
        work_units: 3,
        io_bytes: 1,
        ..DriverLimits::default()
    };
    let (mut driver, shared) = connection(limits);
    driver.port_mut().enqueue(&FRAME);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    let now = Instant::now();
    for tick in 0..50 {
        let report = driver.poll(now + Duration::from_millis(tick));
        assert!(report.work_units <= 3 && report.io_bytes <= 1);
        assert!(driver.buffered_input_bytes() <= 65_536 + 4096);
        assert!(driver.allocated_input_bytes() <= 65_529);
    }
    assert_eq!(shared.borrow().output, FRAME);
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(driver.termination().is_none());
}

#[test]
fn paused_version_output_moves_before_following_carry_and_limit_adoption() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().max_frame = 19;
    driver.port_mut().mode = Mode::VersionPause(7);
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), FRAME.as_slice()].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    driver.poll(now);
    assert_eq!(driver.port().state, PortState::Paused);
    assert_eq!(driver.port().incoming.len(), 1);
    assert_eq!(driver.buffered_input_bytes(), 7);
    driver.poll(now + Duration::from_millis(1));
    assert_eq!(driver.port().incoming.len(), 2);
    assert_eq!(driver.port().max_frame, 7);
    let events = &shared.borrow().events;
    let ack = events
        .iter()
        .position(|event| *event == Event::Acknowledged(19))
        .unwrap();
    let following = events
        .iter()
        .position(|event| *event == Event::Received(109))
        .unwrap();
    assert!(ack < following);
    assert_eq!(
        (
            driver.buffered_input_bytes(),
            driver.allocated_input_bytes()
        ),
        (0, 0)
    );
}

#[test]
fn graceful_drain_finishes_output_but_fatal_closed_never_writes_it() {
    for (mode, cause, expected_bytes) in [
        (Mode::DrainReply, CloseCause::Graceful, FRAME.to_vec()),
        (Mode::Fatal, CloseCause::PortClosed, vec![]),
    ] {
        let (mut driver, shared) = connection(DriverLimits::default());
        driver.port_mut().mode = mode;
        shared
            .borrow_mut()
            .reads
            .push_back(ReadStep::Data([FRAME.as_slice(), &[0, 0, 0, 0]].concat()));
        let report = driver.poll(Instant::now());
        assert!(report.closed);
        assert_eq!(driver.termination().unwrap().cause(), cause);
        assert_eq!(shared.borrow().output, expected_bytes);
        assert_eq!(driver.port().incoming.len(), 1);
        assert_eq!(driver.port().closes, [cause]);
        assert_eq!(shared.borrow().closes, 1);
        driver.close();
        drop(driver);
        assert_eq!(shared.borrow().closes, 1);
    }
}

#[test]
fn zero_io_errors_and_contract_counts_are_terminal_and_close_once() {
    for (step, cause) in [
        (ReadStep::Eof, CloseCause::PeerEof),
        (
            ReadStep::Error(io::ErrorKind::ConnectionReset),
            CloseCause::ReadError(io::ErrorKind::ConnectionReset),
        ),
        (ReadStep::Overrun, CloseCause::InvalidIo),
    ] {
        let (mut driver, shared) = connection(DriverLimits::default());
        shared.borrow_mut().reads.push_back(step);
        assert!(driver.poll(Instant::now()).closed);
        assert_eq!(driver.termination().unwrap().cause(), cause);
        assert_eq!(driver.port().closes, [cause]);
        drop(driver);
        assert_eq!(shared.borrow().closes, 1);
    }
    for (step, cause) in [
        (WriteStep::Zero, CloseCause::WriteZero),
        (
            WriteStep::Error(io::ErrorKind::BrokenPipe),
            CloseCause::WriteError(io::ErrorKind::BrokenPipe),
        ),
        (WriteStep::Overrun, CloseCause::InvalidIo),
    ] {
        let (mut driver, shared) = connection(DriverLimits::default());
        driver.port_mut().enqueue(&FRAME);
        shared.borrow_mut().writes.push_back(step);
        assert!(driver.poll(Instant::now()).closed);
        assert_eq!(driver.termination().unwrap().cause(), cause);
        assert!(driver.port().output.is_empty());
        drop(driver);
        assert_eq!(shared.borrow().closes, 1);
    }
}

#[test]
fn core_errors_preserve_the_typed_failure_and_close_error_is_secondary() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().receive_error = true;
    shared.borrow_mut().close_error = Some(io::ErrorKind::PermissionDenied);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    assert!(driver.poll(Instant::now()).closed);
    assert!(matches!(
        driver.termination(),
        Some(Termination::Protocol("receive rejected"))
    ));
    assert_eq!(driver.close_error(), Some(io::ErrorKind::PermissionDenied));
    assert_eq!(driver.port().closes, [CloseCause::ProtocolError]);
    let (mut driver, _) = connection(DriverLimits::default());
    driver.port_mut().backend_excess = true;
    assert!(driver.poll(Instant::now()).closed);
    assert!(matches!(
        driver.termination(),
        Some(Termination::Contract(
            "backend exceeded supplied work budget"
        ))
    ));
}

#[test]
fn one_busy_connection_returns_its_budget_and_allows_a_second_owner_to_progress() {
    let (mut busy, _) = connection(DriverLimits::default());
    busy.port_mut().backend_pending = 32;
    let (mut other, shared) = connection(DriverLimits::default());
    other.port_mut().enqueue(&FRAME);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    let now = Instant::now();
    assert_eq!(busy.poll(now).work_units, 64);
    let report = other.poll(now);
    assert_eq!((report.written_bytes, report.received_packets), (7, 1));
}
