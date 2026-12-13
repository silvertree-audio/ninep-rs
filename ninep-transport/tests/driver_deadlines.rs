#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::DriverLimits;
use std::time::Duration;
use std::time::Instant;
use support::*;

fn limits() -> DriverLimits {
    DriverLimits {
        assembly_timeout: Duration::from_millis(10),
        write_stall_timeout: Duration::from_millis(100),
        ..DriverLimits::default()
    }
}

#[test]
fn incomplete_assembly_deadline_never_slides_on_a_trickle() {
    let (mut driver, shared) = connection(limits());
    let now = Instant::now();
    shared
        .borrow_mut()
        .reads
        .extend([ReadStep::Data(vec![7]), ReadStep::Block]);
    driver.poll(now);
    shared
        .borrow_mut()
        .reads
        .extend([ReadStep::Data(vec![0]), ReadStep::Block]);
    assert!(!driver.poll(now + Duration::from_millis(9)).closed);
    let calls = shared.borrow().read_calls;
    assert!(driver.poll(now + Duration::from_millis(10)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::AssemblyDeadline
    );
    assert_eq!(shared.borrow().read_calls, calls);
    assert_eq!(
        (
            driver.buffered_input_bytes(),
            driver.allocated_input_bytes()
        ),
        (0, 0)
    );
}

#[test]
fn complete_paused_carry_is_not_an_assembly_timeout_or_premature_admission() {
    let (mut driver, shared) = connection(limits());
    driver.port_mut().mode = Mode::VersionPause(7);
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), FRAME.as_slice()].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    driver.poll(now);
    assert_eq!(driver.port().incoming.len(), 1);
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    assert!(!driver.poll(now + Duration::from_millis(20)).closed);
    assert_eq!(driver.port().incoming.len(), 1);
    driver.poll(now + Duration::from_millis(21));
    assert_eq!(driver.port().incoming.len(), 2);
    assert!(driver.termination().is_none());
}

#[test]
fn incomplete_successor_in_old_carry_keeps_its_original_arrival_timestamp() {
    let (mut driver, shared) = connection(limits());
    driver.port_mut().mode = Mode::VersionPause(7);
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), FRAME.as_slice(), &FRAME[..1]].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    driver.poll(now);
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(driver.poll(now + Duration::from_millis(20)).closed);
    assert_eq!(driver.port().incoming.len(), 2);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::AssemblyDeadline
    );
}

#[test]
fn complete_carry_deferred_by_work_budget_still_ends_assembly() {
    let mut bounded = limits();
    bounded.work_units = 3;
    bounded.io_bytes = 7;
    let (mut driver, shared) = connection(bounded);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    let now = Instant::now();
    driver.poll(now);
    assert_eq!(driver.port().incoming.len(), 0);
    assert!(!driver.poll(now + Duration::from_millis(20)).closed);
    driver.poll(now + Duration::from_millis(20));
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(driver.termination().is_none());
}

#[test]
fn write_stall_resets_only_on_positive_progress_not_would_block() {
    let mut bounded = limits();
    bounded.write_stall_timeout = Duration::from_millis(10);
    let (mut driver, shared) = connection(bounded);
    driver.port_mut().enqueue(&FRAME);
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    driver.poll(now);
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(1), WriteStep::Block]);
    assert_eq!(driver.poll(now + Duration::from_millis(9)).written_bytes, 1);
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    assert!(!driver.poll(now + Duration::from_millis(18)).closed);
    let calls = shared.borrow().write_calls;
    assert!(driver.poll(now + Duration::from_millis(19)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::WriteDeadline
    );
    assert_eq!(shared.borrow().write_calls, calls);
}

#[test]
fn idle_waiting_reads_have_no_operation_timeout_and_clock_regression_is_local() {
    let (mut driver, shared) = connection(limits());
    driver.port_mut().backend_pending = 32;
    let now = Instant::now();
    driver.poll(now);
    assert!(!driver.poll(now + Duration::from_secs(1000)).closed);
    let calls = shared.borrow().read_calls;
    assert!(driver.poll(now + Duration::from_secs(999)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::ClockRegressed
    );
    assert_eq!(shared.borrow().read_calls, calls);
}

#[test]
fn globally_impossible_paused_header_is_rejected_without_adopting_negotiated_limit() {
    let (mut driver, shared) = connection(limits());
    driver.port_mut().mode = Mode::VersionPause(7);
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data([VERSION.as_slice(), &[0, 0, 0, 0]].concat()));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    assert!(driver.poll(Instant::now()).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::MalformedFrame
    );
    assert_eq!(driver.port().incoming.len(), 1);
}
