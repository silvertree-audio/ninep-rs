#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::DriverLimits;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn queued_drain_then_fatal_core_clear_is_port_closed() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().state = PortState::Draining;
    driver.port_mut().enqueue(&FRAME);
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    assert!(!driver.poll(now).closed);
    assert_eq!(driver.port().output.retained_bytes(), 7);
    driver.port_mut().close(CloseCause::Requested);
    assert!(driver.port().output.is_empty());
    assert!(driver.poll(now + Duration::from_millis(1)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::PortClosed,
        "queued drain fatal clear must remain PortClosed"
    );
    assert!(shared.borrow().output.is_empty());
    assert_eq!(driver.port().closes[0], CloseCause::Requested);
    assert_eq!(shared.borrow().closes, 1);
}

#[test]
fn partial_drain_then_fatal_core_clear_is_port_closed_and_never_writes_tail() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().state = PortState::Draining;
    driver.port_mut().enqueue(&FRAME);
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(2), WriteStep::Block]);
    let now = Instant::now();
    assert_eq!(driver.poll(now).written_bytes, 2);
    assert_eq!(driver.port().output.remaining_bytes(), 5);
    driver.port_mut().close(CloseCause::Requested);
    assert!(driver.poll(now + Duration::from_millis(1)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::PortClosed,
        "partial drain fatal clear must remain PortClosed"
    );
    let writes = shared.borrow().write_calls;
    driver.poll(now + Duration::from_millis(2));
    driver.close();
    drop(driver);
    assert_eq!(shared.borrow().write_calls, writes);
    assert_eq!(shared.borrow().output, FRAME[..2]);
    assert_eq!(shared.borrow().closes, 1);
}
