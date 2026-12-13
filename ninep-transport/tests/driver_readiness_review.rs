//! Independent review checks for wait deadline selection and termination.
#[allow(dead_code)]
#[path = "support/driver.rs"]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::DriverLimits;
use ninep_transport::WaitInterest;
use ninep_transport::WaitOutcome;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn write_stall_deadline_is_not_reset_by_wakes_and_expires_through_core() {
    let (mut connection, state) = connection(DriverLimits {
        assembly_timeout: Duration::from_secs(9),
        write_stall_timeout: Duration::from_secs(2),
        ..DriverLimits::default()
    });
    let begin = Instant::now();
    let caller = begin + Duration::from_secs(7);
    connection.port_mut().enqueue(&FRAME);
    for time in [begin, begin + Duration::from_secs(1)] {
        state.borrow_mut().writes.push_back(WriteStep::Block);
        connection
            .progress_or_wait(time, caller, |_, interest, deadline| {
                assert_eq!(
                    interest,
                    WaitInterest {
                        read: true,
                        write: true,
                    }
                );
                assert_eq!(deadline, begin + Duration::from_secs(2));
                Ok(WaitOutcome::Activity)
            })
            .unwrap();
    }
    assert_eq!(
        connection
            .progress_or_wait(begin + Duration::from_secs(2), caller, |_, _, _| {
                panic!("expired write stall must close before another wait")
            })
            .unwrap(),
        WaitOutcome::Closed
    );
    assert_eq!(
        connection.termination().unwrap().cause(),
        CloseCause::WriteDeadline
    );
}

#[test]
fn earlier_caller_deadline_limits_wait_without_rewriting_transport_deadline() {
    let (mut connection, state) = connection(DriverLimits {
        assembly_timeout: Duration::from_secs(9),
        write_stall_timeout: Duration::from_secs(8),
        ..DriverLimits::default()
    });
    let begin = Instant::now();
    let caller = begin + Duration::from_secs(1);
    connection.port_mut().enqueue(&FRAME);
    state.borrow_mut().writes.push_back(WriteStep::Block);
    connection
        .progress_or_wait(begin, caller, |_, _, deadline| {
            assert_eq!(deadline, caller);
            Ok(WaitOutcome::Deadline)
        })
        .unwrap();
    state.borrow_mut().writes.push_back(WriteStep::Block);
    assert_eq!(
        connection
            .progress_or_wait(caller, caller, |_, _, _| {
                panic!("already-expired caller deadline cannot enter OS wait")
            })
            .unwrap(),
        WaitOutcome::Deadline
    );
    assert!(
        connection.termination().is_none(),
        "caller owns request-timeout retirement; core transport deadline is later"
    );
}
