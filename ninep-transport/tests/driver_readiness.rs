#[allow(dead_code)]
#[path = "support/driver.rs"]
mod support;
use ninep_transport::DriverLimits;
use ninep_transport::PortState;
use ninep_transport::WaitInterest;
use ninep_transport::WaitOutcome;
use std::time::Duration;
use std::time::Instant;
use support::*;

#[test]
fn idle_waits_read_only_and_port_mutation_is_driven_before_waiting() {
    let (mut connection, state) = connection(DriverLimits::default());
    let now = Instant::now();
    let end = now + Duration::from_secs(1);
    connection
        .progress_or_wait(now, end, |_, interest, deadline| {
            assert_eq!(
                interest,
                WaitInterest {
                    read: true,
                    write: false
                }
            );
            assert_eq!(deadline, end);
            Ok(WaitOutcome::Activity)
        })
        .unwrap();
    connection.port_mut().enqueue(&FRAME);
    connection
        .progress_or_wait(now, end, |_, interest, _| {
            assert_eq!(
                state.borrow().output,
                FRAME,
                "new output cannot sleep behind stale wait plan"
            );
            assert!(
                !interest.write,
                "successfully drained output is not a writable interest"
            );
            Ok(WaitOutcome::Activity)
        })
        .unwrap();
}
#[test]
fn budget_continuation_and_queued_deliveries_never_block() {
    let (mut connection, state) = connection(DriverLimits {
        work_units: 3,
        ..DriverLimits::default()
    });
    state
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data([FRAME, FRAME].concat()));
    let now = Instant::now();
    for _ in 0..4 {
        assert_eq!(
            connection
                .progress_or_wait(now, now + Duration::from_secs(1), |_, _, _| panic!(
                    "runnable carry/delivery must not wait"
                ))
                .unwrap(),
            WaitOutcome::Progress
        );
    }
    assert_eq!(connection.port().incoming.len(), 2);
}
#[test]
fn partial_frame_and_pending_write_keep_original_transport_deadlines() {
    let limits = DriverLimits {
        assembly_timeout: Duration::from_secs(2),
        write_stall_timeout: Duration::from_secs(3),
        ..DriverLimits::default()
    };
    let (mut connection, state) = connection(limits);
    let now = Instant::now();
    state
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME[..3].into()));
    connection.port_mut().enqueue(&FRAME);
    state.borrow_mut().writes.push_back(WriteStep::Block);
    connection
        .progress_or_wait(
            now,
            now + Duration::from_secs(9),
            |_, interest, deadline| {
                assert_eq!(
                    interest,
                    WaitInterest {
                        read: true,
                        write: true
                    }
                );
                assert_eq!(deadline, now + Duration::from_secs(2));
                Ok(WaitOutcome::Interrupted)
            },
        )
        .unwrap();
    state.borrow_mut().writes.push_back(WriteStep::Block);
    connection
        .progress_or_wait(
            now + Duration::from_secs(1),
            now + Duration::from_secs(9),
            |_, _, deadline| {
                assert_eq!(
                    deadline,
                    now + Duration::from_secs(2),
                    "wake must not reset assembly timer"
                );
                Ok(WaitOutcome::Activity)
            },
        )
        .unwrap();
}
#[test]
fn paused_ingress_does_not_force_carry_or_read_interest() {
    let (mut connection, state) = connection(DriverLimits {
        work_units: 3,
        ..DriverLimits::default()
    });
    let now = Instant::now();
    state
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.into()));
    assert_eq!(
        connection
            .progress_or_wait(now, now + Duration::from_secs(1), |_, _, _| panic!(
                "carry continuation"
            ))
            .unwrap(),
        WaitOutcome::Progress
    );
    assert!(connection.buffered_input_bytes() > 0);
    connection.port_mut().state = PortState::Paused;
    connection
        .progress_or_wait(now, now + Duration::from_secs(1), |_, interest, _| {
            assert_eq!(interest, WaitInterest::default());
            Ok(WaitOutcome::Deadline)
        })
        .unwrap();
}

#[test]
fn backend_work_and_terminal_state_return_without_os_wait() {
    let (mut connection, _) = connection(DriverLimits::default());
    let now = Instant::now();
    connection.port_mut().backend_pending = 1;
    assert_eq!(
        connection
            .progress_or_wait(now, now + Duration::from_secs(1), |_, _, _| panic!(
                "backend completion must be observable"
            ))
            .unwrap(),
        WaitOutcome::Progress
    );
    connection.close();
    assert_eq!(
        connection
            .progress_or_wait(now, now + Duration::from_secs(1), |_, _, _| panic!(
                "closed owner cannot wait"
            ))
            .unwrap(),
        WaitOutcome::Closed
    );
}
#[test]
fn nonconsuming_snapshot_keeps_raw_carry_and_deadlines_without_charging_pending_probes() {
    let now = Instant::now();
    let end = now + Duration::from_secs(9);
    let (mut c, state) = connection(DriverLimits {
        work_units: 3,
        assembly_timeout: Duration::from_secs(2),
        ..Default::default()
    });
    state
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data([FRAME, FRAME].concat()));
    c.poll(now);
    let calls = state.borrow().read_calls;
    c.inspect_wait(now, end, |_, interest, _, runnable| {
        assert!(runnable);
        assert!(interest.read);
    });
    assert_eq!(
        state.borrow().read_calls,
        calls,
        "inspection cannot consume IO"
    );
    for _ in 0..10 {
        c.poll(now);
    }
    c.inspect_wait(now, end, |_, _, deadline, runnable| {
        assert!(!runnable);
        assert_eq!(deadline, end);
    });
    state
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME[..3].to_vec()));
    for _ in 0..4 {
        c.poll(now);
    }
    c.inspect_wait(now, end, |_, interest, deadline, runnable| {
        assert!(!runnable, "incomplete frame needs external bytes");
        assert!(interest.read);
        assert_eq!(deadline, now + Duration::from_secs(2));
    });
}
