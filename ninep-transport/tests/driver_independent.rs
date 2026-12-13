#[path = "support/driver.rs"]
#[allow(dead_code)]
mod support;
use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::Error;
use ninep_transport::FrameId;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_transport::Termination;
use ninep_wire::Packet;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;
use support::*;

struct AckProbe {
    inner: FakePort,
    published: usize,
}
impl ProtocolPort for AckProbe {
    type Error = &'static str;
    fn state(&self) -> PortState {
        self.inner.state()
    }
    fn max_frame(&self) -> usize {
        self.inner.max_frame()
    }
    fn receive(&mut self, packet: Packet) -> Result<(), Self::Error> {
        assert_eq!(
            self.published, 2,
            "successful output bytes must be acknowledged before later ingress"
        );
        self.inner.receive(packet)
    }
    fn poll_backend(&mut self, budget: usize) -> Result<usize, Self::Error> {
        self.inner.poll_backend(budget)
    }
    fn front(&self) -> Option<(FrameId, &[u8])> {
        self.inner.front()
    }
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), Error> {
        self.inner.written(id, count)?;
        self.published = self.published.checked_add(count).unwrap();
        Ok(())
    }
    fn close(&mut self, cause: CloseCause) {
        self.inner.close(cause);
    }
}

#[test]
fn successful_write_ack_is_observable_at_the_following_public_receive_entry() {
    let shared = Rc::new(RefCell::new(IoState::default()));
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    shared
        .borrow_mut()
        .writes
        .extend([WriteStep::Limit(2), WriteStep::Block]);
    let mut port = FakePort::new(shared.clone());
    let frame = port.enqueue(&FRAME);
    let mut driver = Connection::new(
        FakeIo(shared),
        AckProbe {
            inner: port,
            published: 0,
        },
        DriverLimits::default(),
    )
    .unwrap();
    let report = driver.poll(Instant::now());
    assert!(!report.closed);
    assert_eq!((report.written_bytes, report.received_packets), (2, 1));
    assert_eq!(driver.port().published, 2);
    assert_eq!(
        driver.port().inner.output.front(),
        Some((frame, &FRAME[2..]))
    );
}

#[test]
fn small_work_and_byte_budgets_progress_all_three_competing_directions() {
    for work_units in [3, 4, 64] {
        for io_bytes in [1, 7, 19] {
            let limits = DriverLimits {
                work_units,
                io_bytes,
                ..DriverLimits::default()
            };
            let (mut driver, shared) = connection(limits);
            driver.port_mut().backend_pending = 32;
            for _ in 0..32 {
                driver.port_mut().enqueue(&FRAME);
            }
            shared.borrow_mut().reads.push_back(ReadStep::Data(
                [VERSION.as_slice(), FRAME.as_slice(), FRAME.as_slice()].concat(),
            ));
            let now = Instant::now();
            for _ in 0..1024 {
                let report = driver.poll(now);
                assert!(report.work_units <= work_units, "{limits:?}: {report:?}");
                assert!(report.io_bytes <= io_bytes, "{limits:?}: {report:?}");
                assert_eq!(
                    report.io_bytes,
                    report.read_bytes.checked_add(report.written_bytes).unwrap()
                );
                assert!(driver.buffered_input_bytes() <= 65_536 + 4096);
                assert!(driver.allocated_input_bytes() <= 65_529);
                assert!(!report.closed);
                if driver.port().incoming.len() == 3 {
                    break;
                }
            }
            assert_eq!(
                driver
                    .port()
                    .incoming
                    .iter()
                    .map(|packet| packet.kind)
                    .collect::<Vec<_>>(),
                [100, 109, 109],
                "{limits:?}"
            );
            assert!(
                !shared.borrow().output.is_empty(),
                "output was starved: {limits:?}"
            );
            assert!(
                !driver.port().backend_seen.is_empty(),
                "backend was starved: {limits:?}"
            );
        }
    }
}

#[test]
fn exact_default_byte_cap_stops_before_a_fifth_maximum_frame() {
    let (mut driver, shared) = connection(DriverLimits::default());
    let mut bytes = vec![0xa5; 65_536];
    bytes[..7].copy_from_slice(&[0, 0, 1, 0, 255, 52, 18]);
    for _ in 0..5 {
        driver.port_mut().enqueue(&bytes);
    }
    let now = Instant::now();
    let first = driver.poll(now);
    assert_eq!((first.io_bytes, first.written_bytes), (262_144, 262_144));
    assert!(first.work_units <= 64);
    assert_eq!(driver.port().output.len(), 1);
    assert_eq!(driver.port().output.retained_bytes(), 65_536);
    assert_eq!(shared.borrow().output, bytes.repeat(4));
    assert_eq!(driver.poll(now).written_bytes, 65_536);
    assert!(driver.port().output.is_empty());
    assert_eq!(shared.borrow().output, bytes.repeat(5));
}

#[test]
fn paused_complete_head_ends_assembly_but_partial_successor_keeps_exact_old_deadline() {
    let limits = DriverLimits {
        assembly_timeout: Duration::from_millis(10),
        write_stall_timeout: Duration::from_millis(100),
        ..DriverLimits::default()
    };
    let (mut driver, shared) = connection(limits);
    driver.port_mut().mode = Mode::VersionPause(7);
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), FRAME.as_slice(), &FRAME[..3]].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    let now = Instant::now();
    assert!(!driver.poll(now).closed);
    assert_eq!(driver.port().incoming.len(), 1);
    assert!(!driver.poll(now + Duration::from_millis(9)).closed);
    assert_eq!(driver.port().incoming.len(), 2);
    assert_eq!(driver.buffered_input_bytes(), 3);
    // Fresh bytes at the exact boundary cannot slide a deadline for bytes
    // already accepted in the original carry at now.
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME[3..].to_vec()));
    let reads = shared.borrow().read_calls;
    assert!(driver.poll(now + Duration::from_millis(10)).closed);
    assert_eq!(
        driver.termination().unwrap().cause(),
        CloseCause::AssemblyDeadline
    );
    assert_eq!(shared.borrow().read_calls, reads);
    assert_eq!(driver.port().incoming.len(), 2);
    assert_eq!(shared.borrow().closes, 1);
    driver.close();
    assert_eq!(shared.borrow().closes, 1);
}

#[test]
fn impossible_upper_header_in_paused_carry_fails_before_any_body_allocation() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().mode = Mode::VersionPause(7);
    shared.borrow_mut().reads.push_back(ReadStep::Data(
        [VERSION.as_slice(), &[255, 255, 255, 255]].concat(),
    ));
    shared.borrow_mut().writes.push_back(WriteStep::Block);
    assert!(driver.poll(Instant::now()).closed);
    assert!(
        matches!(driver.termination(), Some(Termination::Decode(error))
        if error.reason == Error::FrameTooLarge { size: u32::MAX as usize, limit: 65_536 })
    );
    assert_eq!(driver.port().incoming.len(), 1);
    assert_eq!(
        (
            driver.buffered_input_bytes(),
            driver.allocated_input_bytes()
        ),
        (0, 0)
    );
    assert_eq!(shared.borrow().closes, 1);
    assert!(shared.borrow().output.is_empty());
}

#[test]
fn closed_after_draining_is_neutral_with_retained_or_cleared_partial_output() {
    for prefix in [0, 2] {
        for cleared in [false, true] {
            let (mut driver, shared) = connection(DriverLimits::default());
            driver.port_mut().enqueue(&FRAME);
            driver.port_mut().state = PortState::Draining;
            if prefix != 0 {
                shared
                    .borrow_mut()
                    .writes
                    .push_back(WriteStep::Limit(prefix));
            }
            shared.borrow_mut().writes.push_back(WriteStep::Block);
            let now = Instant::now();
            assert!(!driver.poll(now).closed);
            assert_eq!(shared.borrow().output, FRAME[..prefix]);
            if cleared {
                driver.port_mut().output.clear();
            }
            driver.port_mut().state = PortState::Closed;
            let calls = (shared.borrow().read_calls, shared.borrow().write_calls);
            assert!(driver.poll(now + Duration::from_millis(1)).closed);
            assert_eq!(
                driver.termination().unwrap().cause(),
                CloseCause::PortClosed,
                "previous draining is not final-egress evidence: prefix={prefix}, cleared={cleared}"
            );
            assert_eq!(
                (shared.borrow().read_calls, shared.borrow().write_calls),
                calls
            );
            assert_eq!(shared.borrow().output, FRAME[..prefix]);
            assert_eq!(driver.port().closes, [CloseCause::PortClosed]);
            driver.close();
            drop(driver);
            assert_eq!(shared.borrow().closes, 1);
        }
    }
}

#[test]
fn currently_draining_with_no_output_is_a_positive_graceful_control() {
    let (mut driver, shared) = connection(DriverLimits::default());
    driver.port_mut().state = PortState::Draining;
    shared
        .borrow_mut()
        .reads
        .push_back(ReadStep::Data(FRAME.to_vec()));
    assert!(driver.poll(Instant::now()).closed);
    assert_eq!(driver.termination().unwrap().cause(), CloseCause::Graceful);
    assert_eq!(
        (shared.borrow().read_calls, shared.borrow().write_calls),
        (0, 0)
    );
    assert_eq!(driver.port().closes, [CloseCause::Graceful]);
    driver.close();
    assert_eq!(shared.borrow().closes, 1);
}
