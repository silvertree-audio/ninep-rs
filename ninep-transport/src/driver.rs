#[path = "wait.rs"]
mod wait;
use crate::CloseCause;
use crate::DecodeError;
use crate::Error;
use crate::FrameDecoder;
use crate::FrameId;
use crate::NonblockingIo;
use crate::PortState;
use crate::ProtocolPort;
use std::io;
use std::time::Duration;
use std::time::Instant;
pub use wait::WaitInterest;
pub use wait::WaitOutcome;

pub const RECEIVE_CARRY_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverLimits {
    pub work_units: usize,
    pub io_bytes: usize,
    pub assembly_timeout: Duration,
    pub write_stall_timeout: Duration,
}
impl Default for DriverLimits {
    fn default() -> Self {
        Self {
            work_units: 64,
            io_bytes: 262_144,
            assembly_timeout: Duration::from_secs(30),
            write_stall_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug)]
pub enum Termination<E> {
    Closed(CloseCause),
    Decode(DecodeError),
    Protocol(E),
    Mechanics(Error),
    Contract(&'static str),
}
impl<E> Termination<E> {
    pub fn cause(&self) -> CloseCause {
        match self {
            Self::Closed(cause) => *cause,
            Self::Decode(_) => CloseCause::MalformedFrame,
            Self::Protocol(_) => CloseCause::ProtocolError,
            Self::Mechanics(_) | Self::Contract(_) => CloseCause::InvalidPort,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PollReport {
    pub work_units: usize,
    pub io_bytes: usize,
    pub read_bytes: usize,
    pub written_bytes: usize,
    pub received_packets: usize,
    pub backend_work: usize,
    pub closed: bool,
}

/// One ordered IO owner. Protocol queues and semantic state remain in port.
pub struct Connection<I: NonblockingIo, P: ProtocolPort> {
    io: I,
    port: P,
    limits: DriverLimits,
    termination: Option<Termination<P::Error>>,
    close_error: Option<io::ErrorKind>,
    decoder: FrameDecoder,
    carry: [u8; RECEIVE_CARRY_BYTES],
    start: usize,
    end: usize,
    carry_at: Option<Instant>,
    assembly_since: Option<Instant>,
    assembly_origin: Option<Instant>,
    assembly_dirty: bool,
    head: Option<(FrameId, Instant)>,
    last_now: Option<Instant>,
    next_turn: u8,
    draining: bool,
}
impl<I: NonblockingIo, P: ProtocolPort> Connection<I, P> {
    pub fn new(mut io: I, mut port: P, limits: DriverLimits) -> Result<Self, Error> {
        let decoder = FrameDecoder::new(port.max_frame());
        if !(3..=64).contains(&limits.work_units)
            || !(1..=262_144).contains(&limits.io_bytes)
            || limits.assembly_timeout.is_zero()
            || limits.write_stall_timeout.is_zero()
            || decoder.is_err()
        {
            port.close(CloseCause::InvalidConfiguration);
            let _ = io.close();
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            io,
            port,
            limits,
            termination: None,
            close_error: None,
            decoder: decoder.expect("validated decoder limit"),
            carry: [0; RECEIVE_CARRY_BYTES],
            start: 0,
            end: 0,
            carry_at: None,
            assembly_since: None,
            assembly_origin: None,
            assembly_dirty: false,
            head: None,
            last_now: None,
            next_turn: 0,
            draining: false,
        })
    }
    pub fn port(&self) -> &P {
        &self.port
    }
    /// Mutations are observed at the next poll's injected owner boundary.
    pub fn port_mut(&mut self) -> &mut P {
        &mut self.port
    }
    pub fn termination(&self) -> Option<&Termination<P::Error>> {
        self.termination.as_ref()
    }
    pub fn close_error(&self) -> Option<io::ErrorKind> {
        self.close_error
    }
    pub fn buffered_input_bytes(&self) -> usize {
        self.decoder.buffered_bytes() + self.end - self.start
    }
    pub fn allocated_input_bytes(&self) -> usize {
        self.decoder.allocated_bytes()
    }
    pub fn poll(&mut self, now: Instant) -> PollReport {
        let mut report = PollReport::default();
        if self.termination.is_none() {
            if self.last_now.is_some_and(|previous| now < previous) {
                self.finish(Termination::Closed(CloseCause::ClockRegressed));
            } else {
                self.last_now = Some(now);
            }
        }
        let mut read_blocked = false;
        let mut write_blocked = false;
        let mut backend_idle = false;
        let mut idle_turns = 0;
        while self.termination.is_none()
            && report.work_units < self.limits.work_units
            && report.io_bytes < self.limits.io_bytes
        {
            self.synchronize(now, &mut report);
            if self.termination.is_some()
                || report.work_units == self.limits.work_units
                || report.io_bytes == self.limits.io_bytes
            {
                break;
            }
            let turn = self.next_turn;
            self.next_turn = (self.next_turn + 1) % 3;
            let serviced = match turn {
                0 => self.write(now, &mut report, &mut write_blocked),
                1 => self.input(now, &mut report, &mut read_blocked),
                _ => self.backend(&mut report, &mut backend_idle),
            };
            self.synchronize(now, &mut report);
            idle_turns = if serviced { 0 } else { idle_turns + 1 };
            if idle_turns == 3 {
                break;
            }
        }
        report.closed = self.termination.is_some();
        report
    }
    pub fn close(&mut self) {
        self.finish(Termination::Closed(CloseCause::Requested));
    }
    fn finish(&mut self, termination: Termination<P::Error>) {
        if self.termination.is_none() {
            let cause = termination.cause();
            self.termination = Some(termination);
            self.port.close(cause);
            self.close_error = self.io.close().err().map(|error| error.kind());
            self.clear_input();
            self.head = None;
        }
    }

    fn clear_input(&mut self) {
        self.start = 0;
        self.end = 0;
        self.carry_at = None;
        self.assembly_since = None;
        self.assembly_origin = None;
        self.assembly_dirty = false;
        self.decoder = FrameDecoder::new(self.decoder.max_frame()).expect("existing valid limit");
    }

    fn observe_input(&mut self) {
        self.assembly_dirty = false;
        let prefix = self.decoder.length_prefix();
        let mut header = [0; 4];
        header[..prefix.len()].copy_from_slice(prefix);
        let take = (4 - prefix.len()).min(self.end - self.start);
        header[prefix.len()..prefix.len() + take]
            .copy_from_slice(&self.carry[self.start..self.start + take]);
        let owned = self.buffered_input_bytes();
        if owned == 0 {
            self.assembly_origin = None;
            self.assembly_since = None;
        } else if prefix.len() + take < 4 {
            self.assembly_since = self.assembly_origin;
        } else {
            let size = u32::from_le_bytes(header) as usize;
            let reason = if size < 7 {
                Some(Error::InvalidFrame { size })
            } else if size > ninep_wire::MAX_FRAME {
                Some(Error::FrameTooLarge {
                    size,
                    limit: ninep_wire::MAX_FRAME,
                })
            } else {
                None
            };
            if let Some(reason) = reason {
                self.finish(Termination::Decode(DecodeError {
                    consumed: 0,
                    reason,
                }));
            } else {
                // Completeness is a raw length observation, not epoch admission.
                self.assembly_since = if owned < size {
                    self.assembly_origin
                } else {
                    None
                };
            }
        }
    }

    fn synchronize(&mut self, now: Instant, report: &mut PollReport) {
        if self.termination.is_some() {
            return;
        }
        match self.port.state() {
            PortState::Closed => {
                self.finish(Termination::Closed(CloseCause::PortClosed));
                return;
            }
            PortState::Draining => {
                if !self.draining {
                    self.clear_input();
                }
                self.draining = true;
            }
            _ if self.draining => {
                self.finish(Termination::Contract("draining port resumed ingress"));
                return;
            }
            _ => {}
        }
        if self.assembly_dirty
            && report.work_units < self.limits.work_units
            && report.io_bytes < self.limits.io_bytes
        {
            report.work_units += 1;
            self.observe_input();
            if self.termination.is_some() {
                return;
            }
        }
        let front = self.port.front().map(|(id, bytes)| (id, bytes.is_empty()));
        match front {
            Some((_, true)) => {
                self.finish(Termination::Contract("empty core output frame"));
                return;
            }
            Some((id, false)) if self.head.map(|head| head.0) != Some(id) => {
                self.head = Some((id, now));
            }
            None => self.head = None,
            _ => {}
        }
        if self.draining && front.is_none() {
            self.finish(Termination::Closed(CloseCause::Graceful));
        } else if !self.assembly_dirty
            && self
                .assembly_since
                .is_some_and(|start| now.duration_since(start) >= self.limits.assembly_timeout)
        {
            self.finish(Termination::Closed(CloseCause::AssemblyDeadline));
        } else if self.head.is_some_and(|(_, progress)| {
            now.duration_since(progress) >= self.limits.write_stall_timeout
        }) {
            self.finish(Termination::Closed(CloseCause::WriteDeadline));
        }
    }

    fn write(&mut self, now: Instant, report: &mut PollReport, blocked: &mut bool) -> bool {
        if *blocked {
            return false;
        }
        let Some((id, bytes)) = self.port.front() else {
            return false;
        };
        let count = bytes.len().min(self.limits.io_bytes - report.io_bytes);
        report.work_units += 1;
        match self.io.write(&bytes[..count]) {
            Ok(0) => self.finish(Termination::Closed(CloseCause::WriteZero)),
            Ok(written) if written > count => {
                self.finish(Termination::Closed(CloseCause::InvalidIo));
            }
            Ok(written) => {
                report.written_bytes += written;
                report.io_bytes += written;
                if let Err(error) = self.port.written(id, written) {
                    self.finish(Termination::Mechanics(error));
                } else {
                    // Publish the acknowledgement before another input turn.
                    self.head = self.port.front().map(|(next, _)| (next, now));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => *blocked = true,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => self.finish(Termination::Closed(CloseCause::WriteError(error.kind()))),
        }
        true
    }

    fn input(&mut self, now: Instant, report: &mut PollReport, blocked: &mut bool) -> bool {
        if self.port.state() != PortState::Accepting {
            return false;
        }
        if self.start < self.end {
            if self.limits.work_units - report.work_units < 3 {
                return false;
            }
            if self.decoder.buffered_bytes() == 0
                && let Err(error) = self.decoder.set_max_frame(self.port.max_frame())
            {
                self.finish(Termination::Mechanics(error));
                return true;
            }
            match self.decoder.feed(&self.carry[self.start..self.end]) {
                Ok(result) => {
                    self.start += result.consumed;
                    if let Some(packet) = result.packet {
                        report.work_units += 3;
                        report.received_packets += 1;
                        self.assembly_origin = if self.start < self.end {
                            self.carry_at
                        } else {
                            None
                        };
                        self.assembly_since = None;
                        self.assembly_dirty = self.start < self.end;
                        if let Err(error) = self.port.receive(packet) {
                            self.finish(Termination::Protocol(error));
                        }
                    }
                    if self.start == self.end {
                        self.start = 0;
                        self.end = 0;
                        self.carry_at = None;
                    }
                }
                Err(error) => self.finish(Termination::Decode(error)),
            }
            return true;
        }
        if *blocked {
            return false;
        }
        let count = RECEIVE_CARRY_BYTES.min(self.limits.io_bytes - report.io_bytes);
        report.work_units += 1;
        match self.io.read(&mut self.carry[..count]) {
            Ok(0) => self.finish(Termination::Closed(CloseCause::PeerEof)),
            Ok(read) if read > count => self.finish(Termination::Closed(CloseCause::InvalidIo)),
            Ok(read) => {
                self.start = 0;
                self.end = read;
                self.carry_at = Some(now);
                self.assembly_origin.get_or_insert(now);
                self.assembly_dirty = true;
                report.read_bytes += read;
                report.io_bytes += read;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => *blocked = true,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => self.finish(Termination::Closed(CloseCause::ReadError(error.kind()))),
        }
        true
    }

    fn backend(&mut self, report: &mut PollReport, idle: &mut bool) -> bool {
        if *idle {
            return false;
        }
        match self.port.poll_backend(1) {
            Ok(0) => {
                *idle = true;
                false
            }
            Ok(1) => {
                report.work_units += 1;
                report.backend_work += 1;
                true
            }
            Ok(_) => {
                self.finish(Termination::Contract(
                    "backend exceeded supplied work budget",
                ));
                true
            }
            Err(error) => {
                report.work_units += 1;
                report.backend_work += 1;
                self.finish(Termination::Protocol(error));
                true
            }
        }
    }
}
impl<I: NonblockingIo, P: ProtocolPort> Drop for Connection<I, P> {
    fn drop(&mut self) {
        self.close();
    }
}
