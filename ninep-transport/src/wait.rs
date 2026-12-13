//! Optional owner-supplied waiting; no OS descriptor or runtime dependency.
use super::Connection;
use crate::NonblockingIo;
use crate::PortState;
use crate::ProtocolPort;
use std::io;
use std::time::Instant;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WaitInterest {
    pub read: bool,
    pub write: bool,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WaitOutcome {
    /// Bounded progress produced deliveries/backend work, or has continuation.
    Progress,
    /// Readiness is only permission to try again, never a protocol completion.
    Activity,
    Deadline,
    Interrupted,
    Closed,
}
impl<I: NonblockingIo, P: ProtocolPort> Connection<I, P> {
    /// Drive one bounded turn, then optionally wait with the same borrowed IO
    /// owner. Callers drain existing completions before entering this method.
    /// Computing the wait after a fresh poll makes intervening port mutation
    /// visible; no stale readiness snapshot is cached or exposed.
    ///
    /// The adapter accounts for TLS/internal buffers, cross-direction interests
    /// and local cancellation/backend wake sources. It must not perform protocol
    /// IO or claim a reply, and returns on readiness, deadline or interruption.
    pub fn progress_or_wait(
        &mut self,
        now: Instant,
        caller_deadline: Instant,
        wait: impl FnOnce(&mut I, WaitInterest, Instant) -> io::Result<WaitOutcome>,
    ) -> io::Result<WaitOutcome> {
        let progress = self.poll(now);
        if progress.closed {
            return Ok(WaitOutcome::Closed);
        }
        if now >= caller_deadline {
            return Ok(WaitOutcome::Deadline);
        }
        if progress.received_packets != 0
            || progress.backend_work != 0
            || progress.work_units >= self.limits.work_units
            || progress.io_bytes >= self.limits.io_bytes
            || self.assembly_dirty
            || (self.port.state() == PortState::Accepting && self.start < self.end)
        {
            return Ok(WaitOutcome::Progress);
        }
        let mut deadline = caller_deadline;
        if let Some(assembly) = self
            .assembly_since
            .and_then(|start| start.checked_add(self.limits.assembly_timeout))
        {
            deadline = deadline.min(assembly);
        }
        if let Some(stall) = self
            .head
            .and_then(|(_, start)| start.checked_add(self.limits.write_stall_timeout))
        {
            deadline = deadline.min(stall);
        }
        if now >= deadline {
            return Ok(WaitOutcome::Deadline);
        }
        let interest = WaitInterest {
            read: self.port.state() == PortState::Accepting,
            write: self.port.front().is_some(),
        };
        wait(&mut self.io, interest, deadline)
    }
}

impl<I: NonblockingIo, P: ProtocolPort> Connection<I, P> {
    /// Non-consuming snapshot for an owner combining multiple IO sources.
    /// Backend readiness is port-specific; callers must include that separately.
    /// Pending backend probes or an exhausted work counter are not themselves
    /// evidence of runnable work. No scheduling budgets are changed here.
    pub fn inspect_wait<R>(
        &self,
        now: Instant,
        caller_deadline: Instant,
        inspect: impl FnOnce(&I, WaitInterest, Instant, bool) -> R,
    ) -> R {
        let mut deadline = caller_deadline;
        if let Some(d) = self
            .assembly_since
            .and_then(|s| s.checked_add(self.limits.assembly_timeout))
        {
            deadline = deadline.min(d);
        }
        if let Some(d) = self
            .head
            .and_then(|(_, s)| s.checked_add(self.limits.write_stall_timeout))
        {
            deadline = deadline.min(d);
        }
        let accepting = self.port.state() == PortState::Accepting;
        let immediate = self.termination.is_some()
            || now >= deadline
            || self.assembly_dirty
            || (accepting && self.start < self.end);
        inspect(
            &self.io,
            WaitInterest {
                read: accepting,
                write: self.port.front().is_some(),
            },
            deadline,
            immediate,
        )
    }
}
