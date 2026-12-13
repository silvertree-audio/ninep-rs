use crate::FrameId;
use ninep_wire::Packet;
use std::io;

/// Whether the single IO owner may deliver another complete inbound frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PortState {
    Accepting,
    /// Preserve bounded carry; continue output/backend work (e.g. Rversion).
    Paused,
    /// Stop ingress and finish queued output before closing the connection.
    Draining,
    /// Already closed: discard output and close IO with neutral PortClosed.
    /// The core retains its own reason; prior Draining never implies Graceful.
    Closed,
}

/// Transport disposition supplied once to the protocol owner's cleanup path.
/// The protocol core retains its own request delivery and resource information.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseCause {
    PeerEof,
    ReadError(io::ErrorKind),
    WriteError(io::ErrorKind),
    WriteZero,
    MalformedFrame,
    ProtocolError,
    InvalidPort,
    InvalidIo,
    InvalidConfiguration,
    AssemblyDeadline,
    WriteDeadline,
    ClockRegressed,
    Requested,
    Graceful,
    PortClosed,
}

/// Thin boundary between reusable protocol state and its one connection driver.
///
/// Normal receive performs at most one backend start/cancel and one fid close;
/// the driver conservatively charges three units including frame delivery.
/// poll_backend must not exceed its supplied work budget. Bulk hard retirement
/// is a separate bounded cleanup allowance, never a synchronous IO wait.
pub trait ProtocolPort {
    type Error;

    fn state(&self) -> PortState;
    /// Current policy limit; partial old decoder frames keep their old limit.
    fn max_frame(&self) -> usize;
    fn receive(&mut self, packet: Packet) -> Result<(), Self::Error>;
    /// Actual nonblocking backend poll/normal cleanup calls, at most budget.
    fn poll_backend(&mut self, budget: usize) -> Result<usize, Self::Error>;
    fn front(&self) -> Option<(FrameId, &[u8])>;
    /// Acknowledge before any later ingress; publication is core-owned.
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), crate::Error>;
    fn close(&mut self, cause: CloseCause);
}

/// Read/Write must return WouldBlock promptly rather than wait for readiness.
/// Positive counts cannot exceed the supplied slice. Read zero means EOF;
/// nonempty Write zero is terminal. close must be bounded and nonblocking.
pub trait NonblockingIo: io::Read + io::Write {
    fn close(&mut self) -> io::Result<()>;
}
