//! Portable bounded framing mechanics, independent of IO and applications.
#![no_std]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use core::fmt;
mod decoder;
#[cfg(feature = "std")]
mod driver;
#[cfg(feature = "std")]
mod memory;
mod output;
#[cfg(feature = "std")]
mod port;
#[cfg(feature = "std")]
mod tcp;
#[cfg(all(feature = "std", unix))]
mod unix;
pub use decoder::DecodeError;
pub use decoder::Feed;
pub use decoder::FrameDecoder;
#[cfg(feature = "std")]
pub use driver::Connection;
#[cfg(feature = "std")]
pub use driver::DriverLimits;
#[cfg(feature = "std")]
pub use driver::PollReport;
#[cfg(feature = "std")]
pub use driver::RECEIVE_CARRY_BYTES;
#[cfg(feature = "std")]
pub use driver::Termination;
#[cfg(feature = "std")]
pub use driver::WaitInterest;
#[cfg(feature = "std")]
pub use driver::WaitOutcome;
#[cfg(feature = "std")]
pub use memory::MemoryIo;
pub use output::FrameId;
pub use output::OutputQueue;
pub use output::QueueLimits;
#[cfg(feature = "std")]
pub use port::CloseCause;
#[cfg(feature = "std")]
pub use port::NonblockingIo;
#[cfg(feature = "std")]
pub use port::PortState;
#[cfg(feature = "std")]
pub use port::ProtocolPort;
#[cfg(feature = "std")]
pub use tcp::TcpIo;
#[cfg(all(feature = "std", unix))]
pub use unix::UnixIo;

/// Local configuration, malformed input, capacity, or acknowledgement failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidLimit,
    PartialFrame,
    Poisoned,
    InvalidFrame { size: usize },
    FrameTooLarge { size: usize, limit: usize },
    QueueFull,
    ByteLimit,
    InvalidAcknowledgement,
    IdentityExhausted,
    AllocationFailed,
}
impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}
impl core::error::Error for Error {}

fn valid_frame_limit(limit: usize) -> bool {
    (7..=ninep_wire::MAX_FRAME).contains(&limit)
}
