//! Single-owner, bounded 9P2000 server semantics, independent of IO/applications.
#![no_std]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

mod backend;
mod fid;
mod hello;
#[cfg(feature = "std")]
mod port;
mod server;
pub use backend::Backend;
pub use backend::BackendEvent;
pub use backend::BackendReply;
pub use backend::CancelDisposition;
pub use backend::Context;
pub use backend::Start;
pub use fid::FidEntry;
pub use fid::FidError;
pub use fid::FidState;
pub use fid::FidTable;
pub use hello::HelloBackend;
pub use hello::HelloFid;
pub use server::CloseReason;
pub use server::ConfigError;
pub use server::Limits;
pub use server::RetireReason;
pub use server::ServerCore;
pub use server::Status;
pub use server::Usage;
