//! Bounded sans-IO Plan 9 namespaces, union directories, and composable 9P2000 proxy backend.
#![no_std]
#![forbid(unsafe_code)]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

pub mod backend;
pub mod local;
pub mod mount;
pub mod path;
pub mod remote;
pub mod target;
pub mod union;
