//! One isolated test process observes allocations only during submit.
mod support;
use ninep_client::AdmissionError;
use ninep_client::Limits;
use ninep_wire::Reply;
use ninep_wire::Request;
use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
static WATCH: AtomicBool = AtomicBool::new(false);
static LARGE: AtomicUsize = AtomicUsize::new(0);
struct ObservedSystem;
fn record(size: usize) {
    if size >= 60000 && WATCH.load(Ordering::Relaxed) {
        LARGE.fetch_add(1, Ordering::Relaxed);
    }
}
// SAFETY: every allocation/deallocation is forwarded unchanged to System.
unsafe impl GlobalAlloc for ObservedSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: ObservedSystem = ObservedSystem;
struct Watching;
impl Drop for Watching {
    fn drop(&mut self) {
        WATCH.store(false, Ordering::Relaxed);
    }
}
#[test]
fn oversized_write_rejects_before_encoded_allocation_without_changing_state() {
    let mut core = support::ready(Limits {
        max_frame: 256,
        ..Limits::default()
    });
    support::attach(&mut core, 1);
    support::roundtrip(
        &mut core,
        &Request::Open { fid: 1, mode: 2 },
        Reply::Open {
            qid: support::qid(20),
            iounit: 0,
        },
    );
    // Caller-owned storage and the globally valid frame are built before watching.
    let request = Request::Write {
        fid: 1,
        offset: 17,
        data: vec![42; 65000],
    };
    assert_eq!(request.encoded_len().unwrap(), 65023);
    assert_eq!(request.to_packet(0).unwrap().data.len(), 65016);
    let usage = core.usage();
    let fid = core.fid(1);
    assert!(core.front().is_none());
    LARGE.store(0, Ordering::Relaxed);
    WATCH.store(true, Ordering::Relaxed);
    let watching = Watching;
    let result = core.submit(&request);
    drop(watching);
    assert_eq!(
        result,
        Err(AdmissionError::Output(
            ninep_transport::Error::FrameTooLarge {
                size: 65023,
                limit: 256,
            }
        ))
    );
    assert_eq!(core.usage(), usage);
    assert_eq!(core.fid(1), fid);
    assert!(core.front().is_none());
    assert!(core.completion().is_none());
    assert_eq!(
        LARGE.load(Ordering::Relaxed),
        0,
        "negotiated 256-byte admission must reject before copying the 65 KB Write payload"
    );
    // Earlier local fid validation keeps its established admission priority.
    let missing = Request::Write {
        fid: 999,
        offset: 0,
        data: vec![42; 65000],
    };
    assert_eq!(core.submit(&missing), Err(AdmissionError::UnknownFid));
}
