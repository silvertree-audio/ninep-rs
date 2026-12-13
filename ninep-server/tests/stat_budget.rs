//! One isolated test process measures only receive's large output allocation.
//! The allocator delegates directly to System; production code remains safe Rust.
mod support;
use ninep_server::*;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::convert::Infallible;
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
// SAFETY: every allocation/deallocation is delegated unchanged to System.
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
impl Watching {
    fn start() -> Self {
        LARGE.store(0, Ordering::Relaxed);
        WATCH.store(true, Ordering::Relaxed);
        Self
    }
}
impl Drop for Watching {
    fn drop(&mut self) {
        WATCH.store(false, Ordering::Relaxed);
    }
}
struct Prebuilt(Option<Stat>);
impl Backend for Prebuilt {
    type Fid = ();
    type Pending = Infallible;
    fn start(&mut self, _: Context, r: &Request, _: &FidTable<()>) -> Start<(), Infallible> {
        Start::Ready(match r {
            Request::Attach { .. } => Ok(BackendReply {
                reply: Reply::Attach {
                    qid: Qid {
                        kind: 0x80,
                        version: 0,
                        path: 0,
                    },
                },
                replacement: Some(()),
            }),
            Request::Stat { .. } => Ok(BackendReply {
                reply: Reply::Stat {
                    stat: self.0.take().unwrap(),
                },
                replacement: None,
            }),
            _ => Err("unsupported".into()),
        })
    }
    fn poll(&mut self, _: Context, p: &mut Infallible) -> BackendEvent<()> {
        match *p {}
    }
    fn cancel(&mut self, _: Context, p: &mut Infallible) -> CancelDisposition {
        match *p {}
    }
    fn hard_retire(&mut self, p: Infallible, _: RetireReason) {
        match p {}
    }
    fn close_fid(&mut self, _: ()) {}
}
#[test]
fn oversized_stat_is_rejected_before_allocating_encoded_output() {
    // Backend-owned name is constructed outside the observed receive boundary.
    let stat = Stat {
        kind: 0,
        dev: 0,
        qid: Qid {
            kind: 0,
            version: 0,
            path: 1,
        },
        mode: 0o444,
        atime: 0,
        mtime: 0,
        length: 0,
        name: "x".repeat(65000),
        uid: "u".into(),
        gid: "g".into(),
        muid: String::new(),
    };
    let mut server = ServerCore::new(Prebuilt(Some(stat)), Limits::default()).unwrap();
    support::ready(&mut server, 256);
    support::attach(&mut server, 0);
    let packet = Request::Stat { fid: 0 }.to_packet(2).unwrap();
    let guard = Watching::start();
    let result = server.receive(packet);
    drop(guard);
    assert!(result.is_ok());
    assert_eq!(
        LARGE.load(Ordering::Relaxed),
        0,
        "negotiated256byte reservation must reject oversized Stat before allocating its roughly65KB encoded output"
    );
    let (_, reply) = support::take(&mut server).unwrap();
    assert!(matches!(reply, Reply::Error { .. }));
    assert_eq!(server.status(), Status::Ready);
}
