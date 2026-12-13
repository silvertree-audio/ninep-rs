#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::Limits;
use ninep_server::ServerCore;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::TcpIo;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::Event;
use pending::Probe;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::time::Instant;
const BOUND: Duration = Duration::from_secs(3);
#[derive(Clone)]
struct Stats {
    reads: Vec<(u64, u64)>,
    retired: Vec<u64>,
    cancels: Vec<u64>,
    controls: usize,
}
enum Command {
    Event(u64, Event),
    Stats(mpsc::SyncSender<Stats>),
}
struct Worker {
    stop: Arc<AtomicBool>,
    join: Option<thread::JoinHandle<()>>,
    command: mpsc::Sender<Command>,
    address: SocketAddr,
}
impl Worker {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let (tx, rx) = mpsc::channel();
        let join = thread::spawn(move || {
            let mut peers = Vec::new();
            while !flag.load(Ordering::Acquire) {
                for _ in 0..2 {
                    match listener.accept() {
                        Ok((stream, _)) if peers.len() < 2 => {
                            let (b, h) = Probe::new();
                            peers.push((
                                Connection::new(
                                    TcpIo::new(stream).unwrap(),
                                    ServerCore::new(b, Limits::default()).unwrap(),
                                    DriverLimits::default(),
                                )
                                .unwrap(),
                                h,
                            ));
                        }
                        Ok((s, _)) => drop(s),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                        Err(e) => panic!("accept {e}"),
                    }
                }
                for command in rx.try_iter().take(4) {
                    if let Some((c, h)) = peers.first() {
                        match command {
                            Command::Event(offset, event) => {
                                let id = h
                                    .borrow()
                                    .starts
                                    .iter()
                                    .find_map(|(id, r, _)| {
                                        matches!(r,Request::Read{offset:o,..}if *o==offset)
                                            .then_some(*id)
                                    })
                                    .expect("requested read is admitted");
                                pending::event(h, id, event);
                            }
                            Command::Stats(reply) => {
                                let s = h.borrow();
                                let reads = s
                                    .starts
                                    .iter()
                                    .filter_map(|(id, r, _)| {
                                        if let Request::Read { offset, .. } = r {
                                            Some((*offset, *id))
                                        } else {
                                            None
                                        }
                                    })
                                    .collect();
                                let _ = reply.try_send(Stats {
                                    reads,
                                    retired: s.retired.iter().map(|r| r.0).collect(),
                                    cancels: s.cancels.clone(),
                                    controls: c.port().usage().controls,
                                });
                            }
                        }
                    }
                }
                let now = Instant::now();
                for (c, _) in &mut peers {
                    c.poll(now);
                }
                thread::sleep(Duration::from_millis(1));
            }
            for (c, _) in &mut peers {
                c.close();
            }
        });
        Self {
            stop,
            join: Some(join),
            command: tx,
            address,
        }
    }
    fn stats(&self) -> Stats {
        let (tx, rx) = mpsc::sync_channel(1);
        self.command.send(Command::Stats(tx)).unwrap();
        rx.recv_timeout(BOUND).unwrap()
    }
    fn event(&self, offset: u64, event: Event) {
        self.command.send(Command::Event(offset, event)).unwrap();
    }
    fn finish(mut self) {
        self.stop.store(true, Ordering::Release);
        self.join.take().unwrap().join().unwrap();
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}
struct Peer(TcpStream);
impl Peer {
    fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect_timeout(&address, BOUND).unwrap();
        stream.set_read_timeout(Some(BOUND)).unwrap();
        stream.set_write_timeout(Some(BOUND)).unwrap();
        Self(stream)
    }
    fn send(&mut self, tag: u16, request: Request) {
        self.0
            .write_all(&request.to_packet(tag).unwrap().encode().unwrap())
            .unwrap();
    }
    fn read(&mut self) -> (u16, Reply) {
        let mut prefix = [0; 4];
        self.0.read_exact(&mut prefix).unwrap();
        let n = u32::from_le_bytes(prefix) as usize;
        assert!((7..=8192).contains(&n));
        let mut bytes = vec![0; n];
        bytes[..4].copy_from_slice(&prefix);
        self.0.read_exact(&mut bytes[4..]).unwrap();
        let p = Packet::decode(&bytes).unwrap();
        (p.tag, Reply::from_packet(&p).unwrap())
    }
    fn call(&mut self, tag: u16, request: Request) -> Reply {
        self.send(tag, request);
        let (t, r) = self.read();
        assert_eq!(t, tag);
        r
    }
    fn ready(&mut self) {
        assert!(matches!(
            self.call(
                u16::MAX,
                Request::Version {
                    msize: 8192,
                    version: "9P2000".into()
                }
            ),
            Reply::Version { msize: 8192, .. }
        ));
        assert!(matches!(
            self.call(
                1,
                Request::Attach {
                    fid: 0,
                    afid: u32::MAX,
                    uname: "tcp-peer".into(),
                    aname: "".into()
                }
            ),
            Reply::Attach { .. }
        ));
    }
}
#[test]
fn real_core_pending_reads_write_flush_and_second_connection_progress() {
    let worker = Worker::new();
    let mut a = Peer::connect(worker.address);
    a.ready();
    assert!(matches!(
        a.call(
            2,
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()]
            }
        ),
        Reply::Walk { .. }
    ));
    assert!(matches!(
        a.call(3, Request::Open { fid: 1, mode: 2 }),
        Reply::Open { .. }
    ));
    a.send(
        10,
        Request::Read {
            fid: 1,
            offset: 0,
            count: 100,
        },
    );
    a.send(
        11,
        Request::Read {
            fid: 1,
            offset: 1,
            count: 100,
        },
    );
    assert_eq!(
        a.call(
            12,
            Request::Write {
                fid: 1,
                offset: 0,
                data: vec![0, 255, 1]
            }
        ),
        Reply::Write { count: 3 }
    );
    assert_eq!(a.call(13, Request::Flush { oldtag: 300 }), Reply::Flush);
    let mut b = Peer::connect(worker.address);
    b.ready();
    assert!(matches!(
        b.call(2, Request::Stat { fid: 0 }),
        Reply::Stat { .. }
    ));
    let before = worker.stats();
    assert_eq!(before.reads.len(), 2);
    let held = before.reads.iter().find(|r| r.0 == 1).unwrap().1;
    let cancelled = before.reads.iter().find(|r| r.0 == 0).unwrap().1;
    a.send(20, Request::Flush { oldtag: 10 });
    a.send(21, Request::Flush { oldtag: 20 });
    a.send(22, Request::Flush { oldtag: 10 });
    let until = Instant::now() + BOUND;
    loop {
        let stats = worker.stats();
        if stats.cancels == [cancelled] && stats.controls == 3 {
            break;
        }
        assert!(
            Instant::now() < until,
            "owned TCP flushes were not admitted before normal completion"
        );
        thread::sleep(Duration::from_millis(5));
    }
    worker.event(0, Event::Normal);
    assert_eq!(
        a.read(),
        (
            10,
            Reply::Read {
                data: b"normal bytes".to_vec()
            }
        )
    );
    worker.event(0, Event::Ack);
    for tag in [20, 21, 22] {
        assert_eq!(a.read(), (tag, Reply::Flush));
    }
    assert_eq!(worker.stats().cancels, [cancelled]);
    a.0.shutdown(Shutdown::Both).unwrap();
    drop(a);
    assert!(matches!(
        b.call(3, Request::Stat { fid: 0 }),
        Reply::Stat { .. }
    ));
    let until = Instant::now() + BOUND;
    loop {
        let stats = worker.stats();
        if stats.retired.contains(&held) {
            assert_eq!(stats.retired, [held]);
            break;
        }
        assert!(
            Instant::now() < until,
            "owned TCP disconnect did not retire pending token"
        );
        thread::sleep(Duration::from_millis(1));
    }
    drop(b);
    worker.finish();
    println!("PASS: real server core pending reads and unrelated TCP progress");
}
