use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::Error;
use ninep_transport::FrameId;
use ninep_transport::MemoryIo;
use ninep_transport::NonblockingIo;
use ninep_transport::OutputQueue;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_transport::QueueLimits;
use ninep_transport::TcpIo;
#[cfg(unix)]
use ninep_transport::UnixIo;
use ninep_wire::Packet;
use std::io;
use std::net::TcpListener;
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::thread;
use std::time::Duration;
use std::time::Instant;

const DEADLINE: Duration = Duration::from_secs(5);

struct EquivPort {
    state: PortState,
    max_frame: usize,
    incoming: Vec<Packet>,
    output: OutputQueue,
    reply_and_drain: Option<Packet>,
    closes: Vec<CloseCause>,
}

impl EquivPort {
    fn new() -> Self {
        Self {
            state: PortState::Accepting,
            max_frame: 65_536,
            incoming: Vec::new(),
            output: OutputQueue::new(QueueLimits {
                max_frame: 65_536,
                max_frames: 256,
                max_bytes: 16_777_216,
            })
            .unwrap(),
            reply_and_drain: None,
            closes: Vec::new(),
        }
    }

    fn enqueue(&mut self, packet: &Packet) -> FrameId {
        self.output.enqueue(packet).unwrap()
    }
}

impl ProtocolPort for EquivPort {
    type Error = &'static str;

    fn state(&self) -> PortState {
        self.state
    }

    fn max_frame(&self) -> usize {
        self.max_frame
    }

    fn receive(&mut self, packet: Packet) -> Result<(), Self::Error> {
        self.incoming.push(packet);
        if let Some(reply) = self.reply_and_drain.take() {
            self.enqueue(&reply);
            self.state = PortState::Draining;
        }
        Ok(())
    }

    fn poll_backend(&mut self, _budget: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }

    fn front(&self) -> Option<(FrameId, &[u8])> {
        self.output.front()
    }

    fn written(&mut self, id: FrameId, count: usize) -> Result<(), Error> {
        let _ = self.output.written(id, count)?;
        Ok(())
    }

    fn close(&mut self, cause: CloseCause) {
        self.closes.push(cause);
        self.output.clear();
        self.state = PortState::Closed;
    }
}

fn make_packet(kind: u8, tag: u16, payload_len: usize) -> Packet {
    let data = (0..payload_len)
        .map(|i| ((i * 31 + usize::from(tag) * 7 + usize::from(kind)) & 0xff) as u8)
        .collect();
    Packet { kind, tag, data }
}

fn encode_packet(packet: &Packet) -> Vec<u8> {
    let size = u32::try_from(packet.data.len() + 7).unwrap();
    let mut bytes = Vec::with_capacity(size as usize);
    bytes.extend_from_slice(&size.to_le_bytes());
    bytes.push(packet.kind);
    bytes.extend_from_slice(&packet.tag.to_le_bytes());
    bytes.extend_from_slice(&packet.data);
    bytes
}

fn write_all_nonblocking<I: NonblockingIo>(io: &mut I, bytes: &[u8]) {
    let deadline = Instant::now() + DEADLINE;
    let mut offset = 0;
    while offset < bytes.len() {
        match io.write(&bytes[offset..]) {
            Ok(n) => {
                assert!(n > 0);
                offset += n;
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "timed out writing bytes");
                thread::sleep(Duration::from_millis(1));
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => panic!("unexpected write error: {err}"),
        }
    }
}

fn memory_4096_pair() -> (MemoryIo, MemoryIo) {
    MemoryIo::pair(4096).unwrap()
}

fn memory_16_pair() -> (MemoryIo, MemoryIo) {
    MemoryIo::pair(16).unwrap()
}

#[cfg(unix)]
fn unix_pair() -> (UnixIo, UnixIo) {
    let (a, b) = UnixStream::pair().unwrap();
    (UnixIo::new(a).unwrap(), UnixIo::new(b).unwrap())
}

fn tcp_pair() -> (TcpIo, TcpIo) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = TcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    client.set_nodelay(true).unwrap();
    server.set_nodelay(true).unwrap();
    (TcpIo::new(client).unwrap(), TcpIo::new(server).unwrap())
}

fn assert_pipelined_bidirectional_exchange<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, io_b) = pair();
    let mut a = Connection::new(io_a, EquivPort::new(), DriverLimits::default()).unwrap();
    let mut b = Connection::new(io_b, EquivPort::new(), DriverLimits::default()).unwrap();

    let a_to_b = vec![
        make_packet(100, 1, 0),
        make_packet(104, 2, 12),
        make_packet(110, 3, 37),
        make_packet(116, 4, 128),
        make_packet(120, 5, 5),
        make_packet(124, 6, 251),
    ];
    let b_to_a = vec![
        make_packet(101, 10, 0),
        make_packet(105, 11, 19),
        make_packet(111, 12, 64),
        make_packet(117, 13, 200),
        make_packet(121, 14, 9),
        make_packet(125, 15, 73),
    ];

    for pkt in &a_to_b {
        a.port_mut().enqueue(pkt);
    }
    for pkt in &b_to_a {
        b.port_mut().enqueue(pkt);
    }

    let deadline = Instant::now() + DEADLINE;
    while a.port().incoming.len() < b_to_a.len()
        || b.port().incoming.len() < a_to_b.len()
        || !a.port().output.is_empty()
        || !b.port().output.is_empty()
    {
        let now = Instant::now();
        let ra = a.poll(now);
        let rb = b.poll(now);
        assert!(
            !ra.closed,
            "side A closed unexpectedly: {:?}",
            a.termination()
        );
        assert!(
            !rb.closed,
            "side B closed unexpectedly: {:?}",
            b.termination()
        );
        if ra.io_bytes == 0 && rb.io_bytes == 0 {
            assert!(now < deadline, "timed out in bidirectional exchange");
            thread::sleep(Duration::from_millis(1));
        }
    }

    assert_eq!(b.port().incoming, a_to_b);
    assert_eq!(a.port().incoming, b_to_a);
    assert!(a.termination().is_none());
    assert!(b.termination().is_none());
}

fn assert_partial_writes_and_backpressure<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, io_b) = pair();
    let writer_limits = DriverLimits {
        io_bytes: 5,
        ..DriverLimits::default()
    };
    let mut a = Connection::new(io_a, EquivPort::new(), writer_limits).unwrap();
    let mut b_port = EquivPort::new();
    b_port.state = PortState::Paused;
    let mut b = Connection::new(io_b, b_port, DriverLimits::default()).unwrap();

    let frames = vec![
        make_packet(116, 1, 21),
        make_packet(116, 2, 33),
        make_packet(116, 3, 47),
    ];
    for pkt in &frames {
        a.port_mut().enqueue(pkt);
    }

    // Drive several polls while B is paused: A makes bounded partial writes (or
    // hits WouldBlock on small rings) and B delivers nothing yet.
    let mut observed_partial_write = false;
    let mut now = Instant::now();
    for _ in 0..8 {
        now += Duration::from_millis(1);
        let ra = a.poll(now);
        let rb = b.poll(now);
        assert!(!ra.closed);
        assert!(!rb.closed);
        if ra.written_bytes > 0 && ra.written_bytes <= 5 {
            observed_partial_write = true;
        }
        assert!(b.port().incoming.is_empty());
    }
    assert!(observed_partial_write);

    // Resume B and finish draining all queued frames.
    b.port_mut().state = PortState::Accepting;
    let deadline = Instant::now() + DEADLINE;
    while b.port().incoming.len() < frames.len() || !a.port().output.is_empty() {
        now = Instant::now().max(now);
        let ra = a.poll(now);
        let rb = b.poll(now);
        assert!(!ra.closed);
        assert!(!rb.closed);
        if ra.io_bytes == 0 && rb.io_bytes == 0 {
            assert!(Instant::now() < deadline, "timed out draining after pause");
            thread::sleep(Duration::from_millis(1));
        }
    }

    assert_eq!(b.port().incoming, frames);
}

fn assert_peer_close_eof_and_graceful_shutdown<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, io_b) = pair();
    let req = make_packet(100, 7, 23);
    let reply = make_packet(101, 7, 31);

    let mut a = Connection::new(io_a, EquivPort::new(), DriverLimits::default()).unwrap();
    let mut b_port = EquivPort::new();
    b_port.reply_and_drain = Some(reply.clone());
    let mut b = Connection::new(io_b, b_port, DriverLimits::default()).unwrap();

    a.port_mut().enqueue(&req);

    let deadline = Instant::now() + DEADLINE;
    while a.termination().is_none() || b.termination().is_none() {
        let now = Instant::now();
        let ra = a.poll(now);
        let rb = b.poll(now);
        if ra.io_bytes == 0 && rb.io_bytes == 0 && (!ra.closed || !rb.closed) {
            assert!(now < deadline, "timed out waiting for graceful shutdown");
            thread::sleep(Duration::from_millis(1));
        }
    }

    assert_eq!(b.port().incoming, vec![req]);
    assert_eq!(b.termination().unwrap().cause(), CloseCause::Graceful);
    assert_eq!(b.port().closes, vec![CloseCause::Graceful]);

    assert_eq!(a.port().incoming, vec![reply]);
    assert_eq!(a.termination().unwrap().cause(), CloseCause::PeerEof);
    assert_eq!(a.port().closes, vec![CloseCause::PeerEof]);
}

fn assert_peer_abrupt_drop_without_close<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, mut io_b) = pair();
    let pkt = make_packet(109, 42, 5);
    let raw = encode_packet(&pkt);
    assert!(raw.len() <= 16);

    // Write a complete frame and drop the peer directly without calling close().
    write_all_nonblocking(&mut io_b, &raw);
    drop(io_b);

    let mut a = Connection::new(io_a, EquivPort::new(), DriverLimits::default()).unwrap();
    let deadline = Instant::now() + DEADLINE;
    while a.termination().is_none() {
        let now = Instant::now();
        let report = a.poll(now);
        if !report.closed && report.io_bytes == 0 {
            assert!(now < deadline, "timed out waiting for abrupt-drop PeerEof");
            thread::sleep(Duration::from_millis(1));
        }
    }

    assert_eq!(a.port().incoming, vec![pkt]);
    assert_eq!(a.termination().unwrap().cause(), CloseCause::PeerEof);
}

fn assert_assembly_deadline_expiration<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, mut io_b) = pair();
    let limits = DriverLimits {
        assembly_timeout: Duration::from_millis(20),
        write_stall_timeout: Duration::from_secs(10),
        ..DriverLimits::default()
    };
    let mut a = Connection::new(io_a, EquivPort::new(), limits).unwrap();

    // Send only 3 bytes of a 7-byte frame header and keep peer open.
    let partial = &encode_packet(&make_packet(109, 1, 0))[..3];
    write_all_nonblocking(&mut io_b, partial);

    let t0 = Instant::now();
    let deadline = t0 + DEADLINE;
    while a.buffered_input_bytes() < partial.len() {
        let report = a.poll(t0);
        assert!(!report.closed);
        if a.buffered_input_bytes() < partial.len() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for partial frame arrival"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    assert!(!a.poll(t0 + Duration::from_millis(10)).closed);
    let report = a.poll(t0 + Duration::from_millis(20));
    assert!(report.closed);
    assert_eq!(
        a.termination().unwrap().cause(),
        CloseCause::AssemblyDeadline
    );
    assert_eq!(
        (a.buffered_input_bytes(), a.allocated_input_bytes()),
        (0, 0)
    );

    // Keep peer alive until after deadline assertion so PeerEof cannot race.
    drop(io_b);
}

fn assert_write_stall_deadline_expiration<I: NonblockingIo>(pair: impl FnOnce() -> (I, I)) {
    let (io_a, io_b) = pair();
    let limits = DriverLimits {
        assembly_timeout: Duration::from_secs(10),
        write_stall_timeout: Duration::from_millis(20),
        ..DriverLimits::default()
    };
    let mut a = Connection::new(io_a, EquivPort::new(), limits).unwrap();
    let big = make_packet(116, 9, 16_384);

    // Fill outbound transport buffers at constant timestamp t0 while peer never reads.
    let t0 = Instant::now();
    let mut stalled = false;
    for _ in 0..1024 {
        while a.port().output.len() < 2 {
            a.port_mut().enqueue(&big);
        }
        let report = a.poll(t0);
        assert!(!report.closed, "closed early: {:?}", a.termination());
        if report.written_bytes == 0 && a.port().front().is_some() {
            // Confirm no async loopback buffer drainage is still in flight.
            thread::sleep(Duration::from_millis(5));
            let confirm = a.poll(t0);
            assert!(!confirm.closed);
            if confirm.written_bytes == 0 && a.port().front().is_some() {
                stalled = true;
                break;
            }
        }
    }
    assert!(stalled, "failed to saturate transport send buffer");

    assert!(!a.poll(t0 + Duration::from_millis(10)).closed);
    let report = a.poll(t0 + Duration::from_millis(20));
    assert!(report.closed);
    assert_eq!(a.termination().unwrap().cause(), CloseCause::WriteDeadline);

    // Keep peer alive until after deadline assertion so BrokenPipe cannot race.
    drop(io_b);
}

macro_rules! transport_contract_suite {
    ($mod_name:ident, $pair_fn:path) => {
        mod $mod_name {
            use super::*;

            #[test]
            fn pipelined_bidirectional_exchange() {
                assert_pipelined_bidirectional_exchange($pair_fn);
            }

            #[test]
            fn partial_writes_and_backpressure() {
                assert_partial_writes_and_backpressure($pair_fn);
            }

            #[test]
            fn peer_close_eof_and_graceful_shutdown() {
                assert_peer_close_eof_and_graceful_shutdown($pair_fn);
            }

            #[test]
            fn peer_abrupt_drop_without_close() {
                assert_peer_abrupt_drop_without_close($pair_fn);
            }

            #[test]
            fn assembly_deadline_expiration() {
                assert_assembly_deadline_expiration($pair_fn);
            }

            #[test]
            fn write_stall_deadline_expiration() {
                assert_write_stall_deadline_expiration($pair_fn);
            }
        }
    };
}

transport_contract_suite!(memory_4096, memory_4096_pair);
transport_contract_suite!(memory_16, memory_16_pair);
#[cfg(unix)]
transport_contract_suite!(unix, unix_pair);
transport_contract_suite!(tcp, tcp_pair);

#[test]
fn memory_16_forces_mid_frame_would_block_with_default_limits() {
    let (io_a, io_b) = MemoryIo::pair(16).unwrap();
    let mut a = Connection::new(io_a, EquivPort::new(), DriverLimits::default()).unwrap();
    let mut b = Connection::new(io_b, EquivPort::new(), DriverLimits::default()).unwrap();

    let pkt = make_packet(116, 77, 57); // 64-byte frame > 16-byte ring
    a.port_mut().enqueue(&pkt);

    let t0 = Instant::now();
    // Single poll on A can push at most 16 bytes before hitting WouldBlock.
    let r1 = a.poll(t0);
    assert_eq!(r1.written_bytes, 16);
    assert!(!r1.closed);
    assert_eq!(a.poll(t0).written_bytes, 0);

    // Alternating polls move the remaining 48 bytes cleanly in 16-byte steps.
    let mut total_written = r1.written_bytes;
    let mut rounds = 0;
    while b.port().incoming.is_empty() {
        rounds += 1;
        assert!(rounds < 16);
        let rb = b.poll(t0);
        let ra = a.poll(t0);
        assert!(!ra.closed && !rb.closed);
        total_written += ra.written_bytes;
    }

    assert_eq!(total_written, 64);
    assert_eq!(b.port().incoming, vec![pkt]);
    assert!(a.port().output.is_empty());
}
