use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::Error;
use ninep_transport::FrameId;
use ninep_transport::NonblockingIo;
use ninep_transport::OutputQueue;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::io::Read;
use std::io::Write;
use std::rc::Rc;

pub const FRAME: [u8; 7] = [7, 0, 0, 0, 109, 52, 18];
pub const VERSION: [u8; 19] = [
    19, 0, 0, 0, 100, 255, 255, 0, 32, 0, 0, 6, 0, b'9', b'P', b'2', b'0', b'0', b'0',
];
pub enum ReadStep {
    Data(Vec<u8>),
    Block,
    Error(io::ErrorKind),
    Eof,
    Overrun,
}
pub enum WriteStep {
    Limit(usize),
    Block,
    Error(io::ErrorKind),
    Zero,
    Overrun,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Read(usize),
    Written(usize),
    Acknowledged(usize),
    Received(u8),
    Backend(usize),
    PortClosed(CloseCause),
    IoClosed,
}
#[derive(Default)]
pub struct IoState {
    pub reads: VecDeque<ReadStep>,
    pub writes: VecDeque<WriteStep>,
    pub output: Vec<u8>,
    pub read_calls: usize,
    pub write_calls: usize,
    pub closes: usize,
    pub close_error: Option<io::ErrorKind>,
    pub events: Vec<Event>,
}
pub type Shared = Rc<RefCell<IoState>>;
pub struct FakeIo(pub Shared);
impl Read for FakeIo {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let mut state = self.0.borrow_mut();
        state.read_calls += 1;
        match state.reads.pop_front().unwrap_or(ReadStep::Block) {
            ReadStep::Data(mut data) => {
                let count = data.len().min(bytes.len());
                bytes[..count].copy_from_slice(&data[..count]);
                let rest = data.split_off(count);
                if !rest.is_empty() {
                    state.reads.push_front(ReadStep::Data(rest));
                }
                state.events.push(Event::Read(count));
                Ok(count)
            }
            ReadStep::Block => Err(io::ErrorKind::WouldBlock.into()),
            ReadStep::Error(kind) => Err(kind.into()),
            ReadStep::Eof => Ok(0),
            ReadStep::Overrun => Ok(usize::MAX),
        }
    }
}
impl Write for FakeIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self.0.borrow_mut();
        state.write_calls += 1;
        match state
            .writes
            .pop_front()
            .unwrap_or(WriteStep::Limit(bytes.len()))
        {
            WriteStep::Limit(limit) => {
                let count = limit.min(bytes.len());
                state.output.extend_from_slice(&bytes[..count]);
                state.events.push(Event::Written(count));
                Ok(count)
            }
            WriteStep::Block => Err(io::ErrorKind::WouldBlock.into()),
            WriteStep::Error(kind) => Err(kind.into()),
            WriteStep::Zero => Ok(0),
            WriteStep::Overrun => Ok(usize::MAX),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        panic!("connection driver must not impose a hidden flush policy")
    }
}
impl NonblockingIo for FakeIo {
    fn close(&mut self) -> io::Result<()> {
        let mut state = self.0.borrow_mut();
        state.closes += 1;
        state.events.push(Event::IoClosed);
        state.close_error.map_or(Ok(()), |kind| Err(kind.into()))
    }
}

#[derive(Clone, Copy)]
pub enum Mode {
    Collect,
    VersionPause(usize),
    DrainReply,
    Fatal,
}
/// Scheduling instrumentation only; this is not a mock 9P client/server oracle.
pub struct FakePort {
    pub state: PortState,
    pub max_frame: usize,
    pub mode: Mode,
    pub incoming: Vec<Packet>,
    pub output: OutputQueue,
    pub backend_pending: usize,
    pub backend_seen: Vec<usize>,
    pub backend_excess: bool,
    pub backend_error: bool,
    pub receive_error: bool,
    pub ack_error: bool,
    pub closes: Vec<CloseCause>,
    pub shared: Shared,
    pause_frame: Option<FrameId>,
}
impl FakePort {
    pub fn new(shared: Shared) -> Self {
        Self {
            state: PortState::Accepting,
            max_frame: 65_536,
            mode: Mode::Collect,
            incoming: vec![],
            output: OutputQueue::new(QueueLimits {
                max_frame: 65_536,
                max_frames: 64,
                max_bytes: 4_194_304,
            })
            .unwrap(),
            backend_pending: 0,
            backend_seen: vec![],
            backend_excess: false,
            backend_error: false,
            receive_error: false,
            ack_error: false,
            closes: vec![],
            shared,
            pause_frame: None,
        }
    }
    pub fn enqueue(&mut self, literal: &[u8]) -> FrameId {
        self.output
            .enqueue(&Packet::decode(literal).unwrap())
            .unwrap()
    }
}
impl ProtocolPort for FakePort {
    type Error = &'static str;
    fn state(&self) -> PortState {
        self.state
    }
    fn max_frame(&self) -> usize {
        self.max_frame
    }
    fn receive(&mut self, packet: Packet) -> Result<(), Self::Error> {
        self.shared
            .borrow_mut()
            .events
            .push(Event::Received(packet.kind));
        if self.receive_error {
            return Err("receive rejected");
        }
        self.incoming.push(packet);
        match self.mode {
            Mode::VersionPause(_) if self.incoming.len() == 1 => {
                let mut response = VERSION;
                response[4] = 101;
                self.pause_frame = Some(self.enqueue(&response));
                self.state = PortState::Paused;
            }
            Mode::DrainReply => {
                self.enqueue(&FRAME);
                self.state = PortState::Draining;
            }
            Mode::Fatal => {
                self.enqueue(&FRAME);
                self.state = PortState::Closed;
            }
            _ => {}
        }
        Ok(())
    }
    fn poll_backend(&mut self, budget: usize) -> Result<usize, Self::Error> {
        self.shared.borrow_mut().events.push(Event::Backend(budget));
        if self.backend_error {
            return Err("backend rejected");
        }
        if self.backend_excess {
            return Ok(budget + 1);
        }
        if self.backend_pending == 0 {
            return Ok(0);
        }
        self.backend_seen
            .push(self.backend_seen.len() % self.backend_pending);
        Ok(1)
    }
    fn front(&self) -> Option<(FrameId, &[u8])> {
        self.output.front()
    }
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), Error> {
        self.shared
            .borrow_mut()
            .events
            .push(Event::Acknowledged(count));
        if self.ack_error {
            return Err(Error::InvalidAcknowledgement);
        }
        let completed = self.output.written(id, count)?;
        if completed.is_some() && completed == self.pause_frame {
            if let Mode::VersionPause(limit) = self.mode {
                self.max_frame = limit;
            }
            self.state = PortState::Accepting;
        }
        // A genuine drain keeps declaring Draining until the connection owner
        // observes its empty output and closes it. Closed has no drain inference.
        Ok(())
    }
    fn close(&mut self, cause: CloseCause) {
        self.shared
            .borrow_mut()
            .events
            .push(Event::PortClosed(cause));
        self.closes.push(cause);
        self.output.clear();
        self.state = PortState::Closed;
    }
}
pub fn connection(limits: DriverLimits) -> (Connection<FakeIo, FakePort>, Shared) {
    let shared = Rc::new(RefCell::new(IoState::default()));
    let port = FakePort::new(shared.clone());
    (
        Connection::new(FakeIo(shared.clone()), port, limits).unwrap(),
        shared,
    )
}
