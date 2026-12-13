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
use std::io;
use std::io::Read;
use std::io::Write;
use std::rc::Rc;
use std::time::Instant;

const FRAME: [u8; 7] = [7, 0, 0, 0, 109, 52, 18];
#[derive(Default)]
struct IoState {
    input: Vec<u8>,
    output: Vec<u8>,
    closed: usize,
}
struct TestIo(Rc<RefCell<IoState>>);
impl Read for TestIo {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let mut state = self.0.borrow_mut();
        if state.input.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let count = bytes.len().min(state.input.len());
        bytes[..count].copy_from_slice(&state.input[..count]);
        state.input.drain(..count);
        Ok(count)
    }
}
impl Write for TestIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().output.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl NonblockingIo for TestIo {
    fn close(&mut self) -> io::Result<()> {
        self.0.borrow_mut().closed += 1;
        Ok(())
    }
}
struct TestPort {
    incoming: Vec<Packet>,
    output: OutputQueue,
}
impl TestPort {
    fn new() -> Self {
        Self {
            incoming: vec![],
            output: OutputQueue::new(QueueLimits {
                max_frame: 19,
                max_frames: 2,
                max_bytes: 38,
            })
            .unwrap(),
        }
    }
}
impl ProtocolPort for TestPort {
    type Error = ();
    fn state(&self) -> PortState {
        PortState::Accepting
    }
    fn max_frame(&self) -> usize {
        19
    }
    fn receive(&mut self, packet: Packet) -> Result<(), Self::Error> {
        self.incoming.push(packet);
        Ok(())
    }
    fn poll_backend(&mut self, _budget: usize) -> Result<usize, Self::Error> {
        Ok(0)
    }
    fn front(&self) -> Option<(FrameId, &[u8])> {
        self.output.front()
    }
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), Error> {
        self.output.written(id, count).map(|_| ())
    }
    fn close(&mut self, _cause: CloseCause) {
        self.output.clear();
    }
}

#[test]
fn literal_input_reaches_the_protocol_port() {
    let shared = Rc::new(RefCell::new(IoState {
        input: FRAME.to_vec(),
        ..IoState::default()
    }));
    let mut driver =
        Connection::new(TestIo(shared), TestPort::new(), DriverLimits::default()).unwrap();
    let result = driver.poll(Instant::now());
    assert_eq!(
        result.read_bytes, 7,
        "driver feature: literal bytes must be read"
    );
    assert_eq!(result.received_packets, 1);
    assert_eq!(
        driver.port().incoming,
        [Packet {
            kind: 109,
            tag: 0x1234,
            data: vec![]
        }]
    );
}

#[test]
fn literal_output_is_written_and_acknowledged_in_the_core_queue() {
    let shared = Rc::new(RefCell::new(IoState::default()));
    let mut port = TestPort::new();
    port.output
        .enqueue(&Packet::decode(&FRAME).unwrap())
        .unwrap();
    let mut driver =
        Connection::new(TestIo(shared.clone()), port, DriverLimits::default()).unwrap();
    let result = driver.poll(Instant::now());
    assert_eq!(
        result.written_bytes, 7,
        "driver feature: core output must be written"
    );
    assert_eq!(shared.borrow().output, FRAME);
    assert!(driver.port().output.is_empty());
}
