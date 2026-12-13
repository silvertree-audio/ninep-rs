use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::Status;
use ninep_transport::CloseCause;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::NonblockingIo;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_wire::Reply;
use std::cell::RefCell;
use std::io;
use std::io::Read;
use std::io::Write;
use std::rc::Rc;
use std::time::Instant;

const VERSION: &[u8] = b"\x13\0\0\0\x64\xff\xff\0\x20\0\0\x06\x009P2000";
const REPLY: &[u8] = b"\x13\0\0\0\x65\xff\xff\0\x20\0\0\x06\x009P2000";
#[derive(Default)]
struct Observed {
    written: Vec<u8>,
    read: usize,
    closes: usize,
}
struct LiteralIo(Rc<RefCell<Observed>>);
impl Read for LiteralIo {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut state = self.0.borrow_mut();
        if state.written != VERSION || state.read == REPLY.len() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let n = out.len().min(REPLY.len() - state.read);
        out[..n].copy_from_slice(&REPLY[state.read..state.read + n]);
        state.read += n;
        Ok(n)
    }
}
impl Write for LiteralIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().written.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl NonblockingIo for LiteralIo {
    fn close(&mut self) -> io::Result<()> {
        self.0.borrow_mut().closes += 1;
        Ok(())
    }
}
#[test]
fn actual_client_adapter_drives_fixed_literal_version_without_fake_core() {
    let state = Rc::new(RefCell::new(Observed::default()));
    let mut core = ClientCore::new(Limits::default()).unwrap();
    let id = core.begin_version(8192).unwrap();
    let mut connection =
        Connection::new(LiteralIo(state.clone()), core, DriverLimits::default()).unwrap();
    connection.poll(Instant::now());
    assert_eq!(
        state.borrow().written,
        VERSION,
        "actual ClientCore must publish through Connection"
    );
    assert_eq!(
        connection.port_mut().completion(),
        Some(Completion::Replied {
            id,
            reply: Reply::Version {
                msize: 8192,
                version: "9P2000".into()
            }
        })
    );
    assert_eq!(connection.port().status(), Status::Ready);
    assert_eq!(ProtocolPort::state(connection.port()), PortState::Accepting);
    connection.close();
    assert_eq!(state.borrow().closes, 1);
    assert_eq!(
        connection.port().close_reason(),
        Some(CloseReason::Transport)
    );
    connection.close();
    assert_eq!(state.borrow().closes, 1);
}
#[test]
fn adapter_preserves_core_reason_and_has_no_backend_work() {
    let mut core = ClientCore::new(Limits::default()).unwrap();
    assert_eq!(ProtocolPort::poll_backend(&mut core, 64), Ok(0));
    core.disconnect(CloseReason::Disconnected);
    ProtocolPort::close(&mut core, CloseCause::PeerEof);
    assert_eq!(core.close_reason(), Some(CloseReason::Disconnected));
    assert_eq!(ProtocolPort::state(&core), PortState::Closed);
}
