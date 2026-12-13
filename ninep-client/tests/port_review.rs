use ninep_client::ClientCore;
use ninep_client::CloseReason;
use ninep_client::Completion;
use ninep_client::Delivery;
use ninep_client::Limits;
use ninep_client::Status;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::NonblockingIo;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_wire::Reply;
use ninep_wire::Request;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::io::Read;
use std::io::Write;
use std::rc::Rc;
use std::time::Instant;

const VERSION: &[u8] = b"\x13\0\0\0\x64\xff\xff\0\x20\0\0\x06\x009P2000";
const REPLY: &[u8] = b"\x13\0\0\0\x65\xff\xff\0\x20\0\0\x06\x009P2000";
const ATTACH: &[u8] = b"\x19\0\0\0\x68\0\0\x01\0\0\0\xff\xff\xff\xff\x06\0review\0\0";

#[derive(Default)]
struct Observed {
    input: VecDeque<u8>,
    output: Vec<u8>,
    eof: bool,
    closes: usize,
}
struct Fragmented(Rc<RefCell<Observed>>);
impl Read for Fragmented {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let mut observed = self.0.borrow_mut();
        if let Some(byte) = observed.input.pop_front() {
            bytes[0] = byte;
            Ok(1)
        } else if observed.eof {
            Ok(0)
        } else {
            Err(io::ErrorKind::WouldBlock.into())
        }
    }
}
impl Write for Fragmented {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len().min(3);
        self.0
            .borrow_mut()
            .output
            .extend_from_slice(&bytes[..count]);
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl NonblockingIo for Fragmented {
    fn close(&mut self) -> io::Result<()> {
        self.0.borrow_mut().closes += 1;
        Ok(())
    }
}

#[test]
fn literal_fragmented_reply_then_eof_publishes_exact_terminal_outcome() {
    let observed = Rc::new(RefCell::new(Observed::default()));
    let mut core = ClientCore::new(Limits::default()).unwrap();
    let version = core.begin_version(8192).unwrap();
    let mut connection =
        Connection::new(Fragmented(observed.clone()), core, DriverLimits::default()).unwrap();
    let now = Instant::now();
    connection.poll(now);
    assert_eq!(observed.borrow().output, VERSION);
    assert_eq!(connection.port().status(), Status::VersionPending);
    assert!(connection.port_mut().completion().is_none());
    for fragment in [&REPLY[..1], &REPLY[1..4], &REPLY[4..18]] {
        observed.borrow_mut().input.extend(fragment);
        connection.poll(now);
        assert!(observed.borrow().input.is_empty());
        assert_eq!(connection.port().status(), Status::VersionPending);
        assert!(connection.port_mut().completion().is_none());
    }
    observed.borrow_mut().input.push_back(REPLY[18]);
    connection.poll(now);
    assert_eq!(
        connection.port_mut().completion(),
        Some(Completion::Replied {
            id: version,
            reply: Reply::Version {
                msize: 8192,
                version: "9P2000".into(),
            },
        }),
        "complete literal Rversion must publish through the adapter"
    );
    assert_eq!(connection.port().status(), Status::Ready);
    assert_eq!(connection.port().max_frame(), 8192);
    let attach = connection
        .port_mut()
        .submit(&Request::Attach {
            fid: 1,
            afid: u32::MAX,
            uname: "review".into(),
            aname: String::new(),
        })
        .unwrap();
    connection.poll(now);
    assert_eq!(observed.borrow().output, [VERSION, ATTACH].concat());
    assert_eq!(connection.port().usage().fids, 1);
    observed.borrow_mut().eof = true;
    connection.poll(now);
    assert_eq!(
        connection.port_mut().completion(),
        Some(Completion::Failed {
            id: attach,
            delivery: Delivery::PossiblyDelivered,
            reason: CloseReason::Transport,
        })
    );
    assert_eq!(ProtocolPort::state(connection.port()), PortState::Closed);
    assert_eq!(
        connection.port().close_reason(),
        Some(CloseReason::Transport)
    );
    assert_eq!(connection.port().usage().fids, 0);
    assert_eq!(connection.port().usage().active_tags, 0);
    assert_eq!(connection.port().usage().completion_slots, 0);
    for _ in 0..3 {
        connection.poll(now);
        connection.close();
        assert!(connection.port_mut().completion().is_none());
    }
    assert_eq!(observed.borrow().closes, 1);
    assert!(connection.port().front().is_none());
}
