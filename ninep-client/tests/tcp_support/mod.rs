use ninep_client::ClientCore;
use ninep_client::Completion;
use ninep_client::Limits;
use ninep_client::RequestId;
use ninep_server::Backend;
use ninep_server::BackendEvent;
use ninep_server::BackendReply;
use ninep_server::CancelDisposition;
use ninep_server::Context;
use ninep_server::FidTable;
use ninep_server::RetireReason;
use ninep_server::ServerCore;
use ninep_server::Start;
use ninep_transport::Connection;
use ninep_transport::DriverLimits;
use ninep_transport::TcpIo;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;
use std::time::Instant;

pub type Client = Connection<TcpIo, ClientCore>;
#[derive(Default)]
pub struct State {
    pub reads: Vec<u64>,
    pub cancels: Vec<u64>,
    pub retired: Vec<u64>,
    pub polls: usize,
    pub events: BTreeMap<u64, VecDeque<BackendEvent<()>>>,
}
struct Controlled(Arc<Mutex<State>>);
fn qid() -> Qid {
    Qid {
        kind: 0,
        version: 3,
        path: 77,
    }
}
impl Backend for Controlled {
    type Fid = ();
    type Pending = u64;
    fn start(&mut self, _: Context, request: &Request, _: &FidTable<()>) -> Start<(), u64> {
        let (reply, replacement) = match request {
            Request::Attach { .. } => (Reply::Attach { qid: qid() }, Some(())),
            Request::Open { .. } => (
                Reply::Open {
                    qid: qid(),
                    iounit: 0,
                },
                Some(()),
            ),
            Request::Read { offset, .. } => {
                self.0.lock().unwrap().reads.push(*offset);
                return Start::Pending(*offset);
            }
            Request::Write { data, .. } => (
                Reply::Write {
                    count: data.len() as u32,
                },
                None,
            ),
            _ => return Start::Ready(Err("unsupported test request".into())),
        };
        Start::Ready(Ok(BackendReply { reply, replacement }))
    }
    fn poll(&mut self, _: Context, pending: &mut u64) -> BackendEvent<()> {
        let mut state = self.0.lock().unwrap();
        state.polls += 1;
        state
            .events
            .get_mut(pending)
            .and_then(VecDeque::pop_front)
            .unwrap_or(BackendEvent::Pending)
    }
    fn cancel(&mut self, _: Context, pending: &mut u64) -> CancelDisposition {
        self.0.lock().unwrap().cancels.push(*pending);
        CancelDisposition::Pending
    }
    fn hard_retire(&mut self, pending: u64, _: RetireReason) {
        self.0.lock().unwrap().retired.push(pending);
    }
    fn close_fid(&mut self, _: ()) {}
}
/// Actual TCP sockets and actual cores, cooperatively polled by one test owner.
/// No worker/process survives Drop; all listeners use owned ephemeral ports.
pub struct Rig {
    listener: TcpListener,
    pub clients: Vec<Client>,
    servers: Vec<Connection<TcpIo, ServerCore<Controlled>>>,
    pub events: Vec<Vec<Completion>>,
    pub state: Arc<Mutex<State>>,
}
impl Rig {
    pub fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self {
            listener,
            clients: vec![],
            servers: vec![],
            events: vec![],
            state: Arc::new(Mutex::new(State::default())),
        }
    }
    pub fn connect(&mut self) -> usize {
        assert!(self.clients.len() < 2, "fixture connection bound");
        let stream = TcpStream::connect_timeout(
            &self.listener.local_addr().unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();
        stream.set_nodelay(true).unwrap();
        let accept_deadline = Instant::now() + Duration::from_secs(3);
        let (accepted, _) = loop {
            match self.listener.accept() {
                Ok(peer) => break peer,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    assert!(Instant::now() < accept_deadline, "owned accept deadline");
                    self.pump();
                    thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("owned accept failed: {error}"),
            }
        };
        accepted.set_nodelay(true).unwrap();
        let index = self.clients.len();
        self.clients.push(
            Connection::new(
                TcpIo::new(stream).unwrap(),
                ClientCore::new(Limits::default()).unwrap(),
                DriverLimits::default(),
            )
            .unwrap(),
        );
        self.servers.push(
            Connection::new(
                TcpIo::new(accepted).unwrap(),
                ServerCore::new(
                    Controlled(self.state.clone()),
                    ninep_server::Limits::default(),
                )
                .unwrap(),
                DriverLimits::default(),
            )
            .unwrap(),
        );
        self.events.push(vec![]);
        index
    }
    pub fn pump(&mut self) {
        let now = Instant::now();
        for server in &mut self.servers {
            server.poll(now);
        }
        for (index, client) in self.clients.iter_mut().enumerate() {
            client.poll(now);
            while let Some(event) = client.port_mut().completion() {
                self.events[index].push(event);
            }
        }
    }
    pub fn until(&mut self, predicate: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            self.pump();
            if predicate(self) {
                return;
            }
            for client in &self.clients {
                assert!(
                    client.termination().is_none(),
                    "unexpected client closure: {:?}",
                    client.termination()
                );
            }
            assert!(Instant::now() < deadline, "owned TCP composition deadline");
            thread::sleep(Duration::from_millis(1));
        }
    }
    pub fn take(&mut self, index: usize, predicate: impl Fn(&Completion) -> bool) -> Completion {
        self.until(|r| r.events[index].iter().any(&predicate));
        let position = self.events[index].iter().position(predicate).unwrap();
        self.events[index].remove(position)
    }
    pub fn reply(&mut self, index: usize, id: RequestId) -> Reply {
        match self.take(
            index,
            |e| matches!(e, Completion::Replied { id: actual, .. } if *actual == id),
        ) {
            Completion::Replied { reply, .. } => reply,
            _ => unreachable!(),
        }
    }
    pub fn call(&mut self, index: usize, request: Request) -> Reply {
        let id = self.clients[index].port_mut().submit(&request).unwrap();
        self.reply(index, id)
    }
    pub fn ready(&mut self, index: usize) {
        let id = self.clients[index].port_mut().begin_version(8192).unwrap();
        assert_eq!(
            self.reply(index, id),
            Reply::Version {
                msize: 8192,
                version: "9P2000".into()
            }
        );
        assert_eq!(
            self.call(
                index,
                Request::Attach {
                    fid: 1,
                    afid: u32::MAX,
                    uname: "owned-client".into(),
                    aname: String::new()
                }
            ),
            Reply::Attach { qid: qid() }
        );
        assert_eq!(
            self.call(index, Request::Open { fid: 1, mode: 2 }),
            Reply::Open {
                qid: qid(),
                iounit: 0
            }
        );
    }
    pub fn event(&mut self, offset: u64, event: BackendEvent<()>) {
        self.state
            .lock()
            .unwrap()
            .events
            .entry(offset)
            .or_default()
            .push_back(event);
    }
}
impl Drop for Rig {
    fn drop(&mut self) {
        for client in &mut self.clients {
            client.close();
        }
        for server in &mut self.servers {
            server.close();
        }
    }
}
