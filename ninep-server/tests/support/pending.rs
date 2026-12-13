#![allow(dead_code)]
use ninep_server::*;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::rc::Rc;
#[derive(Clone, Copy)]
pub enum Event {
    Normal,
    Ack,
    WrongKind,
    TooMuchRead,
    TooMuchWrite,
    HugeError,
    NulError,
    ExtraFid,
    FullRead,
}
#[derive(Default)]
pub struct State {
    pub read_pending: bool,
    pub write_pending: bool,
    pub open_pending: bool,
    pub create_pending: bool,
    pub walk_pending: bool,
    pub attach_pending: bool,
    pub auth_pending: bool,
    pub disposition: Option<CancelDisposition>,
    pub iounit: u32,
    pub next_token: u64,
    pub next_fid: u64,
    pub starts: Vec<(u64, Request, Context)>,
    pub polls: Vec<u64>,
    pub cancels: Vec<u64>,
    pub dropped: Vec<u64>,
    pub retired: Vec<(u64, RetireReason)>,
    pub epochs: Vec<(u64, RetireReason)>,
    pub closed: Vec<u64>,
    pub effects: Vec<Vec<u8>>,
    pub events: HashMap<u64, VecDeque<Event>>,
}
pub type Handle = Rc<RefCell<State>>;
pub struct Probe {
    pub shared: Handle,
}
pub struct Value {
    pub resource: u64,
    pub path: u64,
}
pub struct Token {
    id: u64,
    request: Request,
    path: u64,
    shared: Handle,
    context: Context,
}
impl Drop for Token {
    fn drop(&mut self) {
        self.shared.borrow_mut().dropped.push(self.id);
    }
}
impl Probe {
    pub fn new() -> (Self, Handle) {
        let shared = Rc::new(RefCell::new(State {
            read_pending: true,
            ..State::default()
        }));
        (
            Self {
                shared: shared.clone(),
            },
            shared,
        )
    }
    fn value(&self, path: u64) -> Value {
        let mut s = self.shared.borrow_mut();
        s.next_fid += 1;
        Value {
            resource: s.next_fid,
            path,
        }
    }
    fn reply(&self, r: &Request, path: u64) -> BackendReply<Value> {
        let (reply, replacement) = match r {
            Request::Auth { .. } => (Reply::Auth { aqid: qid(99) }, Some(self.value(99))),
            Request::Attach { .. } => (Reply::Attach { qid: qid(0) }, Some(self.value(0))),
            Request::Walk { fid, newfid, names } => {
                let qids = names
                    .iter()
                    .take_while(|s| s.as_str() != "missing")
                    .map(|_| qid(1))
                    .collect::<Vec<_>>();
                let full = qids.len() == names.len();
                (
                    Reply::Walk { qids },
                    if full && !(fid == newfid && names.is_empty()) {
                        Some(self.value(if names.is_empty() { path } else { 1 }))
                    } else {
                        None
                    },
                )
            }
            Request::Open { .. } => {
                let iounit = self.shared.borrow().iounit;
                (
                    Reply::Open {
                        qid: qid(path),
                        iounit,
                    },
                    Some(self.value(path)),
                )
            }
            Request::Create { .. } => (
                Reply::Create {
                    qid: qid(7),
                    iounit: 0,
                },
                Some(self.value(7)),
            ),
            Request::Read { .. } => (
                Reply::Read {
                    data: b"normal bytes".to_vec(),
                },
                None,
            ),
            Request::Write { data, .. } => {
                self.shared.borrow_mut().effects.push(data.clone());
                (
                    Reply::Write {
                        count: data.len() as u32,
                    },
                    None,
                )
            }
            Request::Clunk { .. } => (Reply::Clunk, None),
            Request::Remove { .. } => (Reply::Remove, None),
            Request::Stat { .. } => (Reply::Stat { stat: stat(path) }, None),
            Request::Wstat { .. } => (Reply::Wstat, None),
            Request::Version { .. } | Request::Flush { .. } => {
                panic!("control delegated to backend")
            }
        };
        BackendReply { reply, replacement }
    }
}
impl Backend for Probe {
    type Fid = Value;
    type Pending = Token;
    fn start(
        &mut self,
        context: Context,
        r: &Request,
        fids: &FidTable<Value>,
    ) -> Start<Value, Token> {
        let path = match r {
            Request::Walk { fid, .. }
            | Request::Open { fid, .. }
            | Request::Create { fid, .. }
            | Request::Read { fid, .. }
            | Request::Write { fid, .. }
            | Request::Clunk { fid }
            | Request::Remove { fid }
            | Request::Stat { fid }
            | Request::Wstat { fid, .. } => fids.get(*fid).unwrap().value.path,
            _ => 0,
        };
        let mut s = self.shared.borrow_mut();
        s.next_token += 1;
        let id = s.next_token;
        s.starts.push((id, r.clone(), context));
        let pending = matches!(r, Request::Read { .. }) && s.read_pending
            || matches!(r, Request::Write { .. }) && s.write_pending
            || matches!(r, Request::Open { .. }) && s.open_pending
            || matches!(r, Request::Create { .. }) && s.create_pending
            || matches!(r, Request::Walk { .. }) && s.walk_pending
            || matches!(r, Request::Attach { .. }) && s.attach_pending
            || matches!(r, Request::Auth { .. }) && s.auth_pending;
        drop(s);
        if pending {
            Start::Pending(Token {
                id,
                request: r.clone(),
                path,
                shared: self.shared.clone(),
                context,
            })
        } else {
            Start::Ready(Ok(self.reply(r, path)))
        }
    }
    fn poll(&mut self, context: Context, pending: &mut Token) -> BackendEvent<Value> {
        assert_eq!(context, pending.context);
        let event = {
            let mut s = self.shared.borrow_mut();
            s.polls.push(pending.id);
            s.events.entry(pending.id).or_default().pop_front()
        };
        match event {
            None => BackendEvent::Pending,
            Some(Event::FullRead) => BackendEvent::Reply(Ok(BackendReply {
                reply: Reply::Read {
                    data: vec![1; context.read_capacity as usize],
                },
                replacement: None,
            })),
            Some(Event::Ack) => BackendEvent::CancelAcknowledged,
            Some(Event::Normal) => {
                let reply = self.reply(&pending.request, pending.path);
                if let Request::Write { data, .. } = &mut pending.request {
                    data.clear();
                    data.shrink_to_fit();
                }
                BackendEvent::Reply(Ok(reply))
            }
            Some(Event::WrongKind) => BackendEvent::Reply(Ok(BackendReply {
                reply: Reply::Write { count: 0 },
                replacement: None,
            })),
            Some(Event::TooMuchRead) => BackendEvent::Reply(Ok(BackendReply {
                reply: Reply::Read {
                    data: vec![1; context.read_capacity as usize + 1],
                },
                replacement: None,
            })),
            Some(Event::TooMuchWrite) => BackendEvent::Reply(Ok(BackendReply {
                reply: Reply::Write { count: u32::MAX },
                replacement: None,
            })),
            Some(Event::HugeError) => BackendEvent::Reply(Err("界".repeat(1000))),
            Some(Event::NulError) => BackendEvent::Reply(Err("bad\0error".into())),
            Some(Event::ExtraFid) => BackendEvent::Reply(Ok(BackendReply {
                reply: Reply::Read { data: vec![] },
                replacement: Some(self.value(88)),
            })),
        }
    }
    fn cancel(&mut self, _: Context, p: &mut Token) -> CancelDisposition {
        let mut s = self.shared.borrow_mut();
        s.cancels.push(p.id);
        s.disposition.unwrap_or(CancelDisposition::Pending)
    }
    fn hard_retire(&mut self, p: Token, r: RetireReason) {
        self.shared.borrow_mut().retired.push((p.id, r));
    }
    fn close_fid(&mut self, value: Value) {
        self.shared.borrow_mut().closed.push(value.resource);
    }
    fn retire_epoch(&mut self, epoch: u64, r: RetireReason) {
        self.shared.borrow_mut().epochs.push((epoch, r));
    }
}
pub fn qid(path: u64) -> Qid {
    Qid {
        kind: if path == 0 {
            0x80
        } else if path == 99 {
            8
        } else {
            0
        },
        version: 0,
        path,
    }
}
pub fn stat(path: u64) -> Stat {
    Stat {
        kind: 0,
        dev: 0,
        qid: qid(path),
        mode: 0o666,
        atime: 0,
        mtime: 0,
        length: 0,
        name: "file".into(),
        uid: "owner".into(),
        gid: "group".into(),
        muid: "modifier".into(),
    }
}
pub fn event(h: &Handle, id: u64, event: Event) {
    h.borrow_mut()
        .events
        .entry(id)
        .or_default()
        .push_back(event);
}
pub fn last(h: &Handle) -> u64 {
    h.borrow().starts.last().unwrap().0
}
pub fn setup(limits: Limits) -> (ServerCore<Probe>, Handle) {
    setup_size(limits, 256)
}
pub fn setup_size(limits: Limits, msize: u32) -> (ServerCore<Probe>, Handle) {
    let (backend, h) = Probe::new();
    let mut server = ServerCore::new(backend, limits).unwrap();
    crate::support::ready(&mut server, msize);
    crate::support::attach(&mut server, 0);
    crate::support::send(
        &mut server,
        2,
        Request::Walk {
            fid: 0,
            newfid: 1,
            names: vec!["file".into()],
        },
    );
    crate::support::send(&mut server, 3, Request::Open { fid: 1, mode: 2 });
    h.borrow_mut().closed.clear();
    (server, h)
}
pub fn read(server: &mut ServerCore<Probe>, tag: u16) {
    server
        .receive(
            Request::Read {
                fid: 1,
                offset: 0,
                count: u32::MAX,
            }
            .to_packet(tag)
            .unwrap(),
        )
        .unwrap();
}
pub fn flush(server: &mut ServerCore<Probe>, tag: u16, oldtag: u16) {
    server
        .receive(Request::Flush { oldtag }.to_packet(tag).unwrap())
        .unwrap();
}
