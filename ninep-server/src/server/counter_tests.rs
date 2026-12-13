use super::*;
use crate::BackendReply;
use crate::Start;
use alloc::rc::Rc;
use core::cell::RefCell;
use core::convert::Infallible;
use ninep_wire::Reply;
type Notifications = Rc<RefCell<Vec<(u64, RetireReason)>>>;
struct Hooks(Notifications);
impl Backend for Hooks {
    type Fid = ();
    type Pending = Infallible;
    fn start(&mut self, _: Context, _: &Request, _: &FidTable<()>) -> Start<(), Infallible> {
        Start::Ready(Ok(BackendReply {
            reply: Reply::Error {
                ename: "unused".into(),
            },
            replacement: None,
        }))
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
    fn retire_epoch(&mut self, epoch: u64, reason: RetireReason) {
        self.0.borrow_mut().push((epoch, reason));
    }
}
fn ready() -> (ServerCore<Hooks>, Notifications) {
    let seen = Rc::new(RefCell::new(vec![]));
    let mut s = ServerCore::new(Hooks(seen.clone()), Limits::default()).unwrap();
    s.receive(
        Request::Version {
            msize: 256,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    let (id, bytes) = s.front().unwrap();
    let n = bytes.len();
    s.written(id, n).unwrap();
    (s, seen)
}
#[test]
fn epoch_exhaustion_notifies_retirement_exactly_once() {
    let (mut s, seen) = ready();
    s.epoch = u64::MAX;
    assert_eq!(
        s.receive(
            Request::Version {
                msize: 256,
                version: "9P2000".into()
            }
            .to_packet(u16::MAX)
            .unwrap()
        ),
        Err(CloseReason::IdentityExhausted)
    );
    assert_eq!(
        seen.borrow().len(),
        1,
        "one exhausted epoch must not receive both Reset and Closed retirement notifications"
    );
    assert_eq!(seen.borrow()[0].0, u64::MAX);
}
#[test]
fn operation_exhaustion_never_wraps_or_publishes_control_reply() {
    let (mut s, seen) = ready();
    s.next = Some(u64::MAX);
    s.receive(Request::Stat { fid: 9 }.to_packet(1).unwrap())
        .unwrap();
    assert_eq!(s.next, None);
    let (id, bytes) = s.front().unwrap();
    let n = bytes.len();
    s.written(id, n).unwrap();
    assert_eq!(
        s.receive(Request::Flush { oldtag: 9 }.to_packet(2).unwrap()),
        Err(CloseReason::IdentityExhausted)
    );
    assert!(s.front().is_none());
    assert_eq!(seen.borrow().len(), 1);
}
