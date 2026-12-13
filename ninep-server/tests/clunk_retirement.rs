#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
fn held_read_retirement(remove: bool) {
    let (mut s, h) = setup(Limits::default());
    read(&mut s, 10);
    let token = last(&h);
    let request = if remove {
        Request::Remove { fid: 1 }
    } else {
        Request::Clunk { fid: 1 }
    };
    assert!(matches!(send(&mut s, 20, request), Reply::Error { .. }));
    assert!(
        s.fids().get(1).is_none(),
        "Clunk/Remove must retire fid even when core preparation returns Rerror while read {token} is pending"
    );
    assert_eq!(s.status(), Status::Ready);
}
#[test]
fn clunk_rerror_while_read_pending_still_retires_fid() {
    held_read_retirement(false);
}
#[test]
fn remove_rerror_while_read_pending_still_retires_fid() {
    held_read_retirement(true);
}
