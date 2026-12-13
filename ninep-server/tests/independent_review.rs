#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::CloseReason;
use ninep_server::Limits;
use ninep_server::RetireReason;
use ninep_server::Status;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;

#[test]
fn normal_reply_before_pending_barrier_keeps_retirement_owner_after_fid_reuse() {
    let (mut server, shared) = setup(Limits::default());
    let old_resource = server.fids().get(1).unwrap().value.resource;
    read(&mut server, 10);
    let token = last(&shared);
    flush(&mut server, 20, 10);
    assert_eq!(shared.borrow().cancels, [token]);
    assert_eq!(
        send(&mut server, 30, Request::Clunk { fid: 1 }),
        Reply::Error {
            ename: "fid operation pending".into()
        }
    );
    assert!(server.fids().get(1).is_none());
    assert_eq!(server.usage().retired_fids, 1);
    assert!(!shared.borrow().closed.contains(&old_resource));
    assert!(matches!(
        send(
            &mut server,
            31,
            Request::Attach {
                fid: 1,
                afid: u32::MAX,
                uname: "new owner".into(),
                aname: "new tree".into(),
            }
        ),
        Reply::Attach { .. }
    ));
    let new_resource = server.fids().get(1).unwrap().value.resource;
    assert_ne!(old_resource, new_resource);
    event(&shared, token, Event::Normal);
    assert_eq!(server.poll_backend(1), 1);
    assert_eq!(
        take(&mut server),
        Some((
            10,
            Reply::Read {
                data: b"normal bytes".to_vec()
            }
        ))
    );
    assert!(
        server.front().is_none(),
        "normal output does not acknowledge pending cancellation"
    );
    assert_eq!(
        send(&mut server, 21, Request::Flush { oldtag: 99 }),
        Reply::Flush
    );
    assert_eq!(server.fids().get(1).unwrap().value.resource, new_resource);
    assert_eq!(server.status(), Status::Ready);
    server.close(CloseReason::PeerClosed);
    assert_eq!(
        shared.borrow().retired,
        [(token, RetireReason::Closed(CloseReason::PeerClosed))],
        "normal old reply must retain the pending cancellation token for one hard retirement"
    );
    assert_eq!(
        shared
            .borrow()
            .dropped
            .iter()
            .filter(|id| **id == token)
            .count(),
        1
    );
    assert_eq!(
        shared
            .borrow()
            .closed
            .iter()
            .filter(|id| **id == old_resource)
            .count(),
        1
    );
    assert_eq!(
        shared
            .borrow()
            .closed
            .iter()
            .filter(|id| **id == new_resource)
            .count(),
        1
    );
    assert_eq!(
        shared.borrow().epochs,
        [(1, RetireReason::Closed(CloseReason::PeerClosed))]
    );
    assert_eq!(server.usage().pending_tokens, 0);
    assert_eq!(server.usage().retired_fids, 0);
    assert!(server.front().is_none());
    server.close(CloseReason::Protocol);
    drop(server);
    assert_eq!(shared.borrow().retired.len(), 1);
    assert_eq!(shared.borrow().epochs.len(), 1);
}
