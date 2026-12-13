#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
fn start() -> (ServerCore<Probe>, Handle) {
    let (b, h) = Probe::new();
    let mut s = ServerCore::new(b, Limits::default()).unwrap();
    ready(&mut s, 256);
    attach(&mut s, 0);
    (s, h)
}
fn retire(s: &mut ServerCore<Probe>, fid: u32, remove: bool, tag: u16) {
    let r = if remove {
        Request::Remove { fid }
    } else {
        Request::Clunk { fid }
    };
    assert!(matches!(send(s, tag, r), Reply::Error { .. }));
    assert!(s.fids().get(fid).is_none());
}
#[test]
fn late_open_cannot_replace_or_clear_busy_on_reused_incarnation() {
    for remove in [false, true] {
        let (mut s, h) = start();
        send(
            &mut s,
            2,
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()],
            },
        );
        let old = s.fids().get(1).unwrap().value.resource;
        h.borrow_mut().open_pending = true;
        s.receive(Request::Open { fid: 1, mode: 2 }.to_packet(10).unwrap())
            .unwrap();
        let a = last(&h);
        retire(&mut s, 1, remove, 20);
        assert_eq!(s.usage().retired_fids, 1);
        send(
            &mut s,
            21,
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()],
            },
        );
        let fresh = s.fids().get(1).unwrap().value.resource;
        s.receive(Request::Open { fid: 1, mode: 2 }.to_packet(22).unwrap())
            .unwrap();
        let b = last(&h);
        assert_ne!(a, b);
        event(&h, a, Event::Normal);
        assert_eq!(s.poll_backend(1), 1);
        assert!(matches!(take(&mut s), Some((10, Reply::Open { .. }))));
        assert_eq!(s.fids().get(1).unwrap().value.resource, fresh);
        assert!(s.fids().get(1).unwrap().busy);
        let disposed = h.borrow().next_fid;
        assert_ne!(disposed, fresh);
        event(&h, b, Event::Normal);
        s.poll_backend(8);
        assert!(matches!(take(&mut s), Some((22, Reply::Open { .. }))));
        assert_eq!(s.fids().get(1).unwrap().state, FidState::Opened);
        for id in [old, disposed] {
            assert_eq!(h.borrow().closed.iter().filter(|f| **f == id).count(), 1);
        }
        assert!(matches!(
            send(&mut s, 23, Request::Stat { fid: 1 }),
            Reply::Stat { .. }
        ));
    }
}
#[test]
fn late_create_result_is_visible_without_installing_over_reused_directory() {
    for remove in [false, true] {
        let (mut s, h) = start();
        let old = s.fids().get(0).unwrap().value.resource;
        h.borrow_mut().create_pending = true;
        s.receive(
            Request::Create {
                fid: 0,
                name: "created".into(),
                perm: 0o666,
                mode: 2,
            }
            .to_packet(10)
            .unwrap(),
        )
        .unwrap();
        let a = last(&h);
        retire(&mut s, 0, remove, 20);
        attach(&mut s, 0);
        let fresh = s.fids().get(0).unwrap().value.resource;
        event(&h, a, Event::Normal);
        s.poll_backend(1);
        assert!(matches!(take(&mut s),Some((10,Reply::Create{qid,..}))if qid.path==7));
        assert_eq!(s.fids().get(0).unwrap().value.resource, fresh);
        assert_eq!(s.fids().get(0).unwrap().state, FidState::Unopened);
        let discarded = h.borrow().next_fid;
        s.poll_backend(2);
        assert_eq!(h.borrow().closed.iter().filter(|f| **f == old).count(), 1);
        assert_eq!(
            h.borrow()
                .closed
                .iter()
                .filter(|f| **f == discarded)
                .count(),
            1
        );
        assert!(!h.borrow().closed.contains(&fresh));
    }
}
#[test]
fn retired_walk_source_and_reserved_target_cannot_touch_replacements() {
    for remove in [false, true] {
        let (mut s, h) = start();
        let old = s.fids().get(0).unwrap().value.resource;
        h.borrow_mut().walk_pending = true;
        s.receive(
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()],
            }
            .to_packet(10)
            .unwrap(),
        )
        .unwrap();
        let a = last(&h);
        assert_eq!(s.fids().len(), 2);
        retire(&mut s, 1, remove, 20);
        assert_eq!(s.fids().len(), 1);
        retire(&mut s, 0, remove, 21);
        attach(&mut s, 0);
        attach(&mut s, 1);
        let fresh0 = s.fids().get(0).unwrap().value.resource;
        let fresh1 = s.fids().get(1).unwrap().value.resource;
        s.receive(
            Request::Walk {
                fid: 0,
                newfid: 2,
                names: vec!["file".into()],
            }
            .to_packet(30)
            .unwrap(),
        )
        .unwrap();
        let b = last(&h);
        event(&h, a, Event::Normal);
        s.poll_backend(1);
        assert!(matches!(take(&mut s),Some((10,Reply::Walk{qids}))if qids.len()==1));
        assert_eq!(s.fids().get(1).unwrap().value.resource, fresh1);
        assert!(s.fids().get(0).unwrap().busy);
        assert_eq!(s.fids().get(0).unwrap().value.resource, fresh0);
        let discarded = h.borrow().next_fid;
        event(&h, b, Event::Normal);
        s.poll_backend(8);
        assert!(matches!(take(&mut s), Some((30, Reply::Walk { .. }))));
        assert_eq!(s.fids().get(2).unwrap().qid.path, 1);
        for id in [old, discarded] {
            assert_eq!(h.borrow().closed.iter().filter(|f| **f == id).count(), 1);
        }
        for id in [fresh0, fresh1] {
            assert!(!h.borrow().closed.contains(&id));
        }
    }
}
#[test]
fn attach_auth_reference_and_reserved_target_remain_incarnation_qualified() {
    let (mut s, h) = start();
    assert!(
        matches!(send(&mut s,2,Request::Auth{afid:9,uname:"user".into(),aname:"".into()}),Reply::Auth{aqid}if aqid.kind==8)
    );
    let old_auth = s.fids().get(9).unwrap().value.resource;
    h.borrow_mut().attach_pending = true;
    s.receive(
        Request::Attach {
            fid: 2,
            afid: 9,
            uname: "u".into(),
            aname: "".into(),
        }
        .to_packet(10)
        .unwrap(),
    )
    .unwrap();
    let a = last(&h);
    retire(&mut s, 9, false, 20);
    retire(&mut s, 2, true, 21);
    send(
        &mut s,
        22,
        Request::Auth {
            afid: 9,
            uname: "u".into(),
            aname: "".into(),
        },
    );
    h.borrow_mut().attach_pending = false;
    attach(&mut s, 2);
    let fresh_auth = s.fids().get(9).unwrap().value.resource;
    let fresh_target = s.fids().get(2).unwrap().value.resource;
    event(&h, a, Event::Normal);
    s.poll_backend(1);
    assert!(matches!(take(&mut s), Some((10, Reply::Attach { .. }))));
    let discarded = h.borrow().next_fid;
    s.poll_backend(2);
    assert_eq!(s.fids().get(9).unwrap().value.resource, fresh_auth);
    assert_eq!(s.fids().get(2).unwrap().value.resource, fresh_target);
    assert_eq!(
        h.borrow().closed.iter().filter(|f| **f == old_auth).count(),
        1
    );
    assert_eq!(
        h.borrow()
            .closed
            .iter()
            .filter(|f| **f == discarded)
            .count(),
        1
    );
    h.borrow_mut().read_pending = false;
    assert!(matches!(
        send(
            &mut s,
            30,
            Request::Read {
                fid: 9,
                offset: 0,
                count: 100
            }
        ),
        Reply::Read { .. }
    ));
    assert_eq!(
        send(
            &mut s,
            31,
            Request::Write {
                fid: 9,
                offset: 0,
                data: vec![1, 2]
            }
        ),
        Reply::Write { count: 2 }
    );
    assert_eq!(s.fids().get(9).unwrap().state, FidState::Auth);
}
#[test]
fn retired_owned_values_stay_charged_until_actual_deferred_close() {
    let limits = Limits {
        fid_slots: 2,
        ..Limits::default()
    };
    let (mut s, h) = setup(limits);
    let old = s.fids().get(1).unwrap().value.resource;
    read(&mut s, 10);
    let a = last(&h);
    retire(&mut s, 1, false, 20);
    assert_eq!(s.usage().fids + s.usage().retired_fids, 2);
    assert!(matches!(
        send(
            &mut s,
            21,
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()]
            }
        ),
        Reply::Error { .. }
    ));
    event(&h, a, Event::Normal);
    s.poll_backend(1);
    take(&mut s);
    assert_eq!(s.usage().retired_fids, 1);
    assert!(!h.borrow().closed.contains(&old));
    s.poll_backend(1);
    assert_eq!(s.usage().retired_fids, 0);
    assert_eq!(h.borrow().closed.iter().filter(|f| **f == old).count(), 1);
    assert!(matches!(
        send(
            &mut s,
            22,
            Request::Walk {
                fid: 0,
                newfid: 1,
                names: vec!["file".into()]
            }
        ),
        Reply::Walk { .. }
    ));
}
