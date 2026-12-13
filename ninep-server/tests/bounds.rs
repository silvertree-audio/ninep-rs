#[path = "support/pending.rs"]
mod pending;
mod support;
use ninep_server::*;
use ninep_wire::Reply;
use ninep_wire::Request;
use pending::*;
use support::*;
#[test]
fn ordinary_exhaustion_precedes_backend_and_hard_retires_once() {
    let limits = Limits {
        regular_slots: 2,
        ..Limits::default()
    };
    let (mut s, h) = setup(limits);
    let active = [
        s.fids().get(0).unwrap().value.resource,
        s.fids().get(1).unwrap().value.resource,
    ];
    read(&mut s, 10);
    read(&mut s, 11);
    let starts = h.borrow().starts.len();
    assert_eq!(
        s.receive(Request::Stat { fid: 1 }.to_packet(12).unwrap()),
        Err(CloseReason::Capacity)
    );
    assert_eq!(h.borrow().starts.len(), starts);
    assert!(s.front().is_none());
    assert_eq!(h.borrow().retired.len(), 2);
    for id in active {
        assert_eq!(h.borrow().closed.iter().filter(|v| **v == id).count(), 1);
    }
    s.close(CloseReason::PeerClosed);
    assert_eq!(h.borrow().retired.len(), 2);
}
#[test]
fn control_exhaustion_never_answers_tflush_with_rerror() {
    let limits = Limits {
        control_slots: 2,
        ..Limits::default()
    };
    let (mut s, h) = setup(limits);
    read(&mut s, 10);
    flush(&mut s, 20, 10);
    flush(&mut s, 21, 10);
    let cancels = h.borrow().cancels.len();
    assert_eq!(
        s.receive(Request::Flush { oldtag: 10 }.to_packet(22).unwrap()),
        Err(CloseReason::Capacity)
    );
    assert!(s.front().is_none());
    assert_eq!(h.borrow().cancels.len(), cancels);
    assert_eq!(h.borrow().retired.len(), 1);
}
#[test]
fn reserved_bytes_reject_cancel_before_backend_effect_and_partial_controls_hold_slots() {
    let limits = Limits {
        max_frame: 256,
        outgoing_bytes: 256,
        ..Limits::default()
    };
    let (mut s, h) = setup(limits);
    read(&mut s, 10);
    assert_eq!(s.reserved_bytes(), 256);
    assert_eq!(
        s.receive(Request::Flush { oldtag: 10 }.to_packet(20).unwrap()),
        Err(CloseReason::Capacity)
    );
    assert!(h.borrow().cancels.is_empty());
    let limits = Limits {
        control_slots: 1,
        ..Limits::default()
    };
    let (mut s, _) = setup(limits);
    flush(&mut s, 20, 90);
    let (id, _) = s.front().unwrap();
    s.written(id, 1).unwrap();
    assert_eq!(s.reserved_bytes(), 7);
    assert_eq!(
        s.receive(Request::Flush { oldtag: 91 }.to_packet(21).unwrap()),
        Err(CloseReason::Capacity)
    );
}
#[test]
fn backend_read_capacity_errors_are_bounded_and_nul_is_contract_failure() {
    let (mut s, h) = setup(Limits::default());
    read(&mut s, 10);
    let id = last(&h);
    assert_eq!(h.borrow().starts.last().unwrap().2.read_capacity, 245);
    event(&h, id, Event::HugeError);
    s.poll_backend(1);
    let (_, Reply::Error { ename }) = take(&mut s).unwrap() else {
        panic!()
    };
    assert_eq!(ename, "界".repeat(82));
    read(&mut s, 11);
    event(&h, last(&h), Event::NulError);
    s.poll_backend(1);
    assert_eq!(s.close_reason(), Some(CloseReason::BackendContract));
    assert!(s.front().is_none());
}
#[test]
fn wrong_kind_size_and_unexpected_owned_replacement_are_rejected() {
    for fault in [Event::WrongKind, Event::TooMuchRead, Event::ExtraFid] {
        let (mut s, h) = setup(Limits::default());
        read(&mut s, 10);
        let id = last(&h);
        event(&h, id, fault);
        s.poll_backend(1);
        assert_eq!(s.close_reason(), Some(CloseReason::BackendContract));
        assert!(s.front().is_none());
        assert_eq!(h.borrow().retired.iter().filter(|r| r.0 == id).count(), 1);
        assert_eq!(h.borrow().dropped.iter().filter(|v| **v == id).count(), 1);
        if matches!(fault, Event::ExtraFid) {
            let extra = h.borrow().next_fid;
            assert_eq!(h.borrow().closed.iter().filter(|v| **v == extra).count(), 1);
        }
    }
}
#[test]
fn server_accepts_legal_writes_larger_than_advertised_iounit() {
    let (mut s, h) = setup(Limits::default());
    h.borrow_mut().iounit = 1;
    send(
        &mut s,
        4,
        Request::Walk {
            fid: 0,
            newfid: 2,
            names: vec!["file".into()],
        },
    );
    assert!(matches!(
        send(&mut s, 5, Request::Open { fid: 2, mode: 2 }),
        Reply::Open { iounit: 1, .. }
    ));
    assert_eq!(
        send(
            &mut s,
            6,
            Request::Write {
                fid: 2,
                offset: 0,
                data: vec![7; 20]
            }
        ),
        Reply::Write { count: 20 }
    );
}
#[test]
fn impossible_configuration_is_rejected_without_overflow() {
    for limits in [
        Limits {
            regular_slots: usize::MAX,
            ..Limits::default()
        },
        Limits {
            control_slots: 0,
            ..Limits::default()
        },
        Limits {
            fid_slots: usize::MAX,
            ..Limits::default()
        },
        Limits {
            max_frame: 255,
            ..Limits::default()
        },
    ] {
        assert!(matches!(
            ServerCore::new(HelloBackend, limits),
            Err(ConfigError::InvalidLimits)
        ));
    }
}

#[test]
fn backend_cannot_overreport_a_short_write() {
    let (mut s, h) = setup(Limits::default());
    h.borrow_mut().write_pending = true;
    s.receive(
        Request::Write {
            fid: 1,
            offset: 0,
            data: vec![1, 2, 3],
        }
        .to_packet(10)
        .unwrap(),
    )
    .unwrap();
    let id = last(&h);
    event(&h, id, Event::TooMuchWrite);
    s.poll_backend(1);
    assert_eq!(s.close_reason(), Some(CloseReason::BackendContract));
    assert!(s.front().is_none());
    assert_eq!(h.borrow().retired.len(), 1);
}
#[test]
fn default_thirty_two_ordinary_slots_exhaust_before_the_next_start() {
    let (mut s, h) = setup(Limits::default());
    for tag in 100..132 {
        read(&mut s, tag);
    }
    assert_eq!(s.usage().regular, 32);
    let count = h.borrow().starts.len();
    assert_eq!(
        s.receive(Request::Stat { fid: 1 }.to_packet(200).unwrap()),
        Err(CloseReason::Capacity)
    );
    assert_eq!(h.borrow().starts.len(), count);
    assert_eq!(h.borrow().retired.len(), 32);
}
