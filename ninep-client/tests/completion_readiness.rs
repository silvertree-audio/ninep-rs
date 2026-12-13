//! Observation cannot acknowledge a reply or release any reservation.
mod support;
use ninep_client::ClientCore;
use ninep_wire::Reply;
#[test]
fn completion_readiness_is_nonconsuming_and_keeps_capacity_until_delivery() {
    let mut c = ClientCore::new(Default::default()).unwrap();
    c.begin_version(8192).unwrap();
    support::write_one(&mut c);
    assert!(!c.has_completions());
    c.receive(
        Reply::Version {
            msize: 8192,
            version: "9P2000".into(),
        }
        .to_packet(u16::MAX)
        .unwrap(),
    )
    .unwrap();
    let before = c.usage();
    assert!(c.has_completions());
    assert!(c.has_completions());
    assert_eq!(c.usage(), before);
    assert!(c.completion().is_some());
    assert!(!c.has_completions());
    assert_eq!(c.usage().completion_slots + 1, before.completion_slots);
}
