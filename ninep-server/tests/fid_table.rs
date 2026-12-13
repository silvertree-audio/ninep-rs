use ninep_server::*;
use ninep_wire::Qid;
fn entry(value: u32) -> FidEntry<u32> {
    FidEntry {
        value,
        state: FidState::Unopened,
        qid: Qid {
            kind: 0,
            version: 0,
            path: value as u64,
        },
        iounit: 0,
        busy: false,
        mode: 0,
    }
}
#[test]
fn helper_preserves_owned_values_on_failed_install_and_replacement() {
    let mut f = FidTable::new(1).unwrap();
    assert_eq!(f.reserve(1), Ok(()));
    assert_eq!(f.len(), 1);
    assert_eq!(f.reserve(1), Err(FidError::InUse));
    assert_eq!(f.reserve(2), Err(FidError::Full));
    assert!(f.install_reserved(1, entry(7)).is_ok());
    let (error, owned) = f.install_reserved(1, entry(8)).err().unwrap();
    assert_eq!(error, FidError::NotReserved);
    assert_eq!(owned.value, 8);
    assert_eq!(f.replace(1, entry(9)).ok().unwrap().value, 7);
    assert_eq!(f.remove(1).unwrap().value, 9);
    assert!(f.is_empty());
    f.reserve(2).unwrap();
    assert_eq!(f.drain().count(), 0);
    assert!(f.is_empty());
}
#[test]
fn impossible_table_limits_are_explicit_errors() {
    assert!(FidTable::<()>::new(0).is_err());
    assert!(FidTable::<()>::new(usize::MAX).is_err());
}
