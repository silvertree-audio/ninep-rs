#[path = "support/records.rs"]
#[allow(dead_code)]
mod fixture;
use ninep_wire::ErrorKind;
use ninep_wire::MAX_FRAME;
use ninep_wire::Qid;
use ninep_wire::Stat;

fn empty_stat() -> Stat {
    let mut value = fixture::file_stat();
    value.name.clear();
    value.uid.clear();
    value.gid.clear();
    value.muid.clear();
    value
}

#[test]
fn standalone_stat_has_its_own_inner_u16_bound_and_exact_record_decode() {
    let mut value = empty_stat();
    assert_eq!(value.encode().unwrap().len(), 49);
    value.name = "a".repeat(65_537 - 49);
    let bytes = value.encode().unwrap();
    assert_eq!(bytes.len(), 65_537);
    assert!(bytes.len() > MAX_FRAME);
    assert_eq!(&bytes[..2], &[255, 255]);
    assert_eq!(Stat::from_bytes(&bytes).unwrap(), value);
    value.name.push('a');
    assert_eq!(value.encode().unwrap_err().kind(), ErrorKind::InvalidInput);
    assert_eq!(
        Stat::from_bytes(&vec![0; 65_538]).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn stat_preserves_all_numeric_sentinels_and_empty_strings() {
    let value = Stat {
        kind: u16::MAX,
        dev: u32::MAX,
        qid: Qid {
            kind: u8::MAX,
            version: u32::MAX,
            path: u64::MAX,
        },
        mode: u32::MAX,
        atime: u32::MAX,
        mtime: u32::MAX,
        length: u64::MAX,
        name: String::new(),
        uid: String::new(),
        gid: String::new(),
        muid: String::new(),
    };
    let bytes = value.encode().unwrap();
    assert_eq!(bytes.len(), 49);
    assert_eq!(&bytes[..2], &[47, 0]);
    assert!(bytes[2..41].iter().all(|byte| *byte == 255));
    assert_eq!(&bytes[41..], &[0; 8]);
    assert_eq!(Stat::from_bytes(&bytes).unwrap(), value);
}

#[test]
fn stat_rejects_every_truncation_extra_bytes_and_both_size_directions() {
    let bytes = fixture::bytes(fixture::FILE_STAT);
    for length in 0..bytes.len() {
        assert_eq!(
            Stat::from_bytes(&bytes[..length]).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert_eq!(
        Stat::from_bytes(&extra).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    for count in [50u16, 52] {
        let mut wrong = bytes.clone();
        wrong[..2].copy_from_slice(&count.to_le_bytes());
        assert_eq!(
            Stat::from_bytes(&wrong).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn each_stat_string_is_validated_on_encode_and_decode() {
    for field in 0..4 {
        for text in ["\0".into(), "a".repeat(65_536)] {
            let mut value = empty_stat();
            *match field {
                0 => &mut value.name,
                1 => &mut value.uid,
                2 => &mut value.gid,
                _ => &mut value.muid,
            } = text;
            assert_eq!(value.encode().unwrap_err().kind(), ErrorKind::InvalidInput);
        }
    }
    // Directory vector has four one-byte strings; independently located payloads.
    let bytes = fixture::bytes(fixture::DIR_STAT);
    for at in [43, 46, 49, 52] {
        for byte in [0, 255] {
            let mut bad = bytes.clone();
            bad[at] = byte;
            assert_eq!(
                Stat::from_bytes(&bad).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        }
    }
    for at in [41, 44, 47, 50] {
        let mut bad = bytes.clone();
        bad[at..at + 2].copy_from_slice(&u16::MAX.to_le_bytes());
        assert_eq!(
            Stat::from_bytes(&bad).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let mut unicode = fixture::bytes(fixture::FILE_STAT);
    unicode[43] = 255;
    assert_eq!(
        Stat::from_bytes(&unicode).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
}
