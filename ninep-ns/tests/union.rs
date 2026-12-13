use ninep_ns::union::UnionDirBuilder;
use ninep_ns::union::UnionDirReader;
use ninep_ns::union::UnionError;
use ninep_ns::union::UnionLimits;
use ninep_ns::union::decode_stat_stream;
use ninep_wire::Qid;
use ninep_wire::Stat;
use std::collections::BTreeSet;

fn make_stat(name: &str, path: u64, length: u64, uid: &str) -> Stat {
    Stat {
        kind: 0,
        dev: 1,
        qid: Qid {
            kind: 0,
            version: (path % 17) as u32,
            path,
        },
        mode: 0o644,
        atime: 1000,
        mtime: 2000 + path as u32,
        length,
        name: name.to_string(),
        uid: uid.to_string(),
        gid: "sys".to_string(),
        muid: uid.to_string(),
    }
}

fn encode_all(stats: &[Stat]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for stat in stats {
        bytes.extend_from_slice(&stat.encode().expect("valid test stat"));
    }
    bytes
}

#[test]
fn multi_layer_dedup_first_layer_wins() {
    let layer0 = vec![
        make_stat("alpha", 1, 10, "top"),
        make_stat("beta", 2, 20, "top"),
    ];
    let layer1 = vec![
        make_stat("beta", 20, 200, "mid"),
        make_stat("gamma", 3, 30, "mid"),
    ];
    let layer2 = vec![
        make_stat("alpha", 100, 1000, "low"),
        make_stat("gamma", 300, 3000, "low"),
        make_stat("delta", 4, 40, "low"),
    ];

    let mut by_stats = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    by_stats.push_layer_stats(layer0.clone()).unwrap();
    by_stats.push_layer_stats(layer1.clone()).unwrap();
    by_stats.push_layer_stats(layer2.clone()).unwrap();
    assert_eq!(by_stats.layer_count(), 3);
    assert_eq!(by_stats.entry_count(), 4);
    let reader_from_stats = by_stats.finish();

    let mut by_bytes = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    by_bytes.push_layer_bytes(&encode_all(&layer0)).unwrap();
    by_bytes.push_layer_bytes(&encode_all(&layer1)).unwrap();
    by_bytes.push_layer_bytes(&encode_all(&layer2)).unwrap();
    let reader_from_bytes = by_bytes.finish();

    let expected = vec![
        layer0[0].clone(),
        layer0[1].clone(),
        layer1[1].clone(),
        layer2[2].clone(),
    ];
    let expected_bytes = encode_all(&expected);

    assert_eq!(reader_from_stats, reader_from_bytes);
    assert_eq!(reader_from_stats.len(), 4);
    assert!(!reader_from_stats.is_empty());
    assert_eq!(reader_from_stats.stats(), expected.as_slice());
    assert_eq!(reader_from_stats.as_bytes(), expected_bytes.as_slice());
    assert_eq!(reader_from_stats.total_bytes(), expected_bytes.len() as u64);
    assert_eq!(reader_from_stats.current_offset(), 0);
}

#[test]
fn intra_layer_duplicates_keep_first_occurrence() {
    let layer = vec![
        make_stat("a", 1, 10, "first"),
        make_stat("b", 2, 20, "first"),
        make_stat("a", 3, 30, "second"),
        make_stat("c", 4, 40, "first"),
        make_stat("b", 5, 50, "second"),
        make_stat("a", 6, 60, "third"),
    ];

    let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    builder.push_layer_stats(layer.clone()).unwrap();
    let reader = builder.finish();

    let expected = vec![layer[0].clone(), layer[1].clone(), layer[3].clone()];
    assert_eq!(reader.stats(), expected.as_slice());

    let mut builder_bytes = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    builder_bytes.push_layer_bytes(&encode_all(&layer)).unwrap();
    assert_eq!(builder_bytes.finish(), reader);
}

#[test]
fn whiteout_suppresses_entry_and_hides_lower_layers() {
    // Use uid == "whiteout" as the whiteout marker predicate.
    let is_wh = |stat: &Stat| stat.uid == "whiteout";

    let layer0 = vec![
        make_stat("keep", 1, 10, "l0"),
        make_stat("gone", 2, 0, "whiteout"),
        make_stat("gone", 3, 99, "l0_dup_after_wh"),
        make_stat("top", 4, 40, "l0"),
        make_stat("top", 5, 0, "whiteout"),
    ];
    let layer1 = vec![
        make_stat("gone", 6, 60, "l1"),
        make_stat("top", 7, 0, "whiteout"),
        make_stat("lower_only", 8, 80, "l1"),
        make_stat("deep_hidden", 9, 0, "whiteout"),
    ];
    let layer2 = vec![
        make_stat("gone", 10, 100, "l2"),
        make_stat("deep_hidden", 11, 110, "l2"),
        make_stat("bottom", 12, 120, "l2"),
    ];

    let mut b_stats = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    b_stats
        .push_layer_stats_with_whiteout(layer0.clone(), is_wh)
        .unwrap();
    b_stats
        .push_layer_stats_with_whiteout(layer1.clone(), is_wh)
        .unwrap();
    b_stats
        .push_layer_stats_with_whiteout(layer2.clone(), is_wh)
        .unwrap();
    let r_stats = b_stats.finish();

    let mut b_bytes = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    b_bytes
        .push_layer_bytes_with_whiteout(&encode_all(&layer0), is_wh)
        .unwrap();
    b_bytes
        .push_layer_bytes_with_whiteout(&encode_all(&layer1), is_wh)
        .unwrap();
    b_bytes
        .push_layer_bytes_with_whiteout(&encode_all(&layer2), is_wh)
        .unwrap();
    let r_bytes = b_bytes.finish();

    let expected = vec![
        layer0[0].clone(),
        layer0[3].clone(),
        layer1[2].clone(),
        layer2[2].clone(),
    ];
    assert_eq!(r_stats, r_bytes);
    assert_eq!(r_stats.stats(), expected.as_slice());
}

#[test]
fn decode_stat_stream_valid_and_empty() {
    assert_eq!(decode_stat_stream(&[]).unwrap(), Vec::new());

    let stats = vec![
        make_stat("README.md", 1, 512, "glenda"),
        make_stat("dir_utf8_\u{03bb}", 2, 0, "rob"),
        make_stat("x", 3, u64::MAX, "ken"),
    ];
    let raw = encode_all(&stats);
    assert_eq!(decode_stat_stream(&raw).unwrap(), stats);
}

#[test]
fn decode_stat_stream_rejects_malformed_inputs() {
    let valid = make_stat("good", 1, 10, "glenda");
    let valid_bytes = valid.encode().unwrap();

    // 1-byte truncated header.
    let truncated_header = vec![0x31];

    // Valid record followed by 1-byte trailing garbage.
    let mut trailing_one_byte = valid_bytes.clone();
    trailing_one_byte.push(0x00);

    // Truncated body (missing last byte).
    let truncated_body = valid_bytes[..valid_bytes.len() - 1].to_vec();

    // Inner length too small (claims 10 bytes < minimum 47 inner bytes).
    let mut bad_small_inner = vec![0u8; 12];
    bad_small_inner[..2].copy_from_slice(&10u16.to_le_bytes());

    // Inner length too large for body (extra trailing padding byte inside record).
    let mut bad_padded_inner = valid_bytes.clone();
    let old_inner = u16::from_le_bytes([bad_padded_inner[0], bad_padded_inner[1]]);
    bad_padded_inner[..2].copy_from_slice(&(old_inner + 1).to_le_bytes());
    bad_padded_inner.push(0xAA);

    // Invalid UTF-8 in `name`.
    let mut invalid_utf8 = valid_bytes.clone();
    // `name` starts at fixed offset 41 (2 inner + 39 fixed) + 2 string length = 43.
    invalid_utf8[43] = 0xFF;

    // Embedded NUL byte in `name`.
    let mut embedded_nul = valid_bytes.clone();
    embedded_nul[43] = 0x00;

    // Prefixing each bad case with a valid record ensures incremental failure rolls back.
    let bad_cases = [
        truncated_header,
        trailing_one_byte,
        truncated_body,
        bad_small_inner,
        bad_padded_inner,
        invalid_utf8,
        embedded_nul,
    ];

    for bad in &bad_cases {
        assert_eq!(decode_stat_stream(bad), Err(UnionError::InvalidStat));

        let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
        builder
            .push_layer_stats([make_stat("existing", 9, 9, "glenda")])
            .unwrap();

        let mut combined = valid_bytes.clone();
        combined.extend_from_slice(bad);
        assert_eq!(
            builder.push_layer_bytes(&combined),
            Err(UnionError::InvalidStat)
        );

        // Builder state must be untouched after failed layer push.
        assert_eq!(builder.layer_count(), 1);
        assert_eq!(builder.entry_count(), 1);
        let reader = builder.finish();
        assert_eq!(reader.stats().len(), 1);
        assert_eq!(reader.stats()[0].name, "existing");
    }
}

#[test]
fn push_layer_stats_rejects_unencodable_stat_atomically() {
    let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    let base = make_stat("base", 1, 1, "glenda");
    builder.push_layer_stats([base.clone()]).unwrap();

    // Stat containing embedded NUL byte in name.
    let bad_nul = make_stat("bad\0name", 2, 2, "glenda");
    let err = builder.push_layer_stats([make_stat("transient", 3, 3, "glenda"), bad_nul]);
    assert_eq!(err, Err(UnionError::InvalidStat));

    // Stat whose encoded length exceeds u16::MAX + 2.
    let huge = "a".repeat(20_000);
    let bad_oversized = Stat {
        kind: 0,
        dev: 0,
        qid: Qid {
            kind: 0,
            version: 0,
            path: 4,
        },
        mode: 0,
        atime: 0,
        mtime: 0,
        length: 0,
        name: huge.clone(),
        uid: huge.clone(),
        gid: huge.clone(),
        muid: huge,
    };
    let err = builder.push_layer_stats([make_stat("transient2", 5, 5, "glenda"), bad_oversized]);
    assert_eq!(err, Err(UnionError::InvalidStat));

    // Original layer remained intact.
    assert_eq!(builder.layer_count(), 1);
    assert_eq!(builder.entry_count(), 1);
    let reader = builder.finish();
    assert_eq!(reader.stats(), &[base]);
}

#[test]
fn chunked_read_exact_fits_multi_chunks_eof_and_rewind() {
    let s0 = make_stat("a", 1, 10, "u");
    let s1 = make_stat("longer_name", 2, 20, "user");
    let s2 = make_stat("mid", 3, 30, "glenda");
    let s3 = make_stat("final_entry_name", 4, 40, "sys");

    let l0 = s0.encoded_len().unwrap();
    let l1 = s1.encoded_len().unwrap();
    let l2 = s2.encoded_len().unwrap();
    let l3 = s3.encoded_len().unwrap();

    let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    builder
        .push_layer_stats([s0.clone(), s1.clone(), s2.clone(), s3.clone()])
        .unwrap();
    let mut reader = builder.finish();

    // Too small at offset 0: must error without advancing cursor.
    assert_eq!(
        reader.read(0, l0 - 1),
        Err(UnionError::RecordTooLarge {
            record_len: l0,
            read_capacity: l0 - 1,
        })
    );
    assert_eq!(reader.current_offset(), 0);

    assert_eq!(
        reader.read(0, 0),
        Err(UnionError::RecordTooLarge {
            record_len: l0,
            read_capacity: 0,
        })
    );
    assert_eq!(reader.current_offset(), 0);

    // Exact single-record fit.
    let c0 = reader.read(0, l0).unwrap();
    assert_eq!(c0.len(), l0);
    assert_eq!(decode_stat_stream(&c0).unwrap(), vec![s0.clone()]);
    assert_eq!(reader.current_offset(), l0 as u64);

    // Exact two-record fit (s1 + s2), not enough for s3.
    let c12 = reader.read(l0 as u64, l1 + l2).unwrap();
    assert_eq!(c12.len(), l1 + l2);
    assert_eq!(
        decode_stat_stream(&c12).unwrap(),
        vec![s1.clone(), s2.clone()]
    );
    assert_eq!(reader.current_offset(), (l0 + l1 + l2) as u64);

    // RecordTooLarge mid-stream leaves cursor unchanged.
    let cursor_before_s3 = reader.current_offset();
    assert_eq!(
        reader.read(cursor_before_s3, l3 - 1),
        Err(UnionError::RecordTooLarge {
            record_len: l3,
            read_capacity: l3 - 1,
        })
    );
    assert_eq!(reader.current_offset(), cursor_before_s3);

    // Read final entry with generous capacity.
    let c3 = reader.read(cursor_before_s3, l3 + 128).unwrap();
    assert_eq!(decode_stat_stream(&c3).unwrap(), vec![s3.clone()]);
    assert_eq!(reader.current_offset(), reader.total_bytes());

    // EOF returns empty Vec even when read_capacity == 0.
    assert!(reader.read(reader.total_bytes(), 1024).unwrap().is_empty());
    assert!(reader.read(reader.total_bytes(), 0).unwrap().is_empty());

    // Rewind from EOF via offset == 0 with too-small buffer leaves cursor unchanged.
    assert_eq!(
        reader.read(0, l0 - 1),
        Err(UnionError::RecordTooLarge {
            record_len: l0,
            read_capacity: l0 - 1,
        })
    );
    assert_eq!(reader.current_offset(), reader.total_bytes());

    // Rewind from EOF via offset == 0 succeeds and reads all records.
    let all = reader.read(0, reader.total_bytes() as usize).unwrap();
    assert_eq!(
        decode_stat_stream(&all).unwrap(),
        vec![s0.clone(), s1, s2, s3]
    );
    assert_eq!(reader.current_offset(), reader.total_bytes());

    // Mid-stream rewind via offset == 0.
    let first_again = reader.read(0, l0).unwrap();
    assert_eq!(decode_stat_stream(&first_again).unwrap(), vec![s0.clone()]);
    assert_eq!(reader.current_offset(), l0 as u64);
    let rewound_again = reader.read(0, l0).unwrap();
    assert_eq!(decode_stat_stream(&rewound_again).unwrap(), vec![s0]);
    assert_eq!(reader.current_offset(), l0 as u64);
}

#[test]
fn read_rejects_invalid_offsets() {
    let s0 = make_stat("one", 1, 1, "u");
    let s1 = make_stat("two", 2, 2, "u");
    let l0 = s0.encoded_len().unwrap() as u64;
    let l1 = s1.encoded_len().unwrap() as u64;

    let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    builder.push_layer_stats([s0, s1]).unwrap();
    let mut reader = builder.finish();

    // Non-boundary non-zero seek at start.
    assert_eq!(reader.read(1, 4096), Err(UnionError::InvalidOffset));
    assert_eq!(reader.read(l0 / 2, 4096), Err(UnionError::InvalidOffset));
    // Forward jump to future valid record boundary rejected.
    assert_eq!(reader.read(l0, 4096), Err(UnionError::InvalidOffset));
    assert_eq!(reader.read(l0 + l1, 4096), Err(UnionError::InvalidOffset));
    assert_eq!(reader.current_offset(), 0);

    // Advance past s0.
    let _ = reader.read(0, l0 as usize).unwrap();
    assert_eq!(reader.current_offset(), l0);

    // Non-boundary offset around current cursor.
    assert_eq!(reader.read(l0 - 1, 4096), Err(UnionError::InvalidOffset));
    assert_eq!(reader.read(l0 + 1, 4096), Err(UnionError::InvalidOffset));

    // Advance to EOF.
    let _ = reader.read(l0, l1 as usize).unwrap();
    assert_eq!(reader.current_offset(), l0 + l1);

    // Stale earlier record boundary offset rejected.
    assert_eq!(reader.read(l0, 4096), Err(UnionError::InvalidOffset));
    // Past-EOF offsets rejected.
    assert_eq!(
        reader.read(l0 + l1 + 1, 4096),
        Err(UnionError::InvalidOffset)
    );
    assert_eq!(reader.read(u64::MAX, 4096), Err(UnionError::InvalidOffset));

    // Empty directory reader behavior.
    let mut empty = UnionDirReader::default();
    assert!(empty.is_empty());
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.total_bytes(), 0);
    assert_eq!(empty.current_offset(), 0);
    assert!(empty.read(0, 4096).unwrap().is_empty());
    assert!(empty.read(0, 0).unwrap().is_empty());
    assert_eq!(empty.read(1, 4096), Err(UnionError::InvalidOffset));
}

#[test]
fn limits_enforcement_and_validation() {
    let invalid_cases = [
        UnionLimits {
            max_entries: 0,
            max_bytes: 1024,
            max_layers: 4,
        },
        UnionLimits {
            max_entries: 4,
            max_bytes: 0,
            max_layers: 4,
        },
        UnionLimits {
            max_entries: 4,
            max_bytes: 1024,
            max_layers: 0,
        },
        UnionLimits {
            max_entries: usize::MAX,
            max_bytes: 1024,
            max_layers: 4,
        },
        UnionLimits {
            max_entries: 4,
            max_bytes: usize::MAX,
            max_layers: 4,
        },
        UnionLimits {
            max_entries: 4,
            max_bytes: 1024,
            max_layers: usize::MAX,
        },
    ];
    for limits in invalid_cases {
        assert_eq!(limits.validate(), Err(UnionError::InvalidLimits));
        assert!(matches!(
            UnionDirBuilder::new(limits),
            Err(UnionError::InvalidLimits)
        ));
    }

    // max_layers enforcement (empty layers count toward max_layers).
    let mut layer_builder = UnionDirBuilder::new(UnionLimits {
        max_entries: 16,
        max_bytes: 4096,
        max_layers: 2,
    })
    .unwrap();
    layer_builder.push_layer_bytes(&[]).unwrap();
    layer_builder
        .push_layer_stats([make_stat("a", 1, 1, "u")])
        .unwrap();
    assert_eq!(
        layer_builder.push_layer_stats(core::iter::empty()),
        Err(UnionError::TooManyLayers)
    );
    assert_eq!(layer_builder.layer_count(), 2);

    // max_entries enforcement (atomicity + duplicates do not consume slots).
    let mut entry_builder = UnionDirBuilder::new(UnionLimits {
        max_entries: 2,
        max_bytes: 4096,
        max_layers: 4,
    })
    .unwrap();
    entry_builder
        .push_layer_stats([make_stat("a", 1, 1, "u"), make_stat("b", 2, 2, "u")])
        .unwrap();
    // Duplicate names in another layer still fit.
    entry_builder
        .push_layer_stats([make_stat("a", 9, 9, "u2")])
        .unwrap();
    assert_eq!(entry_builder.layer_count(), 2);
    // New distinct name exceeds max_entries atomically.
    assert_eq!(
        entry_builder.push_layer_stats([make_stat("c", 3, 3, "u")]),
        Err(UnionError::EntryLimit)
    );
    assert_eq!(entry_builder.layer_count(), 2);
    assert_eq!(entry_builder.entry_count(), 2);

    // max_bytes enforcement (exact fit succeeds; 1 byte over fails atomically).
    let s1 = make_stat("one", 1, 1, "u");
    let s2 = make_stat("two", 2, 2, "u");
    let exact = s1.encoded_len().unwrap() + s2.encoded_len().unwrap();

    let mut tight = UnionDirBuilder::new(UnionLimits {
        max_entries: 10,
        max_bytes: exact,
        max_layers: 4,
    })
    .unwrap();
    tight.push_layer_stats([s1.clone(), s2.clone()]).unwrap();
    assert_eq!(tight.total_bytes(), exact as u64);
    assert_eq!(
        tight.push_layer_stats([make_stat("three", 3, 3, "u")]),
        Err(UnionError::ByteLimit)
    );
    assert_eq!(tight.entry_count(), 2);

    let mut too_tight = UnionDirBuilder::new(UnionLimits {
        max_entries: 10,
        max_bytes: exact - 1,
        max_layers: 4,
    })
    .unwrap();
    assert_eq!(
        too_tight.push_layer_stats([s1, s2]),
        Err(UnionError::ByteLimit)
    );
    assert_eq!(too_tight.layer_count(), 0);
    assert_eq!(too_tight.entry_count(), 0);
    assert_eq!(too_tight.total_bytes(), 0);

    // Whiteout tombstones are also bounded against EntryLimit and ByteLimit.
    let mut wh_entry = UnionDirBuilder::new(UnionLimits {
        max_entries: 2,
        max_bytes: 4096,
        max_layers: 4,
    })
    .unwrap();
    assert_eq!(
        wh_entry.push_layer_stats_with_whiteout(
            [
                make_stat("w1", 1, 0, "wh"),
                make_stat("w2", 2, 0, "wh"),
                make_stat("w3", 3, 0, "wh"),
            ],
            |_| true,
        ),
        Err(UnionError::EntryLimit)
    );
    assert_eq!(wh_entry.layer_count(), 0);

    let mut wh_bytes = UnionDirBuilder::new(UnionLimits {
        max_entries: 10,
        max_bytes: 5,
        max_layers: 4,
    })
    .unwrap();
    assert_eq!(
        wh_bytes.push_layer_stats_with_whiteout([make_stat("toolong", 1, 0, "wh")], |_| true),
        Err(UnionError::ByteLimit)
    );
}

#[test]
fn error_display_and_error_trait() {
    let errors = [
        UnionError::InvalidLimits,
        UnionError::TooManyLayers,
        UnionError::EntryLimit,
        UnionError::ByteLimit,
        UnionError::InvalidStat,
        UnionError::InvalidOffset,
        UnionError::RecordTooLarge {
            record_len: 72,
            read_capacity: 64,
        },
    ];
    for err in errors {
        let dyn_err: &dyn core::error::Error = &err;
        let text = dyn_err.to_string();
        assert!(!text.is_empty());
    }
    let msg = UnionError::RecordTooLarge {
        record_len: 72,
        read_capacity: 64,
    }
    .to_string();
    assert!(msg.contains("72"));
    assert!(msg.contains("64"));
}

/// Deterministic xorshift64* PRNG for dependency-free property testing.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

#[test]
fn property_randomized_multilayer_chunking_invariance() {
    let mut rng = Rng::new(0x9E37_79B9_7F4A_7C15);
    let name_pool: Vec<String> = (0..28)
        .map(|i| match i % 5 {
            0 => format!("f{i}"),
            1 => format!("entry_{i:02}_alpha"),
            2 => format!("dir_{i}_with_longer_filename_segment"),
            3 => format!("utf8_\u{03b1}_{i}"),
            _ => format!("k{i}.txt"),
        })
        .collect();
    let uid_pool = ["glenda", "sys", "adm", "none", "daemon_user"];

    for trial in 0..300usize {
        let num_layers = rng.range(7); // 0..=6 layers
        let mut layers: Vec<Vec<(Stat, bool)>> = Vec::with_capacity(num_layers);

        for layer_idx in 0..num_layers {
            let count = rng.range(18);
            let mut layer = Vec::with_capacity(count);
            for item_idx in 0..count {
                let name = &name_pool[rng.range(name_pool.len())];
                let is_whiteout = rng.range(7) == 0;
                let uid = if is_whiteout {
                    "__wh__"
                } else {
                    uid_pool[rng.range(uid_pool.len())]
                };
                let qid_path = ((trial as u64) << 16) | ((layer_idx as u64) << 8) | item_idx as u64;
                let length = rng.next_u64() % 1_000_000;
                layer.push((make_stat(name, qid_path, length, uid), is_whiteout));
            }
            layers.push(layer);
        }

        // Compute reference deduplicated priority-ordered sequence.
        let mut seen = BTreeSet::new();
        let mut expected_stats = Vec::new();
        for layer in &layers {
            for (stat, is_wh) in layer {
                if !seen.insert(stat.name.clone()) {
                    continue;
                }
                if !*is_wh {
                    expected_stats.push(stat.clone());
                }
            }
        }
        let expected_wire = encode_all(&expected_stats);

        // Build via both stats API and raw bytes API and verify equivalence.
        let mut b_stats = UnionDirBuilder::new(UnionLimits::default()).unwrap();
        let mut b_bytes = UnionDirBuilder::new(UnionLimits::default()).unwrap();
        for layer in &layers {
            let stats_only: Vec<Stat> = layer.iter().map(|(s, _)| s.clone()).collect();
            let raw = encode_all(&stats_only);
            b_stats
                .push_layer_stats_with_whiteout(stats_only, |s| s.uid == "__wh__")
                .unwrap();
            b_bytes
                .push_layer_bytes_with_whiteout(&raw, |s| s.uid == "__wh__")
                .unwrap();
        }
        let mut reader = b_stats.finish();
        let reader_bytes = b_bytes.finish();

        assert_eq!(
            reader, reader_bytes,
            "trial {trial}: stats vs bytes mismatch"
        );
        assert_eq!(reader.stats(), expected_stats.as_slice());
        assert_eq!(reader.as_bytes(), expected_wire.as_slice());
        assert_eq!(reader.total_bytes(), expected_wire.len() as u64);

        let max_record_len = expected_stats
            .iter()
            .map(|s| s.encoded_len().unwrap())
            .max()
            .unwrap_or(0);

        // Perform 3 full randomized chunked passes (including rewinds and error injections).
        for pass in 0..3usize {
            let mut offset = 0u64;
            let mut reassembled_bytes = Vec::new();
            let mut reassembled_stats = Vec::new();
            let mut did_mid_rewind = false;

            loop {
                // Occasionally inject a bogus non-zero offset and verify cursor stays intact.
                if rng.range(5) == 0 {
                    let cursor_before = reader.current_offset();
                    let bogus = offset.wrapping_add(1 + rng.range(37) as u64);
                    if bogus != 0 && bogus != cursor_before {
                        assert_eq!(
                            reader.read(bogus, max_record_len + 64),
                            Err(UnionError::InvalidOffset),
                            "trial {trial} pass {pass}: bogus offset {bogus} should fail"
                        );
                        assert_eq!(reader.current_offset(), cursor_before);
                    }
                }

                // Choose a randomized capacity spanning tiny, single-record, and multi-record sizes.
                let cap = match rng.range(6) {
                    0 => rng.range(48), // deliberately too small if non-EOF
                    1 => max_record_len,
                    2 => max_record_len + rng.range(120),
                    3 => max_record_len * 2 + rng.range(256),
                    4 => 4096,
                    _ => 1 + rng.range(max_record_len.max(1) * 3 + 1),
                };

                match reader.read(offset, cap) {
                    Ok(chunk) => {
                        assert!(chunk.len() <= cap || chunk.is_empty());
                        if chunk.is_empty() {
                            assert_eq!(offset, reader.total_bytes());
                            assert_eq!(reader.current_offset(), reader.total_bytes());
                            break;
                        }
                        // Every individual chunk MUST decode cleanly with zero split records!
                        let chunk_stats = decode_stat_stream(&chunk)
                            .expect("chunk must contain only complete Stat records");
                        assert!(!chunk_stats.is_empty());
                        assert_eq!(encode_all(&chunk_stats), chunk);

                        offset += chunk.len() as u64;
                        assert_eq!(reader.current_offset(), offset);
                        reassembled_bytes.extend_from_slice(&chunk);
                        reassembled_stats.extend(chunk_stats);

                        // Once per pass, exercise mid-stream rewind back to 0.
                        if !did_mid_rewind && offset < reader.total_bytes() && rng.range(4) == 0 {
                            did_mid_rewind = true;
                            offset = 0;
                            reassembled_bytes.clear();
                            reassembled_stats.clear();
                        }
                    }
                    Err(UnionError::RecordTooLarge {
                        record_len,
                        read_capacity,
                    }) => {
                        assert_eq!(read_capacity, cap);
                        assert!(record_len > cap);
                        assert!(offset < reader.total_bytes());
                        // Cursor must not have advanced on RecordTooLarge.
                        if offset != 0 {
                            assert_eq!(reader.current_offset(), offset);
                        }
                        // Retry at the exact record length to guarantee forward progress.
                        let chunk = reader.read(offset, record_len).unwrap();
                        assert_eq!(chunk.len(), record_len);
                        let chunk_stats = decode_stat_stream(&chunk).unwrap();
                        assert_eq!(chunk_stats.len(), 1);
                        offset += chunk.len() as u64;
                        assert_eq!(reader.current_offset(), offset);
                        reassembled_bytes.extend_from_slice(&chunk);
                        reassembled_stats.extend(chunk_stats);
                    }
                    Err(other) => {
                        panic!("trial {trial} pass {pass}: unexpected error {other:?}");
                    }
                }
            }

            assert_eq!(reassembled_bytes, expected_wire);
            assert_eq!(reassembled_stats, expected_stats);
        }
    }
}
