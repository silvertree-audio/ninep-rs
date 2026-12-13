use ninep_ns::path::MAX_WALK_ELEMENTS;
use ninep_ns::path::PathError;
use ninep_ns::path::chunk_wnames;
use ninep_ns::path::cleanname;
use ninep_ns::path::join_wnames;
use ninep_ns::path::split_wnames;
use ninep_ns::path::validate_wname;

#[test]
fn cleanname_9front_cases() {
    let cases = [
        ("", "."),
        (".", "."),
        ("./", "."),
        ("./.", "."),
        ("././.", "."),
        ("/", "/"),
        ("//", "/"),
        ("///", "/"),
        ("/.", "/"),
        ("/./", "/"),
        ("/./.", "/"),
        ("/..", "/"),
        ("/../", "/"),
        ("/../..", "/"),
        ("/../../a", "/a"),
        ("/../../a/b", "/a/b"),
        ("/a/..", "/"),
        ("/a/../..", "/"),
        ("/a/b/..", "/a"),
        ("/a/b/../..", "/"),
        ("/a/b/../../..", "/"),
        ("/a/b/../../../c", "/c"),
        ("/a//b///c//", "/a/b/c"),
        ("/a/./b/./c/.", "/a/b/c"),
        ("a", "a"),
        ("a/", "a"),
        ("a//b///c/", "a/b/c"),
        ("./a", "a"),
        ("./a/./b/.", "a/b"),
        ("a/..", "."),
        ("a/b/..", "a"),
        ("a/b/../..", "."),
        ("a/b/../../..", ".."),
        ("..", ".."),
        ("../", ".."),
        ("../..", "../.."),
        ("../../a", "../../a"),
        ("../../a/b/..", "../../a"),
        ("../a/..", ".."),
        ("../a/../..", "../.."),
        ("./..", ".."),
        ("a/./../b", "b"),
        ("...", "..."),
        ("/...", "/..."),
        ("..a/b../.c/d.", "..a/b../.c/d."),
        ("#c/pid", "#c/pid"),
        ("/café/日本語/../文件/", "/café/文件"),
    ];

    for (input, expected) in cases {
        let cleaned = cleanname(input, 256)
            .unwrap_or_else(|err| panic!("cleanname({input:?}) failed unexpectedly: {err}"));
        assert_eq!(cleaned, expected, "input={input:?}");

        // Cleaning an already cleaned path must be idempotent.
        let again = cleanname(&cleaned, 256)
            .unwrap_or_else(|err| panic!("re-clean({cleaned:?}) failed unexpectedly: {err}"));
        assert_eq!(again, cleaned, "cleanname not idempotent for {input:?}");
    }
}

#[test]
fn cleanname_rejects_limits_and_nul() {
    assert_eq!(cleanname("", 0), Err(PathError::InvalidLimit));
    assert_eq!(cleanname("/", 0), Err(PathError::InvalidLimit));

    // Exact boundary passes, including "" -> "." when max_bytes == 1.
    assert_eq!(cleanname("", 1), Ok(String::from(".")));
    assert_eq!(cleanname("/", 1), Ok(String::from("/")));
    assert_eq!(cleanname("/ab", 3), Ok(String::from("/ab")));
    assert_eq!(
        cleanname("/abc", 3),
        Err(PathError::TooLong { len: 4, max: 3 })
    );

    assert_eq!(cleanname("\0", 16), Err(PathError::NulByte));
    assert_eq!(cleanname("/a\0b", 16), Err(PathError::NulByte));
    assert_eq!(cleanname("a/b\0", 16), Err(PathError::NulByte));

    // Error implements Display and core::error::Error.
    let err: &dyn core::error::Error = &PathError::NulByte;
    assert!(!err.to_string().is_empty());
}

#[test]
fn validate_wname_enforces_walk5_rules() {
    assert_eq!(validate_wname("file.txt"), Ok(()));
    assert_eq!(validate_wname(".."), Ok(()));
    assert_eq!(validate_wname("..."), Ok(()));
    assert_eq!(validate_wname(".hidden"), Ok(()));
    assert_eq!(validate_wname("日本語"), Ok(()));

    let max_ok = "a".repeat(usize::from(u16::MAX));
    assert_eq!(validate_wname(&max_ok), Ok(()));

    let too_long = "a".repeat(usize::from(u16::MAX) + 1);
    assert_eq!(
        validate_wname(&too_long),
        Err(PathError::ElementTooLong {
            len: usize::from(u16::MAX) + 1,
            max: usize::from(u16::MAX),
        })
    );

    assert_eq!(validate_wname(""), Err(PathError::EmptyElement));
    assert_eq!(validate_wname("."), Err(PathError::DotElement));
    assert_eq!(validate_wname("/"), Err(PathError::SlashInElement));
    assert_eq!(validate_wname("a/b"), Err(PathError::SlashInElement));
    assert_eq!(validate_wname("\0"), Err(PathError::NulByte));
    assert_eq!(validate_wname("a\0b"), Err(PathError::NulByte));
}

#[test]
fn split_wnames_handles_cleaned_and_rejects_uncleaned() {
    assert_eq!(split_wnames("/"), Ok(Vec::<&str>::new()));
    assert_eq!(split_wnames("."), Ok(Vec::<&str>::new()));
    assert_eq!(split_wnames("/a/b/c"), Ok(vec!["a", "b", "c"]));
    assert_eq!(split_wnames("a/b/c"), Ok(vec!["a", "b", "c"]));
    assert_eq!(split_wnames("../../a"), Ok(vec!["..", "..", "a"]));
    assert_eq!(split_wnames(".."), Ok(vec![".."]));

    assert_eq!(split_wnames(""), Err(PathError::EmptyElement));
    assert_eq!(split_wnames("//"), Err(PathError::EmptyElement));
    assert_eq!(split_wnames("/a/"), Err(PathError::EmptyElement));
    assert_eq!(split_wnames("/a//b"), Err(PathError::EmptyElement));
    assert_eq!(split_wnames("/."), Err(PathError::DotElement));
    assert_eq!(split_wnames("./a"), Err(PathError::DotElement));
    assert_eq!(split_wnames("a/./b"), Err(PathError::DotElement));
    assert_eq!(split_wnames("/a/b\0c"), Err(PathError::NulByte));

    let huge = format!("/{}", "x".repeat(usize::from(u16::MAX) + 1));
    assert_eq!(
        split_wnames(&huge),
        Err(PathError::ElementTooLong {
            len: usize::from(u16::MAX) + 1,
            max: usize::from(u16::MAX),
        })
    );
}

#[test]
fn join_wnames_cleans_validates_and_bounds() {
    assert_eq!(join_wnames("/", &["a", "b"], 64), Ok(String::from("/a/b")));
    assert_eq!(
        join_wnames("/a//b/", &["..", "c"], 64),
        Ok(String::from("/a/c"))
    );
    assert_eq!(
        join_wnames("/a", &["..", "..", "etc"], 64),
        Ok(String::from("/etc"))
    );
    assert_eq!(join_wnames("", &["a", "b"], 64), Ok(String::from("a/b")));
    assert_eq!(join_wnames(".", &["..", "a"], 64), Ok(String::from("../a")));
    assert_eq!(
        join_wnames("a/b", &["..", "..", ".."], 64),
        Ok(String::from(".."))
    );
    assert_eq!(join_wnames("a", &[".."], 64), Ok(String::from(".")));
    assert_eq!(
        join_wnames("/a//b/", &[] as &[&str], 64),
        Ok(String::from("/a/b"))
    );

    // Works with owned Strings as well.
    let owned = vec![String::from("usr"), String::from("bin")];
    assert_eq!(join_wnames("/", &owned, 64), Ok(String::from("/usr/bin")));

    // Walking ".." from a path already at max_bytes succeeds.
    assert_eq!(join_wnames("/a/b/c", &[".."], 6), Ok(String::from("/a/b")));
    assert_eq!(
        join_wnames("/a/b/c", &["..", "d"], 6),
        Ok(String::from("/a/b/d"))
    );

    // Exceeding max_bytes fails without returning an over-limit path.
    assert_eq!(
        join_wnames("/a/b", &["cd"], 6),
        Err(PathError::TooLong { len: 7, max: 6 })
    );
    assert_eq!(
        join_wnames("/", &["abcdef", ".."], 4),
        Err(PathError::TooLong { len: 7, max: 4 })
    );
    assert_eq!(join_wnames("/", &["a"], 0), Err(PathError::InvalidLimit));

    // Rejects invalid wnames.
    assert_eq!(join_wnames("/", &["."], 64), Err(PathError::DotElement));
    assert_eq!(join_wnames("/", &[""], 64), Err(PathError::EmptyElement));
    assert_eq!(
        join_wnames("/", &["a/b"], 64),
        Err(PathError::SlashInElement)
    );
    assert_eq!(join_wnames("/", &["a\0b"], 64), Err(PathError::NulByte));
}

#[test]
fn chunk_wnames_batches_at_16_elements() {
    assert_eq!(MAX_WALK_ELEMENTS, 16);

    let empty: Vec<&str> = Vec::new();
    assert_eq!(chunk_wnames(&empty).count(), 0);

    for total in [1usize, 15, 16, 17, 32, 33, 50] {
        let names: Vec<String> = (0..total).map(|i| format!("e{i}")).collect();
        let chunks: Vec<&[String]> = chunk_wnames(&names).collect();

        let expected_chunks = total.div_ceil(MAX_WALK_ELEMENTS);
        assert_eq!(chunks.len(), expected_chunks, "total={total}");

        let mut flattened = Vec::new();
        for (idx, chunk) in chunks.iter().enumerate() {
            assert!(!chunk.is_empty());
            assert!(chunk.len() <= MAX_WALK_ELEMENTS);
            if idx + 1 < chunks.len() {
                assert_eq!(chunk.len(), MAX_WALK_ELEMENTS);
            }
            flattened.extend(chunk.iter().cloned());
        }
        assert_eq!(flattened, names);
    }
}
