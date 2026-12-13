//! Lexical Plan 9 path normalization (`cleanname(2)`) and 9P2000 `Twalk` helpers.

use alloc::string::String;
use alloc::vec::Vec;
use core::error::Error;
use core::fmt;

/// Maximum number of path elements permitted in a single 9P2000 `Twalk` message (`MAXWELEM`).
pub const MAX_WALK_ELEMENTS: usize = 16;

/// Error returned when normalizing a path or validating 9P2000 `Twalk` elements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathError {
    /// The caller supplied a zero `max_bytes` limit.
    InvalidLimit,
    /// The path exceeded the configured byte limit.
    TooLong {
        /// Observed path length in bytes.
        len: usize,
        /// Configured maximum path length in bytes.
        max: usize,
    },
    /// The path or element contained an embedded NUL (`'\0'`) byte.
    NulByte,
    /// A `Twalk` path element was empty (`""`).
    EmptyElement,
    /// A `Twalk` path element was `"."`, which is disallowed by Plan 9 `walk(5)`.
    DotElement,
    /// A `Twalk` path element contained a `'/'` separator.
    SlashInElement,
    /// A `Twalk` path element exceeded the 9P2000 16-bit string length limit.
    ElementTooLong {
        /// Observed element length in bytes.
        len: usize,
        /// Maximum permitted element length (`u16::MAX`).
        max: usize,
    },
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimit => f.write_str("path byte limit must be non-zero"),
            Self::TooLong { len, max } => {
                write!(f, "path length {len} exceeds maximum of {max} bytes")
            }
            Self::NulByte => f.write_str("path contains embedded NUL byte"),
            Self::EmptyElement => f.write_str("walk element must not be empty"),
            Self::DotElement => f.write_str("walk element '.' is not permitted in 9P2000"),
            Self::SlashInElement => f.write_str("walk element must not contain '/'"),
            Self::ElementTooLong { len, max } => {
                write!(
                    f,
                    "walk element length {len} exceeds maximum of {max} bytes"
                )
            }
        }
    }
}

impl Error for PathError {}

/// Lexically cleans a Plan 9 path using 9front `cleanname(2)` semantics.
///
/// - Empty input `""` becomes `"."`.
/// - Repeated `'/'` separators are collapsed, and trailing `'/'` is removed except for `"/"`.
/// - `"."` segments are removed; `".."` resolves against prior non-`".."` segments.
/// - Relative paths preserve leading `".."` (`"../../a"` -> `"../../a"`, `"a/.."` -> `"."`).
/// - Rooted paths clamp `".."` at root (`"/../../a"` -> `"/a"`, `"/.."` -> `"/"`).
/// - Inputs containing NUL (`'\0'`), exceeding `max_bytes`, or passed with `max_bytes == 0`
///   are rejected.
///
/// # Examples
///
/// ```
/// use ninep_ns::path::cleanname;
///
/// assert_eq!(cleanname("", 256).unwrap(), ".");
/// assert_eq!(cleanname("/a//b/../c/", 256).unwrap(), "/a/c");
/// assert_eq!(cleanname("/../../etc", 256).unwrap(), "/etc");
/// assert_eq!(cleanname("../../a/b/..", 256).unwrap(), "../../a");
/// ```
pub fn cleanname(path: &str, max_bytes: usize) -> Result<String, PathError> {
    if max_bytes == 0 {
        return Err(PathError::InvalidLimit);
    }
    if path.len() > max_bytes {
        return Err(PathError::TooLong {
            len: path.len(),
            max: max_bytes,
        });
    }
    if path.as_bytes().contains(&0) {
        return Err(PathError::NulByte);
    }
    if path.is_empty() {
        return Ok(String::from("."));
    }

    let rooted = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => match parts.last().copied() {
                Some(prev) if prev != ".." => {
                    parts.pop();
                }
                _ if !rooted => {
                    parts.push("..");
                }
                _ => {}
            },
            other => parts.push(other),
        }
    }

    Ok(assemble_path(rooted, &parts))
}

/// Validates a single 9P2000 `Twalk` path element (`wname`) per Plan 9 `walk(5)`.
///
/// Rejects empty strings, `"."`, elements containing `'/'` or NUL (`'\0'`), and elements
/// longer than `u16::MAX` bytes. `".."` is valid.
pub fn validate_wname(name: &str) -> Result<(), PathError> {
    if name.is_empty() {
        return Err(PathError::EmptyElement);
    }
    let max = usize::from(u16::MAX);
    if name.len() > max {
        return Err(PathError::ElementTooLong {
            len: name.len(),
            max,
        });
    }
    if name == "." {
        return Err(PathError::DotElement);
    }
    if name.as_bytes().contains(&0) {
        return Err(PathError::NulByte);
    }
    if name.as_bytes().contains(&b'/') {
        return Err(PathError::SlashInElement);
    }
    Ok(())
}

/// Splits a cleaned path into validated 9P2000 `Twalk` elements.
///
/// `"/"` and `"."` produce an empty vector (representing a zero-element fid clone walk).
/// Every element is validated with [`validate_wname`], so uncleaned inputs containing empty
/// segments (such as `""`, `"//"`, or trailing `'/'`) or `"."` segments are rejected.
pub fn split_wnames(path: &str) -> Result<Vec<&str>, PathError> {
    if path == "/" || path == "." {
        return Ok(Vec::new());
    }
    if path.is_empty() {
        return Err(PathError::EmptyElement);
    }
    let rest = path.strip_prefix('/').unwrap_or(path);
    let mut out = Vec::new();
    for segment in rest.split('/') {
        validate_wname(segment)?;
        out.push(segment);
    }
    Ok(out)
}

/// Joins validated 9P2000 `Twalk` elements onto `base`, applying [`cleanname`] semantics
/// and enforcing `max_bytes` at every step without unbounded intermediate allocation.
///
/// # Examples
///
/// ```
/// use ninep_ns::path::join_wnames;
///
/// assert_eq!(join_wnames("/a/b", &["..", "c"], 256).unwrap(), "/a/c");
/// assert_eq!(join_wnames("/", &["..", "etc"], 256).unwrap(), "/etc");
/// ```
pub fn join_wnames<S: AsRef<str>>(
    base: &str,
    wnames: &[S],
    max_bytes: usize,
) -> Result<String, PathError> {
    let cleaned_base = cleanname(base, max_bytes)?;
    if wnames.is_empty() {
        return Ok(cleaned_base);
    }

    let rooted = cleaned_base.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    if cleaned_base != "/" && cleaned_base != "." {
        let rest = cleaned_base.strip_prefix('/').unwrap_or(&cleaned_base);
        parts.extend(rest.split('/'));
    }

    let mut current_len = path_byte_len(rooted, &parts);

    for raw in wnames {
        let name = raw.as_ref();
        validate_wname(name)?;
        if name == ".." {
            match parts.last().copied() {
                Some(prev) if prev != ".." => {
                    parts.pop();
                    current_len = path_byte_len(rooted, &parts);
                }
                _ if !rooted => {
                    let next_len = next_pushed_len(rooted, &parts, current_len, "..", max_bytes)?;
                    parts.push("..");
                    current_len = next_len;
                }
                _ => {}
            }
        } else {
            let next_len = next_pushed_len(rooted, &parts, current_len, name, max_bytes)?;
            parts.push(name);
            current_len = next_len;
        }
    }

    Ok(assemble_path(rooted, &parts))
}

/// Splits a slice of `Twalk` elements into sequential batches of at most
/// [`MAX_WALK_ELEMENTS`] (`16`) elements each.
pub fn chunk_wnames<S>(names: &[S]) -> impl Iterator<Item = &[S]> {
    names.chunks(MAX_WALK_ELEMENTS)
}

fn path_byte_len(rooted: bool, parts: &[&str]) -> usize {
    if parts.is_empty() {
        return 1;
    }
    let leading = usize::from(rooted);
    let separators = parts.len() - 1;
    let body: usize = parts.iter().map(|part| part.len()).sum();
    leading + body + separators
}

fn next_pushed_len(
    rooted: bool,
    parts: &[&str],
    current_len: usize,
    name: &str,
    max_bytes: usize,
) -> Result<usize, PathError> {
    let next_len = if parts.is_empty() {
        if rooted {
            name.len().checked_add(1)
        } else {
            Some(name.len())
        }
    } else {
        current_len
            .checked_add(1)
            .and_then(|n| n.checked_add(name.len()))
    };
    match next_len {
        Some(len) if len <= max_bytes => Ok(len),
        Some(len) => Err(PathError::TooLong {
            len,
            max: max_bytes,
        }),
        None => Err(PathError::TooLong {
            len: usize::MAX,
            max: max_bytes,
        }),
    }
}

fn assemble_path(rooted: bool, parts: &[&str]) -> String {
    if parts.is_empty() {
        return if rooted {
            String::from("/")
        } else {
            String::from(".")
        };
    }

    let mut out = String::with_capacity(path_byte_len(rooted, parts));
    if rooted {
        out.push('/');
    }
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            out.push('/');
        }
        out.push_str(part);
    }
    out
}
