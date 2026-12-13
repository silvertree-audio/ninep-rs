//! Bounded union directory merger over `ninep_wire::Stat` records (`UnionDirReader`).

use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use ninep_wire::Stat;

/// Default maximum number of distinct directory entries retained in a union snapshot.
pub const DEFAULT_MAX_ENTRIES: usize = 4096;

/// Default maximum total encoded `Stat` byte count retained in a union snapshot (1 MiB).
pub const DEFAULT_MAX_BYTES: usize = 1_048_576;

/// Default maximum number of layers merged into a union snapshot.
pub const DEFAULT_MAX_LAYERS: usize = 32;

/// Explicit resource bounds for building a union directory snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnionLimits {
    /// Maximum number of retained entries (and maximum tracked whiteout names).
    pub max_entries: usize,
    /// Maximum total retained encoded `Stat` bytes across the snapshot.
    pub max_bytes: usize,
    /// Maximum number of layers that may be pushed into a builder.
    pub max_layers: usize,
}

impl Default for UnionLimits {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_ENTRIES,
            max_bytes: DEFAULT_MAX_BYTES,
            max_layers: DEFAULT_MAX_LAYERS,
        }
    }
}

impl UnionLimits {
    /// Validate that all bounds are non-zero and do not overflow platform or 9P offset limits.
    pub fn validate(&self) -> Result<(), UnionError> {
        let max_alloc = isize::MAX as usize;
        if self.max_entries == 0
            || self.max_bytes == 0
            || self.max_layers == 0
            || self.max_entries > max_alloc
            || self.max_bytes > max_alloc
            || self.max_layers > max_alloc
            || u64::try_from(self.max_bytes).is_err()
        {
            return Err(UnionError::InvalidLimits);
        }
        Ok(())
    }
}

/// Errors returned while configuring, building, decoding, or reading a union directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnionError {
    /// One or more [`UnionLimits`] fields are zero or exceed representable bounds.
    InvalidLimits,
    /// Pushing another layer would exceed [`UnionLimits::max_layers`].
    TooManyLayers,
    /// Retaining another entry (or whiteout tombstone) would exceed [`UnionLimits::max_entries`].
    EntryLimit,
    /// Retaining another encoded `Stat` record would exceed [`UnionLimits::max_bytes`].
    ByteLimit,
    /// A `Stat` record or raw directory byte stream is truncated, malformed, or unencodable.
    InvalidStat,
    /// A directory `Tread` requested a non-zero offset that does not match the current cursor.
    InvalidOffset,
    /// The next single `Stat` record exceeds the caller's `read_capacity`.
    RecordTooLarge {
        /// Encoded byte length of the next `Stat` record.
        record_len: usize,
        /// Maximum byte count accepted by the caller's read buffer.
        read_capacity: usize,
    },
}

impl fmt::Display for UnionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => f.write_str("invalid union directory limits"),
            Self::TooManyLayers => f.write_str("union directory layer limit exceeded"),
            Self::EntryLimit => f.write_str("union directory entry limit exceeded"),
            Self::ByteLimit => f.write_str("union directory byte limit exceeded"),
            Self::InvalidStat => f.write_str("invalid 9P2000 stat record"),
            Self::InvalidOffset => f.write_str("invalid directory read offset"),
            Self::RecordTooLarge {
                record_len,
                read_capacity,
            } => write!(
                f,
                "stat record of {record_len} bytes exceeds read capacity of {read_capacity} bytes"
            ),
        }
    }
}

impl core::error::Error for UnionError {}

/// Decode a raw 9P2000 directory byte stream of concatenated size-prefixed [`Stat`] records.
///
/// Each record begins with a 2-byte little-endian inner byte length `n` followed by `n` body
/// bytes (total `n + 2` bytes) and is decoded with [`Stat::from_bytes`]. An empty slice decodes
/// to an empty `Vec`. Truncated headers, truncated bodies, invalid inner lengths, or malformed
/// `Stat` contents return [`UnionError::InvalidStat`].
pub fn decode_stat_stream(bytes: &[u8]) -> Result<Vec<Stat>, UnionError> {
    let mut out = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (stat, record_bytes) = decode_next_stat(rest)?;
        out.push(stat);
        rest = &rest[record_bytes.len()..];
    }
    Ok(out)
}

fn decode_next_stat(bytes: &[u8]) -> Result<(Stat, &[u8]), UnionError> {
    let header = bytes.get(..2).ok_or(UnionError::InvalidStat)?;
    let inner_len = u16::from_le_bytes([header[0], header[1]]) as usize;
    let total_len = inner_len.checked_add(2).ok_or(UnionError::InvalidStat)?;
    let record_bytes = bytes.get(..total_len).ok_or(UnionError::InvalidStat)?;
    let stat = Stat::from_bytes(record_bytes).map_err(|_| UnionError::InvalidStat)?;
    Ok((stat, record_bytes))
}

/// Bounded builder that merges multiple union directory layers in priority order.
///
/// Earlier layers take precedence over later layers when entries share the same `Stat.name`.
/// Duplicate names within the same layer also keep their first occurrence. Optional whiteout
/// predicates can suppress entries and hide matching names from all lower layers.
///
/// Layer ingestion is atomic: if a layer fails validation or exceeds any configured bound,
/// the builder state is left unmodified.
#[derive(Clone, Debug)]
pub struct UnionDirBuilder {
    limits: UnionLimits,
    layer_count: usize,
    stats: Vec<Stat>,
    encoded: Vec<u8>,
    offsets: Vec<usize>,
    emitted_names: BTreeSet<String>,
    tombstones: BTreeSet<String>,
    tombstone_bytes: usize,
}

impl UnionDirBuilder {
    /// Create a new builder enforcing `limits`.
    pub fn new(limits: UnionLimits) -> Result<Self, UnionError> {
        limits.validate()?;
        Ok(Self {
            limits,
            layer_count: 0,
            stats: Vec::new(),
            encoded: Vec::new(),
            offsets: vec![0],
            emitted_names: BTreeSet::new(),
            tombstones: BTreeSet::new(),
            tombstone_bytes: 0,
        })
    }

    /// Return the configured limits for this builder.
    pub fn limits(&self) -> UnionLimits {
        self.limits
    }

    /// Return the number of layers accepted so far.
    pub fn layer_count(&self) -> usize {
        self.layer_count
    }

    /// Return the number of distinct entries retained so far.
    pub fn entry_count(&self) -> usize {
        self.stats.len()
    }

    /// Return the total retained encoded `Stat` byte count so far.
    pub fn total_bytes(&self) -> u64 {
        self.encoded.len() as u64
    }

    /// Push a layer of decoded [`Stat`] records without whiteout filtering.
    pub fn push_layer_stats<I>(&mut self, stats: I) -> Result<(), UnionError>
    where
        I: IntoIterator<Item = Stat>,
    {
        self.push_layer_stats_with_whiteout(stats, |_| false)
    }

    /// Push a layer of raw concatenated 9P2000 directory [`Stat`] bytes without whiteout filtering.
    pub fn push_layer_bytes(&mut self, bytes: &[u8]) -> Result<(), UnionError> {
        self.push_layer_bytes_with_whiteout(bytes, |_| false)
    }

    /// Push a layer of decoded [`Stat`] records with an optional whiteout predicate.
    ///
    /// When `is_whiteout(&stat)` returns `true` for a not-yet-seen `stat.name`, the entry is
    /// suppressed from output and its name is recorded so lower layers cannot emit it.
    pub fn push_layer_stats_with_whiteout<I, F>(
        &mut self,
        stats: I,
        mut is_whiteout: F,
    ) -> Result<(), UnionError>
    where
        I: IntoIterator<Item = Stat>,
        F: FnMut(&Stat) -> bool,
    {
        self.ensure_layer_capacity()?;
        let mut staged = StagedLayer::new();

        for stat in stats {
            let record_len = stat.encoded_len().map_err(|_| UnionError::InvalidStat)?;
            if self.is_name_seen(&stat.name, &staged) {
                continue;
            }
            if is_whiteout(&stat) {
                self.stage_tombstone(&mut staged, stat.name)?;
            } else {
                self.check_entry_capacity(&staged, record_len)?;
                let encoded = stat.encode().map_err(|_| UnionError::InvalidStat)?;
                staged.push_record(stat, &encoded);
            }
        }

        self.commit_layer(staged);
        Ok(())
    }

    /// Push a layer of raw concatenated 9P2000 directory [`Stat`] bytes with an optional whiteout
    /// predicate.
    ///
    /// Records are decoded and validated incrementally so resource limits are enforced before
    /// retaining entries.
    pub fn push_layer_bytes_with_whiteout<F>(
        &mut self,
        bytes: &[u8],
        mut is_whiteout: F,
    ) -> Result<(), UnionError>
    where
        F: FnMut(&Stat) -> bool,
    {
        self.ensure_layer_capacity()?;
        let mut staged = StagedLayer::new();
        let mut rest = bytes;

        while !rest.is_empty() {
            let (stat, record_bytes) = decode_next_stat(rest)?;
            rest = &rest[record_bytes.len()..];

            if self.is_name_seen(&stat.name, &staged) {
                continue;
            }
            if is_whiteout(&stat) {
                self.stage_tombstone(&mut staged, stat.name)?;
            } else {
                self.check_entry_capacity(&staged, record_bytes.len())?;
                staged.push_record(stat, record_bytes);
            }
        }

        self.commit_layer(staged);
        Ok(())
    }

    /// Finalize the merged snapshot into a bounded 9P2000 directory reader.
    pub fn finish(self) -> UnionDirReader {
        UnionDirReader {
            stats: self.stats,
            encoded: self.encoded,
            offsets: self.offsets,
            cursor_index: 0,
        }
    }

    fn ensure_layer_capacity(&self) -> Result<(), UnionError> {
        if self.layer_count >= self.limits.max_layers {
            return Err(UnionError::TooManyLayers);
        }
        Ok(())
    }

    fn is_name_seen(&self, name: &str, staged: &StagedLayer) -> bool {
        self.emitted_names.contains(name)
            || self.tombstones.contains(name)
            || staged.emitted_names.contains(name)
            || staged.tombstones.contains(name)
    }

    fn check_entry_capacity(
        &self,
        staged: &StagedLayer,
        record_len: usize,
    ) -> Result<(), UnionError> {
        let next_entries = self
            .stats
            .len()
            .checked_add(staged.stats.len())
            .and_then(|n| n.checked_add(1));
        if next_entries.is_none_or(|n| n > self.limits.max_entries) {
            return Err(UnionError::EntryLimit);
        }

        let next_bytes = self
            .encoded
            .len()
            .checked_add(staged.encoded.len())
            .and_then(|n| n.checked_add(record_len));
        if next_bytes.is_none_or(|n| n > self.limits.max_bytes) {
            return Err(UnionError::ByteLimit);
        }
        Ok(())
    }

    fn stage_tombstone(&self, staged: &mut StagedLayer, name: String) -> Result<(), UnionError> {
        let next_tombstones = self
            .tombstones
            .len()
            .checked_add(staged.tombstones.len())
            .and_then(|n| n.checked_add(1));
        if next_tombstones.is_none_or(|n| n > self.limits.max_entries) {
            return Err(UnionError::EntryLimit);
        }

        let next_bytes = self
            .tombstone_bytes
            .checked_add(staged.tombstone_bytes)
            .and_then(|n| n.checked_add(name.len()));
        if next_bytes.is_none_or(|n| n > self.limits.max_bytes) {
            return Err(UnionError::ByteLimit);
        }

        staged.tombstone_bytes += name.len();
        staged.tombstones.insert(name);
        Ok(())
    }

    fn commit_layer(&mut self, staged: StagedLayer) {
        let mut end = self.encoded.len();
        self.encoded.extend_from_slice(&staged.encoded);
        for len in staged.record_lens {
            end += len;
            self.offsets.push(end);
        }
        self.stats.extend(staged.stats);
        self.emitted_names.extend(staged.emitted_names);
        self.tombstones.extend(staged.tombstones);
        self.tombstone_bytes += staged.tombstone_bytes;
        self.layer_count += 1;
    }
}

struct StagedLayer {
    stats: Vec<Stat>,
    encoded: Vec<u8>,
    record_lens: Vec<usize>,
    emitted_names: BTreeSet<String>,
    tombstones: BTreeSet<String>,
    tombstone_bytes: usize,
}

impl StagedLayer {
    fn new() -> Self {
        Self {
            stats: Vec::new(),
            encoded: Vec::new(),
            record_lens: Vec::new(),
            emitted_names: BTreeSet::new(),
            tombstones: BTreeSet::new(),
            tombstone_bytes: 0,
        }
    }

    fn push_record(&mut self, stat: Stat, record_bytes: &[u8]) {
        self.emitted_names.insert(stat.name.clone());
        self.stats.push(stat);
        self.encoded.extend_from_slice(record_bytes);
        self.record_lens.push(record_bytes.len());
    }
}

/// Bounded 9P2000 directory `Tread` reader over a merged union directory snapshot.
///
/// Enforces Plan 9 `read(5)` directory reading semantics:
/// - `offset == 0` rewinds to the beginning of the directory stream.
/// - Non-zero offsets must exactly match [`UnionDirReader::current_offset`].
/// - Returned chunks never split a `Stat` record across reads.
/// - Reads at EOF (`offset == total_bytes()`) return an empty `Vec<u8>`.
/// - If remaining entries exist and the next record exceeds `read_capacity`,
///   [`UnionError::RecordTooLarge`] is returned without advancing the cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnionDirReader {
    stats: Vec<Stat>,
    encoded: Vec<u8>,
    offsets: Vec<usize>,
    cursor_index: usize,
}

impl Default for UnionDirReader {
    fn default() -> Self {
        Self {
            stats: Vec::new(),
            encoded: Vec::new(),
            offsets: vec![0],
            cursor_index: 0,
        }
    }
}

impl UnionDirReader {
    /// Return the number of merged `Stat` entries in the snapshot.
    pub fn len(&self) -> usize {
        self.stats.len()
    }

    /// Return `true` if the snapshot contains no directory entries.
    pub fn is_empty(&self) -> bool {
        self.stats.is_empty()
    }

    /// Return the total encoded byte length of all `Stat` records in the snapshot.
    pub fn total_bytes(&self) -> u64 {
        self.encoded.len() as u64
    }

    /// Return the current 9P2000 directory read cursor byte offset.
    pub fn current_offset(&self) -> u64 {
        self.offsets[self.cursor_index] as u64
    }

    /// Return the deduplicated, priority-ordered [`Stat`] records in the snapshot.
    pub fn stats(&self) -> &[Stat] {
        &self.stats
    }

    /// Return the concatenated pre-encoded 9P2000 `Stat` wire bytes for the snapshot.
    pub fn as_bytes(&self) -> &[u8] {
        &self.encoded
    }

    /// Serve a Plan 9 directory `Tread` at `offset` with maximum reply capacity `read_capacity`.
    ///
    /// # Examples
    ///
    /// ```
    /// use ninep_ns::union::UnionDirBuilder;
    /// use ninep_ns::union::UnionLimits;
    /// use ninep_ns::union::decode_stat_stream;
    /// use ninep_wire::Qid;
    /// use ninep_wire::Stat;
    ///
    /// let stat = Stat {
    ///     kind: 0,
    ///     dev: 0,
    ///     qid: Qid { kind: 0, version: 0, path: 1 },
    ///     mode: 0o644,
    ///     atime: 0,
    ///     mtime: 0,
    ///     length: 12,
    ///     name: String::from("hello.txt"),
    ///     uid: String::from("glenda"),
    ///     gid: String::from("glenda"),
    ///     muid: String::from("glenda"),
    /// };
    ///
    /// let mut builder = UnionDirBuilder::new(UnionLimits::default()).unwrap();
    /// builder.push_layer_stats([stat.clone()]).unwrap();
    /// let mut reader = builder.finish();
    ///
    /// let chunk = reader.read(0, 4096).unwrap();
    /// assert_eq!(decode_stat_stream(&chunk).unwrap(), vec![stat]);
    /// assert!(reader.read(reader.current_offset(), 4096).unwrap().is_empty());
    /// ```
    pub fn read(&mut self, offset: u64, read_capacity: usize) -> Result<Vec<u8>, UnionError> {
        let start_index = if offset == 0 {
            0
        } else if offset == self.current_offset() {
            self.cursor_index
        } else {
            return Err(UnionError::InvalidOffset);
        };

        if start_index == self.stats.len() {
            self.cursor_index = start_index;
            return Ok(Vec::new());
        }

        let start_byte = self.offsets[start_index];
        let first_record_len = self.offsets[start_index + 1] - start_byte;
        if first_record_len > read_capacity {
            return Err(UnionError::RecordTooLarge {
                record_len: first_record_len,
                read_capacity,
            });
        }

        let mut end_index = start_index + 1;
        while end_index < self.stats.len() {
            let next_chunk_len = self.offsets[end_index + 1] - start_byte;
            if next_chunk_len > read_capacity {
                break;
            }
            end_index += 1;
        }

        let end_byte = self.offsets[end_index];
        self.cursor_index = end_index;
        Ok(self.encoded[start_byte..end_byte].to_vec())
    }
}
