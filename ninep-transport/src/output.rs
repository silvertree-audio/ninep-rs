use crate::Error;
use crate::valid_frame_limit;
use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::sync::atomic::AtomicU64;
use core::sync::atomic::Ordering;
use ninep_wire::Packet;
#[cfg(test)]
#[path = "output_tests.rs"]
mod tests;

static NEXT_QUEUE: AtomicU64 = AtomicU64::new(1);

/// Queue-lifetime-qualified identity, including across clear and replacement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FrameId {
    owner: u64,
    sequence: u64,
}
impl FrameId {
    /// Local sequence only. The complete FrameId also carries queue lifetime;
    /// this numeric value alone cannot authorize a write acknowledgement.
    pub fn get(self) -> u64 {
        self.sequence
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueLimits {
    pub max_frame: usize,
    pub max_frames: usize,
    pub max_bytes: usize,
}
struct Frame {
    id: FrameId,
    bytes: Box<[u8]>,
    written: usize,
}

/// Bounded FIFO of complete frames. Borrowing front bytes is not transmission.
pub struct OutputQueue {
    owner: u64,
    limits: QueueLimits,
    frames: VecDeque<Frame>,
    retained_bytes: usize,
    remaining_bytes: usize,
    next_id: Option<u64>,
}
impl OutputQueue {
    pub fn new(limits: QueueLimits) -> Result<Self, Error> {
        Self::with_owner_counter(limits, &NEXT_QUEUE)
    }
    fn with_owner_counter(limits: QueueLimits, counter: &AtomicU64) -> Result<Self, Error> {
        if !valid_frame_limit(limits.max_frame)
            || limits.max_frames == 0
            || limits.max_bytes < 7
            || limits.max_bytes > isize::MAX as usize
            || limits.max_frames > (isize::MAX as usize) / core::mem::size_of::<Frame>()
        {
            return Err(Error::InvalidLimit);
        }
        let owner = counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| Error::IdentityExhausted)?;
        Ok(Self {
            owner,
            limits,
            frames: VecDeque::new(),
            retained_bytes: 0,
            remaining_bytes: 0,
            next_id: Some(1),
        })
    }
    pub fn len(&self) -> usize {
        self.frames.len()
    }
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }
    /// Full retained boxed-buffer capacities, including already-written prefix.
    /// Metadata count is independently bounded by max_frames; no RSS claim.
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
    pub fn remaining_bytes(&self) -> usize {
        self.remaining_bytes
    }
    pub fn front(&self) -> Option<(FrameId, &[u8])> {
        self.frames
            .front()
            .map(|frame| (frame.id, &frame.bytes[frame.written..]))
    }
    /// Validate all count/byte/identity bounds before allocating/copying a frame.
    /// The borrowed Packet's spare Vec capacity is never adopted or cloned.
    pub fn enqueue(&mut self, packet: &Packet) -> Result<FrameId, Error> {
        let size = packet.data.len().checked_add(7).ok_or(Error::ByteLimit)?;
        if size > self.limits.max_frame {
            return Err(Error::FrameTooLarge {
                size,
                limit: self.limits.max_frame,
            });
        }
        self.frames
            .len()
            .checked_add(1)
            .filter(|count| *count <= self.limits.max_frames)
            .ok_or(Error::QueueFull)?;
        let retained = self
            .retained_bytes
            .checked_add(size)
            .filter(|bytes| *bytes <= self.limits.max_bytes)
            .ok_or(Error::ByteLimit)?;
        let remaining = self
            .remaining_bytes
            .checked_add(size)
            .ok_or(Error::ByteLimit)?;
        let identity = self.next_id.ok_or(Error::IdentityExhausted)?;
        let wire_size = u32::try_from(size).map_err(|_| Error::ByteLimit)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| Error::AllocationFailed)?;
        bytes.extend_from_slice(&wire_size.to_le_bytes());
        bytes.push(packet.kind);
        bytes.extend_from_slice(&packet.tag.to_le_bytes());
        bytes.extend_from_slice(&packet.data);
        // Boxed storage retains exactly its length, even if a Vec allocator
        // supplied spare capacity. No allocator/RSS bound is claimed.
        let bytes = bytes.into_boxed_slice();
        self.frames
            .try_reserve(1)
            .map_err(|_| Error::AllocationFailed)?;
        let id = FrameId {
            owner: self.owner,
            sequence: identity,
        };
        self.frames.push_back(Frame {
            id,
            bytes,
            written: 0,
        });
        self.retained_bytes = retained;
        self.remaining_bytes = remaining;
        self.next_id = identity.checked_add(1);
        Ok(id)
    }
    /// Positive front-only acknowledgement; Some(id) means final completion.
    /// An invalid acknowledgement leaves every observable queue fact unchanged.
    pub fn written(&mut self, id: FrameId, count: usize) -> Result<Option<FrameId>, Error> {
        let front = self.frames.front().ok_or(Error::InvalidAcknowledgement)?;
        let remaining = front
            .bytes
            .len()
            .checked_sub(front.written)
            .expect("bounded written prefix");
        if front.id != id || count == 0 || count > remaining {
            return Err(Error::InvalidAcknowledgement);
        }
        let written = front
            .written
            .checked_add(count)
            .ok_or(Error::InvalidAcknowledgement)?;
        let remaining_bytes = self
            .remaining_bytes
            .checked_sub(count)
            .expect("acknowledgement bounded by retained output");
        let completed = written == front.bytes.len();
        if completed {
            let frame = self.frames.pop_front().expect("validated queue head");
            self.retained_bytes = self
                .retained_bytes
                .checked_sub(frame.bytes.len())
                .expect("frame charge released exactly once");
        } else {
            self.frames
                .front_mut()
                .expect("validated queue head")
                .written = written;
        }
        self.remaining_bytes = remaining_bytes;
        Ok(completed.then_some(id))
    }
    /// Keep an already-partial head; discard every wholly unsent frame.
    pub fn discard_unsent(&mut self) -> Option<FrameId> {
        let partial = self
            .frames
            .front()
            .filter(|frame| frame.written > 0)
            .map(|frame| frame.id);
        if partial.is_none() {
            self.clear();
            return None;
        }
        while self.frames.len() > 1 {
            let frame = self.frames.pop_back().expect("validated unsent tail");
            debug_assert_eq!(frame.written, 0, "only the head can have a prefix");
            self.retained_bytes = self
                .retained_bytes
                .checked_sub(frame.bytes.len())
                .expect("discarded frame has one retained charge");
            self.remaining_bytes = self
                .remaining_bytes
                .checked_sub(frame.bytes.len())
                .expect("discarded tail is wholly unsent");
        }
        partial
    }

    /// Drop every full/partial frame without permitting stale IDs to be reused.
    pub fn clear(&mut self) {
        self.frames.clear();
        self.retained_bytes = 0;
        self.remaining_bytes = 0;
    }
}
