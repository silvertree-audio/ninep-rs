use crate::Error;
use crate::valid_frame_limit;
use alloc::vec::Vec;
use core::fmt;
use ninep_wire::Packet;

/// Exactly the newly consumed input prefix and at most one transferred frame.
#[derive(Debug, PartialEq, Eq)]
pub struct Feed {
    pub consumed: usize,
    pub packet: Option<Packet>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct DecodeError {
    pub consumed: usize,
    pub reason: Error,
}
impl fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} after {} input bytes",
            self.reason, self.consumed
        )
    }
}
impl core::error::Error for DecodeError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&self.reason)
    }
}

/// Incremental raw 9P frame decoder. No message-kind or negotiation policy.
///
/// Seven header bytes live inline. The four-byte length is checked before any
/// payload allocation. Completion moves its payload into the returned Packet;
/// pipelined bytes remain with the caller and no complete frame is retained.
pub struct FrameDecoder {
    max_frame: usize,
    header: [u8; 7],
    header_len: usize,
    frame_len: Option<usize>,
    data: Vec<u8>,
    poisoned: bool,
}
impl FrameDecoder {
    pub fn new(max_frame: usize) -> Result<Self, Error> {
        if !valid_frame_limit(max_frame) {
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            max_frame,
            header: [0; 7],
            header_len: 0,
            frame_len: None,
            data: Vec::new(),
            poisoned: false,
        })
    }
    pub fn max_frame(&self) -> usize {
        self.max_frame
    }
    pub fn set_max_frame(&mut self, max_frame: usize) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if !valid_frame_limit(max_frame) {
            return Err(Error::InvalidLimit);
        }
        if self.header_len != 0 {
            return Err(Error::PartialFrame);
        }
        self.max_frame = max_frame;
        Ok(())
    }
    pub fn buffered_bytes(&self) -> usize {
        self.header_len
            .checked_add(self.data.len())
            .expect("bounded frame storage")
    }
    /// Heap payload capacity; excludes the fixed seven-byte inline header and
    /// any Packet storage already transferred to the caller.
    pub fn allocated_bytes(&self) -> usize {
        self.data.capacity()
    }
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }
    // Used only for raw completeness observation while core admission is paused.
    #[cfg(feature = "std")]
    pub(super) fn length_prefix(&self) -> &[u8] {
        &self.header[..self.header_len.min(4)]
    }
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Feed, DecodeError> {
        if self.poisoned {
            return Err(DecodeError {
                consumed: 0,
                reason: Error::Poisoned,
            });
        }
        let mut consumed = 0;
        self.copy_header(bytes, &mut consumed, 4);
        if self.header_len < 4 {
            return Ok(Feed {
                consumed,
                packet: None,
            });
        }
        let size = *self.frame_len.get_or_insert_with(|| {
            usize::try_from(u32::from_le_bytes(self.header[..4].try_into().unwrap()))
                .expect("supported platforms represent a u32 frame size")
        });
        if size < 7 {
            return Err(self.poison(consumed, Error::InvalidFrame { size }));
        }
        if size > self.max_frame {
            return Err(self.poison(
                consumed,
                Error::FrameTooLarge {
                    size,
                    limit: self.max_frame,
                },
            ));
        }
        self.copy_header(bytes, &mut consumed, 7);
        if self.header_len < 7 {
            return Ok(Feed {
                consumed,
                packet: None,
            });
        }
        let body_len = size.checked_sub(7).expect("validated frame header");
        if self.data.capacity() == 0
            && body_len != 0
            && (self.data.try_reserve_exact(body_len).is_err() || self.data.capacity() > body_len)
        {
            return Err(self.poison(consumed, Error::AllocationFailed));
        }
        let missing = body_len
            .checked_sub(self.data.len())
            .expect("bounded body prefix");
        let available = bytes
            .len()
            .checked_sub(consumed)
            .expect("consumed input prefix");
        let take = missing.min(available);
        let end = consumed.checked_add(take).expect("bounded input prefix");
        self.data.extend_from_slice(&bytes[consumed..end]);
        consumed = end;
        if self.data.len() < body_len {
            return Ok(Feed {
                consumed,
                packet: None,
            });
        }
        let packet = Packet {
            kind: self.header[4],
            tag: u16::from_le_bytes([self.header[5], self.header[6]]),
            data: core::mem::take(&mut self.data),
        };
        self.header_len = 0;
        self.frame_len = None;
        Ok(Feed {
            consumed,
            packet: Some(packet),
        })
    }

    fn copy_header(&mut self, bytes: &[u8], consumed: &mut usize, target: usize) {
        let missing = target.saturating_sub(self.header_len);
        let available = bytes
            .len()
            .checked_sub(*consumed)
            .expect("consumed input prefix");
        let take = missing.min(available);
        let end = consumed.checked_add(take).expect("bounded input prefix");
        let header_end = self
            .header_len
            .checked_add(take)
            .expect("fixed header prefix");
        self.header[self.header_len..header_end].copy_from_slice(&bytes[*consumed..end]);
        self.header_len = header_end;
        *consumed = end;
    }

    fn poison(&mut self, consumed: usize, reason: Error) -> DecodeError {
        self.poisoned = true;
        self.header_len = 0;
        self.frame_len = None;
        self.data = Vec::new();
        DecodeError { consumed, reason }
    }
}
