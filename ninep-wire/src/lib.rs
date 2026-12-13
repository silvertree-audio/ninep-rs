//! Bounded 9P2000 framing and the existing request codec.
//! Transport, negotiated limits and application filesystem policy live in adapters.
#![no_std]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::fmt;
mod records;
pub use records::Qid;
pub use records::Reply;
pub use records::Request;
pub use records::Stat;

/// Error category for wire encoding and decoding failures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    InvalidData,
    InvalidInput,
}

/// Wire framing or codec failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    message: String,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl core::error::Error for Error {}

#[cfg(feature = "std")]
impl From<Error> for std::io::Error {
    fn from(error: Error) -> Self {
        let kind = match error.kind {
            ErrorKind::InvalidData => std::io::ErrorKind::InvalidData,
            ErrorKind::InvalidInput => std::io::ErrorKind::InvalidInput,
        };
        std::io::Error::new(kind, error.message)
    }
}

pub type Result<T> = core::result::Result<T, Error>;
pub const MAX_FRAME: usize = 65536;
pub const MIN_FRAME: usize = 256;
pub const NOFID: u32 = u32::MAX;
pub const NOTAG: u16 = u16::MAX;
pub const DMDIR: u32 = 0x8000_0000;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Packet {
    pub kind: u8,
    pub tag: u16,
    pub data: Vec<u8>,
}
impl Packet {
    fn header(&self) -> Result<[u8; 7]> {
        let size = self
            .data
            .len()
            .checked_add(7)
            .filter(|n| *n <= MAX_FRAME)
            .ok_or_else(|| invalid("frame exceeds bound"))?;
        let mut header = [0; 7];
        header[..4].copy_from_slice(&(size as u32).to_le_bytes());
        header[4] = self.kind;
        header[5..].copy_from_slice(&self.tag.to_le_bytes());
        Ok(header)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        let header = self.header()?;
        let mut out = Vec::with_capacity(header.len() + self.data.len());
        out.extend_from_slice(&header);
        out.extend_from_slice(&self.data);
        Ok(out)
    }
    /// Write a complete frame to caller-owned storage, leaving it untouched on error.
    pub fn encode_into(&self, output: &mut [u8]) -> Result<usize> {
        let header = self.header()?;
        let size = header.len() + self.data.len();
        let frame = output
            .get_mut(..size)
            .ok_or_else(|| invalid("output too short for frame"))?;
        frame[..header.len()].copy_from_slice(&header);
        frame[header.len()..].copy_from_slice(&self.data);
        Ok(size)
    }
    pub fn decode(frame: &[u8]) -> Result<Self> {
        if frame.len() < 7 || frame.len() > MAX_FRAME {
            return Err(invalid("invalid frame size"));
        }
        let mut r = Reader::new(frame);
        if r.u32()? as usize != frame.len() {
            return Err(invalid("frame length mismatch"));
        }
        Ok(Self {
            kind: r.u8()?,
            tag: r.u16()?,
            data: r.rest().to_vec(),
        })
    }
    pub fn error(tag: u16, error: impl fmt::Display) -> Self {
        let mut w = Writer::default();
        let text = error.to_string();
        w.string(&text.chars().take(128).collect::<String>());
        Self {
            kind: 107,
            tag,
            data: w.0,
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum Message {
    Version {
        msize: u32,
        version: String,
    },
    Attach {
        fid: u32,
        afid: u32,
        uname: String,
        aname: String,
    },
    Walk {
        fid: u32,
        newfid: u32,
        names: Vec<String>,
    },
    Open {
        fid: u32,
        mode: u8,
    },
    Read {
        fid: u32,
        offset: u64,
        count: u32,
    },
    Write {
        fid: u32,
        offset: u64,
        data: Vec<u8>,
    },
    Clunk {
        fid: u32,
    },
    Stat {
        fid: u32,
    },
    Flush {
        oldtag: u16,
    },
    Unsupported,
}
impl Message {
    pub fn decode(packet: &Packet) -> Result<Self> {
        let mut r = Reader::new(&packet.data);
        let message = match packet.kind {
            100 => Self::Version {
                msize: r.u32()?,
                version: r.string()?,
            },
            104 => Self::Attach {
                fid: r.u32()?,
                afid: r.u32()?,
                uname: r.string()?,
                aname: r.string()?,
            },
            108 => Self::Flush { oldtag: r.u16()? },
            110 => {
                let fid = r.u32()?;
                let newfid = r.u32()?;
                let count = r.u16()?;
                if count > 16 {
                    return Err(invalid("too many walk elements"));
                }
                let mut names = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    names.push(r.string()?);
                }
                Self::Walk { fid, newfid, names }
            }
            112 => Self::Open {
                fid: r.u32()?,
                mode: r.u8()?,
            },
            116 => Self::Read {
                fid: r.u32()?,
                offset: r.u64()?,
                count: r.u32()?,
            },
            118 => {
                let fid = r.u32()?;
                let offset = r.u64()?;
                let count = r.u32()? as usize;
                Self::Write {
                    fid,
                    offset,
                    data: r.bytes(count)?.to_vec(),
                }
            }
            120 => Self::Clunk { fid: r.u32()? },
            124 => Self::Stat { fid: r.u32()? },
            _ => return Ok(Self::Unsupported),
        };
        if !r.rest().is_empty() {
            return Err(invalid("trailing request bytes"));
        }
        Ok(message)
    }
}
pub struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }
    pub fn rest(&self) -> &'a [u8] {
        self.0
    }
    pub fn bytes(&mut self, n: usize) -> Result<&'a [u8]> {
        let bytes = self.0.get(..n).ok_or_else(|| invalid("truncated field"))?;
        self.0 = &self.0[n..];
        Ok(bytes)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.bytes(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }
    pub fn string(&mut self) -> Result<String> {
        let n = self.u16()? as usize;
        let bytes = self.bytes(n)?;
        if bytes.contains(&0) {
            return Err(invalid("NUL in 9P string"));
        }
        String::from_utf8(bytes.to_vec()).map_err(|_| invalid("non-UTF8 string"))
    }
}
#[derive(Default)]
pub struct Writer(pub Vec<u8>);
impl Writer {
    pub fn u8(&mut self, n: u8) {
        self.0.push(n)
    }
    pub fn u16(&mut self, n: u16) {
        self.0.extend(n.to_le_bytes())
    }
    pub fn u32(&mut self, n: u32) {
        self.0.extend(n.to_le_bytes())
    }
    pub fn u64(&mut self, n: u64) {
        self.0.extend(n.to_le_bytes())
    }
    pub fn string(&mut self, text: &str) {
        assert!(text.len() <= u16::MAX as usize);
        self.u16(text.len() as u16);
        self.0.extend(text.as_bytes())
    }
}
pub fn invalid(text: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidData, text)
}
