use super::checked;
use crate::Reader;
use crate::Result;
use crate::Writer;
use crate::invalid;
use alloc::string::String;
use alloc::vec::Vec;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Qid {
    pub kind: u8,
    pub version: u32,
    pub path: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stat {
    pub kind: u16,
    pub dev: u32,
    pub qid: Qid,
    pub mode: u32,
    pub atime: u32,
    pub mtime: u32,
    pub length: u64,
    pub name: String,
    pub uid: String,
    pub gid: String,
    pub muid: String,
}

impl Stat {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let length = self.encoded_len()?;
        let mut writer = Writer(Vec::with_capacity(length));
        self.write_validated(&mut writer, length);
        Ok(writer.0)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if !(49..=u16::MAX as usize + 2).contains(&bytes.len()) {
            return Err(invalid("invalid stat record length"));
        }
        let mut reader = Reader::new(bytes);
        if reader.u16()? as usize != bytes.len() - 2 {
            return Err(invalid("stat inner size mismatch"));
        }
        let value = Self {
            kind: reader.u16()?,
            dev: reader.u32()?,
            qid: Qid::read(&mut reader)?,
            mode: reader.u32()?,
            atime: reader.u32()?,
            mtime: reader.u32()?,
            length: reader.u64()?,
            name: reader.string()?,
            uid: reader.string()?,
            gid: reader.string()?,
            muid: reader.string()?,
        };
        checked::finished(&reader)?;
        Ok(value)
    }

    /// Standalone record length including its two-byte inner size prefix.
    pub fn encoded_len(&self) -> Result<usize> {
        // Fixed fields plus inner count: 41 bytes, then four counted strings.
        let mut length = 41;
        for value in [&self.name, &self.uid, &self.gid, &self.muid] {
            length = checked::add(length, checked::string_size(value)?)?;
        }
        if length - 2 > u16::MAX as usize {
            return Err(checked::input("stat exceeds inner size bound"));
        }
        Ok(length)
    }

    // Callers preflight this exact immutable value and enclosing size first.
    pub(super) fn write_validated(&self, writer: &mut Writer, length: usize) {
        writer.u16((length - 2) as u16);
        writer.u16(self.kind);
        writer.u32(self.dev);
        self.qid.write(writer);
        writer.u32(self.mode);
        writer.u32(self.atime);
        writer.u32(self.mtime);
        writer.u64(self.length);
        for value in [&self.name, &self.uid, &self.gid, &self.muid] {
            writer.string(value);
        }
    }
}

impl Qid {
    pub(super) fn write(&self, writer: &mut Writer) {
        writer.u8(self.kind);
        writer.u32(self.version);
        writer.u64(self.path);
    }

    pub(super) fn read(reader: &mut Reader<'_>) -> Result<Self> {
        Ok(Self {
            kind: reader.u8()?,
            version: reader.u32()?,
            path: reader.u64()?,
        })
    }
}
