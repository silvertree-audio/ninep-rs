use super::Qid;
use super::Stat;
use super::checked;
use crate::Packet;
use crate::Result;
use crate::invalid;
use alloc::string::String;
use alloc::vec::Vec;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Version { msize: u32, version: String },
    Auth { aqid: Qid },
    Attach { qid: Qid },
    Error { ename: String },
    Flush,
    Walk { qids: Vec<Qid> },
    Open { qid: Qid, iounit: u32 },
    Create { qid: Qid, iounit: u32 },
    Read { data: Vec<u8> },
    Write { count: u32 },
    Clunk,
    Remove,
    Stat { stat: Stat },
    Wstat,
}

impl Reply {
    /// Complete encoded packet length, including the seven-byte frame header.
    pub fn encoded_len(&self) -> Result<usize> {
        checked::frame_len(self.body_len()?)
    }

    pub fn to_packet(&self, tag: u16) -> Result<Packet> {
        let mut writer = checked::body_writer(self.body_len()?)?;
        let kind = match self {
            Self::Version { msize, version } => {
                writer.u32(*msize);
                writer.string(version);
                101
            }
            Self::Auth { aqid } => {
                aqid.write(&mut writer);
                103
            }
            Self::Attach { qid } => {
                qid.write(&mut writer);
                105
            }
            Self::Error { ename } => {
                writer.string(ename);
                107
            }
            Self::Flush => 109,
            Self::Walk { qids } => {
                writer.u16(qids.len() as u16);
                for qid in qids {
                    qid.write(&mut writer);
                }
                111
            }
            Self::Open { qid, iounit } => {
                qid.write(&mut writer);
                writer.u32(*iounit);
                113
            }
            Self::Create { qid, iounit } => {
                qid.write(&mut writer);
                writer.u32(*iounit);
                115
            }
            Self::Read { data } => {
                writer.u32(data.len() as u32);
                writer.0.extend_from_slice(data);
                117
            }
            Self::Write { count } => {
                writer.u32(*count);
                119
            }
            Self::Clunk => 121,
            Self::Remove => 123,
            Self::Stat { stat } => {
                let length = stat.encoded_len()?;
                writer.u16(length as u16);
                stat.write_validated(&mut writer, length);
                125
            }
            Self::Wstat => 127,
        };
        Ok(Packet {
            kind,
            tag,
            data: writer.0,
        })
    }

    pub fn from_packet(packet: &Packet) -> Result<Self> {
        let mut reader = checked::packet_reader(packet)?;
        let value = match packet.kind {
            101 => Self::Version {
                msize: reader.u32()?,
                version: reader.string()?,
            },
            103 => Self::Auth {
                aqid: Qid::read(&mut reader)?,
            },
            105 => Self::Attach {
                qid: Qid::read(&mut reader)?,
            },
            107 => Self::Error {
                ename: reader.string()?,
            },
            109 => Self::Flush,
            111 => {
                let count = reader.u16()? as usize;
                if count > checked::MAX_WALK {
                    return Err(invalid("too many walk qids"));
                }
                let mut qids = Vec::with_capacity(count);
                for _ in 0..count {
                    qids.push(Qid::read(&mut reader)?);
                }
                Self::Walk { qids }
            }
            113 => Self::Open {
                qid: Qid::read(&mut reader)?,
                iounit: reader.u32()?,
            },
            115 => Self::Create {
                qid: Qid::read(&mut reader)?,
                iounit: reader.u32()?,
            },
            117 => {
                let count = reader.u32()? as usize;
                Self::Read {
                    data: reader.bytes(count)?.to_vec(),
                }
            }
            119 => Self::Write {
                count: reader.u32()?,
            },
            121 => Self::Clunk,
            123 => Self::Remove,
            125 => {
                let count = reader.u16()? as usize;
                Self::Stat {
                    stat: Stat::from_bytes(reader.bytes(count)?)?,
                }
            }
            127 => Self::Wstat,
            _ => return Err(invalid("not a base 9P2000 reply")),
        };
        checked::finished(&reader)?;
        Ok(value)
    }

    fn body_len(&self) -> Result<usize> {
        match self {
            Self::Version { version, .. } => checked::add(4, checked::string_size(version)?),
            Self::Auth { .. } | Self::Attach { .. } => Ok(13),
            Self::Error { ename } => checked::string_size(ename),
            Self::Flush | Self::Clunk | Self::Remove | Self::Wstat => Ok(0),
            Self::Walk { qids } => {
                if qids.len() > checked::MAX_WALK {
                    return Err(checked::input("too many walk qids"));
                }
                checked::add(2, qids.len() * 13)
            }
            Self::Open { .. } | Self::Create { .. } => Ok(17),
            Self::Read { data } => checked::add(4, data.len()),
            Self::Write { .. } => Ok(4),
            Self::Stat { stat } => {
                let length = stat.encoded_len()?;
                if length > u16::MAX as usize {
                    return Err(checked::input("stat exceeds outer size bound"));
                }
                checked::add(2, length)
            }
        }
    }
}
