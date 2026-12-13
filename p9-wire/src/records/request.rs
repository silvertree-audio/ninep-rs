use super::Stat;
use super::checked;
use crate::Packet;
use crate::Result;
use crate::invalid;
use alloc::string::String;
use alloc::vec::Vec;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    Version {
        msize: u32,
        version: String,
    },
    Auth {
        afid: u32,
        uname: String,
        aname: String,
    },
    Attach {
        fid: u32,
        afid: u32,
        uname: String,
        aname: String,
    },
    Flush {
        oldtag: u16,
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
    Create {
        fid: u32,
        name: String,
        perm: u32,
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
    Remove {
        fid: u32,
    },
    Stat {
        fid: u32,
    },
    Wstat {
        fid: u32,
        stat: Stat,
    },
}

impl Request {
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
                100
            }
            Self::Auth { afid, uname, aname } => {
                writer.u32(*afid);
                writer.string(uname);
                writer.string(aname);
                102
            }
            Self::Attach {
                fid,
                afid,
                uname,
                aname,
            } => {
                writer.u32(*fid);
                writer.u32(*afid);
                writer.string(uname);
                writer.string(aname);
                104
            }
            Self::Flush { oldtag } => {
                writer.u16(*oldtag);
                108
            }
            Self::Walk { fid, newfid, names } => {
                writer.u32(*fid);
                writer.u32(*newfid);
                writer.u16(names.len() as u16);
                for name in names {
                    writer.string(name);
                }
                110
            }
            Self::Open { fid, mode } => {
                writer.u32(*fid);
                writer.u8(*mode);
                112
            }
            Self::Create {
                fid,
                name,
                perm,
                mode,
            } => {
                writer.u32(*fid);
                writer.string(name);
                writer.u32(*perm);
                writer.u8(*mode);
                114
            }
            Self::Read { fid, offset, count } => {
                writer.u32(*fid);
                writer.u64(*offset);
                writer.u32(*count);
                116
            }
            Self::Write { fid, offset, data } => {
                writer.u32(*fid);
                writer.u64(*offset);
                writer.u32(data.len() as u32);
                writer.0.extend_from_slice(data);
                118
            }
            Self::Clunk { fid } => {
                writer.u32(*fid);
                120
            }
            Self::Remove { fid } => {
                writer.u32(*fid);
                122
            }
            Self::Stat { fid } => {
                writer.u32(*fid);
                124
            }
            Self::Wstat { fid, stat } => {
                let length = stat.encoded_len()?;
                writer.u32(*fid);
                writer.u16(length as u16);
                stat.write_validated(&mut writer, length);
                126
            }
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
            100 => Self::Version {
                msize: reader.u32()?,
                version: reader.string()?,
            },
            102 => Self::Auth {
                afid: reader.u32()?,
                uname: reader.string()?,
                aname: reader.string()?,
            },
            104 => Self::Attach {
                fid: reader.u32()?,
                afid: reader.u32()?,
                uname: reader.string()?,
                aname: reader.string()?,
            },
            108 => Self::Flush {
                oldtag: reader.u16()?,
            },
            110 => {
                let fid = reader.u32()?;
                let newfid = reader.u32()?;
                let count = reader.u16()? as usize;
                if count > checked::MAX_WALK {
                    return Err(invalid("too many walk names"));
                }
                let mut names = Vec::with_capacity(count);
                for _ in 0..count {
                    names.push(reader.string()?);
                }
                Self::Walk { fid, newfid, names }
            }
            112 => Self::Open {
                fid: reader.u32()?,
                mode: reader.u8()?,
            },
            114 => Self::Create {
                fid: reader.u32()?,
                name: reader.string()?,
                perm: reader.u32()?,
                mode: reader.u8()?,
            },
            116 => Self::Read {
                fid: reader.u32()?,
                offset: reader.u64()?,
                count: reader.u32()?,
            },
            118 => {
                let fid = reader.u32()?;
                let offset = reader.u64()?;
                let count = reader.u32()? as usize;
                Self::Write {
                    fid,
                    offset,
                    data: reader.bytes(count)?.to_vec(),
                }
            }
            120 => Self::Clunk { fid: reader.u32()? },
            122 => Self::Remove { fid: reader.u32()? },
            124 => Self::Stat { fid: reader.u32()? },
            126 => {
                let fid = reader.u32()?;
                let count = reader.u16()? as usize;
                Self::Wstat {
                    fid,
                    stat: Stat::from_bytes(reader.bytes(count)?)?,
                }
            }
            _ => return Err(invalid("not a base 9P2000 request")),
        };
        checked::finished(&reader)?;
        Ok(value)
    }

    fn body_len(&self) -> Result<usize> {
        match self {
            Self::Version { version, .. } => checked::add(4, checked::string_size(version)?),
            Self::Auth { uname, aname, .. } => checked::add(
                checked::add(4, checked::string_size(uname)?)?,
                checked::string_size(aname)?,
            ),
            Self::Attach { uname, aname, .. } => checked::add(
                checked::add(8, checked::string_size(uname)?)?,
                checked::string_size(aname)?,
            ),
            Self::Flush { .. } => Ok(2),
            Self::Walk { names, .. } => {
                if names.len() > checked::MAX_WALK {
                    return Err(checked::input("too many walk names"));
                }
                let mut length = 10;
                for name in names {
                    length = checked::add(length, checked::string_size(name)?)?;
                }
                Ok(length)
            }
            Self::Open { .. } => Ok(5),
            Self::Create { name, .. } => checked::add(9, checked::string_size(name)?),
            Self::Read { .. } => Ok(16),
            Self::Write { data, .. } => checked::add(16, data.len()),
            Self::Clunk { .. } | Self::Remove { .. } | Self::Stat { .. } => Ok(4),
            Self::Wstat { stat, .. } => {
                let length = stat.encoded_len()?;
                if length > u16::MAX as usize {
                    return Err(checked::input("stat exceeds outer size bound"));
                }
                checked::add(6, length)
            }
        }
    }
}
