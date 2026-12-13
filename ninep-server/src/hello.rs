use crate::Backend;
use crate::BackendEvent;
use crate::BackendReply;
use crate::CancelDisposition;
use crate::Context;
use crate::FidTable;
use crate::RetireReason;
use crate::Start;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use ninep_wire::Qid;
use ninep_wire::Reply;
use ninep_wire::Request;
use ninep_wire::Stat;

/// Deterministic read-only root and hello file; no host filesystem access.
#[derive(Default)]
pub struct HelloBackend;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HelloFid {
    Root,
    Hello,
}
const TEXT: &[u8] = b"hello world\n";
impl HelloFid {
    fn qid(self) -> Qid {
        Qid {
            kind: if self == Self::Root { 0x80 } else { 0 },
            version: 0,
            path: if self == Self::Root { 0 } else { 1 },
        }
    }
    fn stat(self) -> Stat {
        Stat {
            kind: 0,
            dev: 0,
            qid: self.qid(),
            mode: if self == Self::Root {
                0x8000016d
            } else {
                0x124
            },
            atime: 0,
            mtime: 0,
            length: if self == Self::Root {
                0
            } else {
                TEXT.len() as u64
            },
            name: if self == Self::Root { "/" } else { "hello" }.into(),
            uid: "none".into(),
            gid: "none".into(),
            muid: String::new(),
        }
    }
}
impl HelloBackend {
    fn respond(
        &self,
        context: Context,
        request: &Request,
        fids: &FidTable<HelloFid>,
    ) -> Result<BackendReply<HelloFid>, String> {
        let (reply, replacement) = match request {
            Request::Auth { .. } => return Err("authentication not required".into()),
            Request::Attach { afid, aname, .. } => {
                if *afid != u32::MAX {
                    return Err("hello requires NOFID authentication".into());
                }
                if !aname.is_empty() && aname != "/" {
                    return Err("unknown attach context".into());
                }
                (
                    Reply::Attach {
                        qid: HelloFid::Root.qid(),
                    },
                    Some(HelloFid::Root),
                )
            }
            Request::Walk { fid, newfid, names } => {
                let mut value = fids.get(*fid).ok_or("unknown fid")?.value;
                let mut qids = Vec::new();
                for name in names {
                    let next = match (value, name.as_str()) {
                        (HelloFid::Root, "." | "..") => Some(HelloFid::Root),
                        (HelloFid::Root, "hello") => Some(HelloFid::Hello),
                        _ => None,
                    };
                    let Some(next) = next else {
                        if qids.is_empty() {
                            return Err("file does not exist or not a directory".into());
                        }
                        break;
                    };
                    value = next;
                    qids.push(value.qid());
                }
                let full = qids.len() == names.len();
                (
                    Reply::Walk { qids },
                    if full && !(names.is_empty() && fid == newfid) {
                        Some(value)
                    } else {
                        None
                    },
                )
            }
            Request::Open { fid, mode } => {
                if *mode != 0 {
                    return Err("hello is read-only".into());
                }
                let value = fids.get(*fid).ok_or("unknown fid")?.value;
                (
                    Reply::Open {
                        qid: value.qid(),
                        iounit: 0,
                    },
                    Some(value),
                )
            }
            Request::Read { fid, offset, .. } => {
                let value = fids.get(*fid).ok_or("unknown fid")?.value;
                let count = context.read_capacity as usize;
                let data = if value == HelloFid::Root {
                    let bytes = HelloFid::Hello
                        .stat()
                        .encode()
                        .map_err(|_| "invalid directory record")?;
                    if *offset == 0 {
                        if count >= bytes.len() { bytes } else { vec![] }
                    } else if *offset == bytes.len() as u64 {
                        vec![]
                    } else {
                        return Err("invalid directory record offset".into());
                    }
                } else {
                    let start = usize::try_from(*offset)
                        .unwrap_or(usize::MAX)
                        .min(TEXT.len());
                    TEXT[start..start + count.min(TEXT.len() - start)].to_vec()
                };
                (Reply::Read { data }, None)
            }
            Request::Stat { fid } => {
                let value = fids.get(*fid).ok_or("unknown fid")?.value;
                (Reply::Stat { stat: value.stat() }, None)
            }
            Request::Clunk { .. } => (Reply::Clunk, None),
            Request::Create { .. }
            | Request::Write { .. }
            | Request::Remove { .. }
            | Request::Wstat { .. } => return Err("read-only file system".into()),
            Request::Version { .. } | Request::Flush { .. } => {
                return Err("core-managed request reached backend".into());
            }
        };
        Ok(BackendReply { reply, replacement })
    }
}
impl Backend for HelloBackend {
    type Fid = HelloFid;
    type Pending = Infallible;
    fn start(
        &mut self,
        context: Context,
        request: &Request,
        fids: &FidTable<HelloFid>,
    ) -> Start<HelloFid, Infallible> {
        Start::Ready(self.respond(context, request, fids))
    }
    fn poll(&mut self, _: Context, pending: &mut Infallible) -> BackendEvent<HelloFid> {
        match *pending {}
    }
    fn cancel(&mut self, _: Context, pending: &mut Infallible) -> CancelDisposition {
        match *pending {}
    }
    fn hard_retire(&mut self, pending: Infallible, _: RetireReason) {
        match pending {}
    }
    fn close_fid(&mut self, _: HelloFid) {}
}
