use super::*;
use crate::FidState;
use crate::Start;
impl<B: Backend> ServerCore<B> {
    pub(super) fn dispatch(&mut self, tag: u16, request: Request) -> Result<(), CloseReason> {
        if self.operations.iter().filter(|o| o.regular).count() >= self.limits.regular_slots {
            return self.fail(CloseReason::Capacity);
        }
        self.reserve(self.msize)?;
        if self.operations.try_reserve(1).is_err() {
            return self.fail(CloseReason::Capacity);
        }
        let id = self.identity()?;
        let mut references = self.references(&request);
        let mut target = self.target(&request);
        let source_qid = if let Request::Walk { fid, .. } = &request {
            self.fids.get(*fid).map(|f| f.qid.clone())
        } else {
            None
        };
        let context = self.context(&request, id);
        let kind = kind(&request);
        let (reserved_fid, busy_fid) = match self.prepare(&request, id) {
            Ok(plan) => plan,
            Err(message) => {
                self.operations.push(Operation {
                    id,
                    tag,
                    kind,
                    context,
                    pending: None,
                    outcome: Outcome::Pending,
                    cancellation: Cancellation::None,
                    regular: true,
                    reserved: self.msize,
                    reserved_fid: None,
                    busy_fid: None,
                    target,
                    references,
                    source_qid,
                });
                return self.complete(id, Err(message.into()), false);
            }
        };
        if let Some(binding) = reserved_fid {
            target = Some(binding);
            if !references.contains(&Some(binding)) {
                *references
                    .iter_mut()
                    .find(|r| r.is_none())
                    .expect("at most two fid references") = Some(binding);
            }
        }
        let started = self.backend.start(context, &request, &self.fids);
        let (pending, ready) = match started {
            Start::Pending(p) => (Some(p), None),
            Start::Ready(r) => (None, Some(r)),
        };
        // No Request heap survives start: retain only fixed validation metadata.
        self.operations.push(Operation {
            id,
            tag,
            kind,
            context,
            pending,
            outcome: Outcome::Pending,
            cancellation: Cancellation::None,
            regular: true,
            reserved: self.msize,
            reserved_fid,
            busy_fid,
            target,
            references,
            source_qid,
        });
        if let Some(reply) = ready {
            self.complete(id, reply, false)?;
        }
        Ok(())
    }
    fn context(&self, r: &Request, operation: u64) -> Context {
        Context {
            epoch: self.epoch,
            operation,
            msize: self.msize as u32,
            read_capacity: if let Request::Read { count, .. } = r {
                (*count).min((self.msize - 11) as u32)
            } else {
                0
            },
        }
    }
    fn references(&self, r: &Request) -> [Option<Binding>; 2] {
        let ids = match r {
            Request::Auth { afid, .. } => (Some(*afid), None),
            Request::Attach { fid, afid, .. } => (Some(*afid), Some(*fid)),
            Request::Walk { fid, newfid, .. } => {
                (Some(*fid), if fid != newfid { Some(*newfid) } else { None })
            }
            Request::Open { fid, .. }
            | Request::Create { fid, .. }
            | Request::Read { fid, .. }
            | Request::Write { fid, .. }
            | Request::Clunk { fid }
            | Request::Remove { fid }
            | Request::Stat { fid }
            | Request::Wstat { fid, .. } => (Some(*fid), None),
            _ => unreachable!("ordinary request"),
        };
        [
            ids.0.and_then(|id| self.binding(id)),
            ids.1.and_then(|id| self.binding(id)),
        ]
    }
    fn target(&self, r: &Request) -> Option<Binding> {
        let fid = match r {
            Request::Auth { afid, .. } => *afid,
            Request::Attach { fid, .. }
            | Request::Open { fid, .. }
            | Request::Create { fid, .. }
            | Request::Clunk { fid }
            | Request::Remove { fid }
            | Request::Wstat { fid, .. } => *fid,
            Request::Walk { newfid, .. } => *newfid,
            _ => return None,
        };
        self.binding(fid)
    }
    fn idle(&self, binding: Binding) -> bool {
        !self.operations.iter().any(|o| {
            o.references.contains(&Some(binding))
                && (o.pending.is_some() || o.outcome == Outcome::Pending)
        })
    }
    fn prepare(
        &mut self,
        r: &Request,
        id: u64,
    ) -> Result<(Option<Binding>, Option<Binding>), &'static str> {
        match r {
            Request::Auth { afid, .. } => Ok((Some(self.reserve_fid(*afid, id)?), None)),
            Request::Attach { fid, afid, .. } => {
                if *afid != u32::MAX
                    && self
                        .fids
                        .get(*afid)
                        .is_none_or(|e| e.state != FidState::Auth || e.busy)
                {
                    return Err("invalid auth fid");
                }
                Ok((Some(self.reserve_fid(*fid, id)?), None))
            }
            Request::Walk { fid, newfid, .. } => {
                let e = self.fids.get(*fid).ok_or("unknown fid")?;
                let source = self.binding(*fid).expect("installed fid binding");
                if e.state != FidState::Unopened || e.busy || !self.idle(source) {
                    return Err("fid busy or opened");
                }
                let reserved = if fid != newfid {
                    Some(self.reserve_fid(*newfid, id)?)
                } else {
                    None
                };
                self.fids.get_mut(*fid).expect("validated source").busy = true;
                Ok((reserved, Some(source)))
            }
            Request::Open { fid, .. } | Request::Create { fid, .. } => {
                let e = self.fids.get(*fid).ok_or("unknown fid")?;
                let binding = self.binding(*fid).expect("installed fid binding");
                if e.state != FidState::Unopened || e.busy || !self.idle(binding) {
                    return Err("fid busy or already opened");
                }
                if matches!(r, Request::Create { .. }) && e.qid.kind & 0x80 == 0 {
                    return Err("not a directory");
                }
                self.fids.get_mut(*fid).expect("validated fid").busy = true;
                Ok((None, Some(binding)))
            }
            Request::Read { fid, .. } | Request::Write { fid, .. } => {
                let e = self.fids.get(*fid).ok_or("unknown fid")?;
                if e.state == FidState::Unopened || e.busy {
                    return Err("fid is not open");
                }
                Ok((None, None))
            }
            Request::Clunk { fid } | Request::Remove { fid } | Request::Wstat { fid, .. } => {
                let e = self.fids.get(*fid).ok_or("unknown fid")?;
                let binding = self.binding(*fid).expect("installed fid binding");
                if e.busy || !self.idle(binding) {
                    return Err("fid operation pending");
                }
                self.fids.get_mut(*fid).expect("validated fid").busy = true;
                Ok((None, Some(binding)))
            }
            Request::Stat { fid } => {
                if self.fids.get(*fid).is_none_or(|e| e.busy) {
                    return Err("unknown or busy fid");
                }
                Ok((None, None))
            }
            Request::Version { .. } | Request::Flush { .. } => unreachable!("core-managed request"),
        }
    }
}
fn kind(r: &Request) -> Kind {
    match r {
        Request::Auth { .. } => Kind::Auth,
        Request::Attach { .. } => Kind::Attach,
        Request::Walk { fid, newfid, names } => Kind::Walk {
            count: names.len(),
            inplace: fid == newfid,
        },
        Request::Open { mode, .. } => Kind::Open(*mode),
        Request::Create { mode, .. } => Kind::Create(*mode),
        Request::Read { .. } => Kind::Read,
        Request::Write { data, .. } => Kind::Write(data.len() as u32),
        Request::Clunk { .. } => Kind::Clunk,
        Request::Remove { .. } => Kind::Remove,
        Request::Stat { .. } => Kind::Stat,
        Request::Wstat { .. } => Kind::Wstat,
        _ => unreachable!("ordinary request"),
    }
}
