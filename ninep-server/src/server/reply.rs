use super::*;
use crate::BackendReply;
use crate::FidEntry;
use crate::FidState;
use ninep_wire::Reply;
enum Plan {
    Keep,
    Install(Binding, FidState, Qid, u32, u8),
    Replace(Binding, Qid, u32, u8),
    Remove(Binding),
}
impl<B: Backend> ServerCore<B> {
    pub(super) fn complete(
        &mut self,
        id: u64,
        result: Result<BackendReply<B::Fid>, String>,
        defer: bool,
    ) -> Result<(), CloseReason> {
        let index = self
            .operations
            .iter()
            .position(|o| o.id == id)
            .expect("owned completion");
        let BackendReply {
            mut reply,
            replacement,
        } = match result {
            Ok(r) => r,
            Err(ename) => BackendReply {
                reply: Reply::Error { ename },
                replacement: None,
            },
        };
        if self.operations[index].outcome != Outcome::Pending {
            if let Some(value) = replacement {
                self.dispose(value, defer);
            }
            return self.fail(CloseReason::BackendContract);
        }
        if let Reply::Error { ename } = &mut reply {
            if ename.contains('\0') {
                if let Some(value) = replacement {
                    self.dispose(value, defer);
                }
                return self.fail(CloseReason::BackendContract);
            }
            clip(ename, self.msize - 9);
        }
        let plan = match self.plan(index, &reply) {
            Ok(plan) => plan,
            Err(()) => {
                if let Some(value) = replacement {
                    self.dispose(value, defer);
                }
                return self.fail(CloseReason::BackendContract);
            }
        };
        let expects = matches!(plan, Plan::Install(..) | Plan::Replace(..));
        if expects != replacement.is_some() {
            if let Some(value) = replacement {
                self.dispose(value, defer);
            }
            return self.fail(CloseReason::BackendContract);
        }
        let tag = self.operations[index].tag;
        // Preflight negotiated size before constructing any encoded output.
        let packet = match reply.encoded_len() {
            Ok(length) if length <= self.msize => {
                reply.to_packet(tag).expect("same immutable preflight")
            }
            _ if matches!(reply, Reply::Stat { .. }) => Reply::Error {
                ename: "stat exceeds negotiated size".into(),
            }
            .to_packet(tag)
            .expect("bounded error"),
            _ => {
                if let Some(value) = replacement {
                    self.dispose(value, defer);
                }
                return self.fail(CloseReason::BackendContract);
            }
        };
        match plan {
            Plan::Keep => {}
            Plan::Install(binding, state, qid, iounit, mode) => {
                let value = replacement.expect("validated replacement");
                if self.current(binding) {
                    let entry = FidEntry {
                        value,
                        state,
                        qid,
                        iounit,
                        mode,
                        busy: false,
                    };
                    if let Err((_, entry)) = self.fids.install_reserved(binding.fid, entry) {
                        self.dispose(entry.value, defer);
                        return self.fail(CloseReason::BackendContract);
                    }
                } else {
                    self.dispose(value, defer);
                }
            }
            Plan::Replace(binding, qid, iounit, mode) => {
                let value = replacement.expect("validated replacement");
                if self.current(binding) {
                    let state = if matches!(reply, Reply::Walk { .. }) {
                        FidState::Unopened
                    } else {
                        FidState::Opened
                    };
                    let entry = FidEntry {
                        value,
                        state,
                        qid,
                        iounit,
                        mode,
                        busy: false,
                    };
                    match self.fids.replace(binding.fid, entry) {
                        Ok(old) => self.dispose(old.value, defer),
                        Err((_, entry)) => {
                            self.dispose(entry.value, defer);
                            return self.fail(CloseReason::BackendContract);
                        }
                    }
                } else {
                    self.dispose(value, defer);
                }
            }
            Plan::Remove(binding) => self.retire_fid(binding, defer)?,
        }
        let reserved = self.operations[index].reserved_fid.take();
        let busy = self.operations[index].busy_fid.take();
        if let Some(binding) = reserved {
            self.release_reserved(binding);
        }
        if let Some(binding) = busy {
            self.clear_busy(binding);
        }
        let op = &mut self.operations[index];
        if op.cancellation != Cancellation::Pending {
            op.pending.take();
        }
        op.outcome = Outcome::Queued;
        op.reserved = packet.data.len() + 7;
        self.cleanup_retired(defer);
        self.enqueue(&packet, Owner::Operation(id))
    }
    fn plan(&self, index: usize, reply: &Reply) -> Result<Plan, ()> {
        let op = &self.operations[index];
        if matches!(reply, Reply::Error { .. }) {
            return Ok(match op.kind {
                Kind::Clunk | Kind::Remove => op.target.map_or(Plan::Keep, Plan::Remove),
                _ => Plan::Keep,
            });
        }
        match (op.kind, reply) {
            (Kind::Auth, Reply::Auth { aqid }) => Ok(Plan::Install(
                op.target.ok_or(())?,
                FidState::Auth,
                aqid.clone(),
                0,
                0,
            )),
            (Kind::Attach, Reply::Attach { qid }) => Ok(Plan::Install(
                op.target.ok_or(())?,
                FidState::Unopened,
                qid.clone(),
                0,
                0,
            )),
            (Kind::Walk { count, inplace }, Reply::Walk { qids }) => {
                if qids.len() > count || (count != 0 && qids.is_empty()) {
                    return Err(());
                }
                if qids.len() < count || count == 0 && inplace {
                    return Ok(Plan::Keep);
                }
                let qid = qids
                    .last()
                    .cloned()
                    .or_else(|| op.source_qid.clone())
                    .ok_or(())?;
                if inplace {
                    Ok(Plan::Replace(op.target.ok_or(())?, qid, 0, 0))
                } else {
                    Ok(Plan::Install(
                        op.target.ok_or(())?,
                        FidState::Unopened,
                        qid,
                        0,
                        0,
                    ))
                }
            }
            (Kind::Open(mode), Reply::Open { qid, iounit })
            | (Kind::Create(mode), Reply::Create { qid, iounit }) => Ok(Plan::Replace(
                op.target.ok_or(())?,
                qid.clone(),
                *iounit,
                mode,
            )),
            (Kind::Read, Reply::Read { data })
                if data.len() <= op.context.read_capacity as usize =>
            {
                Ok(Plan::Keep)
            }
            (Kind::Write(count), Reply::Write { count: written }) if *written <= count => {
                Ok(Plan::Keep)
            }
            (Kind::Clunk, Reply::Clunk) | (Kind::Remove, Reply::Remove) => {
                Ok(op.target.map_or(Plan::Keep, Plan::Remove))
            }
            (Kind::Stat, Reply::Stat { stat })
                if [&stat.name, &stat.uid, &stat.gid, &stat.muid]
                    .iter()
                    .all(|s| !s.contains('\0')) =>
            {
                Ok(Plan::Keep)
            }
            (Kind::Wstat, Reply::Wstat) => Ok(Plan::Keep),
            _ => Err(()),
        }
    }
}
fn clip(text: &mut String, limit: usize) {
    if text.len() > limit {
        let mut end = limit;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
}
