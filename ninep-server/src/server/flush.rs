use super::*;
use ninep_wire::Reply;
impl<B: Backend> ServerCore<B> {
    pub(super) fn flush(&mut self, tag: u16, oldtag: u16) -> Result<(), CloseReason> {
        if self.controls.len() >= self.limits.control_slots {
            return self.fail(CloseReason::Capacity);
        }
        self.reserve(7)?;
        if self.controls.try_reserve(1).is_err() {
            return self.fail(CloseReason::Capacity);
        }
        let id = self.identity()?;
        // Resolve against the prior transaction before installing this control.
        let target = if let Some(op) = self.operations.iter().find(|o| o.tag == oldtag) {
            Target::Operation(op.id)
        } else if let Some(control) = self.controls.iter().find(|c| c.tag == oldtag) {
            Target::Control(control.id)
        } else {
            Target::Resolved
        };
        let previous = self
            .controls
            .iter()
            .rev()
            .find(|c| c.target == target && target != Target::Resolved)
            .map(|c| c.id);
        self.controls.push(Control {
            id,
            tag,
            target,
            previous,
            queued: false,
            reserved: 7,
        });
        if let Target::Operation(opid) = target {
            let index = self
                .operations
                .iter()
                .position(|o| o.id == opid)
                .expect("resolved original");
            if self.operations[index].cancellation == Cancellation::None {
                if self.operations[index].outcome == Outcome::Pending {
                    let context = self.operations[index].context;
                    let disposition = if let Some(pending) = self.operations[index].pending.as_mut()
                    {
                        self.backend.cancel(context, pending)
                    } else {
                        return self.fail(CloseReason::BackendContract);
                    };
                    self.operations[index].cancellation = match disposition {
                        CancelDisposition::Acknowledged => Cancellation::Acknowledged,
                        CancelDisposition::Pending => Cancellation::Pending,
                        CancelDisposition::FinishOriginal => Cancellation::FinishOriginal,
                    };
                    if disposition == CancelDisposition::Acknowledged {
                        self.operations[index].pending.take();
                        self.suppress(opid);
                        self.cleanup_retired(false);
                    }
                } else {
                    self.operations[index].cancellation = Cancellation::FinishOriginal;
                }
            }
        }
        Ok(())
    }
    pub(super) fn suppress(&mut self, id: u64) {
        let i = self
            .operations
            .iter()
            .position(|o| o.id == id)
            .expect("owned operation");
        let reserved = self.operations[i].reserved_fid.take();
        let busy = self.operations[i].busy_fid.take();
        if let Some(binding) = reserved {
            self.release_reserved(binding);
        }
        if let Some(binding) = busy {
            self.clear_busy(binding);
        }
        self.operations[i].outcome = Outcome::Suppressed;
        self.operations[i].regular = false;
        self.operations[i].reserved = 0;
    }
    pub(super) fn drive_controls(&mut self) -> Result<(), CloseReason> {
        if matches!(self.status, Status::Closed(_)) {
            return Ok(());
        }
        let ready: Vec<_> = self
            .controls
            .iter()
            .filter(|c| {
                !c.queued
                    && c.previous.is_none()
                    && match c.target {
                        Target::Resolved => true,
                        Target::Control(_) => false,
                        Target::Operation(id) => self
                            .operations
                            .iter()
                            .find(|o| o.id == id)
                            .is_some_and(|o| {
                                matches!(o.outcome, Outcome::Suppressed | Outcome::Written)
                                    && o.cancellation != Cancellation::Pending
                            }),
                    }
            })
            .map(|c| (c.id, c.tag))
            .collect();
        for (id, tag) in ready {
            let packet = Reply::Flush.to_packet(tag).expect("fixed flush reply");
            self.enqueue(&packet, Owner::Control(id))?;
            self.controls
                .iter_mut()
                .find(|c| c.id == id)
                .expect("ready control")
                .queued = true;
        }
        Ok(())
    }
}
