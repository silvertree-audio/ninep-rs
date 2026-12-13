use super::*;
use operations::Check;

impl ClientCore {
    pub(super) fn receive_operation(&mut self, packet: Packet) -> Result<(), ProtocolError> {
        if packet
            .data
            .len()
            .checked_add(7)
            .filter(|size| *size <= self.max_frame())
            .is_none()
        {
            return Err(ProtocolError::Size);
        }
        if self.cancellations.contains_key(&packet.tag) {
            return self.receive_cancel(packet);
        }
        let operation = self
            .operations
            .get(&packet.tag)
            .ok_or(ProtocolError::FreeTag)?;
        if operation.completed {
            return Err(ProtocolError::DuplicateReply);
        }
        if !operation.written {
            return Err(ProtocolError::UnwrittenReply);
        }
        let reply = Reply::from_packet(&packet).map_err(|_| ProtocolError::Malformed)?;
        if packet.kind != operation.kind && !matches!(reply, Reply::Error { .. }) {
            return Err(ProtocolError::WrongKind);
        }
        let valid_count = match (&operation.check, &reply) {
            (Check::Read(max), Reply::Read { data }) => data.len() <= *max,
            (Check::Write(max), Reply::Write { count }) => {
                usize::try_from(*count).is_ok_and(|count| count <= *max)
            }
            (Check::Walk(max), Reply::Walk { qids }) => {
                // walk(5): failure of the first requested element needs Rerror.
                qids.len() <= *max && (*max == 0 || !qids.is_empty())
            }
            _ => true,
        };
        if !valid_count {
            return Err(ProtocolError::Count);
        }
        let retained = ledger::reply_bytes(&reply)?;
        if retained > operation.reservation {
            return Err(ProtocolError::Resource);
        }
        let mut operation = self
            .operations
            .remove(&packet.tag)
            .expect("validated operation");
        self.finish_fids(&operation.plan, Some(&reply));
        operation.completed = true;
        self.event(
            Completion::Replied {
                id: operation.id,
                reply,
            },
            Slot::Regular,
            operation.reservation,
            retained,
        );
        if operation.cancel.is_some() {
            self.operations.insert(packet.tag, operation);
        }
        Ok(())
    }
}
