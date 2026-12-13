use super::*;

pub(super) struct Cancellation {
    pub id: CancelId,
    pub request: RequestId,
    pub oldtag: u16,
    pub reservation: usize,
    pub delivery: Delivery,
    pub written: bool,
}
impl ClientCore {
    pub fn cancel(&mut self, id: RequestId) -> Result<CancelId, AdmissionError> {
        self.ready()?;
        if id.owner != self.owner || id.epoch != self.epoch {
            return Err(AdmissionError::NotPending);
        }
        let (&oldtag, operation) = self
            .operations
            .iter()
            .find(|(_, operation)| operation.id == id)
            .ok_or(AdmissionError::NotPending)?;
        if let Some(tag) = operation.cancel {
            return Ok(self
                .cancellations
                .get(&tag)
                .expect("retained cancel identity")
                .id);
        }
        if operation.completed {
            return Err(AdmissionError::NotPending);
        }
        let msize = self.msize.expect("ready negotiated size");
        self.can_reserve(Slot::Control, msize)?;
        let sequence = self
            .next_sequence
            .ok_or(AdmissionError::IdentityExhausted)?;
        let cancel = CancelId {
            owner: self.owner,
            epoch: self.epoch,
            sequence,
        };
        let tag = self.free_tag()?;
        let packet = Request::Flush { oldtag }
            .to_packet(tag)
            .map_err(|_| AdmissionError::Encoding)?;
        self.publish(&packet, FrameOwner::Cancel(tag))?;
        self.reserve(Slot::Control, msize);
        self.operations
            .get_mut(&oldtag)
            .expect("pending cancel target")
            .cancel = Some(tag);
        self.cancellations.insert(
            tag,
            Cancellation {
                id: cancel,
                request: id,
                oldtag,
                reservation: msize,
                delivery: Delivery::NeverWritten,
                written: false,
            },
        );
        self.next_sequence = sequence.checked_add(1);
        Ok(cancel)
    }
    pub(super) fn receive_cancel(&mut self, packet: Packet) -> Result<(), ProtocolError> {
        let cancel = self
            .cancellations
            .get(&packet.tag)
            .expect("known control tag");
        if !cancel.written {
            return Err(ProtocolError::UnwrittenReply);
        }
        if !matches!(
            Reply::from_packet(&packet).map_err(|_| ProtocolError::Malformed)?,
            Reply::Flush
        ) {
            return Err(ProtocolError::WrongKind);
        }
        if !self.operations.contains_key(&cancel.oldtag) {
            return Err(ProtocolError::Resource);
        }
        let cancel = self
            .cancellations
            .remove(&packet.tag)
            .expect("validated cancel");
        let operation = self
            .operations
            .remove(&cancel.oldtag)
            .expect("retained original barrier");
        if !operation.completed {
            self.finish_fids(&operation.plan, None);
            self.event(
                Completion::Cancelled { id: operation.id },
                Slot::Regular,
                operation.reservation,
                0,
            );
        }
        self.event(
            Completion::CancelSettled {
                id: cancel.id,
                request: cancel.request,
                outcome: CancelOutcome::Acknowledged,
            },
            Slot::Control,
            cancel.reservation,
            0,
        );
        Ok(())
    }
}
