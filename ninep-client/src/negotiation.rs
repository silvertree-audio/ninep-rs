use super::*;

impl ClientCore {
    pub fn begin_version(&mut self, msize: u32) -> Result<RequestId, AdmissionError> {
        match self.state {
            Status::Closed => return Err(AdmissionError::Closed),
            Status::Unversioned => {}
            _ => return Err(AdmissionError::AlreadyVersioned),
        }
        let offer = usize::try_from(msize).map_err(|_| AdmissionError::InvalidRequest)?;
        if !(ninep_wire::MIN_FRAME..=self.limits.max_frame).contains(&offer) {
            return Err(AdmissionError::InvalidRequest);
        }
        self.can_reserve(Slot::Control, offer)?;
        let epoch = self
            .epoch
            .checked_add(1)
            .ok_or(AdmissionError::IdentityExhausted)?;
        let sequence = self
            .next_sequence
            .ok_or(AdmissionError::IdentityExhausted)?;
        let id = RequestId {
            owner: self.owner,
            epoch,
            sequence,
        };
        let packet = Request::Version {
            msize,
            version: "9P2000".into(),
        }
        .to_packet(ninep_wire::NOTAG)
        .map_err(|_| AdmissionError::Encoding)?;
        self.publish(&packet, FrameOwner::Version)?;
        self.reserve(Slot::Control, offer);
        self.epoch = epoch;
        self.next_sequence = sequence.checked_add(1);
        self.version = Some(Version {
            id,
            offer,
            reservation: offer,
            delivery: Delivery::NeverWritten,
            written: false,
        });
        self.state = Status::VersionPending;
        Ok(id)
    }
    pub fn receive(&mut self, packet: Packet) -> Result<(), ProtocolError> {
        if self.state == Status::Closed {
            return Err(ProtocolError::Closed);
        }
        let result = match self.state {
            Status::VersionPending => self.receive_version(packet),
            Status::Ready => self.receive_operation(packet),
            _ => Err(ProtocolError::UnexpectedState),
        };
        result.map_err(|error| self.protocol_failure(error))
    }
    fn receive_version(&mut self, packet: Packet) -> Result<(), ProtocolError> {
        let version = self
            .version
            .as_ref()
            .ok_or(ProtocolError::UnexpectedState)?;
        if packet
            .data
            .len()
            .checked_add(7)
            .filter(|size| *size <= version.offer)
            .is_none()
        {
            return Err(ProtocolError::Size);
        }
        if packet.tag != ninep_wire::NOTAG {
            return Err(ProtocolError::FreeTag);
        }
        if !version.written {
            return Err(ProtocolError::UnwrittenReply);
        }
        let reply = Reply::from_packet(&packet).map_err(|_| ProtocolError::Malformed)?;
        let Reply::Version {
            msize,
            version: text,
        } = &reply
        else {
            return Err(ProtocolError::WrongKind);
        };
        let size = usize::try_from(*msize).map_err(|_| ProtocolError::Version)?;
        if size < ninep_wire::MIN_FRAME || size > version.offer {
            return Err(ProtocolError::Version);
        }
        if text != "9P2000" && text != "unknown" {
            return Err(ProtocolError::Version);
        }
        let retained = ledger::reply_bytes(&reply)?;
        if retained > version.reservation {
            return Err(ProtocolError::Resource);
        }
        let version = self.version.take().expect("validated pending version");
        let declined = text == "unknown";
        self.event(
            Completion::Replied {
                id: version.id,
                reply,
            },
            Slot::Control,
            version.reservation,
            retained,
        );
        if declined {
            self.state = Status::Closed;
            self.closed = Some(CloseReason::VersionDeclined);
            self.output.clear();
            self.frames.clear();
        } else {
            self.msize = Some(size);
            self.state = Status::Ready;
        }
        Ok(())
    }
}
