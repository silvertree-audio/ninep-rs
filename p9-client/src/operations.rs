use super::*;
use fids::Plan;

pub(super) enum Check {
    None,
    Read(usize),
    Write(usize),
    Walk(usize),
}
pub(super) struct Operation {
    pub id: RequestId,
    pub plan: Plan,
    pub kind: u8,
    pub check: Check,
    pub reservation: usize,
    pub delivery: Delivery,
    pub written: bool,
    pub completed: bool,
    pub cancel: Option<u16>,
}
impl ClientCore {
    pub fn submit(&mut self, request: &Request) -> Result<RequestId, AdmissionError> {
        self.ready()?;
        if matches!(request, Request::Version { .. } | Request::Flush { .. }) {
            return Err(AdmissionError::UnsupportedRequest);
        }
        let msize = self.msize.expect("ready negotiated size");
        self.can_reserve(Slot::Regular, msize)?;
        let sequence = self
            .next_sequence
            .ok_or(AdmissionError::IdentityExhausted)?;
        let id = RequestId {
            owner: self.owner,
            epoch: self.epoch,
            sequence,
        };
        let tag = self.free_tag()?;
        let plan = self.prepare_fids(request)?;
        let size = request
            .encoded_len()
            .map_err(|_| AdmissionError::Encoding)?;
        if size > msize {
            return Err(AdmissionError::Output(p9_transport::Error::FrameTooLarge {
                size,
                limit: msize,
            }));
        }
        let packet = request
            .to_packet(tag)
            .map_err(|_| AdmissionError::Encoding)?;
        let check = match request {
            Request::Read { count, .. } => Check::Read(
                usize::try_from(*count)
                    .expect("u32 count")
                    .min(msize.checked_sub(11).expect("negotiated minimum")),
            ),
            Request::Write { data, .. } => Check::Write(data.len()),
            Request::Walk { names, .. } => Check::Walk(names.len()),
            _ => Check::None,
        };
        self.publish(&packet, FrameOwner::Request(tag))?;
        self.reserve(Slot::Regular, msize);
        self.reserve_fids(&plan, id);
        self.operations.insert(
            tag,
            Operation {
                id,
                plan,
                kind: packet.kind.checked_add(1).expect("base reply kind"),
                check,
                reservation: msize,
                delivery: Delivery::NeverWritten,
                written: false,
                completed: false,
                cancel: None,
            },
        );
        self.next_sequence = sequence.checked_add(1);
        Ok(id)
    }
    pub(super) fn free_tag(&self) -> Result<u16, AdmissionError> {
        (0..p9_wire::NOTAG)
            .find(|tag| !self.operations.contains_key(tag) && !self.cancellations.contains_key(tag))
            .ok_or(AdmissionError::Capacity(Capacity::Tags))
    }
}
