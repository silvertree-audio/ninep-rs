use super::*;

pub(super) fn validate_limits(limits: Limits) -> Result<usize, AdmissionError> {
    let total = limits
        .regular_slots
        .checked_add(limits.control_slots)
        .ok_or(AdmissionError::InvalidLimits)?;
    if !(ninep_wire::MIN_FRAME..=ninep_wire::MAX_FRAME).contains(&limits.max_frame)
        || limits.regular_slots == 0
        || limits.control_slots == 0
        || total > u16::MAX as usize
        || limits.fid_slots == 0
        || limits.fid_slots > u32::MAX as usize
        || limits.output_bytes < 19
        || limits.output_bytes > isize::MAX as usize
        || limits.completion_bytes < ninep_wire::MIN_FRAME
        || limits.completion_bytes > isize::MAX as usize
        || limits.completion_slots == 0
        || limits.completion_slots > u16::MAX as usize
    {
        return Err(AdmissionError::InvalidLimits);
    }
    for (count, size) in [
        (total, core::mem::size_of::<Frame>()),
        (limits.completion_slots, core::mem::size_of::<Event>()),
        (limits.fid_slots, core::mem::size_of::<FidInfo>()),
    ] {
        if count
            .checked_mul(size)
            .filter(|bytes| *bytes <= isize::MAX as usize)
            .is_none()
        {
            return Err(AdmissionError::InvalidLimits);
        }
    }
    Ok(total)
}

pub(super) fn reply_bytes(reply: &Reply) -> Result<usize, ProtocolError> {
    match reply {
        Reply::Version { version, .. } => Ok(version.capacity()),
        Reply::Error { ename } => Ok(ename.capacity()),
        Reply::Walk { qids } => qids
            .capacity()
            .checked_mul(core::mem::size_of::<ninep_wire::Qid>())
            .ok_or(ProtocolError::Resource),
        Reply::Read { data } => Ok(data.capacity()),
        Reply::Stat { stat } => [&stat.name, &stat.uid, &stat.gid, &stat.muid]
            .iter()
            .try_fold(0usize, |bytes, text| bytes.checked_add(text.capacity()))
            .ok_or(ProtocolError::Resource),
        _ => Ok(0),
    }
}

impl ClientCore {
    pub(super) fn can_reserve(&self, slot: Slot, bytes: usize) -> Result<(), AdmissionError> {
        let (used, cap, failure) = match slot {
            Slot::Regular => (
                self.budget.regular_slots,
                self.limits.regular_slots,
                Capacity::Regular,
            ),
            Slot::Control => (
                self.budget.control_slots,
                self.limits.control_slots,
                Capacity::Control,
            ),
        };
        used.checked_add(1)
            .filter(|count| *count <= cap)
            .ok_or(AdmissionError::Capacity(failure))?;
        self.budget
            .completion_slots
            .checked_add(1)
            .filter(|count| *count <= self.limits.completion_slots)
            .ok_or(AdmissionError::Capacity(Capacity::Completions))?;
        self.budget
            .completion_bytes
            .checked_add(bytes)
            .filter(|sum| *sum <= self.limits.completion_bytes)
            .ok_or(AdmissionError::Capacity(Capacity::CompletionBytes))?;
        Ok(())
    }
    pub(super) fn reserve(&mut self, slot: Slot, bytes: usize) {
        let used = match slot {
            Slot::Regular => &mut self.budget.regular_slots,
            Slot::Control => &mut self.budget.control_slots,
        };
        *used = used.checked_add(1).expect("preflight slot reservation");
        self.budget.completion_slots = self
            .budget
            .completion_slots
            .checked_add(1)
            .expect("preflight completion slot");
        self.budget.completion_bytes = self
            .budget
            .completion_bytes
            .checked_add(bytes)
            .expect("preflight completion bytes");
    }
    pub(super) fn event(
        &mut self,
        value: Completion,
        slot: Slot,
        reservation: usize,
        retained: usize,
    ) {
        self.budget.completion_bytes = self
            .budget
            .completion_bytes
            .checked_sub(reservation)
            .and_then(|bytes| bytes.checked_add(retained))
            .expect("reserved completion transfer");
        self.events.push_back(Event {
            value,
            slot,
            bytes: retained,
        });
    }
    pub(super) fn publish(
        &mut self,
        packet: &Packet,
        owner: FrameOwner,
    ) -> Result<(), AdmissionError> {
        let id = self
            .output
            .enqueue(packet)
            .map_err(AdmissionError::Output)?;
        self.frames.push(Frame { id, owner });
        Ok(())
    }
    pub(super) fn protocol_failure(&mut self, error: ProtocolError) -> ProtocolError {
        self.disconnect(CloseReason::Protocol(error));
        error
    }
}
