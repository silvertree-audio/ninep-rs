use super::*;
use ninep_wire::Reply;
impl<B: Backend> ServerCore<B> {
    pub(super) fn version(&mut self, offered: u32, version: &str) -> Result<(), CloseReason> {
        let next_epoch = match self.epoch.checked_add(1) {
            Some(n) => n,
            None => return self.fail(CloseReason::IdentityExhausted),
        };
        self.retire(RetireReason::Reset);
        let kept = self.output.discard_unsent();
        self.frames.retain(|f| Some(f.id) == kept);
        for f in &mut self.frames {
            f.owner = Owner::Old;
        }
        self.epoch = next_epoch;
        self.msize = (offered as usize).min(self.limits.max_frame);
        let unknown = version != "9P2000";
        let packet = Reply::Version {
            msize: self.msize as u32,
            version: if unknown { "unknown" } else { "9P2000" }.into(),
        }
        .to_packet(u16::MAX)
        .expect("bounded version");
        self.reserve(packet.data.len() + 7)?;
        self.enqueue(&packet, Owner::Version(unknown))?;
        self.status = if unknown {
            Status::ClosingVersion
        } else {
            Status::VersionPending
        };
        Ok(())
    }
}
