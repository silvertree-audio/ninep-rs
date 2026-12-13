use crate::ClientCore;
use crate::CloseReason;
use crate::ProtocolError;
use crate::Status;
use p9_transport::CloseCause;
use p9_transport::FrameId;
use p9_transport::PortState;
use p9_transport::ProtocolPort;
use p9_wire::Packet;

impl ProtocolPort for ClientCore {
    type Error = ProtocolError;
    fn state(&self) -> PortState {
        match self.status() {
            Status::Unversioned | Status::VersionPending | Status::Ready => PortState::Accepting,
            Status::Closed => PortState::Closed,
        }
    }
    fn max_frame(&self) -> usize {
        ClientCore::max_frame(self)
    }
    fn receive(&mut self, packet: Packet) -> Result<(), ProtocolError> {
        ClientCore::receive(self, packet)
    }
    fn poll_backend(&mut self, _: usize) -> Result<usize, ProtocolError> {
        Ok(0)
    }
    fn front(&self) -> Option<(FrameId, &[u8])> {
        ClientCore::front(self)
    }
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), p9_transport::Error> {
        ClientCore::written(self, id, count).map(|_| ())
    }
    fn close(&mut self, _: CloseCause) {
        self.disconnect(CloseReason::Transport);
    }
}
