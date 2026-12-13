use crate::Backend;
use crate::CloseReason;
use crate::ServerCore;
use crate::Status;
use ninep_transport::CloseCause;
use ninep_transport::FrameId;
use ninep_transport::PortState;
use ninep_transport::ProtocolPort;
use ninep_wire::Packet;
impl<B: Backend> ProtocolPort for ServerCore<B> {
    type Error = CloseReason;
    fn state(&self) -> PortState {
        match self.status() {
            Status::Unversioned | Status::Ready => PortState::Accepting,
            Status::VersionPending => PortState::Paused,
            Status::ClosingVersion => PortState::Draining,
            Status::Closed(_) => PortState::Closed,
        }
    }
    fn max_frame(&self) -> usize {
        self.negotiated_msize()
    }
    fn receive(&mut self, packet: Packet) -> Result<(), CloseReason> {
        ServerCore::receive(self, packet)
    }
    fn poll_backend(&mut self, budget: usize) -> Result<usize, CloseReason> {
        let used = ServerCore::poll_backend(self, budget);
        if let Some(reason) = self.close_reason() {
            Err(reason)
        } else {
            Ok(used)
        }
    }
    fn front(&self) -> Option<(FrameId, &[u8])> {
        ServerCore::front(self)
    }
    fn written(&mut self, id: FrameId, count: usize) -> Result<(), ninep_transport::Error> {
        ServerCore::written(self, id, count)
    }
    fn close(&mut self, cause: CloseCause) {
        ServerCore::close(
            self,
            match cause {
                CloseCause::PeerEof
                | CloseCause::Requested
                | CloseCause::Graceful
                | CloseCause::PortClosed => CloseReason::PeerClosed,
                CloseCause::MalformedFrame | CloseCause::ProtocolError => CloseReason::Protocol,
                _ => CloseReason::Transport,
            },
        );
    }
}
