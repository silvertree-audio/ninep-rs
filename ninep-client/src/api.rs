use crate::CancelId;
use crate::RequestId;
use ninep_wire::Qid;
use ninep_wire::Reply;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_frame: usize,
    pub regular_slots: usize,
    pub control_slots: usize,
    pub fid_slots: usize,
    pub output_bytes: usize,
    pub completion_bytes: usize,
    pub completion_slots: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame: 65_536,
            regular_slots: 32,
            control_slots: 32,
            fid_slots: 128,
            output_bytes: 4_194_304,
            completion_bytes: 4_194_304,
            completion_slots: 64,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Unversioned,
    VersionPending,
    Ready,
    Closed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capacity {
    Regular,
    Control,
    Fids,
    Tags,
    Completions,
    CompletionBytes,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionError {
    Allocation,
    InvalidLimits,
    NotReady,
    Closed,
    AlreadyVersioned,
    UnsupportedRequest,
    InvalidRequest,
    UnknownFid,
    FidInUse,
    FidBusy,
    InvalidFidState,
    Iounit,
    Capacity(Capacity),
    IdentityExhausted,
    NotPending,
    Encoding,
    Output(ninep_transport::Error),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtocolError {
    Closed,
    UnexpectedState,
    Malformed,
    Size,
    Version,
    FreeTag,
    DuplicateReply,
    WrongKind,
    Count,
    UnwrittenReply,
    Resource,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseReason {
    VersionDeclined,
    Disconnected,
    Transport,
    Protocol(ProtocolError),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    NeverWritten,
    PossiblyDelivered,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelOutcome {
    Acknowledged,
    Lost {
        delivery: Delivery,
        reason: CloseReason,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completion {
    Replied {
        id: RequestId,
        reply: Reply,
    },
    Cancelled {
        id: RequestId,
    },
    Failed {
        id: RequestId,
        delivery: Delivery,
        reason: CloseReason,
    },
    CancelSettled {
        id: CancelId,
        request: RequestId,
        outcome: CancelOutcome,
    },
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub regular_slots: usize,
    pub control_slots: usize,
    pub completion_slots: usize,
    pub completion_bytes: usize,
    pub output_frames: usize,
    pub output_bytes: usize,
    pub active_tags: usize,
    pub fids: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FidState {
    Reserved,
    AuthFile,
    Unopened,
    Opened,
    Retiring,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FidInfo {
    pub state: FidState,
    pub qid: Option<Qid>,
    pub iounit: u32,
    pub busy: bool,
    pub active_uses: usize,
}

impl core::fmt::Display for AdmissionError {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(formatter, "{self:?}")
    }
}
impl core::error::Error for AdmissionError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Output(error) => Some(error),
            _ => None,
        }
    }
}
impl core::fmt::Display for ProtocolError {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(formatter, "{self:?}")
    }
}
impl core::error::Error for ProtocolError {}
