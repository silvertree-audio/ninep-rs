//! Application-independent bounded 9P2000 client state. No IO or effect retries.
#![no_std]
extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use alloc::collections::BTreeMap;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::sync::atomic::AtomicU64;
use core::sync::atomic::Ordering;
mod api;
mod cancel;
mod fids;
mod ledger;
mod negotiation;
mod operations;
#[cfg(feature = "std")]
mod port;
mod receive;
#[cfg(test)]
mod tests;
pub use api::*;
use cancel::Cancellation;
use fids::FidEntry;
use ninep_transport::FrameId;
use ninep_transport::OutputQueue;
use ninep_transport::QueueLimits;
use ninep_wire::Packet;
use ninep_wire::Reply;
use ninep_wire::Request;
use operations::Operation;

static NEXT_CLIENT: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId {
    owner: u64,
    epoch: u64,
    sequence: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CancelId {
    owner: u64,
    epoch: u64,
    sequence: u64,
}

#[derive(Clone, Copy)]
enum Slot {
    Regular,
    Control,
}
struct Event {
    value: Completion,
    slot: Slot,
    bytes: usize,
}
struct Version {
    id: RequestId,
    offer: usize,
    reservation: usize,
    delivery: Delivery,
    written: bool,
}
#[derive(Clone, Copy)]
enum FrameOwner {
    Version,
    Request(u16),
    Cancel(u16),
}
struct Frame {
    id: FrameId,
    owner: FrameOwner,
}

pub struct ClientCore {
    limits: Limits,
    owner: u64,
    epoch: u64,
    next_sequence: Option<u64>,
    state: Status,
    msize: Option<usize>,
    closed: Option<CloseReason>,
    output: OutputQueue,
    frames: Vec<Frame>,
    version: Option<Version>,
    events: VecDeque<Event>,
    budget: Usage,
    operations: BTreeMap<u16, Operation>,
    fids: BTreeMap<u32, FidEntry>,
    cancellations: BTreeMap<u16, Cancellation>,
}
impl ClientCore {
    pub fn new(limits: Limits) -> Result<Self, AdmissionError> {
        Self::with_owner_counter(limits, &NEXT_CLIENT)
    }
    fn with_owner_counter(limits: Limits, counter: &AtomicU64) -> Result<Self, AdmissionError> {
        let total = ledger::validate_limits(limits)?;
        let mut events = VecDeque::new();
        events
            .try_reserve_exact(limits.completion_slots.min(total))
            .map_err(|_| AdmissionError::Allocation)?;
        let mut frames = Vec::new();
        frames
            .try_reserve_exact(total)
            .map_err(|_| AdmissionError::Allocation)?;
        let output = OutputQueue::new(QueueLimits {
            max_frame: limits.max_frame,
            max_frames: total,
            max_bytes: limits.output_bytes,
        })
        .map_err(AdmissionError::Output)?;
        let owner = counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .map_err(|_| AdmissionError::IdentityExhausted)?;
        Ok(Self {
            limits,
            owner,
            epoch: 0,
            next_sequence: Some(1),
            state: Status::Unversioned,
            msize: None,
            closed: None,
            output,
            frames,
            version: None,
            events,
            budget: Usage::default(),
            operations: BTreeMap::new(),
            fids: BTreeMap::new(),
            cancellations: BTreeMap::new(),
        })
    }
    pub fn front(&self) -> Option<(FrameId, &[u8])> {
        self.output.front()
    }
    pub fn written(
        &mut self,
        id: FrameId,
        count: usize,
    ) -> Result<Option<FrameId>, ninep_transport::Error> {
        let completed = self.output.written(id, count)?;
        let index = self
            .frames
            .iter()
            .position(|frame| frame.id == id)
            .expect("owned output frame");
        match self.frames[index].owner {
            FrameOwner::Version => {
                let version = self.version.as_mut().expect("unsettled version frame");
                version.delivery = Delivery::PossiblyDelivered;
                version.written = completed.is_some();
            }
            FrameOwner::Request(tag) => {
                let operation = self
                    .operations
                    .get_mut(&tag)
                    .expect("unsettled request frame");
                operation.delivery = Delivery::PossiblyDelivered;
                operation.written = completed.is_some();
            }
            FrameOwner::Cancel(tag) => {
                let cancel = self
                    .cancellations
                    .get_mut(&tag)
                    .expect("unsettled cancel frame");
                cancel.delivery = Delivery::PossiblyDelivered;
                cancel.written = completed.is_some();
            }
        }
        if completed.is_some() {
            self.frames.remove(index);
        }
        Ok(completed)
    }
    /// Nonconsuming readiness observation; does not release reserved capacity.
    pub fn has_completions(&self) -> bool {
        !self.events.is_empty()
    }
    pub fn completion(&mut self) -> Option<Completion> {
        let Event { value, slot, bytes } = self.events.pop_front()?;
        match slot {
            Slot::Regular => {
                self.budget.regular_slots = self
                    .budget
                    .regular_slots
                    .checked_sub(1)
                    .expect("regular event owner")
            }
            Slot::Control => {
                self.budget.control_slots = self
                    .budget
                    .control_slots
                    .checked_sub(1)
                    .expect("control event owner")
            }
        }
        self.budget.completion_slots = self
            .budget
            .completion_slots
            .checked_sub(1)
            .expect("event slot owner");
        self.budget.completion_bytes = self
            .budget
            .completion_bytes
            .checked_sub(bytes)
            .expect("event byte owner");
        Some(value)
    }
    pub fn disconnect(&mut self, reason: CloseReason) {
        if self.state == Status::Closed {
            return;
        }
        self.state = Status::Closed;
        self.closed = Some(reason);
        self.output.clear();
        self.frames.clear();
        if let Some(version) = self.version.take() {
            self.event(
                Completion::Failed {
                    id: version.id,
                    delivery: version.delivery,
                    reason,
                },
                Slot::Control,
                version.reservation,
                0,
            );
        }
        self.fids.clear();
        for (_, operation) in core::mem::take(&mut self.operations) {
            if !operation.completed {
                self.event(
                    Completion::Failed {
                        id: operation.id,
                        delivery: operation.delivery,
                        reason,
                    },
                    Slot::Regular,
                    operation.reservation,
                    0,
                );
            }
        }
        for (_, cancel) in core::mem::take(&mut self.cancellations) {
            self.event(
                Completion::CancelSettled {
                    id: cancel.id,
                    request: cancel.request,
                    outcome: CancelOutcome::Lost {
                        delivery: cancel.delivery,
                        reason,
                    },
                },
                Slot::Control,
                cancel.reservation,
                0,
            );
        }
    }
    pub fn status(&self) -> Status {
        self.state
    }
    pub fn negotiated_msize(&self) -> Option<usize> {
        self.msize
    }
    pub fn max_frame(&self) -> usize {
        self.msize
            .or_else(|| self.version.as_ref().map(|version| version.offer))
            .unwrap_or(self.limits.max_frame)
    }
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.closed
    }
    pub fn usage(&self) -> Usage {
        Usage {
            output_frames: self.output.len(),
            output_bytes: self.output.retained_bytes(),
            active_tags: self
                .operations
                .len()
                .checked_add(self.cancellations.len())
                .expect("bounded cancel tags")
                .checked_add(usize::from(self.version.is_some()))
                .expect("bounded tags"),
            fids: self.fids.len(),
            ..self.budget
        }
    }
    pub fn fid(&self, fid: u32) -> Option<FidInfo> {
        self.fids.get(&fid).map(FidEntry::info)
    }
    fn ready(&self) -> Result<(), AdmissionError> {
        match self.state {
            Status::Ready => Ok(()),
            Status::Closed => Err(AdmissionError::Closed),
            _ => Err(AdmissionError::NotReady),
        }
    }
}
