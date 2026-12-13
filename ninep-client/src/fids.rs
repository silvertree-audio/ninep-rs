use super::*;
use ninep_wire::Qid;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Auth,
    Unopened,
    Opened,
}
struct Live {
    kind: Kind,
    qid: Qid,
    iounit: u32,
}
pub(super) struct FidEntry {
    live: Option<Live>,
    busy: Option<RequestId>,
    users: usize,
    retiring: bool,
}
impl FidEntry {
    pub(super) fn info(&self) -> FidInfo {
        let state = if self.retiring {
            FidState::Retiring
        } else {
            match self.live.as_ref().map(|live| live.kind) {
                None => FidState::Reserved,
                Some(Kind::Auth) => FidState::AuthFile,
                Some(Kind::Unopened) => FidState::Unopened,
                Some(Kind::Opened) => FidState::Opened,
            }
        };
        FidInfo {
            state,
            qid: self.live.as_ref().map(|live| live.qid.clone()),
            iounit: self.live.as_ref().map_or(0, |live| live.iounit),
            busy: self.busy.is_some(),
            active_uses: self.users,
        }
    }
}
pub(super) enum Plan {
    Auth {
        fid: u32,
    },
    Attach {
        fid: u32,
        auth: Option<u32>,
    },
    Walk {
        source: u32,
        target: u32,
        names: usize,
        qid: Qid,
    },
    Open {
        fid: u32,
    },
    Retire {
        fid: u32,
    },
    Shared {
        fid: u32,
    },
}
impl ClientCore {
    fn new_fid(&self, fid: u32) -> Result<(), AdmissionError> {
        if fid == ninep_wire::NOFID {
            return Err(AdmissionError::InvalidRequest);
        }
        if self.fids.contains_key(&fid) {
            return Err(AdmissionError::FidInUse);
        }
        self.fids
            .len()
            .checked_add(1)
            .filter(|count| *count <= self.limits.fid_slots)
            .ok_or(AdmissionError::Capacity(Capacity::Fids))?;
        Ok(())
    }
    fn available(&self, fid: u32, exclusive: bool) -> Result<&Live, AdmissionError> {
        let entry = self.fids.get(&fid).ok_or(AdmissionError::UnknownFid)?;
        let live = entry.live.as_ref().ok_or(AdmissionError::FidBusy)?;
        if entry.busy.is_some() || entry.retiring || (exclusive && entry.users != 0) {
            return Err(AdmissionError::FidBusy);
        }
        entry
            .users
            .checked_add(1)
            .ok_or(AdmissionError::Capacity(Capacity::Regular))?;
        Ok(live)
    }
    pub(super) fn prepare_fids(&self, request: &Request) -> Result<Plan, AdmissionError> {
        match request {
            Request::Auth { afid, .. } => {
                self.new_fid(*afid)?;
                Ok(Plan::Auth { fid: *afid })
            }
            Request::Attach { fid, afid, .. } => {
                self.new_fid(*fid)?;
                let auth = if *afid == ninep_wire::NOFID {
                    None
                } else {
                    if self.available(*afid, false)?.kind != Kind::Auth {
                        return Err(AdmissionError::InvalidFidState);
                    }
                    Some(*afid)
                };
                Ok(Plan::Attach { fid: *fid, auth })
            }
            Request::Walk { fid, newfid, names } => {
                let live = self.available(*fid, fid == newfid)?;
                if live.kind != Kind::Unopened {
                    return Err(AdmissionError::InvalidFidState);
                }
                if fid != newfid {
                    self.new_fid(*newfid)?;
                }
                Ok(Plan::Walk {
                    source: *fid,
                    target: *newfid,
                    names: names.len(),
                    qid: live.qid.clone(),
                })
            }
            Request::Open { fid, .. } | Request::Create { fid, .. } => {
                if self.available(*fid, true)?.kind != Kind::Unopened {
                    return Err(AdmissionError::InvalidFidState);
                }
                Ok(Plan::Open { fid: *fid })
            }
            Request::Clunk { fid } | Request::Remove { fid } => {
                self.available(*fid, true)?;
                Ok(Plan::Retire { fid: *fid })
            }
            Request::Read { fid, count, .. } => {
                let live = self.available(*fid, false)?;
                if live.kind == Kind::Unopened {
                    return Err(AdmissionError::InvalidFidState);
                }
                if live.iounit != 0 && *count > live.iounit {
                    return Err(AdmissionError::Iounit);
                }
                Ok(Plan::Shared { fid: *fid })
            }
            Request::Write { fid, data, .. } => {
                let live = self.available(*fid, false)?;
                if live.kind == Kind::Unopened {
                    return Err(AdmissionError::InvalidFidState);
                }
                if live.iounit != 0
                    && data.len() > usize::try_from(live.iounit).expect("u32 transfer count")
                {
                    return Err(AdmissionError::Iounit);
                }
                Ok(Plan::Shared { fid: *fid })
            }
            Request::Stat { fid } | Request::Wstat { fid, .. } => {
                self.available(*fid, false)?;
                Ok(Plan::Shared { fid: *fid })
            }
            _ => Err(AdmissionError::UnsupportedRequest),
        }
    }
    fn share(&mut self, fid: u32) {
        let entry = self.fids.get_mut(&fid).expect("reserved fid use");
        entry.users = entry.users.checked_add(1).expect("bounded fid uses");
    }
    fn unshare(&mut self, fid: u32) {
        let entry = self.fids.get_mut(&fid).expect("held fid use");
        entry.users = entry.users.checked_sub(1).expect("released fid use once");
    }
    fn reserve_new(&mut self, fid: u32, id: RequestId) {
        self.fids.insert(
            fid,
            FidEntry {
                live: None,
                busy: Some(id),
                users: 0,
                retiring: false,
            },
        );
    }
    fn exclusive(&mut self, fid: u32, id: RequestId, retiring: bool) {
        let entry = self.fids.get_mut(&fid).expect("held identity");
        entry.busy = Some(id);
        entry.retiring = retiring;
    }
    pub(super) fn reserve_fids(&mut self, plan: &Plan, id: RequestId) {
        match *plan {
            Plan::Auth { fid } => self.reserve_new(fid, id),
            Plan::Attach { fid, auth } => {
                if let Some(auth) = auth {
                    self.share(auth);
                }
                self.reserve_new(fid, id);
            }
            Plan::Walk { source, target, .. } if source != target => {
                self.share(source);
                self.reserve_new(target, id);
            }
            Plan::Walk { source, .. } => self.exclusive(source, id, false),
            Plan::Open { fid } => self.exclusive(fid, id, false),
            Plan::Retire { fid } => self.exclusive(fid, id, true),
            Plan::Shared { fid } => self.share(fid),
        }
    }
    fn install(&mut self, fid: u32, kind: Kind, qid: Qid, iounit: u32) {
        self.fids.insert(
            fid,
            FidEntry {
                live: Some(Live { kind, qid, iounit }),
                busy: None,
                users: 0,
                retiring: false,
            },
        );
    }
    fn release_exclusive(&mut self, fid: u32) {
        let entry = self.fids.get_mut(&fid).expect("held exclusive identity");
        entry.busy = None;
        entry.retiring = false;
    }
    pub(super) fn finish_fids(&mut self, plan: &Plan, reply: Option<&Reply>) {
        match plan {
            Plan::Auth { fid } => match reply {
                Some(Reply::Auth { aqid }) => self.install(*fid, Kind::Auth, aqid.clone(), 0),
                _ => {
                    self.fids.remove(fid);
                }
            },
            Plan::Attach { fid, auth } => {
                if let Some(auth) = auth {
                    self.unshare(*auth);
                }
                match reply {
                    Some(Reply::Attach { qid }) => {
                        self.install(*fid, Kind::Unopened, qid.clone(), 0)
                    }
                    _ => {
                        self.fids.remove(fid);
                    }
                }
            }
            Plan::Walk {
                source,
                target,
                names,
                qid,
            } => {
                let full = match reply {
                    Some(Reply::Walk { qids }) if qids.len() == *names => {
                        Some(qids.last().unwrap_or(qid).clone())
                    }
                    _ => None,
                };
                if source == target {
                    if let Some(qid) = full {
                        self.install(*target, Kind::Unopened, qid, 0);
                    } else {
                        self.release_exclusive(*source);
                    }
                } else {
                    self.unshare(*source);
                    if let Some(qid) = full {
                        self.install(*target, Kind::Unopened, qid, 0);
                    } else {
                        self.fids.remove(target);
                    }
                }
            }
            Plan::Open { fid } => match reply {
                Some(Reply::Open { qid, iounit } | Reply::Create { qid, iounit }) => {
                    self.install(*fid, Kind::Opened, qid.clone(), *iounit)
                }
                _ => self.release_exclusive(*fid),
            },
            Plan::Retire { fid } => {
                if reply.is_some() {
                    self.fids.remove(fid);
                } else {
                    self.release_exclusive(*fid);
                }
            }
            Plan::Shared { fid } => self.unshare(*fid),
        }
    }
}
