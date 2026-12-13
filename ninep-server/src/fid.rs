use alloc::collections::BTreeMap;
use ninep_wire::Qid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FidState {
    Auth,
    Unopened,
    Opened,
}
pub struct FidEntry<F> {
    pub value: F,
    pub state: FidState,
    pub qid: Qid,
    pub iounit: u32,
    pub busy: bool,
    pub mode: u8,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FidError {
    InvalidLimit,
    InUse,
    Missing,
    Full,
    NotReserved,
    AllocationFailed,
}
/// Raw wire fid table. Caller-supplied u32 identities are not generation handles.
pub struct FidTable<F> {
    limit: usize,
    entries: BTreeMap<u32, Option<FidEntry<F>>>,
}
impl<F> FidTable<F> {
    pub fn new(limit: usize) -> Result<Self, FidError> {
        if limit == 0
            || limit > u32::MAX as usize
            || limit
                > isize::MAX as usize / core::mem::size_of::<(u32, Option<FidEntry<F>>)>().max(1)
        {
            return Err(FidError::InvalidLimit);
        }
        Ok(Self {
            limit,
            entries: BTreeMap::new(),
        })
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn reserve(&mut self, fid: u32) -> Result<(), FidError> {
        if self.entries.contains_key(&fid) {
            return Err(FidError::InUse);
        }
        if self.entries.len() >= self.limit {
            return Err(FidError::Full);
        }
        self.entries.insert(fid, None);
        Ok(())
    }
    pub fn install_reserved(
        &mut self,
        fid: u32,
        entry: FidEntry<F>,
    ) -> Result<(), (FidError, FidEntry<F>)> {
        match self.entries.get_mut(&fid) {
            Some(slot @ None) => {
                *slot = Some(entry);
                Ok(())
            }
            _ => Err((FidError::NotReserved, entry)),
        }
    }
    pub fn get(&self, fid: u32) -> Option<&FidEntry<F>> {
        self.entries.get(&fid)?.as_ref()
    }
    pub fn get_mut(&mut self, fid: u32) -> Option<&mut FidEntry<F>> {
        self.entries.get_mut(&fid)?.as_mut()
    }
    pub fn replace(
        &mut self,
        fid: u32,
        entry: FidEntry<F>,
    ) -> Result<FidEntry<F>, (FidError, FidEntry<F>)> {
        match self.get_mut(fid) {
            Some(old) => Ok(core::mem::replace(old, entry)),
            None => Err((FidError::Missing, entry)),
        }
    }
    pub fn remove(&mut self, fid: u32) -> Option<FidEntry<F>> {
        self.entries.remove(&fid).flatten()
    }
    pub fn drain(&mut self) -> impl Iterator<Item = FidEntry<F>> {
        core::mem::take(&mut self.entries).into_values().flatten()
    }
}
