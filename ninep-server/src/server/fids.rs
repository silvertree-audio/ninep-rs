use super::*;
impl<B: Backend> ServerCore<B> {
    pub(super) fn binding(&self, fid: u32) -> Option<Binding> {
        self.bindings.get(&fid).map(|id| Binding {
            fid,
            incarnation: *id,
        })
    }
    pub(super) fn current(&self, binding: Binding) -> bool {
        self.binding(binding.fid) == Some(binding)
    }
    pub(super) fn reserve_fid(&mut self, fid: u32, id: u64) -> Result<Binding, &'static str> {
        if fid == u32::MAX {
            return Err("invalid fid");
        }
        if self.fids.len()
            + self.retired_fids.len()
            + self.deferred.iter().filter(|d| d.retired).count()
            >= self.limits.fid_slots
        {
            return Err("fid capacity exhausted");
        }
        self.fids.reserve(fid).map_err(|_| "fid unavailable")?;
        self.bindings.insert(fid, id);
        Ok(Binding {
            fid,
            incarnation: id,
        })
    }
    pub(super) fn release_reserved(&mut self, binding: Binding) {
        if self.current(binding) && self.fids.get(binding.fid).is_none() {
            self.fids.remove(binding.fid);
            self.bindings.remove(&binding.fid);
        }
    }
    pub(super) fn clear_busy(&mut self, binding: Binding) {
        if self.current(binding)
            && let Some(e) = self.fids.get_mut(binding.fid)
        {
            e.busy = false;
        }
    }
    fn borrowed(&self, binding: Binding) -> bool {
        self.operations
            .iter()
            .any(|o| o.pending.is_some() && o.references.contains(&Some(binding)))
    }
    pub(super) fn retire_fid(&mut self, binding: Binding, defer: bool) -> Result<(), CloseReason> {
        if !self.current(binding) {
            return Ok(());
        }
        let borrowed = self.borrowed(binding);
        if borrowed && self.retired_fids.try_reserve(1).is_err() {
            return self.fail(CloseReason::Capacity);
        }
        self.bindings.remove(&binding.fid);
        if let Some(entry) = self.fids.remove(binding.fid) {
            if borrowed {
                self.retired_fids.push(Retired {
                    binding,
                    value: entry.value,
                });
            } else {
                self.dispose(entry.value, defer);
            }
        }
        Ok(())
    }
    pub(super) fn cleanup_retired(&mut self, defer: bool) {
        let mut index = 0;
        while index < self.retired_fids.len() {
            if self.borrowed(self.retired_fids[index].binding) {
                index += 1;
                continue;
            }
            let retired = self.retired_fids.swap_remove(index);
            if defer {
                self.deferred.push_back(Deferred {
                    value: retired.value,
                    retired: true,
                });
            } else {
                self.backend.close_fid(retired.value);
            }
        }
    }
}
