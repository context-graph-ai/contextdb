use super::{Store, disk};
use crate::types::Result;

impl Store {
    pub(crate) fn recovery_step(&self, allowance: usize) -> Result<u64> {
        (self.data.recovery_step(allowance))
            .map_err(|e| disk::failed(&self.held.folder, "recovery", e))
    }

    pub(crate) fn recovery_state(&self) -> Result<(Option<u64>, u64, u64)> {
        (self.data.recovery_state()).map_err(|e| disk::failed(&self.held.folder, "recovery", e))
    }

    pub(crate) fn recovery_wait(&self) -> Result<Option<(u64, u64)>> {
        let (finding, bytes, limit) = self.recovery_state()?;
        // Recovery borrows only from the declared disk; a small limit is all reserve.
        let reserve = if finding.is_some() && limit != u64::MAX {
            limit.min((limit / 100).max(64 << 20))
        } else {
            0
        };
        if limit.saturating_sub(reserve).saturating_sub(bytes) >= 4096 {
            return Ok(None);
        }
        let free = self.compaction_state()?.0;
        Ok((finding.is_some() || free == 0).then_some((bytes, limit)))
    }

    pub(crate) fn disk_limit(&self, limit: Option<u64>) {
        self.data.set_file_size_limit(limit);
    }
}
