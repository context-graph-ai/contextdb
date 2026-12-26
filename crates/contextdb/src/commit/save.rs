//! Writes a commit to the disk.

use super::*;
use crate::store::DiskMeasurement;

impl OpenStore {
    /// Writes the commit to `data` with `to_store`, with the limits it changes in force around
    /// it, and puts them in force for good once it is written.
    ///
    /// A raised disk limit is in force for this writer during its own commit, so a store that is
    /// full at the saved limit can still save the raise. Other programs see it only once it is
    /// saved. If even the raised limit leaves no room, the refusal says so and clears the
    /// write's missing pages, so no saved event is deleted just to raise the limit. A lower
    /// memory limit holds the memory in use while it commits.
    pub(super) fn write_to_store(
        &self,
        staged: &mut Staged,
        to_store: ToStore,
    ) -> Result<StoreCommit> {
        let limits = settings::use_new_limits_during_save(self, staged)?;
        let mut written = to_store(self, &mut staged.changes);
        if staged.raised_disk_limit.is_some()
            && matches!(written, Err(Error::DiskLimitExceeded { .. }))
        {
            staged.changes.missing_pages = None;
            written = written.map_err(settings::explain_refused_raise);
        }
        let written = written?;
        limits.put_in_force(self, staged);
        Ok(written)
    }

    /// Writes the commit's changes to the store.
    pub(super) fn commit_to_store(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let commit = self.store.commit(changes)?;
        Ok(StoreCommit { commit, disk: None })
    }

    /// Writes the commit's changes to the store and measures the folder's bytes and the disk's
    /// free bytes around it, while no reader can start.
    pub(super) fn commit_measuring_disk(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let base = changes.base();
        let (before, gate) = match self.store.reconcile_room()? {
            Some((used, gate)) => (used, Some(gate)),
            None => (base.folder_bytes()?, None),
        };
        let free = base.free_bytes()?;
        let mut written = self.commit_to_store(changes)?;
        let used_bytes = self.store.room_atomic().unwrap_or(before);
        drop(gate);
        let free_bytes = free.saturating_sub(used_bytes.saturating_sub(before));
        written.disk = Some(DiskMeasurement {
            used_bytes,
            free_bytes,
        });
        Ok(written)
    }
}

/// How a commit's changes go to the store: `OpenStore::commit_to_store`, or
/// `OpenStore::commit_measuring_disk` when the disk it leaves is asked for.
pub(super) type ToStore = fn(&OpenStore, &mut ChangeSet) -> Result<StoreCommit>;

/// A commit written to the store, and the disk measured around it when that was asked for.
pub(super) struct StoreCommit {
    pub(super) commit: TxId,
    pub(super) disk: Option<DiskMeasurement>,
}
