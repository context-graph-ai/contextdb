//! Writes a commit to the disk.

use super::*;
use crate::policy::READS_GIVE;
use crate::store::DiskMeasurement;
use crate::user_texts::DiskHelp;

/// Writes the commit to `data` with `to_store`, with the limits it changes in force around it,
/// and puts them in force for good once it is written.
///
/// A raised disk limit is in force for this writer during its own commit, so a store that is full
/// at the saved limit can still save the raise. Other programs see it only once it is saved. A
/// lower memory limit holds the memory in use while it commits.
///
/// Work held in memory is whole here: where the disk refuses it and reads give way, it is written
/// again as it is, and none of the program's code runs twice. Work written in parts is gone with
/// its storage transaction and runs again as a whole, see `Guard::run_until_it_fits`.
pub(super) fn to_disk(
    guard: &Guard<'_>,
    staged: &mut Staged,
    to_store: ToStore,
) -> Result<StoreCommit> {
    let open = guard.open;
    let limits = settings::use_new_limits_during_save(open, staged)?;
    let mut written = to_store(open, &mut staged.changes);
    for _ in READS_GIVE {
        match &written {
            Err(refused) if !staged.changes.streaming() && guard.end_reads_after(refused)? => {
                staged.changes.missing_pages = None;
                drop(staged.changes.rebase(open.last_committed_state()?.view));
                written = to_store(open, &mut staged.changes);
            }
            _ => break,
        }
    }
    if staged.raised_disk_limit.is_some()
        && let Err(Error::DiskLimitExceeded { help, .. }) = &mut written
    {
        // No saved event is deleted to make room for a higher limit.
        staged.changes.missing_pages = None;
        *help = DiskHelp::RaiseFurther;
    }
    let written = written?;
    limits.put_in_force(open, staged);
    Ok(written)
}

impl OpenStore {
    /// Writes the commit's changes to the store.
    pub(super) fn commit_to_store(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let commit = self.store.commit(changes)?;
        Ok(StoreCommit { commit, disk: None })
    }

    /// Writes the commit's changes to the store and measures the folder's bytes and the disk's
    /// free bytes around it, while no reader can start.
    pub(super) fn commit_measuring_disk(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let base = changes.base();
        let (before, gate) = match self.store.recount_bytes_on_disk()? {
            Some((used, gate)) => (used, Some(gate)),
            None => (base.folder_bytes()?, None),
        };
        let free = base.free_bytes()?;
        let mut written = self.commit_to_store(changes)?;
        let file_bytes = self.store.used_bytes_counted().unwrap_or(before);
        drop(gate);
        written.disk = Some(DiskMeasurement {
            file_bytes,
            // The commit is saved, so a count that fails is no refusal.
            empty_and_free: (self.store.empty_bytes().ok().flatten()).map(|empty| {
                (
                    empty,
                    free.saturating_sub(file_bytes.saturating_sub(before)),
                )
            }),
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
