//! Writes a commit to the disk.

use super::*;
use crate::policy::RUNS_AGAIN;
use crate::store::{DiskMeasurement, SavedBy};
use crate::user_texts::DiskHelp;

/// Writes the commit to `data` with `to_store`, with the limits it changes in force around it,
/// and puts them in force for good once it is written.
///
/// A raised disk limit is in force for this writer during its own commit, so a store that is full
/// at the saved limit can still save the raise. Other programs see it only once it is saved. A
/// lower memory limit holds the memory in use while it commits.
///
/// Work held in memory is whole here: where the disk refuses it and something gives way, it is
/// written again as it is, and none of the program's code runs twice. Work written in parts is gone with
/// its storage transaction and runs again as a whole, see `Guard::run_until_it_fits`.
pub(super) fn to_disk(
    guard: &Guard<'_>,
    staged: &mut Staged,
    to_store: ToStore,
) -> Result<StoreCommit> {
    let open = guard.open;
    let limits = settings::use_new_limits_during_save(open, staged)?;
    let mut written = to_store(guard, staged);
    // Saved events do not give way here.
    for _ in 1..RUNS_AGAIN {
        match &written {
            Err(refused) if !staged.changes.streaming() && guard.make_way_after(refused)? => {
                staged.changes.missing_pages = None;
                drop(staged.changes.rebase(open.last_committed_state()?.view));
                written = to_store(guard, staged);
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

/// Commits, and hands on what was made ready before. Behind the commit nothing reads the disk,
/// takes memory from an account or runs the program's code until readers begin from it: a panic
/// there would leave a commit that is saved and that nobody sees.
pub(super) fn commit_to_store(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    let (open, changes) = (guard.open, &mut staged.changes);
    let saved_by = match guard.try_join_group()? {
        true => open.store.commit_in_group(changes)?,
        false => SavedBy::ThisCommit(open.store.commit(&mut *changes)?),
    };
    let commit = changes.commit_number();
    if let Some(mut announcement) = staged.announcement.take() {
        announcement.event.commit = commit;
        announcement.wake.add_dropped(changes.versions_dropped);
        locked(&open.unannounced).push(announcement);
    }
    let totals = staged.passes.take().map(|passes| passes.totals);
    let totals = totals.unwrap_or_default();
    match saved_by {
        SavedBy::ThisCommit(saved) => guard.make_visible(saved, staged.catalog.clone(), totals),
        // The next of the group counts on from them.
        SavedBy::NextCommit => ordered(&open.vector_totals).merge(totals, None),
    }
    Ok(StoreCommit { commit, disk: None })
}

/// Writes the commit's changes to the store and measures the folder's bytes and the disk's
/// free bytes around it, while no reader can start.
pub(super) fn commit_measuring_disk(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    let (store, base) = (&guard.open.store, staged.changes.base());
    let (before, gate) = match store.recount_bytes_on_disk()? {
        Some((used, gate)) => (used, Some(gate)),
        None => (base.folder_bytes()?, None),
    };
    let free = base.free_bytes()?;
    let mut written = commit_to_store(guard, staged)?;
    let file_bytes = store.used_bytes_counted().unwrap_or(before);
    drop(gate);
    written.disk = Some(DiskMeasurement {
        file_bytes,
        // The commit is saved, so a count that fails is no refusal.
        empty_and_free: (store.empty_bytes().ok().flatten()).map(|empty| {
            (
                empty,
                free.saturating_sub(file_bytes.saturating_sub(before)),
            )
        }),
    });
    Ok(written)
}

/// How a commit's changes go to the store: [`commit_to_store`], or [`commit_measuring_disk`] when
/// the disk it leaves is asked for.
pub(super) type ToStore = fn(&Guard<'_>, &mut Staged) -> Result<StoreCommit>;

/// A commit written to the store, and the disk measured around it when that was asked for.
pub(super) struct StoreCommit {
    pub(super) commit: TxId,
    pub(super) disk: Option<DiskMeasurement>,
}
