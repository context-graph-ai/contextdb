//! The calls into the storage library that pack `data`: one step at a time, each a commit of its own.

use super::{Store, Stored, failure, locked};
use crate::types::Result;

/// One compaction step's page allowance: each page read and each page written takes one, and
/// the first block the step moves is moved whatever its size.
const COMPACTION_PAGES: usize = 256;

/// A compaction step's room: its page allowance, counted at 256 bytes a page, and 8 bytes for
/// each page address the release before it stages.
pub(crate) const COMPACTION_ROOM: u64 =
    COMPACTION_PAGES as u64 * 256 + redb::RELEASE_PAGES as u64 * 8;

/// Whether one look at `data` finds a live reader holding back freed pages.
pub(super) fn readers_hold(data: &redb::Database) -> Stored<bool> {
    Ok(data.begin_write()?.readers_hold_freed_pages()?)
}

/// What one compaction step did: pages moved and written, and whether the pass ended.
pub(crate) struct Compacted {
    pub(crate) moved: u64,
    pub(crate) written: u64,
    pub(crate) ended: bool,
    pub(crate) walked: bool,
}

impl Store {
    pub(crate) fn compaction_position(&self) -> Result<Option<Vec<u8>>> {
        self.compaction(|t| Ok(t.compaction_position(false)?.0))
    }

    /// The fewest free pages a commit since the last call left itself, taken.
    pub(crate) fn surplus(&self) -> Option<u64> {
        locked(&self.surplus).take()
    }

    /// One step of the pass that packs the file, in a commit of its own, after the release of
    /// what is due: it ends the pass when free pages are fewer than `stop`, and with `k`
    /// above zero it takes the `k`-th page that has a lower place alone. A step refused for room
    /// has failed, and the pass keeps its last stored place. Also says whether the step had
    /// chosen a page to move, and the pages a refused step read.
    pub(crate) fn compaction_step(&self, stop: u64, k: u32) -> (Result<Compacted>, bool, u64) {
        let (data, mut selected, mut read) = (self.data(), false, 0);
        let mut step = || -> Stored<_> {
            self.refresh_data_size_limit()?;
            let mut write = data.begin_write()?;
            let (from, moved) = write.compaction_position(false)?;
            let at = from.as_deref();
            let (step, _) = write.compact_pages_choosing(
                COMPACTION_PAGES,
                at,
                stop,
                k as usize,
                &mut selected,
            )?;
            read = step.read;
            // The moved bit resets when the next walk begins.
            let walked = (moved || step.moved > 0) && !write.compaction_position(false)?.1;
            write.prepare_compaction_commit()?;
            write.commit()?;
            Ok(Compacted {
                moved: step.moved,
                written: step.written,
                ended: step.ended,
                walked,
            })
        };
        let step = step().map_err(|e| failure::failed(&self.held.folder, "compaction", e));
        (step, selected, read)
    }

    /// The release mark: the last committed id and the oldest reader clamped to it.
    pub(crate) fn compaction_mark(&self) -> Result<(u64, u64)> {
        self.compaction(|t| Ok(t.compaction_mark()?))
    }

    /// Whether one look finds a live reader holding back freed pages.
    pub(crate) fn readers_hold(&self) -> Result<bool> {
        self.refresh_data_size_limit()?;
        readers_hold(self.data()).map_err(|e| failure::failed(&self.held.folder, "readers_hold", e))
    }

    /// With no disk limit, a commit of nothing under the commit lock, so a later transaction
    /// takes the pages the last commit freed; the commit number stays.
    pub(crate) fn commit_to_reclaim_freed_pages(&self) -> Result<()> {
        self.refresh_data_size_limit()?;
        let release = super::write::release_freed(self.data());
        release.map_err(|e| failure::failed(&self.held.folder, "release", e))
    }

    /// Gives back the freed pages that nobody reads any more, 16 MiB in a commit, until the next
    /// write finds `pages` or a commit gave nothing back. Under a disk limit that write gives
    /// back the last 16 MiB itself.
    pub(crate) fn reclaim_freed_pages(&self, pages: u64) {
        let mut last = None;
        // Where a commit finds no room itself, the write that asked is refused.
        while let Ok((free, waiting)) = self.reclaimable_pages()
            && waiting > 0
            && Some(free) > last
            && free + redb::RELEASE_PAGES as u64 <= pages
            && self.commit_to_reclaim_freed_pages().is_ok()
        {
            last = Some(free);
        }
    }

    /// Free pages, and the freed pages that wait for release and no reader holds, counted until
    /// they are as many as the last commit freed.
    pub(crate) fn reclaimable_pages(&self) -> Result<(u64, u64)> {
        let (free, _, waiting, ..) = self.compaction(|t| Ok(t.compaction_space(&mut { 16 })?))?;
        Ok((free, waiting))
    }

    /// The bytes of the pages of `data` that the next write fills before the file grows: the free
    /// ones, and the freed ones it releases as it begins, which are at the least `RELEASE_PAGES`
    /// less one entry of their list, 400 pages. `None` while a write is taking them.
    pub(crate) fn empty_bytes(&self) -> Result<Option<u64>> {
        let count = || -> Stored<Option<u64>> {
            let write = match self.data().try_begin_write() {
                Err(redb::TransactionError::WouldBlock) => return Ok(None),
                write => write?,
            };
            let (free, _, waiting, ..) = write.compaction_space(&mut { 16 })?;
            let pages = free + waiting.min(redb::RELEASE_PAGES as u64 - 400);
            Ok(Some(pages * super::PAGE_BYTES))
        };
        count().map_err(|e| failure::failed(&self.held.folder, "read", e))
    }

    pub(crate) fn compaction_state(&self) -> Result<(u64, u64, u64, bool)> {
        self.compaction(|t| Ok(t.compaction_state()?))
    }

    pub(super) fn compaction<T>(
        &self,
        f: impl FnOnce(&redb::WriteTransaction) -> Stored<T>,
    ) -> Result<T> {
        self.refresh_data_size_limit()?;
        let space = || -> Stored<_> { f(&self.data().begin_write()?) };
        space().map_err(|e| failure::failed(&self.held.folder, "compaction", e))
    }
}
