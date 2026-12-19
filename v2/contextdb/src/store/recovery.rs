use super::{Store, failure};
use super::{folder::Locked, perishable::Sweep, perishable::sweep};
use crate::system::Opening::Folder;
use crate::types::{Ceiling, Result};

/// Recovery's own disk reserve, applied only during active recovery under a finite disk limit
/// and separate from the spill write reserve in `store/folder.rs`:
/// `min(limit, max(limit / 100, 64 MiB))`. `RECOVERY_FREE_MIN` (4 KiB) is the admission check,
/// and `RECOVERY_PROBE_PAGES` (16) is a probe budget with no guarantee that freed pages are found.
const RECOVERY_RESERVE_DIVISOR: u64 = 100;
const RECOVERY_RESERVE_MIN: u64 = 64 * crate::types::MIB;
const RECOVERY_FREE_MIN: u64 = 4 * crate::types::KIB;
const RECOVERY_PROBE_PAGES: usize = 16;

/// The disk a commit left, measured while no reader could start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskMeasurement {
    /// The bytes the folder uses.
    pub(crate) used_bytes: u64,
    /// The bytes free on its disk.
    pub(crate) free_bytes: u64,
}

/// The bytes `data` uses and the disk limit it is held to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskUsage {
    pub(crate) used_bytes: u64,
    pub(crate) limit: Ceiling,
}

/// Where recovery stands and the disk `data` is held to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskState {
    /// While recovery is still finding free pages, how far it has to go.
    pub(crate) finding: Option<u64>,
    /// The bytes `data` uses.
    pub(crate) used_bytes: u64,
    /// The disk limit in force.
    pub(crate) limit: Ceiling,
}

/// The room a write has under the disk limit.
pub(crate) struct DiskRoom {
    /// The disk usage when the write must wait for maintenance to free pages; `None` when it
    /// can go ahead.
    pub(crate) wait_usage: Option<DiskUsage>,
    /// True when fewer pages than the target are free to take.
    pub(crate) below_target: bool,
}

impl Store {
    pub(crate) fn recovery_step(&self, allowance: usize) -> Result<u64> {
        (self.data.recovery_step(allowance))
            .map_err(|e| failure::failed(&self.held.folder, "recovery", e))
    }

    pub(crate) fn recovery_state(&self) -> Result<DiskState> {
        let (finding, used_bytes, limit) = (self.data.recovery_state())
            .map_err(|e| failure::failed(&self.held.folder, "recovery", e))?;
        Ok(DiskState {
            finding,
            used_bytes,
            limit: super::folder::ceiling(limit),
        })
    }

    /// Measures the room a write has under the disk limit, against a target of `pages` pages.
    /// It is asked under the writer's turn, so nothing else of this process grows `data`.
    ///
    /// The folder is counted again first when its count is not the length of `data`, and the
    /// storage library's limit is taken from it. The pages a write can take are the growth left
    /// under the limit, the free pages, and the pages earlier commits freed that no reader holds.
    /// While recovery is still finding free pages, no write is counted as below its target.
    pub(crate) fn measure_write_room(&self, pages: u64) -> Result<DiskRoom> {
        self.recount();
        self.fit();
        let DiskState {
            finding,
            used_bytes: bytes,
            limit,
        } = self.recovery_state()?;
        // Recovery borrows only from the declared disk; a small limit is all reserve.
        let room = match limit {
            Ceiling::Bytes(limit) => {
                let reserve = match finding {
                    Some(_) => {
                        limit.min((limit / RECOVERY_RESERVE_DIVISOR).max(RECOVERY_RESERVE_MIN))
                    }
                    None => 0,
                };
                limit.saturating_sub(reserve).saturating_sub(bytes)
            }
            Ceiling::Unlimited => u64::MAX,
        };
        if room >= RECOVERY_FREE_MIN.max(pages * super::PAGE_BYTES) {
            return Ok(DiskRoom {
                wait_usage: None,
                below_target: false,
            });
        }
        // A write first releases freed pages no reader holds, probing up to 16 pages for them.
        let (free, _, waiting, ..) =
            self.compaction(|t| Ok(t.compaction_space(&mut { RECOVERY_PROBE_PAGES })?))?;
        let wait = room < RECOVERY_FREE_MIN && (finding.is_some() || free + waiting == 0);
        let below = finding.is_none() && room / super::PAGE_BYTES + free + waiting < pages;
        let usage = DiskUsage {
            used_bytes: bytes,
            limit,
        };
        Ok(DiskRoom {
            wait_usage: wait.then_some(usage),
            below_target: below,
        })
    }

    /// Puts a disk limit in force: on the folder's page, for every program that grows the
    /// folder, and in the storage library.
    pub(crate) fn set_disk_ceiling(&self, ceiling: crate::types::Ceiling) {
        if let Some(room) = self.room.get() {
            room.limit(ceiling.bytes());
        }
        self.fit();
    }

    /// Puts a higher disk limit in force for this writer's growth of `data` alone, never on the
    /// folder's page that other programs read, while the commit that saves it runs; `None` takes
    /// it away. Other programs, and this writer's stores in `work/`, keep the saved limit.
    pub(crate) fn raise_disk_ceiling_for_commit(&self, ceiling: Option<crate::types::Ceiling>) {
        if let Some(room) = self.room.get() {
            room.raise(ceiling);
        }
        self.fit();
    }

    /// With no step of any sort running, removes what dead sorts left and counts `used` again
    /// from the files, so a growth a dead sort asked for and never made is let go. A count it
    /// cannot make leaves the one there.
    fn recount(&self) {
        let Some(backend) = self.held.backend.upgrade() else {
            return;
        };
        let Ok(len) = backend.len() else {
            return;
        };
        let Some(room) = self.room.get().filter(|room| room.numbers().0 != len) else {
            return;
        };
        if let Ok(gate) = self.dir.open("readers".as_ref(), Folder)
            && gate.try_lock().is_ok()
        {
            let alone = Locked::taken(&gate);
            if let Ok(left) = sweep(&self.dir.0, Some(room), Sweep::Dead(Some(&*backend)))
                && let Ok(now) = backend.len()
            {
                room.counted(now + left);
            }
            let _ = alone.release();
        }
    }

    /// Puts in the storage library, as each write begins, the length of `data` and the room the
    /// folder has left, never above the limit: bytes a sort in `work/` gave back are usable again.
    pub(super) fn fit(&self) {
        let Some((used, limit)) = self.room.get().map(super::folder::Room::numbers) else {
            return;
        };
        let len = self
            .held
            .backend
            .upgrade()
            .and_then(|b| b.len().ok())
            .unwrap_or(used);
        let left = (limit.bytes()).map(|limit| (len + limit.saturating_sub(used)).min(limit));
        self.data.set_file_size_limit(left);
    }
}
