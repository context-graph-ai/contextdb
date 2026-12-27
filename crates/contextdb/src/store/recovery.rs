use super::{Store, failure};
use crate::types::{Ceiling, Result};

/// Recovery's own disk reserve, applied only during active recovery under a finite disk limit
/// and separate from the spill write reserve in `store/disk_usage.rs`:
/// `min(limit, max(limit / 100, 64 MiB))`. `RECOVERY_FREE_MIN` (4 KiB) is the admission check,
/// and `RECOVERY_PROBE_PAGES` (16) is a probe budget with no guarantee that freed pages are found.
const RECOVERY_RESERVE_DIVISOR: u64 = 100;
const RECOVERY_RESERVE_MIN: u64 = 64 * crate::types::MIB;
const RECOVERY_FREE_MIN: u64 = 4 * crate::types::KIB;
const RECOVERY_PROBE_PAGES: usize = 16;

/// What the store takes of its disk, for the row of `SHOW DISK_LIMIT`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskMeasurement {
    /// The bytes of `data` and of the temporary files in `spill/`.
    pub(crate) file_bytes: u64,
    /// Those of them in empty pages of `data`, which a write fills before `data` grows, and the
    /// bytes free on its disk; `None` where nobody can count the empty pages.
    pub(crate) empty_and_free: Option<(u64, u64)>,
}

/// The bytes `data` uses and the disk limit, in bytes, it is held to: a write waits for room
/// only under a limit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DiskUsage {
    pub(crate) used_bytes: u64,
    pub(crate) limit_bytes: u64,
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

impl DiskState {
    /// Whether no page of room is left under the limit.
    pub(crate) fn is_full(&self) -> bool {
        let left = (self.limit.bytes()).map(|limit| limit.saturating_sub(self.used_bytes));
        left.is_some_and(|left| left < 4096)
    }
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
        (self.data().recovery_step(allowance))
            .map_err(|e| failure::failed(&self.held.folder, "recovery", e))
    }

    pub(crate) fn recovery_state(&self) -> Result<DiskState> {
        let (finding, used_bytes, limit) = (self.data().recovery_state())
            .map_err(|e| failure::failed(&self.held.folder, "recovery", e))?;
        Ok(DiskState {
            finding,
            used_bytes,
            limit: super::disk_usage::ceiling(limit),
        })
    }

    /// Measures the room a write has under the disk limit, against a target of `pages` pages.
    /// It is asked under the commit lock, so nothing else of this process grows `data`.
    ///
    /// The folder is counted again first when its count is not the length of `data`, and the
    /// storage library's limit is taken from it. The pages a write can take are the growth left
    /// under the limit, the free pages, and the pages earlier commits freed that no reader holds.
    /// While recovery is still finding free pages, no write is counted as below its target.
    pub(crate) fn measure_write_room(&self, pages: u64) -> Result<DiskRoom> {
        let counted = self.recount_if_data_length_differs();
        self.refresh_data_size_limit()?;
        let DiskState {
            finding,
            used_bytes: bytes,
            limit,
        } = self.recovery_state()?;
        let room_enough = DiskRoom {
            wait_usage: None,
            below_target: false,
        };
        let Ceiling::Bytes(limit) = limit else {
            return Ok(room_enough);
        };
        // Recovery borrows only from the declared disk; a small limit is all reserve.
        let reserve = match finding {
            Some(_) => limit.min((limit / RECOVERY_RESERVE_DIVISOR).max(RECOVERY_RESERVE_MIN)),
            None => 0,
        };
        let room = limit.saturating_sub(reserve).saturating_sub(bytes);
        if room >= RECOVERY_FREE_MIN.max(pages * super::PAGE_BYTES) {
            return Ok(room_enough);
        }
        // A write first releases freed pages no reader holds, probing up to 16 pages for them.
        let (free, _, waiting, ..) =
            self.compaction(|t| Ok(t.compaction_space(&mut { RECOVERY_PROBE_PAGES })?))?;
        let wait = room < RECOVERY_FREE_MIN && (finding.is_some() || free + waiting == 0);
        let below = finding.is_none() && room / super::PAGE_BYTES + free + waiting < pages;
        if wait || below {
            // Nothing waits, goes or is refused for a count that could not be made.
            counted?;
        }
        let usage = DiskUsage {
            used_bytes: bytes,
            limit_bytes: limit,
        };
        Ok(DiskRoom {
            wait_usage: wait.then_some(usage),
            below_target: below,
        })
    }
}
