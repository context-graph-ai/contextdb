//! The store's disk limit: `SET DISK_LIMIT 2G`. The limit and the count of used bytes belong to
//! the store: there is one of each, whoever has the store open. `disk_usage` holds them,
//! and every program that has the store open maps that one page.
//!
//! Picture the files as one bar that grows to the right. A line is drawn at the limit, and further
//! out is a wall where the disk runs out of free space. `used` is the bar's length and `limit` the
//! line.
//!
//! - **Growing.** The storage library never writes past the end of a file: when it needs more
//!   room, it asks for the file to be made longer first. That growth is added to `used` and
//!   checked against the limit, and a growth past the line is refused with `DiskLimitExceeded`.
//!   If the limit allows it but the disk itself has no room, the operating system refuses, the
//!   file is cut back to its old length, and the refusal is `DiskFull`. Either way the commit
//!   that needed the room fails, committed data is intact, and the handle stays usable.
//! - **Reusing.** Pages freed by deletes and updates are reused inside the file, once no reader
//!   still needs them, before the file grows; so a store at its limit still takes writes that
//!   fit in freed pages.
//! - **Looking.** `SHOW DISK_LIMIT` reports three numbers: the limit (or `unlimited`), `used`
//!   (the sizes of `data` and the stores in `spill/`, measured, so a dead program's count never
//!   shows), and the room left:
//!   the smaller of `limit - used` and the free space on the disk the file is on; with no
//!   limit, the disk's free space.
//! - **Writes before spills.** The last tenth of a limit, at most 16 MiB ([`write_reserve`]), is
//!   kept for `data`: a store in `spill/` maps `disk_usage` marked as one, and its growth is
//!   refused with `DiskLimitExceeded` short of that reserve, while `data` may grow to the limit
//!   itself. So a statement refused for the disk still leaves a commit room. With no limit there is
//!   no reserve.
//! - **Reads give way.** When a write finds too little left, or the machine's disk was full for it,
//!   the stores of reads in `spill/` are cut to nothing and their bytes given back, under the lock
//!   on `readers/` held alone. The next step of such a read is refused with `ReadEndedForWrite`. It
//!   is refused too when that lock could not be had in time: the read is told, its store stays.
//!   The store of a statement that writes says so in its `lock` file and stays. It happens before
//!   a write begins or once a refused one is rolled back, never as `data` grows: see
//!   `commit::disk_control`.
//! - **Raising the limit.** The new limit is saved by a commit, under the commit lock, which no
//!   other commit shares. Once plug-ins have accepted that commit, a higher limit is put in force
//!   for the writer's own growth of `data` alone, never on the page of `disk_usage`, so a store
//!   full at the old limit can still write the row that saves the new one, with nothing deleted.
//!   Only a commit that succeeds puts the new limit on the page; the writer's own raise is taken
//!   away before it lets the commit lock go, whether the commit succeeded or not. Readers and
//!   stores in `spill/` never use room the saved limit does not give, and a writer that dies
//!   mid-commit leaves the saved limit on the page.
//! - **Lowering the limit.** A lower limit is saved by a commit made under the old one and drawn
//!   only once that commit has succeeded. A line below the file's current size is allowed: the
//!   file keeps its size and stops growing.
//!
//! `SET DISK_LIMIT` answers with the same row `SHOW DISK_LIMIT` gives.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};

use super::file_lock::Locked;
use super::spill::{Sweep, sweep};
use super::{Store, failure};
use crate::system::{self, Folder, Opening};
use crate::types::{Ceiling, Error, Result};

/// The folder's two numbers on the one page of `disk_usage`, which every program that opens the
/// store maps: `used`, the bytes `data` and the temporary files in `spill/` hold together, and
/// `limit`, the disk limit in force. Every growth of a file in the folder is asked of them first.
/// `disk_usage` is opened in the store's folder and never through a link, and it is never made
/// shorter. The writer's own mapping also holds a higher limit for its growth alone, never on the
/// page, while the commit that saves that limit runs; 0 for none. A mapping for a store in `spill/`
/// is marked, and grows short of the write reserve.
pub(super) struct SharedDiskUsage(system::SharedPage, AtomicU64, bool);

/// Cap on the disk headroom reserved exclusively for `data` commits (16 MiB) and share of a
/// finite disk limit reserved (one tenth). Guesstimate: temporary files in `spill/` stop below this
/// reserve so ordinary commits have a cushion (not a guarantee that any given next commit fits).
/// Also referenced by `spill::StatementSpill::ample_room` for early streaming-write spills.
/// TODO:user-knobs a write-heavy store may want to keep more space available for commits while
/// queries spill (e.g. single commits larger than 16 MiB under a tight disk limit).
pub(super) const WRITE_RESERVE_CAP: u64 = 16 * crate::types::MIB;
const WRITE_RESERVE_DIVISOR: u64 = 10;

/// The part of a disk limit only `data` grows into, so a commit still has room when stores in
/// `spill/` have taken the rest: a tenth of the limit, at most 16 MiB; none with no limit.
pub(super) fn write_reserve(limit: u64) -> u64 {
    match limit {
        u64::MAX => 0,
        limit => (limit / WRITE_RESERVE_DIVISOR).min(WRITE_RESERVE_CAP),
    }
}

/// The limit a page or the storage library encodes, where `u64::MAX` is none.
pub(super) fn ceiling(encoded: u64) -> Ceiling {
    match encoded {
        u64::MAX => Ceiling::Unlimited,
        bytes => Ceiling::Bytes(bytes),
    }
}

/// Where each number is on the page: a mark, written last, that says the numbers were counted;
/// the limit, `u64::MAX` for none; the bytes used; and, while a `PURGE` is being saved, the newest
/// moment before it, 0 for none. A writer that died then leaves it for the next open.
const COUNTED: usize = 0;
const LIMIT: usize = 1;
const USED: usize = 2;
const BEFORE_PURGE: usize = 3;
const MARK: u64 = u64::from_le_bytes(*b"counted1");

impl SharedDiskUsage {
    /// Clears the mark of a `disk_usage` there is, as a writer takes the store, so nothing trusts a
    /// dead writer's count while the open runs; answers whether it was marked.
    pub(super) fn unmark(dir: &Folder) -> io::Result<bool> {
        let file = match system::open_in(&dir.0, "disk_usage".as_ref(), Opening::Write, true) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            file => file?,
        };
        let mut mark = [0; 8];
        let marked = file.read_exact_at(&mut mark, 0).is_ok() && u64::from_ne_bytes(mark) == MARK;
        file.write_all_at(&[0; 8], 0).map(|()| marked)
    }

    /// The page `name` a writer counts at open, holding the readers gate alone, mapped and
    /// unmarked until [`SharedDiskUsage::set_limit`]. It is made a page long by writing it, so a
    /// full disk is an error and never a fault on the mapped page.
    pub(super) fn uncounted(dir: &Folder, name: &str) -> io::Result<SharedDiskUsage> {
        let file = system::open_in(&dir.0, name.as_ref(), Opening::Kept, true)?;
        // A new page has no limit; one there keeps its limit in force until the store's own is.
        if file.metadata()?.len() < system::SharedPage::BYTES {
            let mut page = [0; system::SharedPage::BYTES as usize];
            page[LIMIT * 8..][..8].copy_from_slice(&u64::MAX.to_ne_bytes());
            file.write_all_at(&page, 0)?;
        }
        Ok(SharedDiskUsage(
            system::SharedPage::map(&file)?,
            AtomicU64::new(0),
            false,
        ))
    }

    /// Sets `used` to a count made while nothing grows the folder. Only stores, so it cannot fail.
    pub(super) fn set_used_bytes(&self, bytes: u64) {
        self.0.number(USED).store(bytes, Ordering::Release);
    }

    /// Says that a `PURGE` is being saved after the moment `before`, or with 0 that none is.
    pub(super) fn set_before_purge(&self, before: u64) {
        self.0.number(BEFORE_PURGE).store(before, Ordering::Release);
    }

    /// The moment before a `PURGE` whose writer died as it was saved, 0 for none, in the store
    /// folder open as `dir`. The caller holds the readers gate.
    pub(super) fn before_unfinished_purge(dir: &File) -> io::Result<u64> {
        let mut before = [0; 8];
        match system::open_in(dir, "disk_usage".as_ref(), Opening::Read, true) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            page => drop(page?.read_at(&mut before, BEFORE_PURGE as u64 * 8)?),
        }
        Ok(u64::from_ne_bytes(before))
    }

    /// The counted page of the store folder open as `dir`, mapped for a store in `spill/`; refused
    /// while no writer has counted it.
    pub(super) fn open_for_spill(dir: &File) -> io::Result<SharedDiskUsage> {
        let file = system::open_in(dir, "disk_usage".as_ref(), Opening::Write, true)?;
        let page = file.metadata()?.len() >= system::SharedPage::BYTES;
        let page = page.then(|| system::SharedPage::map(&file)).transpose()?;
        let page = page.filter(|page| page.number(COUNTED).load(Ordering::Acquire) == MARK);
        let page = page.ok_or_else(|| io::Error::other(Error::DiskUsageNotCounted))?;
        Ok(SharedDiskUsage(page, AtomicU64::new(0), true))
    }

    /// Adds `n` to `used`, refused for room as the storage library's own limit refuses it when
    /// that would pass the limit; a store in `spill/` is refused short of the write reserve.
    pub(super) fn take(&self, n: u64) -> io::Result<()> {
        let limit = self.in_force();
        let cap = limit - if self.2 { write_reserve(limit) } else { 0 };
        let fits = |used: u64| used.checked_add(n).filter(|total| *total <= cap);
        let used = self.0.number(USED);
        used.fetch_update(Ordering::AcqRel, Ordering::Acquire, fits)
            .map(drop)
            .map_err(|used| io::Error::other(redb::FileSizeLimit(used, limit)))
    }

    /// `used` and the limit this mapping grows under.
    pub(super) fn numbers(&self) -> (u64, Ceiling) {
        let used = self.0.number(USED).load(Ordering::Acquire);
        (used, ceiling(self.in_force()))
    }

    /// The page's limit, or this mapping's own higher one while it has one.
    fn in_force(&self) -> u64 {
        let page = self.0.number(LIMIT).load(Ordering::Acquire);
        page.max(self.1.load(Ordering::Acquire))
    }

    /// Sets this mapping's own limit, never the page's; `None` takes it away.
    pub(super) fn raise_limit(&self, limit: Option<Ceiling>) {
        let encoded = limit.map_or(0, |limit| limit.bytes().unwrap_or(u64::MAX).max(1));
        self.1.store(encoded, Ordering::Release);
    }

    pub(super) fn give_back(&self, n: u64) {
        let used = self.0.number(USED);
        let _ = used.fetch_update(Ordering::AcqRel, Ordering::Acquire, |u| {
            Some(u.saturating_sub(n))
        });
    }

    /// Puts `limit` in force for every program that grows the folder, then the mark, so no
    /// other program grows it before the store's own limit is on the page.
    pub(super) fn set_limit(&self, limit: Option<u64>) {
        self.0
            .number(LIMIT)
            .store(limit.unwrap_or(u64::MAX), Ordering::Release);
        self.0.number(COUNTED).store(MARK, Ordering::Release);
    }
}

impl Store {
    /// Puts a disk limit in force: on the folder's page, for every program that grows the
    /// folder, and in the storage library.
    pub(crate) fn put_disk_limit_in_force(&self, ceiling: crate::types::Ceiling) {
        if let Some(usage) = self.disk_usage.get() {
            usage.set_limit(ceiling.bytes());
        }
        self.refresh_data_size_limit();
    }

    /// Puts a higher disk limit in force for this writer's growth of `data` alone, never on the
    /// folder's page that other programs read, while the commit that saves it runs; `None` takes
    /// it away. Other programs, and this writer's stores in `spill/`, keep the saved limit.
    pub(crate) fn raise_disk_limit_for_commit(&self, ceiling: Option<crate::types::Ceiling>) {
        if let Some(usage) = self.disk_usage.get() {
            usage.raise_limit(ceiling);
        }
        self.refresh_data_size_limit();
    }

    /// With no step of any sort running, removes what dead sorts left and counts `used` again
    /// from the files, so a growth a dead sort asked for and never made is let go. A count it
    /// cannot make leaves the one there.
    pub(super) fn recount_if_data_length_differs(&self) {
        let Some((usage, backend)) = self.disk_usage.get().zip(self.held.backend.upgrade()) else {
            return;
        };
        if !backend.len().is_ok_and(|len| len != usage.numbers().0) {
            return;
        }
        if let Ok(gate) = self.dir.open("readers".as_ref(), Opening::Folder)
            && let Ok(Ok(alone)) = Locked::try_exclusive(&gate)
        {
            if let Ok(left) = sweep(&self.dir.0, Some(usage), Sweep::Dead(Some(&*backend)))
                && let Ok(now) = backend.len()
            {
                usage.set_used_bytes(now + left);
            }
            let _ = alone.release();
        }
    }

    /// Tells the storage library how long `data` may be now: its length and what the store has
    /// left. Also as each write begins, for what a sort in `spill/` gave back can be used again.
    pub(super) fn refresh_data_size_limit(&self) {
        let Some((used, limit)) = self.disk_usage.get().map(SharedDiskUsage::numbers) else {
            return;
        };
        let len = self
            .held
            .backend
            .upgrade()
            .and_then(|b| b.len().ok())
            .unwrap_or(used);
        let left = limit
            .bytes()
            .map(|limit| limit - used.min(limit).saturating_sub(len));
        self.data().set_file_size_limit(left);
    }

    /// The bytes counted in `disk_usage` now, or `None` before the open has counted them.
    pub(crate) fn used_bytes_counted(&self) -> Option<u64> {
        self.disk_usage.get().map(|usage| usage.numbers().0)
    }

    /// For the row of `SET DISK_LIMIT`: the bytes of `data` and `spill/`, and what keeps readers
    /// from starting. While that is held the number is exact. Waits for a reader that is starting.
    pub(crate) fn recount_bytes_on_disk(&self) -> Result<Option<(u64, impl Drop)>> {
        let (Some(usage), Some(backend)) = (self.disk_usage.get(), self.held.backend.upgrade())
        else {
            return Ok(None);
        };
        let fail = |e| failure::failed(&self.held.folder, "read", e);
        let gate = self
            .dir
            .open("readers".as_ref(), Opening::Folder)
            .map_err(fail)?;
        let alone = Locked::exclusive(gate).map_err(fail)?;
        let spill = sweep(&self.dir.0, None, Sweep::Dead(None)).map_err(fail)?;
        let data = backend.len().map_err(fail)?;
        let total = data + spill;
        usage.set_used_bytes(total);
        Ok(Some((total, alone)))
    }
}
