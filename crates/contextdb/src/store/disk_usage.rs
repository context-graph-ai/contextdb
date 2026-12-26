//! The store's disk limit: `SET DISK_LIMIT 2G`. The limit and the count of used bytes belong to
//! the store: there is one of each, whoever has the store open. `disk_usage` holds both numbers,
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
//! - **Reads give way.** When a write still finds too little left, or the machine's disk is full,
//!   the stores of reads in `spill/` are cut to nothing and their bytes given back, under the lock
//!   on `readers/` held alone. The next step of such a read is refused with `ReadEndedForWrite`.
//!   The store of a statement that writes says so in its `lock` file and stays. Background jobs
//!   take nothing from a read: they wait.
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
use std::time::Duration;

use super::file_lock::Locked;
use super::spill::{Sweep, sweep};
use super::{StorageBackend, Store, failure};
use crate::system::{self, Folder, Opening};
use crate::types::{Ceiling, Error, Result};

/// The folder's two numbers on the one page of `disk_usage`, which every program that opens the
/// store maps: `used`, the bytes `data` and the temporary files in `spill/` hold together, and
/// `limit`, the disk limit in force. Every growth of a file in the folder is asked of them first.
/// `disk_usage` is opened in the store's folder and never through a link, and it is never made
/// shorter. The writer's own mapping also holds a higher limit for its growth alone, never on the
/// page, while the commit that saves that limit runs; 0 for none. A mapping for a store in `spill/`
/// has no [`Writer`], and grows short of the write reserve.
pub(super) struct SharedDiskUsage(system::SharedPage, AtomicU64, Option<Writer>);

/// The folder of the writer that maps the page, and whether the write under way takes the disk
/// that reads hold in `spill/`.
struct Writer {
    dir: Folder,
    /// How many milliseconds that write waits for a read it ends; [`TAKES_NOTHING`] for none.
    takes_from_reads: AtomicU64,
}
const TAKES_NOTHING: u64 = u64::MAX;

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
/// the limit, `u64::MAX` for none; and the bytes used.
const COUNTED: usize = 0;
const LIMIT: usize = 1;
const USED: usize = 2;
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
        let writer = Writer {
            dir: Folder(dir.0.try_clone()?, dir.1),
            takes_from_reads: TAKES_NOTHING.into(),
        };
        Ok(SharedDiskUsage(
            system::SharedPage::map(&file)?,
            AtomicU64::new(0),
            Some(writer),
        ))
    }

    /// Sets `used` to a count made while nothing grows the folder. Only stores, so it cannot fail.
    pub(super) fn set_used_bytes(&self, bytes: u64) {
        self.0.number(USED).store(bytes, Ordering::Release);
    }

    /// The counted page of the store folder open as `dir`, mapped for a store in `spill/`; refused
    /// while no writer has counted it.
    pub(super) fn open_for_spill(dir: &File) -> io::Result<SharedDiskUsage> {
        let file = system::open_in(dir, "disk_usage".as_ref(), Opening::Write, true)?;
        let page = file.metadata()?.len() >= system::SharedPage::BYTES;
        let page = page.then(|| system::SharedPage::map(&file)).transpose()?;
        let page = page.filter(|page| page.number(COUNTED).load(Ordering::Acquire) == MARK);
        let page = page.ok_or_else(|| io::Error::other(Error::DiskUsageNotCounted))?;
        Ok(SharedDiskUsage(page, AtomicU64::new(0), None))
    }

    /// Adds `n` to `used`, refused for room as the storage library's own limit refuses it when
    /// that would pass the limit; a store in `spill/` is refused short of the write reserve.
    pub(super) fn take(&self, n: u64) -> io::Result<()> {
        let limit = self.in_force();
        let reserve = self.2.as_ref().map_or_else(|| write_reserve(limit), |_| 0);
        let cap = limit - reserve;
        let fits = |used: u64| used.checked_add(n).filter(|total| *total <= cap);
        let used = self.0.number(USED);
        used.fetch_update(Ordering::AcqRel, Ordering::Acquire, fits)
            .map(drop)
            .map_err(|used| io::Error::other(redb::FileSizeLimit(used, limit)))
    }

    /// Whether the write from now on ends the reads that hold disk it needs, and how long it
    /// waits for one that is at work to let go.
    pub(super) fn take_from_reads(&self, wait: Option<Duration>) {
        if let Some(writer) = &self.2 {
            let wait = wait.map_or(TAKES_NOTHING, |wait| {
                u64::try_from(wait.as_millis())
                    .map_or(TAKES_NOTHING - 1, |ms| ms.min(TAKES_NOTHING - 1))
            });
            writer.takes_from_reads.store(wait, Ordering::Release);
        }
    }

    /// What [`SharedDiskUsage::take_from_reads`] was told, `None` when nothing may be taken.
    pub(super) fn takes_from_reads(&self) -> Option<Duration> {
        let wait = self.2.as_ref()?.takes_from_reads.load(Ordering::Acquire);
        (wait != TAKES_NOTHING).then(|| Duration::from_millis(wait))
    }

    /// Ends the reads that hold disk in `spill/`, when the write under way takes it, and says
    /// whether that gave any back. No step of a sort runs meanwhile; the next is refused.
    pub(super) fn end_reads(&self) -> io::Result<bool> {
        let takes = self.takes_from_reads().is_some();
        let Some(writer) = self.2.as_ref().filter(|_| takes) else {
            return Ok(false);
        };
        let gate = writer.dir.open("readers".as_ref(), Opening::Folder)?;
        let alone = Locked::exclusive(gate)?;
        let before = self.numbers().0;
        sweep(&writer.dir.0, Some(self), Sweep::Reads)?;
        let freed = self.numbers().0 < before;
        alone.release().map(|()| freed)
    }

    /// How long `data`, `len` bytes now, may become. When reads in `spill/` leave it less than
    /// `need` bytes to grow by, they are ended first.
    pub(super) fn longest_data(&self, len: u64, need: u64) -> Option<u64> {
        let (mut used, limit) = self.numbers();
        let limit = limit.bytes()?;
        if used > len && limit.saturating_sub(used) < need && self.end_reads().unwrap_or(false) {
            used = self.numbers().0;
        }
        Some(limit - used.min(limit).saturating_sub(len))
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

/// The disk limit of the store in `folder`, and what is free on the disk `data` is on, read once
/// for the refusal of a growth that this disk had no room for.
pub(super) fn limit_and_free_bytes(folder: &std::path::Path) -> io::Result<(Option<u64>, u64)> {
    let dir = File::open(folder)?;
    // A link may lead from `data` to another disk.
    let data = system::open_in(&dir, "data".as_ref(), Opening::Read, false)?;
    let (_, limit) = SharedDiskUsage::open_for_spill(&dir)?.numbers();
    Ok((limit.bytes(), system::free_bytes(&data)?))
}

/// Tells the storage library of `data` how long it may be, see [`SharedDiskUsage::longest_data`].
pub(super) fn limit_data_size(
    data: &redb::Database,
    usage: &SharedDiskUsage,
    backend: Option<&dyn StorageBackend>,
    need: u64,
) {
    let len = backend.and_then(|backend| backend.len().ok());
    let len = len.unwrap_or_else(|| usage.numbers().0);
    data.set_file_size_limit(usage.longest_data(len, need));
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
        self.make_room_for(0);
    }

    /// As [`Store::refresh_data_size_limit`], for a write that takes about `need` more bytes.
    pub(super) fn make_room_for(&self, need: u64) {
        if let Some(usage) = self.disk_usage.get() {
            let backend = self.held.backend.upgrade();
            limit_data_size(self.data(), usage, backend.as_deref(), need);
        }
    }

    /// See [`SharedDiskUsage::take_from_reads`]; told as the commit lock is taken and let go.
    pub(crate) fn take_from_reads(&self, wait: Option<Duration>) {
        if let Some(usage) = self.disk_usage.get() {
            usage.take_from_reads(wait);
        }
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
        // Ending a read takes the lock that is held here.
        usage.take_from_reads(None);
        let spill = sweep(&self.dir.0, None, Sweep::Dead(None)).map_err(fail)?;
        let data = backend.len().map_err(fail)?;
        let total = data + spill;
        usage.set_used_bytes(total);
        Ok(Some((total, alone)))
    }
}
