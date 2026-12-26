//! The files of a store folder around the pages of `data`: how the data file is read and
//! written, the writer's `lock`, and the readers' files in `readers/`.
//!
//! Every lock here is an operating-system lock on an open file, so it goes when its process
//! does, however the process ends. The `readers/` folder itself is the short lock: a reader
//! holds it, shared, for the moment it takes to find the newest commit and leave a file naming
//! it; the writer holds it, alone, while it looks through those files. So the writer never
//! sees a reader between its choice of a commit and the file that says so.
//!
//! Such a lock belongs to the open file, and a child process has a copy of every file its
//! parent had open when it was started, until it replaces itself with its program. So every
//! lock is let go by unlocking the file before it is closed: a copy a child still has then
//! holds nothing.
//!
//! # The disk limit
//!
//! Disk is counted the way memory is (`crate::memory` explains memory), with one difference: a
//! memory limit belongs to a session, each session with its own quota, while the disk limit
//! belongs to the store, and every process that opens the store counts against the same one. The
//! parts match one for one:
//!
//! - **What the user sets.** `MemoryLimit` for memory; `DiskLimit` for disk, set by `SET
//!   DISK_LIMIT`, `Database::set_disk_limit` or the open's `disk_limit` (the command line's
//!   `--disk-limit`), and saved inside the store.
//! - **The limit as a number.** Both become a `Ceiling`: a number of bytes, or unlimited. The
//!   disk's is put in force by `Store::set_disk_ceiling`.
//! - **The count against it.** Memory has `memory::Quota`, one session's bytes in use. Disk has
//!   [`Room`]: `used`, the bytes `data` and the stores in `work/` hold together, and `limit`, the
//!   limit in force, on the one page of the `room` file. Every process that opens the store maps
//!   that page and changes the numbers atomically, so all of them see one count.
//! - **Taking before using.** Memory grows a `Lease` before a container grows. Disk asks `Room`
//!   in `DataFile::set_len`: a growth of `data` or of a `work/` store is added to `used` before
//!   the file is made longer, and a file made shorter, or a `work/` store removed when its
//!   statement ends, gives its bytes back.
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
//!   (the sizes of `data` and the stores in `work/`, measured, so a dead program's count never
//!   shows), and the room left:
//!   the smaller of `limit - used` and the free space on the disk the file is on; with no
//!   limit, the disk's free space.
//! - **Writes before spills.** The last tenth of a limit, at most 16 MiB ([`write_reserve`]), is
//!   kept for `data`: a store in `work/` maps `room` marked as one, and its growth is refused
//!   with `DiskLimitExceeded` short of that reserve, while `data` may grow to the limit itself.
//!   So a statement refused for the disk still leaves a commit room. With no limit there is no
//!   reserve.
//! - **Raising the limit.** The new limit is saved by a commit, under the writer's turn, which no
//!   other commit shares. Once plug-ins have accepted that commit, a higher limit is put in force
//!   for the writer's own growth of `data` alone, never on the page of `room`, so a store full at
//!   the old limit can still write the row that saves the new one, with nothing deleted. Only a
//!   commit that succeeds puts the new limit on the page; the writer's own raise is taken away
//!   before its turn ends, whether the commit succeeded or not. Readers and stores in `work/`
//!   never use room the saved limit does not give, and a writer that dies mid-commit leaves the
//!   saved limit on the page.
//! - **Lowering the limit.** A lower limit is saved by a commit made under the old one and drawn
//!   only once that commit has succeeded. A line below the file's current size is allowed: the
//!   file keeps its size and stops growing.
//!
//! `SET DISK_LIMIT` answers with the same row `SHOW DISK_LIMIT` gives.
//!
//! # Which files last, and where the folder may live
//!
//! `data` is the store: everything committed, and the one file a snapshot copies. `space` is a
//! note maintenance keeps across restarts; losing it says nothing wrong, and a snapshot does not
//! copy it. Every other file is local to the processes running now and is made again on a fresh
//! machine: `lock`, `writer`, `writer.sock`, `readers/`, `room` and `work/`.
//!
//! A live store folder must be on a filesystem of the one machine whose processes open it: a
//! local disk, a pod's own volume, or `tmpfs`. Never put it on a network filesystem (NFS, SMB)
//! that several machines mount: the locks on `lock` and in `readers/`, the socket `writer.sock`,
//! and the numbers on the mapped page of `room` work only between processes of one operating
//! system. Several machines share a store's data by sync or by snapshots in an object store,
//! never by mounting one folder.

use crate::types::Ceiling;
use std::borrow::Borrow;
use std::fs::{self, File, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::SystemTime;

use super::perishable::{Sweep, sweep};
use crate::memory::Quota;
use crate::system::{self, Clock, Folder, Opening};
use crate::types::{Error, Result};

use super::failure::{self, Stored};
use super::{Held, MapCover, Pins, StorageBackend, Store, WrapStorage, disk, locked};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::ThreadId;

/// The store folder's link to the directory that holds the writer's channel.
const CHANNEL: &str = "writer.channel";

/// The number this process writes in a store's `lock` when it is the writer.
pub(crate) fn writer_id() -> u32 {
    std::process::id()
}

/// The bytes of the store's data file.
pub(crate) fn data_len(folder: &Path) -> io::Result<u64> {
    fs::metadata(folder.join("data")).map(|data| data.len())
}

/// The device and file number of the store's data file, which name its channel.
pub(crate) fn data_identity(folder: &Path) -> io::Result<(u64, u64)> {
    fs::metadata(folder.join("data")).map(|data| (data.dev(), data.ino()))
}

/// The full path of a store folder being opened.
pub(crate) fn canonical(folder: &Path) -> crate::types::Result<PathBuf> {
    fs::canonicalize(folder).map_err(|error| Error::StoreIo {
        operation: "open",
        path: folder.into(),
        reason: crate::types::excerpt(error),
    })
}

/// A file removed when this is dropped, unless it was kept: by its path, or by its name in an
/// open folder, wherever that folder has since moved, as a folder with all it holds or as a file.
pub(super) struct Removed(Option<PathBuf>, Option<(File, bool)>);

/// An export's own folder, made beside its destination: the folder it was made in and that
/// folder itself, both open, its name and the destination's, and the path it is named by in
/// a refusal. It is removed when dropped unless published.
pub(super) struct Export {
    beside: File,
    made: Folder,
    temp: Removed,
    to: std::ffi::OsString,
    path: PathBuf,
}

impl Removed {
    /// `name` in the open folder `dir`, a folder when `folder` says so. `dir` is a copy taken
    /// before `name` was made, so nothing made is left behind by a failure to take one.
    pub(super) fn within(dir: File, name: &OsStr, folder: bool) -> Removed {
        Removed(Some(name.into()), Some((dir, folder)))
    }

    pub(super) fn path(&self) -> &Path {
        self.0.as_deref().expect("removed only when dropped")
    }

    pub(super) fn keep(mut self) {
        self.0 = None;
    }

    /// The open folder of a name in one.
    fn folder(&self) -> &File {
        &self.1.as_ref().expect("a name in an open folder").0
    }
}

impl Drop for Removed {
    fn drop(&mut self) {
        let _ = match (self.0.take(), &self.1) {
            (Some(name), Some((dir, true))) => system::remove_dir_all_in(dir, name.as_os_str()),
            (Some(name), Some((dir, false))) => system::unlink_in(dir, name.as_os_str()),
            (Some(path), None) => fs::remove_file(path),
            (None, _) => Ok(()),
        };
    }
}

impl Export {
    /// A folder in the folder that holds `dest`, made under a short name nobody else had and
    /// that is not `dest`'s, refusing at once a `dest` that is already there. Both folders are
    /// opened once, here, and the export is written, published and removed through them, so a
    /// later change of the working directory, of a link on the way or of where either is moves
    /// none of it.
    pub(super) fn beside(dest: &Path) -> io::Result<Export> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = dest.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
        let parent = fs::canonicalize(parent.unwrap_or(Path::new(".")))?;
        let beside = File::open(&parent)?;
        let copy = beside.try_clone()?;
        if fs::symlink_metadata(parent.join(name)).is_ok() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let temp = format!(".contextdb-export-{}-{n}", std::process::id());
            if temp.eq_ignore_ascii_case(&name.to_string_lossy()) {
                continue;
            }
            match system::create_dir_in(&beside, temp.as_ref(), 0o777) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                made => made?,
            }
            let removed = Removed::within(copy, temp.as_ref(), true);
            return Ok(Export {
                made: Folder(
                    system::open_in(&beside, temp.as_ref(), Opening::Folder, true)?,
                    true,
                ),
                beside,
                temp: removed,
                to: name.into(),
                path: parent.join(temp),
            });
        }
    }

    /// The store written in the export's folder, every file of it opened in that folder.
    pub(super) fn writer(&self, quota: &Quota, options: &WriteOpenOptions) -> Result<Store> {
        let dir = self.made.0.try_clone().map(|made| Folder(made, true));
        let dir = dir.map_err(|e| failure::failed(&self.path, "export", e))?;
        writing_in(&self.path, dir, quota, options, 0).and_then(Store::publish_new_file)
    }

    /// The bytes of the data file in the export's folder, wherever that has moved.
    pub(super) fn data_len(&self) -> io::Result<u64> {
        self.made
            .open("data".as_ref(), Opening::Read)?
            .metadata()
            .map(|data| data.len())
    }

    /// Moves the export's folder to its destination, refusing one that is there, and keeps it.
    pub(super) fn publish(self) -> io::Result<()> {
        system::rename_no_replace_in(&self.beside, self.temp.path().as_os_str(), &self.to)?;
        self.temp.keep();
        Ok(())
    }
}

/// Removes a socket an earlier writer left at `path`, and refuses to touch anything else there.
pub(crate) fn remove_stale_socket(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
        Ok(found) if !found.file_type().is_socket() => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "channel path is not a socket",
        )),
        Ok(_) => match fs::remove_file(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            removed => removed,
        },
    }
}

/// Points the store folder's channel link at the canonical `directory` the channel listens in,
/// replacing an earlier link.
pub(crate) fn link_channel(folder: &Path, directory: &Path) -> io::Result<()> {
    unlink_channel(folder);
    std::os::unix::fs::symlink(directory, folder.join(CHANNEL))
}

/// Removes the store folder's channel link.
pub(crate) fn unlink_channel(folder: &Path) {
    let _ = fs::remove_file(folder.join(CHANNEL));
}

/// The directory the channel link names, or the store folder itself when there is none.
pub(crate) fn channel_directory(folder: &Path) -> PathBuf {
    fs::read_link(folder.join(CHANNEL)).unwrap_or_else(|_| folder.into())
}

/// How a writable open treats the folder's `data` file. Only the default, `IfMissing`, goes
/// on when there is no `data` file: the other two return [`crate::Error::StoreMissing`].
/// [`crate::Database::created`] says whether the open made a new store.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Create {
    /// Opens the `data` file that is there, or makes a new, empty store when the folder or its
    /// `data` file is missing. The folder is made too.
    #[default]
    IfMissing,
    /// Opens the `data` file that is there and makes no `data` file: a missing one returns
    /// `StoreMissing`. A `data` file that is there but empty is made a new store in place.
    Never,
    /// Needs a `data` file to be there, whatever it holds, and replaces it with a new, empty
    /// store; its old contents are never read. The new store is made beside the old file,
    /// its definitions are applied, and only then is it renamed to `data`: an open refused
    /// before that rename leaves the old file whole, and one refused after it leaves the new
    /// store, holding only those definitions. A missing `data` file returns `StoreMissing`.
    Fresh,
}

/// What a writable open of a store folder reads of the database's open options.
#[derive(Clone, Copy, Default)]
pub(crate) struct WriteOpenOptions<'a> {
    pub(crate) create: Create,
    pub(crate) memory_limit: crate::types::MemoryLimit,
    pub(crate) clock: Option<&'a Arc<dyn Clock>>,
    pub(crate) deadline: Option<SystemTime>,
    pub(crate) cancel: Option<&'a AtomicBool>,
    pub(crate) storage: Option<&'a WrapStorage>,
}

/// The data file as the storage library reads and writes it: through the host's wrapper when
/// it gave one, plainly otherwise.
#[derive(Clone)]
pub(super) struct DataFile(
    pub(super) Arc<dyn StorageBackend>,
    pub(super) super::MapCover,
    pub(super) Arc<OnceLock<Room>>,
);
impl std::fmt::Debug for DataFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl DataFile {
    pub(super) fn over(
        file: File,
        storage: Option<&WrapStorage>,
        maps: &MapCover,
    ) -> io::Result<DataFile> {
        // What a folder reads as differs between systems, so nothing is asked of one.
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("the store's data file is not a file"));
        }
        let backend: Box<dyn StorageBackend> = match storage {
            Some(wrap) => wrap(file)?,
            None => Box::new(Plain(file, true)),
        };
        Ok(DataFile(
            Arc::from(backend),
            maps.clone(),
            Default::default(),
        ))
    }

    fn sound(&self) -> io::Result<&dyn StorageBackend> {
        if self.1.2.closed.load(Ordering::Acquire) {
            return Err(io::Error::other("the writer is closed"));
        }
        sound(&self.1).map(|()| &*self.0)
    }

    /// A write, sync or length that failed leaves the store failed until it is opened again,
    /// as it leaves the storage library's handle.
    fn failing<T>(&self, done: io::Result<T>) -> io::Result<T> {
        done.inspect_err(|e| drop(self.1.2.io.set(io::Error::new(e.kind(), e.to_string()))))
    }
}

pub(super) fn sound(maps: &MapCover) -> io::Result<()> {
    match maps.1.load(Ordering::Acquire) {
        true => Err(io::Error::other("a failed growth could not be cut back")),
        false => Ok(()),
    }
}

impl redb::StorageBackend for DataFile {
    fn len(&self) -> Backed<u64> {
        Ok(self.failing(self.sound()?.len())?)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Backed<()> {
        Ok(self.sound()?.read(offset, out)?)
    }

    fn admit_growth(&self, len: u64) -> Backed<()> {
        self.1
            .0
            .lock()
            .unwrap()
            .cover(super::writer_file_index_bytes(len))
            .map_err(io::Error::other)?;
        Ok(sound(&self.1)?)
    }

    fn failed_read_ends_handle(&self) -> bool {
        false
    }

    /// A lengthening that fails, part way through writing zeros or otherwise, is cut back to the
    /// old length before the refusal is returned. A refused growth still leaves the page maps'
    /// memory set aside for the larger file (at most 768 KiB, used by the next growth) and the
    /// page cache emptied.
    fn set_len(&self, len: u64) -> Backed<()> {
        let (file, room) = (self.sound()?, self.2.get());
        let old = file.len()?;
        if let Some(room) = room.filter(|_| old < len) {
            room.take(len - old)?;
        }
        // A new store's file carries its format line, flushed to disk (fsync), before any page of
        // the storage library
        let done = file.set_len(len).and_then(|()| match old {
            0 => super::format::mark(file),
            _ => Ok(()),
        });
        // Only bytes the file no longer has come off `used`: an uncut growth is measured.
        let done = done.inspect_err(|_| {
            let cut = old < len && file.set_len(old).is_err();
            self.1.1.fetch_or(cut, Ordering::Release);
            if let Some(room) = room.filter(|_| old < len) {
                room.give(len.saturating_sub(if cut { file.len().unwrap_or(len) } else { old }));
            }
        });
        if let Some(room) = room.filter(|_| len < old && done.is_ok()) {
            room.give(old - len);
        }
        // A growth the disk has no room for is refused for room, as a declared limit refuses it.
        let full = |e: &io::Error| {
            matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            )
        };
        // A growth that could not be cut back fails the handle, a full disk included.
        if old < len && done.is_err() {
            sound(&self.1)?;
        }
        if old < len && done.as_ref().is_err_and(full) {
            let used = room.map_or(old, |r| r.numbers().0);
            let full = redb::FileSizeLimit(used, super::failure::DISK_FULL);
            return Err(redb::BackendError::Io(io::Error::other(full)));
        }
        Ok(if len < old { self.failing(done) } else { done }?)
    }

    fn sync_data(&self) -> Backed<()> {
        Ok(self.failing(self.sound()?.sync_data())?)
    }

    fn write(&self, offset: u64, data: &[u8]) -> Backed<()> {
        Ok(self.failing(self.sound()?.write(offset, data))?)
    }

    fn close(&self) -> Backed<()> {
        // Called from a drop while a panic unwinds, the host's close could panic again and abort.
        if Arc::strong_count(&self.0) == 1 && !std::thread::panicking() {
            self.0.close()?;
        }
        Ok(())
    }
}

/// What the storage library is told of a call to the data file.
type Backed<T> = std::result::Result<T, redb::BackendError>;

/// The file as it is, flushed to disk (fsync) when asked unless it is a file in `work/`.
#[derive(Debug)]
pub(super) struct Plain(pub(super) File, pub(super) bool);

impl StorageBackend for Plain {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(out, offset)
    }

    /// A lengthening reserves its disk blocks first, natively where the system can and
    /// otherwise by writing zeros, so a later write into it does not find the disk full; a
    /// failed lease leaves the contents as they were.
    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut from = self.0.metadata()?.len();
        if len > from {
            #[cfg(target_os = "linux")]
            {
                let start = from.try_into().map_err(|_| io::ErrorKind::InvalidInput)?;
                let amount = (len - from)
                    .try_into()
                    .map_err(|_| io::ErrorKind::InvalidInput)?;
                if system::reserve(&self.0, start, amount)? {
                    return self.0.set_len(len);
                }
            }
            let zeros = [0; 8192];
            while from < len {
                let size = (len - from).min(zeros.len() as u64) as usize;
                self.0.write_all_at(&zeros[..size], from)?;
                from += size as u64;
            }
        }
        self.0.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        if self.1 { self.0.sync_data() } else { Ok(()) }
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_all_at(data, offset)
    }
}

/// A lock this process took on a file it owns or borrows, made only once the lock is taken.
/// `release` lets it go and says whether that failed; a drop on any other path lets it go
/// unheard. An owned file is closed after it is let go.
pub(super) struct Locked<F: Borrow<File> = File>(Option<F>);

impl<F: Borrow<File>> Locked<F> {
    /// Waits for the file alone.
    pub(super) fn exclusive(file: F) -> io::Result<Self> {
        file.borrow().lock()?;
        Ok(Locked(Some(file)))
    }

    /// Waits for the file shared.
    pub(super) fn shared(file: F) -> io::Result<Self> {
        file.borrow().lock_shared()?;
        Ok(Locked(Some(file)))
    }

    /// Takes the file alone when nobody holds it, or hands the file back.
    pub(super) fn try_exclusive(file: F) -> io::Result<std::result::Result<Self, F>> {
        let taken = file.borrow().try_lock();
        Self::tried(taken, file)
    }

    /// Takes the file shared when nobody holds it alone, or hands the file back.
    pub(super) fn try_shared(file: F) -> io::Result<std::result::Result<Self, F>> {
        let taken = file.borrow().try_lock_shared();
        Self::tried(taken, file)
    }

    fn tried(
        taken: std::result::Result<(), TryLockError>,
        file: F,
    ) -> io::Result<std::result::Result<Self, F>> {
        match taken {
            Ok(()) => Ok(Ok(Locked(Some(file)))),
            Err(TryLockError::WouldBlock) => Ok(Err(file)),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    /// Takes the file alone within the open's deadline and cancel. When they end the wait, says
    /// whether it was cancelled and hands the file back.
    fn exclusive_within(
        file: F,
        options: &WriteOpenOptions,
        clock: &dyn Clock,
    ) -> io::Result<std::result::Result<Self, (bool, F)>> {
        let at = file.borrow();
        let waited = within(options, clock, || at.try_lock(), || at.lock())?;
        Ok(match waited {
            Ok(()) => Ok(Locked(Some(file))),
            Err(cancelled) => Err((cancelled, file)),
        })
    }

    /// Takes the file shared within the open's deadline and cancel, or says whether the wait
    /// was cancelled.
    fn shared_within(
        file: F,
        options: &WriteOpenOptions,
        clock: &dyn Clock,
    ) -> io::Result<std::result::Result<Self, bool>> {
        let at = file.borrow();
        let waited = within(options, clock, || at.try_lock_shared(), || at.lock_shared())?;
        Ok(waited.map(|()| Locked(Some(file))))
    }

    /// Lets the lock go and hands the file back, still open.
    fn unlocked(mut self) -> io::Result<F> {
        let file = self.0.take().expect("held until released");
        file.borrow().unlock().map(|()| file)
    }

    pub(super) fn release(mut self) -> io::Result<()> {
        self.0.take().map_or(Ok(()), |file| file.borrow().unlock())
    }
}

impl<F: Borrow<File>> std::ops::Deref for Locked<F> {
    type Target = File;
    fn deref(&self) -> &File {
        self.0.as_ref().expect("held until released").borrow()
    }
}

impl<F: Borrow<File>> Drop for Locked<F> {
    fn drop(&mut self) {
        if let Some(file) = &self.0 {
            let _ = file.borrow().unlock();
        }
    }
}

/// The folder's two numbers on the one page of `room`, which every program that opens the store
/// maps: `used`, the bytes `data` and the temporary files in `work/` hold together, and `limit`,
/// the disk limit in force. Every growth of a file in the folder is asked of them first. `room`
/// is opened in the store's folder and never through a link, and it is never made shorter. The
/// writer's own mapping also holds a higher limit for its growth alone, never on the page, while
/// the commit that saves that limit runs; 0 for none. A mapping for a store in `work/` is marked,
/// and grows short of the write reserve.
pub(super) struct Room(system::SharedPage, AtomicU64, bool);

/// Cap on the disk headroom reserved exclusively for `data` commits (16 MiB) and share of a
/// finite disk limit reserved (one tenth). Guesstimate: temporary `work/` spills stop below this
/// reserve so ordinary commits have a cushion (not a guarantee that any given next commit fits).
/// Also referenced by `perishable::Working::ample_room` for early streaming-write spills.
/// TODO:user-knobs a write-heavy store may want to keep more space available for commits while
/// queries spill (e.g. single commits larger than 16 MiB under a tight disk limit).
pub(super) const WRITE_RESERVE_CAP: u64 = 16 * crate::types::MIB;
const WRITE_RESERVE_DIVISOR: u64 = 10;

/// The part of a disk limit only `data` grows into, so a commit still has room when stores in
/// `work/` have taken the rest: a tenth of the limit, at most 16 MiB; none with no limit.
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

impl Room {
    /// Clears the mark of a `room` there is, as a writer takes the store, so nothing trusts a
    /// dead writer's count while the open runs; answers whether it was marked.
    fn unmark(dir: &Folder) -> io::Result<bool> {
        let file = match system::open_in(&dir.0, "room".as_ref(), Opening::Write, true) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            file => file?,
        };
        let mut mark = [0; 8];
        let marked = file.read_exact_at(&mut mark, 0).is_ok() && u64::from_ne_bytes(mark) == MARK;
        file.write_all_at(&[0; 8], 0).map(|()| marked)
    }

    /// The page `name` a writer counts at open, holding the readers gate alone, mapped and
    /// unmarked until [`Room::counted`]. It is made a page long by writing it, so a full disk is
    /// an error and never a fault on the mapped page.
    fn uncounted(dir: &Folder, name: &str) -> io::Result<Room> {
        let file = system::open_in(&dir.0, name.as_ref(), Opening::Kept, true)?;
        // A new page has no limit; one there keeps its limit in force until the store's own is.
        if file.metadata()?.len() < system::SharedPage::BYTES {
            let mut page = [0; system::SharedPage::BYTES as usize];
            page[LIMIT * 8..][..8].copy_from_slice(&u64::MAX.to_ne_bytes());
            file.write_all_at(&page, 0)?;
        }
        Ok(Room(
            system::SharedPage::map(&file)?,
            AtomicU64::new(0),
            false,
        ))
    }

    /// Sets `used` to a count made while nothing grows the folder. Only stores, so it cannot fail.
    pub(super) fn counted(&self, bytes: u64) {
        self.0.number(USED).store(bytes, Ordering::Release);
    }

    /// The counted page of the store folder open as `dir`, mapped for a store in `work/`; refused
    /// while no writer has counted it.
    pub(super) fn shared(dir: &File) -> io::Result<Room> {
        let file = system::open_in(dir, "room".as_ref(), Opening::Write, true)?;
        let page = file.metadata()?.len() >= system::SharedPage::BYTES;
        let page = page.then(|| system::SharedPage::map(&file)).transpose()?;
        let page = page.filter(|page| page.number(COUNTED).load(Ordering::Acquire) == MARK);
        let page = page.ok_or_else(|| io::Error::other("the room is not counted"))?;
        Ok(Room(page, AtomicU64::new(0), true))
    }

    /// Adds `n` to `used`, refused for room as the storage library's own limit refuses it when
    /// that would pass the limit; a store in `work/` is refused short of the write reserve.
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
    pub(super) fn raise(&self, limit: Option<Ceiling>) {
        let encoded = limit.map_or(0, |limit| limit.bytes().unwrap_or(u64::MAX).max(1));
        self.1.store(encoded, Ordering::Release);
    }

    pub(super) fn give(&self, n: u64) {
        let used = self.0.number(USED);
        let _ = used.fetch_update(Ordering::AcqRel, Ordering::Acquire, |u| {
            Some(u.saturating_sub(n))
        });
    }

    /// Puts `limit` in force for every program that grows the folder, then the mark, so no
    /// other program grows it before the store's own limit is on the page; answers `used`.
    pub(super) fn limit(&self, limit: Option<u64>) -> u64 {
        self.0
            .number(LIMIT)
            .store(limit.unwrap_or(u64::MAX), Ordering::Release);
        self.0.number(COUNTED).store(MARK, Ordering::Release);
        self.0.number(USED).load(Ordering::Acquire)
    }
}

/// The stores this process holds or is taking for writing, by the device and file number of
/// their `lock`, with the one condition variable every change of it wakes. Only the thread an
/// entry names touches that store's operating-system lock.
static HERE: Mutex<BTreeMap<(u64, u64), Local>> = Mutex::new(BTreeMap::new());
static CHANGED: Condvar = Condvar::new();

/// What a thread of this process is doing with one store's writer lock.
enum Local {
    /// Waiting for it, behind a writer in another process.
    Trying(ThreadId),
    /// Holding it; `admitting` is the opening thread until its open has returned.
    Holding { admitting: Option<ThreadId> },
}

/// This process's entry for one store, removed when dropped; held by the store after its lock
/// files, so the store never reads as free while the lock is still held.
pub(super) struct Here((u64, u64));

impl Here {
    fn set(&self, local: Local) {
        locked(&HERE).insert(self.0, local);
        CHANGED.notify_all();
    }

    /// The open has returned: a later open from its thread is refused as any other here is.
    pub(super) fn admitted(&self) {
        self.set(Local::Holding { admitting: None });
    }
}

impl Drop for Here {
    fn drop(&mut self) {
        locked(&HERE).remove(&self.0);
        CHANGED.notify_all();
    }
}

/// This process's entry for the store whose `lock` is open as `lock`, once no other thread of
/// it holds the store or waits for it. The map is never held across a wait for the
/// operating-system lock or a read of the clock.
fn here(
    lock: &File,
    folder: &Path,
    options: &WriteOpenOptions,
    clock: &dyn Clock,
) -> io::Result<Result<Here>> {
    let id = lock.metadata().map(|m| (m.dev(), m.ino()))?;
    let me = std::thread::current().id();
    let path = || folder.to_path_buf();
    let waits = options.deadline.is_some() || options.cancel.is_some();
    loop {
        let mut map = locked(&HERE);
        match map.get(&id) {
            None => {
                map.insert(id, Local::Trying(me));
                return Ok(Ok(Here(id)));
            }
            // Host code run by this thread's own open, or an open with nothing to wait with.
            Some(Local::Holding { admitting }) if *admitting == Some(me) || !waits => {
                return Ok(Err(Error::DatabaseOpenInThisProcess { path: path() }));
            }
            // Host code run by this thread's own wait behind another process's writer.
            Some(Local::Trying(on)) if *on == me => {
                return Ok(Err(Error::DatabaseLocked { path: path() }));
            }
            Some(_) => drop(system::wait_at_most(&CHANGED, map, SLICE)),
        }
        if options.cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            return Ok(Err(Error::OpenCancelled { path: path() }));
        }
        if options.deadline.is_some_and(|at| clock.now() >= at) {
            return Ok(Err(Error::DatabaseLocked { path: path() }));
        }
    }
}

/// How long a wait behind another thread of this process sleeps before it looks at its cancel
/// and its deadline again.
const SLICE: std::time::Duration = std::time::Duration::from_millis(1);

/// Waits for a lock `take` tries, or that `block` takes when the open gives neither a deadline
/// nor a cancel: `Err(true)` when cancelled, `Err(false)` when the deadline passed.
fn within(
    options: &WriteOpenOptions,
    clock: &dyn Clock,
    take: impl Fn() -> std::result::Result<(), TryLockError>,
    block: impl FnOnce() -> io::Result<()>,
) -> io::Result<std::result::Result<(), bool>> {
    let try_lock = |_: usize| match take() {
        Ok(()) => Ok(1),
        Err(TryLockError::WouldBlock) => Err(io::ErrorKind::WouldBlock.into()),
        Err(TryLockError::Error(error)) => Err(error),
    };
    let late = || options.deadline.is_some_and(|at| clock.now() >= at);
    match (options.deadline, options.cancel) {
        (None, None) => block().map(Ok),
        (_, cancel) => system::wait_for(1, late, cancel, try_lock),
    }
}

/// The writer's mark held shared, within the open's deadline and cancel.
fn mark(
    dir: &Folder,
    options: &WriteOpenOptions,
    clock: &dyn Clock,
) -> io::Result<std::result::Result<Locked, bool>> {
    let mark = dir.open("writer".as_ref(), Opening::Kept)?;
    Locked::shared_within(mark, options, clock)
}

/// Who holds `file` past the deadline: a writer holds it alone, readers shared.
fn holder(file: &File, path: PathBuf) -> Error {
    match Locked::try_shared(file) {
        Ok(Ok(_)) => Error::HeldByReaders { path },
        _ => Error::DatabaseLocked { path },
    }
}

/// Waits for ownership, then marks the writer until it passes the readers gate, and hands back
/// that gate unlocked and open. Every wait ends at the open's deadline or cancel, and every lock
/// taken is held by a guard, so no refusal leaves one held.
fn take_lock(
    dir: &Folder,
    folder: &Path,
    options: &WriteOpenOptions,
    clock: &dyn Clock,
) -> io::Result<Result<(Locked, Locked, Here, File)>> {
    let lock = dir.open("lock".as_ref(), Opening::Kept)?;
    let here = match here(&lock, folder, options, clock)? {
        Ok(here) => here,
        Err(refused) => return Ok(Err(refused)),
    };
    let mut held = Vec::new();
    let mut waiting = None;
    match system::create_dir_in(&dir.0, "readers".as_ref(), 0o777) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        made => made?,
    }
    let path = || folder.to_path_buf();
    for file in [lock, dir.open("readers".as_ref(), Opening::Folder)?] {
        held.push(match Locked::exclusive_within(file, options, clock)? {
            Ok(locked) => locked,
            Err((cancelled, file)) => {
                let refused = match cancelled {
                    true => Error::OpenCancelled { path: path() },
                    false => holder(&file, path()),
                };
                if !matches!(refused, Error::HeldByReaders { .. }) {
                    return Ok(Err(refused));
                }
                // A read session admitted under the mark probes `lock` shared: past the mark, once
                let _session = match waiting {
                    Some(_) => None,
                    None => match mark(dir, options, clock)? {
                        Ok(mark) => Some(mark),
                        Err(_) => return Ok(Err(refused)),
                    },
                };
                match Locked::try_exclusive(file)? {
                    Ok(locked) => locked,
                    Err(file) => return Ok(Err(holder(&file, path()))),
                }
            }
        });
        if waiting.is_none() {
            let me = std::thread::current().id();
            here.set(Local::Holding {
                admitting: Some(me),
            });
            let mut lock: &File = held.last().expect("ownership");
            lock.set_len(0)?;
            lock.write_all(std::process::id().to_string().as_bytes())?;
            // A read session admitted before this open holds the mark across its own
            waiting = match mark(dir, options, clock)? {
                Ok(mark) => Some(mark),
                Err(true) => return Ok(Err(Error::OpenCancelled { path: path() })),
                Err(false) => return Ok(Err(Error::HeldByReaders { path: path() })),
            };
        }
    }
    look_through(
        held.last().expect("the readers gate"),
        dir.1,
        system::monotonic_millis(clock),
    )?;
    let gate = held.pop().expect("the readers gate").unlocked()?;
    let lock = held.pop().expect("ownership");
    Ok(Ok((
        lock,
        waiting.expect("writer admission mark"),
        here,
        gate,
    )))
}

/// Admission at a reader's open, under the writer's mark held alone, which waits for a writer's
/// open. `lock` probed shared says whether a writer exists: none, and the mark is answered, kept
/// across the open so that no writer starts; one past its open holds `data` alone and is read
/// beside; one between `lock` and its mark is let take the mark first. The thread inside this
/// process's own writer open is refused, as its second writer open is.
pub(super) fn admit(folder: &Path, dir: &File, mark: File) -> Stored<Option<Locked>> {
    let lock = system::open_in(dir, "lock".as_ref(), Opening::Read, false)?;
    let id = lock.metadata().map(|m| (m.dev(), m.ino()))?;
    let me = Some(std::thread::current().id());
    if matches!(locked(&HERE).get(&id), Some(Local::Holding { admitting }) if *admitting == me) {
        let path = folder.to_path_buf();
        return Err(Error::DatabaseOpenInThisProcess { path }.into());
    }
    loop {
        // The copy's lock is the mark's: let go on every return but the one that hands it on
        let held = Locked::exclusive(mark.try_clone()?)?;
        match lock.try_lock_shared() {
            Ok(()) => {
                lock.unlock()?;
                return Ok(Some(held));
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        let running = writer_running(dir)?;
        held.release()?;
        if running {
            return Ok(None);
        }
        std::thread::yield_now();
    }
}

/// One reader's file in `readers/`. It names the commit the reader reads, the lock held on it
/// says the reader is alive, and it is removed when the reader lets the commit go.
/// The file is removed before it is let go and closed.
pub(super) struct Hold {
    pub(super) commit: u64,
    path: Removed,
    locked: Locked,
}

/// What [`Hold::stamp`] does with a reader's file besides reading it.
#[derive(Clone, Copy)]
pub(crate) enum Stamp {
    Inspect,
    WriteNoDeadline,
    WriteDeadline(u64),
}

impl Hold {
    pub(super) fn valid(&self) -> io::Result<bool> {
        Ok(self.locked.metadata()?.len() > 0)
    }

    /// Leaves a file naming `commit` under a name no other file has, an earlier process's
    /// under the same number included. It is unlocked for a moment, in which only the
    /// lock on `readers` keeps another program from taking it for left behind.
    pub(super) fn leave(readers: &Locked<&File>, commit: u64) -> io::Result<Hold> {
        // Two stores read in one process leave two files.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // Open `"."` on `readers` for a fresh open file description so concurrent holds never
        // share one `flock` description and unlock each other in `Hold::stamp`.
        let copy = system::open_in(readers, ".".as_ref(), Opening::Folder, false)?;
        let (path, file) = loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("{}-{n}", std::process::id());
            match system::open_in(readers, name.as_ref(), Opening::New, true) {
                Ok(file) => break (Removed::within(copy, name.as_ref(), false), file),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        };
        let locked = Locked::exclusive(file)?;
        (&*locked).write_all(commit.to_string().as_bytes())?;
        Ok(Hold {
            commit,
            path,
            locked,
        })
    }

    /// Reads the body under the readers gate by this file's own descriptor and rewrites it as
    /// `stamp` says. False when the writer let it go; `AuthoritativeErasure` when a purge did.
    pub(super) fn stamp(&self, stamp: Stamp) -> Stored<bool> {
        let _gate = Locked::shared(self.path.folder())?;
        let (file, mut body, commit) = (&*self.locked, [0; 48], self.commit);
        let len = file.read_at(&mut body, 0)?;
        let new = match (&body[..len], stamp) {
            ([], _) => return Err(Error::AuthoritativeErasure.into()),
            (b"!", _) => return Ok(false),
            (_, Stamp::Inspect) => return Ok(true),
            (_, Stamp::WriteNoDeadline) => commit.to_string(),
            (_, Stamp::WriteDeadline(at)) => format!("{commit} {at}"),
        };
        file.write_all_at(new.as_bytes(), 0)?;
        file.set_len(new.len() as u64)?;
        Ok(true)
    }
}

/// The oldest commit that a living reader's file names, found under the short lock: the
/// `readers/` folder open as `gate`, which is also the folder looked through. A file whose
/// reader is gone is removed.
fn oldest_held(gate: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    let Ok(gate) = Locked::try_exclusive(gate)? else {
        return Ok(Some(0));
    };
    let oldest = look_through(&gate, own, now);
    gate.release()?;
    oldest
}

/// A reader file's commit, 0 when unreadable, and an idle cursor's deadline.
fn parsed(body: &str) -> (u64, Option<u64>) {
    let (commit, at) = body.trim().split_once(' ').unwrap_or((body.trim(), ""));
    (commit.parse().unwrap_or(0), at.parse().ok())
}

/// Also lets go of an idle cursor, on which no read is in flight, past its deadline at `now`.
/// Looked through again until a walk removes nothing, since one that removes may pass a name.
fn look_through(readers: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    let (mut oldest, mut removed) = (None, true);
    while std::mem::take(&mut removed) {
        oldest = None;
        system::each_name_in(readers, |name| {
            let mut remove = || removed |= system::unlink_in(readers, name).is_ok();
            let file = match system::open_in(readers, name, Opening::Write, own) {
                Ok(file) => file,
                // Its reader let go and removed it since the folder was listed.
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            match Locked::try_exclusive(&file)? {
                // Nobody holds it: its reader is gone, and may have removed it already.
                Ok(locked) => {
                    remove();
                    locked.release()
                }
                Err(mut held) => {
                    let mut named = String::new();
                    held.read_to_string(&mut named)?;
                    let (commit, deadline) = parsed(&named);
                    // A `!` left by a writer that stopped before removing it holds nothing.
                    if named == "!" || deadline.is_some_and(|at| now > at) {
                        held.write_all_at(b"!", 0)?;
                        held.set_len(1)?;
                        remove();
                        return Ok(());
                    }
                    oldest = Some(oldest.map_or(commit, |oldest: u64| oldest.min(commit)));
                    Ok(())
                }
            }
        })?;
    }
    Ok(oldest)
}

/// Revocation leaves the live hold and its page protection in place; an empty file is revoked.
/// Walked again after a walk that removed an idle cursor's file, which may pass over a name.
pub(super) fn cut_off(readers: &File, own: bool, before: u64) -> io::Result<()> {
    let mut removed = true;
    while std::mem::take(&mut removed) {
        system::each_name_in(readers, |name| {
            let file = match system::open_in(readers, name, Opening::Write, own) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            let mut named = String::new();
            (&file).read_to_string(&mut named)?;
            let (commit, deadline) = parsed(&named);
            // A cursor the writer let go stays an expiry; an idle one needs no page kept.
            if named != "!" && commit < before {
                file.set_len(0)?;
                removed |= deadline.is_some() && system::unlink_in(readers, name).is_ok();
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// The file a store is created in, moved to `data` once it is whole and synced.
const CREATING: &str = "data.creating";
/// The `room` page of a store an open creates, private to it until the store is named `data`.
const ROOM_CREATING: &str = "room.creating";

/// The files of a store an open creates, under their temporary names, removed if dropped.
pub(super) struct Creating {
    data: Removed,
    room: Removed,
}

/// Whether the open creates the store, and when there is no `data` to keep, the `CREATING` it
/// creates it in, removed when the creation fails. A creation a cut left is removed first.
fn prepare_open(dir: &Folder, create: Create) -> io::Result<(bool, Option<Creating>)> {
    drop(system::unlink_in(&dir.0, CREATING.as_ref()));
    drop(system::unlink_in(&dir.0, ROOM_CREATING.as_ref()));
    let found = match dir.open("data".as_ref(), Opening::Read) {
        Ok(data) => Some(data.metadata()?.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    // An empty `data`, a link's included, is made a store where it is
    if found.is_some() && create != Create::Fresh {
        return Ok((found == Some(0), None));
    }
    let data = Removed::within(dir.0.try_clone()?, CREATING.as_ref(), false);
    let room = Removed::within(dir.0.try_clone()?, ROOM_CREATING.as_ref(), false);
    Ok((true, Some(Creating { data, room })))
}
/// Asks for `data` shared without waiting: a writer holds it alone from owning `lock` to its
/// close. Writers never race for it, so the probe's instant never refuses one.
pub(super) fn writer_running(dir: &File) -> io::Result<bool> {
    let file = match system::open_in(dir, "data".as_ref(), Opening::Read, false) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    match Locked::try_shared(file)? {
        Ok(alone) => alone.release().map(|()| false),
        Err(_) => Ok(true),
    }
}

/// Opens `folder` for writing, making it when the open may create the store.
pub(super) fn writing(
    folder: &Path,
    quota: &Quota,
    options: &WriteOpenOptions,
    bytes: u64,
) -> Result<(Store, super::Unnamed)> {
    let failed = |e| failure::failed(folder, "open", e);
    if options.create != Create::IfMissing && !folder.join("data").try_exists().map_err(failed)? {
        return Err(Error::StoreMissing {
            path: folder.into(),
        });
    }
    let dir = fs::create_dir_all(folder).and_then(|()| File::open(folder));
    let dir = dir.map(|dir| Folder(dir, false));
    writing_in(folder, dir.map_err(failed)?, quota, options, bytes)
}

/// Takes writer ownership of the folder open as `dir`, named `folder`, within the caller's
/// deadline, and prepares the data file. The cache follows the explicit limit, or the stored
/// limit unless copying with zero cache.
fn writing_in(
    folder: &Path,
    dir: Folder,
    quota: &Quota,
    options: &WriteOpenOptions,
    mut bytes: u64,
) -> Result<(Store, super::Unnamed)> {
    let failed = |e| failure::failed(folder, "open", e);
    let mut cache = quota.lease(bytes, super::CACHE_NEEDED)?;
    let maps: MapCover = Arc::new((
        Mutex::new(cache.peak_lease()),
        Default::default(),
        Default::default(),
    ));
    let clock = options.clock.cloned().unwrap_or_else(system::machine_clock);
    let (lock, waiting, here, gate) =
        take_lock(&dir, folder, options, &*clock).map_err(failed)??;
    let gate = Arc::new(gate);
    let mut marked = false;
    let (open, own) = (|name: &str, how| dir.open(name.as_ref(), how), dir.1);
    let opened = (|| -> Stored<_> {
        let (created, creating) = prepare_open(&dir, options.create)?;
        let name = if creating.is_some() { CREATING } else { "data" };
        let backend = DataFile::over(open(name, Opening::Kept)?, options.storage, &maps)?;
        // A newer-format refusal never modifies `room`.
        super::format::opened(&backend, folder)?;
        // A store this open creates counts on its own page, and leaves `room` as it is.
        if creating.is_none() {
            marked = Room::unmark(&dir)?;
        }
        // Only a writer holds the page maps of its file.
        locked(&maps.0).cover(super::writer_file_index_bytes(redb::StorageBackend::len(
            &backend,
        )?))?;
        // Waits at most for a probe's instant.
        let running = Locked::exclusive(open(name, Opening::Read)?)?;
        let file = backend.clone();
        if options.memory_limit.is_default() && bytes != 0 {
            bytes = remembered_cache(backend.clone())?;
        }
        cache.grow(bytes.saturating_sub(cache.bytes()))?;
        let (pins, gate, clock) = (Pins::default(), gate.clone(), clock.clone());
        let data = redb::Builder::new()
            .set_incremental_recovery(true)
            .set_verify_on_read(true)
            .set_cache_size(super::pages(bytes))
            .set_manual_compaction(true)
            // When the files cannot be looked through, every commit counts as held.
            .set_held_commits_callback({
                let pins = pins.clone();
                move || {
                    let mut pins = locked(&pins);
                    pins.retain(|_, pin| pin.strong_count() != 0);
                    let local = pins.first_key_value().map(|(commit, _)| *commit);
                    let now = system::monotonic_millis(&*clock);
                    let external = oldest_held(&gate, own, now).unwrap_or(Some(0));
                    local.into_iter().chain(external).min()
                }
            })
            .create_with_backend(backend)?;
        Ok((
            Arc::new(data),
            pins,
            [running, lock],
            (created, creating),
            file,
        ))
    })();
    let (data, pins, _locks, (created, creating), file) =
        opened.map_err(|e| failure::failed(folder, "open", e))?;
    let held = dir
        .0
        .try_clone()
        .map_err(|e| failure::failed(folder, "open", e))?;
    let store = Store {
        data: Some(data),
        pins,
        _locks,
        here,
        created,
        marks: Default::default(),
        surplus: Default::default(),
        space: super::space::Space::opened(&dir),
        dir,
        room: file.2.clone(),
        held: Held {
            maps,
            folder: folder.into(),
            dir: Arc::new(held),
            backend: Arc::downgrade(&file.0),
            quota: quota.clone(),
            _cache: cache,
        },
    };
    let failed = |e| failure::failed(folder, "open", e).past_damage(store.past_damage(), folder);
    super::write::prepare(store.data()).map_err(failed)?;
    // The folder is counted under the readers gate held alone. Everything that can fail is done
    // with `room` unmarked, so a failure or a kill leaves readers counting `data` itself; a page
    // that was not marked waits for `data` on disk.
    let held = Locked::exclusive_within(&*gate, options, &*clock);
    let held = held
        .map_err(|e| failed(e.into()))?
        .map_err(|(cancelled, _)| {
            let path = folder.to_path_buf();
            let refused = match cancelled {
                true => Error::OpenCancelled { path },
                false => Error::HeldByReaders { path },
            };
            refused.past_damage(store.past_damage(), folder)
        })?;
    let page = if creating.is_some() {
        ROOM_CREATING
    } else {
        "room"
    };
    let room = Room::uncounted(&store.dir, page).map_err(|e| failed(e.into()))?;
    let flushed = if marked { Ok(()) } else { file.0.sync_data() };
    let len = flushed
        .and_then(|()| Ok(file.0.len()? + sweep(&store.dir.0, None, Sweep::Dead(None))?))
        .map_err(|e| failed(e.into()))?;
    room.counted(len);
    drop((held, file.2.set(room)));
    drop(waiting);
    Ok((store, super::Unnamed(creating)))
}

/// Names a created store's file `data` and its page `room`, keeps them, and flushes the folder;
/// the commits flushed the whole store to disk. The page there is unmarked first, so a kill
/// part way leaves readers counting `data` themselves.
pub(super) fn name_created(dir: &Folder, creating: Creating) -> io::Result<()> {
    Room::unmark(dir)?;
    system::rename_in(&dir.0, CREATING.as_ref(), "data".as_ref())?;
    system::rename_in(&dir.0, ROOM_CREATING.as_ref(), "room".as_ref())?;
    creating.data.keep();
    creating.room.keep();
    dir.0.sync_all()
}

/// The page cache the limit a store remembers calls for, read from its data file.
fn remembered_cache(backend: DataFile) -> Stored<u64> {
    let cache = super::writer_page_cache_bytes(crate::types::MemoryLimit::Default);
    if redb::StorageBackend::len(&backend)? == 0 {
        return Ok(cache);
    }
    let data = redb::Builder::new()
        .set_incremental_recovery(true)
        .set_verify_on_read(true)
        .set_cache_size(super::pages(cache))
        .open_alone_with_backend(backend)?;
    match disk::remembered_limit(&data) {
        Ok(limit) => Ok(super::writer_page_cache_bytes(limit)),
        Err(failure::Failed::Storage(redb::Error::TableDoesNotExist(_))) => Ok(cache),
        Err(error) => Err(error),
    }
}

impl Store {
    /// Closes a store written in the export folder `temp` and moves that folder to its
    /// destination, `dest` as the caller named it; answers the bytes of its data file.
    pub(super) fn publish(self, temp: Export, dest: &Path) -> Result<u64> {
        let failed = |e| failure::failed(dest, "export", e);
        self.close()?;
        let bytes = temp.data_len().map_err(failed)?;
        temp.publish().map_err(failed).map(|()| bytes)
    }
}
