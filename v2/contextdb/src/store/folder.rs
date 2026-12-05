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

use std::borrow::Borrow;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::SystemTime;

use crate::memory::Quota;
use crate::system::{self, Clock, Folder, Opening};
use crate::types::{Error, Result};

use super::failure::{self, Stored};
use super::{Held, MapCover, Pins, StorageBackend, Store, WrapStorage, disk, locked};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::sync::{Arc, Condvar, Mutex};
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
    pub(super) fn file(path: PathBuf) -> Removed {
        Removed(Some(path), None)
    }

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
            match system::create_dir_in(&beside, temp.as_ref()) {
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
        writing_in(&self.path, dir, quota, options, 0)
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

/// How a writable open treats its data file.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Create {
    #[default]
    IfMissing,
    Never,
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
pub(super) struct DataFile(Arc<dyn StorageBackend>, super::MapCover);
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
            None => Box::new(Plain(file)),
        };
        Ok(DataFile(Arc::from(backend), maps.clone()))
    }

    fn sound(&self) -> io::Result<&dyn StorageBackend> {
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
        let file = self.sound()?;
        let old = file.len()?;
        // A new store's file carries its format line, synced, before any page of the storage library
        let done = file.set_len(len).and_then(|()| match old {
            0 => super::format::mark(file),
            _ => Ok(()),
        });
        let done = done.inspect_err(|_| {
            let cut = old < len && file.set_len(old).is_err();
            self.1.1.fetch_or(cut, Ordering::Release);
        });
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

/// The file as it is.
#[derive(Debug)]
struct Plain(File);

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
        self.0.sync_data()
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

    /// A lock the caller has just taken.
    pub(super) fn taken(file: F) -> Self {
        Locked(Some(file))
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

/// Opens a store file, keeping its contents when it already exists.
pub(super) fn kept(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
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
    match (options.deadline.map(|at| (at, clock)), options.cancel) {
        (None, None) => block().map(Ok),
        (wait, cancel) => system::wait_for(1, wait, cancel, try_lock),
    }
}

/// The writer's mark held shared, within the open's deadline and cancel.
fn mark(
    dir: &Folder,
    options: &WriteOpenOptions,
    clock: &dyn Clock,
) -> io::Result<std::result::Result<Locked, bool>> {
    let mark = dir.open("writer".as_ref(), Opening::Kept)?;
    let waited = within(
        options,
        clock,
        || mark.try_lock_shared(),
        || mark.lock_shared(),
    )?;
    Ok(waited.map(|()| Locked::taken(mark)))
}

/// Who holds `file` past the deadline: a writer holds it alone, readers shared.
fn holder(file: &File, path: PathBuf) -> Error {
    match file.try_lock_shared() {
        Ok(()) => drop(Locked::taken(file)),
        Err(_) => return Error::DatabaseLocked { path },
    }
    Error::HeldByReaders { path }
}

/// Waits for ownership, then marks the writer until it passes the readers gate. Every wait ends
/// at the open's deadline or cancel, and every lock taken is held by a guard, so no refusal
/// leaves one held.
fn take_lock(
    dir: &Folder,
    folder: &Path,
    options: &WriteOpenOptions,
    clock: &dyn Clock,
) -> io::Result<Result<(Locked, Locked, Here)>> {
    let lock = dir.open("lock".as_ref(), Opening::Kept)?;
    let here = match here(&lock, folder, options, clock)? {
        Ok(here) => here,
        Err(refused) => return Ok(Err(refused)),
    };
    let mut held = Vec::new();
    let mut waiting = None;
    match system::create_dir_in(&dir.0, "readers".as_ref()) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        made => made?,
    }
    let path = || folder.to_path_buf();
    for file in [lock, dir.open("readers".as_ref(), Opening::Folder)?] {
        if let Err(cancelled) = within(options, clock, || file.try_lock(), || file.lock())? {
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
            if file.try_lock().is_err() {
                return Ok(Err(holder(&file, path())));
            }
        }
        held.push(Locked::taken(file));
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
    let gate = held.last().expect("the readers gate");
    look_through(gate, dir.1, system::now_millis(clock))?;
    held.pop(); // Release the reader gate after cleanup.
    let lock = held.pop().expect("ownership");
    Ok(Ok((lock, waiting.expect("writer admission mark"), here)))
}

/// Admission at a reader's open, under the writer's mark held alone, which waits for a writer's
/// open. `lock` probed shared says whether a writer exists: none, and the mark is answered, kept
/// across the open so that no writer starts; one past its open holds `data` alone and is read
/// beside; one between `lock` and its mark is let take the mark first. The thread inside this
/// process's own writer open is refused, as its second writer open is.
pub(super) fn admit(folder: &Path, mark: File) -> Stored<Option<Locked>> {
    let lock = File::open(folder.join("lock"))?;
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
        let running = writer_running(folder)?;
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
    WriteDeadline(i64),
}

impl Hold {
    pub(super) fn valid(&self) -> io::Result<bool> {
        Ok(self.locked.metadata()?.len() > 0)
    }

    /// Leaves a file naming `commit` under a name no other file has, an earlier process's
    /// under the same number included. The caller holds the short lock.
    pub(super) fn leave(readers: &Path, commit: u64) -> io::Result<Hold> {
        // Two stores read in one process leave two files.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let (path, file) = loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = readers.join(format!("{}-{n}", std::process::id()));
            let mut open = OpenOptions::new();
            match open.read(true).write(true).create_new(true).open(&path) {
                Ok(file) => break (Removed::file(path), file),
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
        let _gate = Locked::shared(File::open(self.path.path().parent().expect("readers"))?)?;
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
fn oldest_held(gate: &File, own: bool, now: i64) -> io::Result<Option<u64>> {
    let gate = match gate.try_lock() {
        Ok(()) => Locked::taken(gate),
        Err(TryLockError::WouldBlock) => return Ok(Some(0)),
        Err(TryLockError::Error(error)) => return Err(error),
    };
    let oldest = look_through(&gate, own, now);
    gate.release()?;
    oldest
}

/// A reader file's commit, 0 when unreadable, and an idle cursor's deadline.
fn parsed(body: &str) -> (u64, Option<i64>) {
    let (commit, at) = body.trim().split_once(' ').unwrap_or((body.trim(), ""));
    (commit.parse().unwrap_or(0), at.parse().ok())
}

/// Also lets go of an idle cursor, on which no read is in flight, past its deadline at `now`.
/// Looked through again until a walk removes nothing, since one that removes may pass a name.
fn look_through(readers: &File, own: bool, now: i64) -> io::Result<Option<u64>> {
    let (mut oldest, mut removed) = (None, true);
    while std::mem::take(&mut removed) {
        oldest = None;
        system::each_name_in(readers, |name| {
            let mut remove = || removed |= system::unlink_in(readers, name).is_ok();
            let mut file = match system::open_in(readers, name, Opening::Write, own) {
                Ok(file) => file,
                // Its reader let go and removed it since the folder was listed.
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            match file.try_lock() {
                // Nobody holds it: its reader is gone, and may have removed it already.
                Ok(()) => {
                    let locked = Locked::taken(&file);
                    remove();
                    locked.release()
                }
                Err(TryLockError::WouldBlock) => {
                    let mut named = String::new();
                    file.read_to_string(&mut named)?;
                    let (commit, deadline) = parsed(&named);
                    // A `!` left by a writer that stopped before removing it holds nothing.
                    if named == "!" || deadline.is_some_and(|at| now > at) {
                        file.write_all_at(b"!", 0)?;
                        file.set_len(1)?;
                        remove();
                        return Ok(());
                    }
                    oldest = Some(oldest.map_or(commit, |oldest: u64| oldest.min(commit)));
                    Ok(())
                }
                Err(TryLockError::Error(error)) => Err(error),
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

/// Whether the open creates the store, and when there is no `data` to keep, the `CREATING` it
/// creates it in, removed when the creation fails. A creation a cut left is removed first.
fn prepare_open(dir: &Folder, create: Create) -> io::Result<(bool, Option<Removed>)> {
    drop(system::unlink_in(&dir.0, CREATING.as_ref()));
    let found = match dir.open("data".as_ref(), Opening::Read) {
        Ok(data) => Some(data.metadata()?.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    // An empty `data`, a link's included, is made a store where it is
    if found.is_some() && create != Create::Fresh {
        return Ok((found == Some(0), None));
    }
    let creating = Removed::within(dir.0.try_clone()?, CREATING.as_ref(), false);
    Ok((true, Some(creating)))
}
/// Asks for `data` shared without waiting: a writer holds it alone from owning `lock` to its
/// close. Writers never race for it, so the probe's instant never refuses one.
pub(super) fn writer_running(folder: &Path) -> io::Result<bool> {
    let file = match File::open(folder.join("data")) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    match file.try_lock_shared() {
        Ok(()) => {
            Locked::taken(file).release()?;
            Ok(false)
        }
        Err(TryLockError::WouldBlock) => Ok(true),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

/// Opens `folder` for writing, making it when the open may create the store.
pub(super) fn writing(
    folder: &Path,
    quota: &Quota,
    options: &WriteOpenOptions,
    bytes: u64,
) -> Result<Store> {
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
) -> Result<Store> {
    let failed = |e| failure::failed(folder, "open", e);
    let mut cache = quota.lease(bytes, super::CACHE_NEEDED)?;
    let maps: MapCover = Arc::new((
        Mutex::new(cache.peak_lease()),
        Default::default(),
        Default::default(),
    ));
    let clock = options.clock.cloned().unwrap_or_else(system::machine_clock);
    let (lock, waiting, here) = take_lock(&dir, folder, options, &*clock).map_err(failed)??;
    let (open, own) = (|name: &str, how| dir.open(name.as_ref(), how), dir.1);
    let opened = (|| -> Stored<_> {
        let (created, creating) = prepare_open(&dir, options.create)?;
        let name = if creating.is_some() { CREATING } else { "data" };
        let backend = DataFile::over(open(name, Opening::Kept)?, options.storage, &maps)?;
        super::format::opened(&backend, folder)?;
        // Only a writer holds the page maps of its file.
        locked(&maps.0).cover(super::writer_file_index_bytes(redb::StorageBackend::len(
            &backend,
        )?))?;
        // Waits at most for a probe's instant.
        let running = Locked::exclusive(open(name, Opening::Read)?)?;
        if options.memory_limit.is_default() && bytes != 0 {
            bytes = remembered_cache(backend.clone())?;
        }
        cache.grow(bytes.saturating_sub(cache.bytes()))?;
        let pins = Pins::default();
        let gate = open("readers", Opening::Folder)?;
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
                    let now = system::now_millis(&*clock);
                    let external = oldest_held(&gate, own, now).unwrap_or(Some(0));
                    local.into_iter().chain(external).min()
                }
            })
            .create_with_backend(backend)?;
        Ok((Arc::new(data), pins, [running, lock], (created, creating)))
    })();
    let (data, pins, _locks, (created, creating)) =
        opened.map_err(|e| failure::failed(folder, "open", e))?;
    let store = Store {
        data,
        pins,
        _locks,
        here,
        created,
        marks: Default::default(),
        surplus: Default::default(),
        space: super::space::Space::opened(&dir),
        dir,
        held: Held {
            maps,
            folder: folder.into(),
            quota: quota.clone(),
            _cache: cache,
        },
    };
    let failed = |e| failure::failed(folder, "open", e).past_damage(store.past_damage(), folder);
    disk::prepare(&store.data).map_err(failed)?;
    // The commits synced the whole store; the folder is synced once it is named `data`
    if let Some(creating) = creating {
        system::rename_in(&store.dir.0, CREATING.as_ref(), "data".as_ref())
            .map(|()| creating.keep())
            .and_then(|()| store.dir.0.sync_all())
            .map_err(|e| failed(e.into()))?;
    }
    drop(waiting);
    Ok(store)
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
