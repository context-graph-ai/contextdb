//! One writer at a time. The lock is on the file `lock`, and the operating system gives it back when
//! a process dies. A read session never keeps it: it only looks (`admit`).

use std::collections::BTreeMap;
use std::fs::{File, TryLockError};
use std::io::{self, Write as _};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Condvar, Mutex};
use std::thread::ThreadId;

use super::failure::Stored;
use super::file_lock::Locked;
use super::locked;
use super::open_for_writing::WriteOpenOptions;
use super::readers::remove_stale_readers;
use crate::system::{self, Clock, Folder, Opening};
use crate::types::{Error, Result};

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
pub(super) fn within(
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
pub(super) fn take_lock(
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
    remove_stale_readers(
        held.last().expect("the readers gate"),
        dir.1,
        system::monotonic_millis(clock),
        |_| {},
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
