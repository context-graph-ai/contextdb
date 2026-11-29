//! Machine operations: the host's clock, bounded lock waits, and the maintenance worker.
//! Scheduling reads time only through `Clock`; a timer wake alone never makes a poll due.

use crate::types::Result;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Where the engine gets the time of day.
///
/// The default is the machine's clock. A host or a test supplies its own through
/// [`crate::DatabaseOpenOptions::clock`] or [`crate::ReadSessionOptions::clock`], and then
/// `NOW()` and `DEFAULT NOW()` answer with its time.
pub trait Clock: Send + Sync + 'static {
    /// The time of day. The engine stores it as whole milliseconds since the first moment of
    /// 1970, UTC.
    fn now(&self) -> SystemTime;
}

struct MachineClock;

impl Clock for MachineClock {
    #[allow(
        clippy::disallowed_methods,
        reason = "the machine's clock is the one place the time of day is read"
    )]
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// The machine's clock.
pub(crate) fn machine_clock() -> Arc<dyn Clock> {
    Arc::new(MachineClock)
}

/// The clock's time of day as a stored timestamp: milliseconds since the first moment of 1970,
/// UTC. `write` stamps `DEFAULT NOW()` with it and `query` answers `NOW()` with it.
pub(crate) fn now_millis(clock: &dyn Clock) -> i64 {
    match clock.now().duration_since(UNIX_EPOCH) {
        Ok(after) => after.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

/// Pause between lock attempts; the caller owns the deadline and cancellation checks.
#[allow(clippy::disallowed_methods, reason = "caller bounds wait")]
pub(crate) fn pause() {
    std::thread::sleep(std::time::Duration::from_millis(1));
}

/// Completes a possibly partial operation; cancellation wins over an elapsed deadline.
pub(crate) fn wait_for(
    length: usize,
    wait: Option<(SystemTime, &dyn Clock)>,
    cancel: Option<&std::sync::atomic::AtomicBool>,
    mut attempt: impl FnMut(usize) -> std::io::Result<usize>,
) -> std::io::Result<std::result::Result<(), bool>> {
    use std::io::ErrorKind;
    let mut at = 0;
    while at < length {
        let was = at;
        match attempt(at) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) if at + n == length => return Ok(Ok(())),
            Ok(n) => at += n,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(e) => return Err(e),
        }
        if cancel.is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire)) {
            return Ok(Err(true));
        }
        if wait.is_some_and(|(deadline, clock)| clock.now() >= deadline) {
            return Ok(Err(false));
        }
        if at == was {
            pause();
        }
    }
    Ok(Ok(()))
}

/// Independent worker wake state; it never owns the writing handles.
#[derive(Default)]
pub(crate) struct Signal {
    state: Mutex<(bool, bool, u64)>,
    woken: Condvar,
}

impl Signal {
    pub(crate) fn wake(&self) {
        locked(&self.state).1 = true;
        self.woken.notify_all();
    }

    pub(crate) fn generation(&self) -> u64 {
        locked(&self.state).2
    }

    pub(crate) fn progress(&self) {
        locked(&self.state).2 += 1;
        self.woken.notify_all();
    }

    pub(crate) fn wait_progress(&self, generation: u64) -> bool {
        let waited = self.woken.wait_while(locked(&self.state), |state| {
            !state.0 && state.2 == generation
        });
        !waited.unwrap_or_else(PoisonError::into_inner).0
    }

    pub(crate) fn stop(&self) {
        locked(&self.state).0 = true;
        self.woken.notify_all();
    }
}

/// Starts an engine-owned thread; callers join it before releasing their owner.
#[allow(clippy::disallowed_methods, reason = "engine workers start only here")]
pub(crate) fn launch(
    run: impl FnOnce() + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new().spawn(run)
}

/// A timer wakes maintenance; the handle's clock decides when to poll.
pub(crate) fn worker(
    signal: Arc<Signal>,
    clock: Arc<dyn Clock>,
    poll: impl Fn() -> u64 + Send + 'static,
    mut cycle: impl FnMut(bool) -> Result<bool> + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    let mut last = now_millis(&*clock);
    launch(move || {
        let (mut again, mut partial) = (false, false);
        loop {
            // The host clock may block or call back into the engine.
            let elapsed = now_millis(&*clock).saturating_sub(last).max(0) as u64;
            let poll = poll();
            let mut state = locked(&signal.state);
            if state.0 {
                return;
            }
            if elapsed >= poll {
                partial = true;
            } else if !again && !state.1 {
                let delay = Duration::from_millis(poll - elapsed);
                if wait_at_most(&signal.woken, state, delay).0 {
                    return;
                }
                continue;
            }
            state.1 = false;
            drop(state);
            // The cycle keeps its own report; the sealing clock is the last sealing cycle's.
            again = cycle(partial).unwrap_or(false);
            if partial {
                last = now_millis(&*clock);
            }
            partial &= again;
        }
    })
}

/// Waits on `woken` for at most `at_most`, and takes a lock poisoned meanwhile as it is.
pub(crate) fn wait_at_most<'a, T>(
    woken: &Condvar,
    held: MutexGuard<'a, T>,
    at_most: Duration,
) -> MutexGuard<'a, T> {
    let woken = woken.wait_timeout(held, at_most);
    woken.unwrap_or_else(PoisonError::into_inner).0
}

/// Waits until `listener` has a connection waiting or `stop` can be read; true when `stop` can.
pub(crate) fn wait_readable(
    listener: &impl std::os::fd::AsFd,
    stop: &impl std::os::fd::AsFd,
) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    let fd = |fd: std::os::fd::BorrowedFd<'_>| libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let mut fds = [fd(listener.as_fd()), fd(stop.as_fd())];
    // SAFETY: `fds` holds the two records the count names, alive for the whole call.
    if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(fds[1].revents != 0)
}

/// Removes `name` from the open `directory`, wherever that directory has since been moved.
pub(crate) fn unlink_in(directory: &std::fs::File, name: &str) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let name = std::ffi::CString::new(name).map_err(std::io::Error::other)?;
    unlinked_at(directory.as_raw_fd(), &name, 0)
}

fn unlinked_at(at: std::os::fd::RawFd, name: &std::ffi::CStr, flags: i32) -> std::io::Result<()> {
    // SAFETY: `name` is a NUL-terminated string alive for the call, the descriptor is open.
    if unsafe { libc::unlinkat(at, name.as_ptr(), flags) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Removes the folder `name` from the open `directory` with all it holds, wherever that
/// directory has since been moved, never following a link out of it.
pub(crate) fn remove_dir_all_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
) -> std::io::Result<()> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    let name = std::ffi::CString::new(name.as_bytes()).map_err(std::io::Error::other)?;
    removed_at(directory.as_raw_fd(), &name)
}

/// Makes the folder `name` in the open `directory`, wherever that directory has since been moved.
pub(crate) fn create_dir_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
) -> std::io::Result<()> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    let name = std::ffi::CString::new(name.as_bytes()).map_err(std::io::Error::other)?;
    // SAFETY: `name` is a NUL-terminated string alive for the call, the descriptor is open.
    if unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), 0o777) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Opens `name` in the open `directory` for reading, a folder when `folder` is set, wherever
/// that directory has since been moved, never following a link.
pub(crate) fn open_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
    folder: bool,
) -> std::io::Result<std::fs::File> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    let name = std::ffi::CString::new(name.as_bytes()).map_err(std::io::Error::other)?;
    opened_at(directory.as_raw_fd(), &name, folder).map(std::fs::File::from)
}

fn opened_at(
    at: std::os::fd::RawFd,
    name: &std::ffi::CStr,
    folder: bool,
) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::{FromRawFd, OwnedFd};
    let kind = if folder { libc::O_DIRECTORY } else { 0 };
    let flags = libc::O_RDONLY | kind | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `name` is a NUL-terminated string alive for the call, `at` is open, and a
    // descriptor the call opens is owned by nothing else.
    let opened = unsafe {
        let fd = libc::openat(at, name.as_ptr(), flags);
        (fd >= 0).then(|| OwnedFd::from_raw_fd(fd))
    };
    opened.ok_or_else(std::io::Error::last_os_error)
}

/// A path that reaches the open `directory`: on Linux through the process's own table of open
/// files, so it follows the folder wherever it moves; on macOS the folder's path when asked.
#[cfg(target_os = "linux")]
pub(crate) fn fd_path(directory: &std::fs::File) -> std::io::Result<std::path::PathBuf> {
    use std::os::fd::AsRawFd;
    Ok(format!("/proc/self/fd/{}", directory.as_raw_fd()).into())
}

#[cfg(target_vendor = "apple")]
pub(crate) fn fd_path(directory: &std::fs::File) -> std::io::Result<std::path::PathBuf> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    let mut path = [0u8; libc::PATH_MAX as usize];
    // SAFETY: `F_GETPATH` writes at most `PATH_MAX` bytes, ending in NUL, into `path`.
    if unsafe { libc::fcntl(directory.as_raw_fd(), libc::F_GETPATH, path.as_mut_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let end = path.iter().position(|b| *b == 0).unwrap_or(path.len());
    Ok(std::ffi::OsStr::from_bytes(&path[..end]).into())
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
pub(crate) fn fd_path(_: &std::fs::File) -> std::io::Result<std::path::PathBuf> {
    Err(std::io::ErrorKind::Unsupported.into())
}

fn removed_at(at: std::os::fd::RawFd, name: &std::ffi::CStr) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let folder = match opened_at(at, name, true) {
        Ok(folder) => folder,
        Err(error) if matches!(error.raw_os_error(), Some(libc::ENOTDIR | libc::ELOOP)) => {
            return unlinked_at(at, name, 0);
        }
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    // SAFETY: the stream reads a copy of the open descriptor and closes it; each entry's name
    // is copied out before the next read.
    unsafe {
        let copy = libc::dup(folder.as_raw_fd());
        let stream = libc::fdopendir(copy);
        if stream.is_null() {
            let error = std::io::Error::last_os_error();
            if copy >= 0 {
                libc::close(copy);
            }
            return Err(error);
        }
        loop {
            let entry = libc::readdir(stream);
            if entry.is_null() {
                break;
            }
            names.push(std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()).to_owned());
        }
        libc::closedir(stream);
    }
    for name in names
        .iter()
        .filter(|n| !matches!(n.to_bytes(), b"." | b".."))
    {
        removed_at(folder.as_raw_fd(), name)?;
    }
    drop(folder);
    unlinked_at(at, name, libc::AT_REMOVEDIR)
}

/// Moves `old` to `new` in the open `directory`, wherever it has since been moved, in one step
/// that refuses, with `AlreadyExists`, when `new` is there. A system or file system without
/// such a move refuses too; nothing falls back to a plain rename.
pub(crate) fn rename_no_replace_in(
    directory: &std::fs::File,
    old: &std::ffi::OsStr,
    new: &std::ffi::OsStr,
) -> std::io::Result<()> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    let c = |name: &std::ffi::OsStr| std::ffi::CString::new(name.as_bytes());
    let (old, new) = (
        c(old).map_err(std::io::Error::other)?,
        c(new).map_err(std::io::Error::other)?,
    );
    let at = directory.as_raw_fd();
    #[cfg(target_os = "linux")]
    // SAFETY: both names are NUL-terminated strings alive for the call, the descriptor is open.
    let moved = unsafe {
        let flag = libc::RENAME_NOREPLACE;
        libc::syscall(
            libc::SYS_renameat2,
            at,
            old.as_ptr(),
            at,
            new.as_ptr(),
            flag,
        )
    };
    #[cfg(target_vendor = "apple")]
    // SAFETY: both names are NUL-terminated strings alive for the call, the descriptor is open.
    let moved =
        unsafe { libc::renameatx_np(at, old.as_ptr(), at, new.as_ptr(), libc::RENAME_EXCL) };
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    let moved = {
        drop((old, new, at));
        -2
    };
    match moved {
        0 => Ok(()),
        -2 => Err(std::io::ErrorKind::Unsupported.into()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// The memory the process may use: the smallest of the machine's, from /proc or `sysconf`, and
/// every control group limit from its own group up to the root.
pub(crate) fn machine_memory() -> Option<u64> {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    let meminfo = read("/proc/meminfo");
    let total = meminfo.lines().find_map(|line| {
        line.strip_prefix("MemTotal:")?
            .trim_end_matches("kB")
            .trim()
            .parse::<u64>()
            .ok()?
            .checked_mul(1024)
    });
    #[cfg(unix)]
    // SAFETY: `sysconf` reads a system constant and touches no memory of ours.
    let sys = |name| u64::try_from(unsafe { libc::sysconf(name) }).ok();
    #[cfg(unix)]
    let total = total.or_else(|| sys(libc::_SC_PHYS_PAGES)?.checked_mul(sys(libc::_SC_PAGESIZE)?));
    let groups = read("/proc/self/cgroup");
    let group = groups.lines().find_map(|line| line.strip_prefix("0::"));
    let caps = std::path::Path::new(group.unwrap_or(""))
        .ancestors()
        .filter_map(|at| {
            let max = read(&format!("/sys/fs/cgroup{}/memory.max", at.display()));
            max.trim().parse::<u64>().ok()
        });
    total.into_iter().chain(caps).min()
}

/// The writer's undeclared limit.
pub(crate) fn default_memory_limit(floor: u64) -> u64 {
    crate::memory::default_limit(machine_memory(), floor)
}

/// Takes a lock. None of this part's locks is held across a step that can leave what the lock
/// guards half changed, so a holder that panicked left it whole.
pub(crate) fn locked<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes a lock nobody holds, poisoned or not, as [`locked`] does; `None` while another holds it.
pub(crate) fn try_locked<T>(lock: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match lock.try_lock() {
        Ok(held) => Some(held),
        Err(TryLockError::Poisoned(held)) => Some(held.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}
