//! Machine operations: the host's clock, bounded lock waits, and the maintenance worker.
//! Scheduling reads time only through `Clock`; a timer wake alone never makes a poll due.

use crate::types::{Error, Result, StoreId, Uuid};
use std::panic::{AssertUnwindSafe, catch_unwind};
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

/// Makes a store's id. The one place in the engine that draws a random number.
#[allow(
    clippy::disallowed_methods,
    reason = "store ids are generated only here"
)]
pub(crate) fn new_store_id() -> StoreId {
    StoreId(Uuid::new_v4())
}

/// Pause between lock attempts; the caller owns the deadline and cancellation checks.
///
/// Timed retry waits (`pause` and timed `stopped_within`) are allowed only inside `system` and
/// only where the OS offers no wakeup event for the condition (`flock` with deadline/cancel, or
/// `EMFILE`/`ENFILE` descriptor recovery) — never to synchronize threads.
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

    /// Admits one try after a failure: true for a pending wake, which it takes, or once
    /// `interval` has passed with none; false once stopped. Progress wakes it to wait again.
    fn admit(&self, interval: Duration) -> bool {
        let waited = self
            .woken
            .wait_timeout_while(locked(&self.state), interval, |state| !state.0 && !state.1);
        let mut state = waited.unwrap_or_else(PoisonError::into_inner).0;
        state.1 = false;
        !state.0
    }
}

/// Starts an engine-owned thread; callers join it before releasing their owner.
#[allow(clippy::disallowed_methods, reason = "engine workers start only here")]
pub(crate) fn launch(
    run: impl FnOnce() + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new().spawn(run)
}

/// A timer wakes maintenance; the handle's clock decides when to poll. A turn that fails is
/// told to `failed` when its cycle has not published it, and is tried again once a wake, which
/// the try takes, or one poll interval admits it: the last good poll's, else `poll.0`.
pub(crate) fn worker(
    signal: Arc<Signal>,
    clock: Arc<dyn Clock>,
    poll: (u64, impl Fn() -> Result<u64> + Send + 'static),
    mut cycle: impl FnMut(bool) -> Result<bool> + Send + 'static,
    failed: impl Fn(String) + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    launch(move || {
        let (mut last, mut interval) = (None, poll.0);
        let (mut again, mut partial, mut retry) = (false, false, false);
        loop {
            let admitted = std::mem::take(&mut retry);
            if admitted && !signal.admit(Duration::from_millis(interval)) {
                return;
            }
            let turn = catch_unwind(AssertUnwindSafe(|| {
                // The host clock may block or call back into the engine.
                let since = match last {
                    Some(at) => at,
                    None => *last.insert(now_millis(&*clock)),
                };
                let elapsed = now_millis(&*clock).saturating_sub(since).max(0) as u64;
                interval = (poll.1)()?;
                let mut state = locked(&signal.state);
                if state.0 {
                    return Ok(true);
                }
                if elapsed >= interval {
                    partial = true;
                } else if !admitted && !again && !state.1 {
                    let delay = Duration::from_millis(interval - elapsed);
                    return Ok(wait_at_most(&signal.woken, state, delay).0);
                }
                // A wake that came after a try's admission is left for the next turn.
                state.1 &= admitted;
                drop(state);
                // The cycle has published its own failure; the sealing clock is the last
                // sealing cycle's.
                let cycled = cycle(partial);
                (again, retry) = (*cycled.as_ref().unwrap_or(&false), cycled.is_err());
                if partial {
                    last = Some(now_millis(&*clock));
                }
                partial &= again;
                Ok(false)
            }));
            match turn.unwrap_or_else(|panic| Err(panicked(&*panic))) {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    failed(error.to_string());
                    retry = true;
                }
            }
        }
    })
}

/// What a caught panic said.
pub(crate) fn panic_text(payload: &(dyn std::any::Any + Send)) -> &str {
    let text = payload.downcast_ref::<&str>().copied();
    let text = text.or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    text.unwrap_or("non-string panic payload")
}

/// A caught panic of maintenance as its failure.
pub(crate) fn panicked(payload: &(dyn std::any::Any + Send)) -> Error {
    Error::MaintenanceFailed {
        reason: format!("panic: {}", panic_text(payload)),
    }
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

/// The one place the engine calls `libc::poll`. A finite `timeout_ms` is allowed only where the
/// OS offers no wakeup event for the condition (such as `EMFILE`/`ENFILE` descriptor recovery),
/// never as a substitute for synchronization.
#[allow(
    clippy::disallowed_methods,
    reason = "single OS poll entry point; finite timeout only where OS has no wakeup event"
)]
fn poll_fds(fds: &mut [libc::pollfd], timeout_ms: libc::c_int) -> std::io::Result<()> {
    let count = libc::nfds_t::try_from(fds.len()).expect("poll_fds count fits nfds_t");
    // SAFETY: `fds` holds `count` valid records, alive for the whole call.
    if unsafe { libc::poll(fds.as_mut_ptr(), count, timeout_ms) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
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
    poll_fds(&mut fds, -1)?;
    Ok(fds[1].revents != 0)
}

/// Whether `error` is the process or the system out of file descriptors.
pub(crate) fn out_of_descriptors(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

/// A descriptor held back for the moment the process has no other: giving it up lets a listener
/// at the limit take one connection off its queue.
pub(crate) fn spare_descriptor() -> Option<std::fs::File> {
    std::fs::File::open("/dev/null").ok()
}

/// Waits on `stop` for at most `at_most`; true when `stop` can be read.
///
/// Used only when the process is out of file descriptors and the spare descriptor could not be
/// reopened: POSIX has no wakeup event for "a descriptor was freed", so this bounds retry rate
/// while still waking immediately if `stop` fires.
pub(crate) fn stopped_within(
    stop: &impl std::os::fd::AsFd,
    at_most: Duration,
) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    let mut fds = [libc::pollfd {
        fd: stop.as_fd().as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    }];
    let wait = libc::c_int::try_from(at_most.as_millis()).unwrap_or(libc::c_int::MAX);
    poll_fds(&mut fds, wait)?;
    Ok(fds[0].revents != 0)
}

/// Reserves the disk blocks of `amount` bytes of `file` from `start`; false where the file's
/// system cannot.
#[cfg(target_os = "linux")]
pub(crate) fn reserve(
    file: &std::fs::File,
    start: libc::off_t,
    amount: libc::off_t,
) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd;
    loop {
        // SAFETY: the file descriptor and the checked positive extent are valid.
        match unsafe { libc::posix_fallocate(file.as_raw_fd(), start, amount) } {
            0 => return Ok(true),
            libc::EINTR => {}
            libc::EINVAL | libc::EOPNOTSUPP => return Ok(false),
            other => return Err(std::io::Error::from_raw_os_error(other)),
        }
    }
}

/// The bytes free to an unprivileged user on the disk the open `file` is on.
pub(crate) fn free_bytes(file: &std::fs::File) -> std::io::Result<u64> {
    use std::os::fd::AsRawFd;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the descriptor is open for the call, which fills `stats` on success.
    if unsafe { libc::fstatvfs(file.as_raw_fd(), stats.as_mut_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: the call succeeded, so `stats` is filled.
    let stats = unsafe { stats.assume_init() };
    // The two counts are narrower than `u64` on some systems.
    let bytes = |blocks: u64, size: u64| blocks.saturating_mul(size);
    Ok(bytes(widen(stats.f_bavail), widen(stats.f_frsize)))
}

fn widen(n: impl Into<u64>) -> u64 {
    n.into()
}

/// Removes `name` from the open `directory`, wherever that directory has since been moved.
pub(crate) fn unlink_in(directory: &std::fs::File, name: &std::ffi::OsStr) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    unlinked_at(directory.as_raw_fd(), &c_name(name)?, 0)
}

fn c_name(name: &std::ffi::OsStr) -> std::io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(name.as_bytes()).map_err(std::io::Error::other)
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
    use std::os::fd::AsRawFd;
    removed_at(directory.as_raw_fd(), &c_name(name)?)
}

/// Makes the folder `name` in the open `directory`, wherever that directory has since been moved.
pub(crate) fn create_dir_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
    mode: libc::mode_t,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let name = c_name(name)?;
    // SAFETY: `name` is a NUL-terminated string alive for the call, the descriptor is open.
    if unsafe { libc::mkdirat(directory.as_raw_fd(), name.as_ptr(), mode) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// How [`open_in`] opens a file: a folder, to read, to read and write, to read and write made
/// when missing, the same made for its owner alone, to write made empty, or to read and write
/// made new, refused when there.
#[derive(Clone, Copy)]
pub(crate) enum Opening {
    Folder,
    Read,
    Write,
    Kept,
    Private,
    Replaced,
    New,
}

/// Opens `name` in the open `directory` as `how` says, wherever that directory has since been
/// moved, and only when `own`, in a folder this library made for itself, not through a link.
pub(crate) fn open_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
    how: Opening,
    own: bool,
) -> std::io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    opened_at(directory.as_raw_fd(), &c_name(name)?, how, own).map(std::fs::File::from)
}

/// An open folder, and whether it is one this library made for itself, in which nothing is
/// opened through a link.
pub(crate) struct Folder(pub(crate) std::fs::File, pub(crate) bool);
impl Folder {
    /// Opens `name` in the folder as `how` says, under the folder's rule for links.
    pub(crate) fn open(
        &self,
        name: &std::ffi::OsStr,
        how: Opening,
    ) -> std::io::Result<std::fs::File> {
        open_in(&self.0, name, how, self.1)
    }
}

fn opened_at(
    at: std::os::fd::RawFd,
    name: &std::ffi::CStr,
    how: Opening,
    own: bool,
) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::{FromRawFd, OwnedFd};
    let mode = if matches!(how, Opening::Private) {
        0o600
    } else {
        0o666
    };
    let how = match how {
        Opening::Folder => libc::O_RDONLY | libc::O_DIRECTORY,
        Opening::Read => libc::O_RDONLY,
        Opening::Write => libc::O_RDWR,
        Opening::Kept | Opening::Private => libc::O_RDWR | libc::O_CREAT,
        Opening::Replaced => libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC,
        Opening::New => libc::O_RDWR | libc::O_CREAT | libc::O_EXCL,
    };
    let flags = how | libc::O_CLOEXEC | if own { libc::O_NOFOLLOW } else { 0 };
    // SAFETY: `name` is a NUL-terminated string alive for the call, `at` is open, and a
    // descriptor the call opens is owned by nothing else.
    let opened = unsafe {
        let fd = libc::openat(at, name.as_ptr(), flags, mode as libc::c_uint);
        (fd >= 0).then(|| OwnedFd::from_raw_fd(fd))
    };
    opened.ok_or_else(std::io::Error::last_os_error)
}

fn removed_at(at: std::os::fd::RawFd, name: &std::ffi::CStr) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let folder = match opened_at(at, name, Opening::Folder, true) {
        Ok(folder) => std::fs::File::from(folder),
        Err(error) if matches!(error.raw_os_error(), Some(libc::ENOTDIR | libc::ELOOP)) => {
            return unlinked_at(at, name, 0);
        }
        Err(error) => return Err(error),
    };
    // Walked again until empty: a walk that removes may pass over a name.
    let mut found = true;
    while std::mem::take(&mut found) {
        each_name_in(&folder, |name| {
            found = true;
            removed_at(folder.as_raw_fd(), &c_name(name)?)
        })?;
    }
    drop(folder);
    unlinked_at(at, name, libc::AT_REMOVEDIR)
}

/// Hands `each` the names in the open `directory` one at a time, its own `.` and `..` left out,
/// from the top, until `each` refuses one. A failure to read the directory is returned, never
/// taken for its end.
pub(crate) fn each_name_in(
    directory: &std::fs::File,
    mut each: impl FnMut(&std::ffi::OsStr) -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::os::{fd::AsRawFd, unix::ffi::OsStrExt};
    /// The stream, closed however the walk ends, an unwinding `each` included.
    struct Stream(std::ptr::NonNull<libc::DIR>);
    impl Drop for Stream {
        fn drop(&mut self) {
            // SAFETY: the stream is open and closed only here.
            unsafe { libc::closedir(self.0.as_ptr()) };
        }
    }
    // SAFETY: the stream reads a copy of the open descriptor, which it owns once open; each
    // entry's name is used before the next read, and the thread's error number is cleared
    // before each read so that an end and a failure are told apart.
    unsafe {
        let copy = libc::dup(directory.as_raw_fd());
        if copy < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let Some(stream) = std::ptr::NonNull::new(libc::fdopendir(copy)) else {
            let error = std::io::Error::last_os_error();
            libc::close(copy);
            return Err(error);
        };
        let stream = Stream(stream);
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let errno = libc::__errno_location();
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let errno = libc::__error();
        // The copy shares the folder's place with the open descriptor: start from the top.
        libc::rewinddir(stream.0.as_ptr());
        loop {
            *errno = 0;
            let entry = libc::readdir(stream.0.as_ptr());
            if entry.is_null() {
                let error = std::io::Error::last_os_error();
                return if error.raw_os_error() == Some(0) {
                    Ok(())
                } else {
                    Err(error)
                };
            }
            let name = std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()).to_bytes();
            if !matches!(name, b"." | b"..") {
                each(std::ffi::OsStr::from_bytes(name))?;
            }
        }
    }
}

/// Moves `old` over `new` in the open `directory`, wherever it has since been moved.
pub(crate) fn rename_in(
    directory: &std::fs::File,
    old: &std::ffi::OsStr,
    new: &std::ffi::OsStr,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let (old, new, at) = (c_name(old)?, c_name(new)?, directory.as_raw_fd());
    // SAFETY: both names are NUL-terminated strings alive for the call, the descriptor is open.
    if unsafe { libc::renameat(at, old.as_ptr(), at, new.as_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Moves `old` to `new` in the open `directory`, wherever it has since been moved, in one step
/// that refuses, with `AlreadyExists`, when `new` is there. A system or file system without
/// such a move refuses too; nothing falls back to a plain rename.
pub(crate) fn rename_no_replace_in(
    directory: &std::fs::File,
    old: &std::ffi::OsStr,
    new: &std::ffi::OsStr,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let (old, new, at) = (c_name(old)?, c_name(new)?, directory.as_raw_fd());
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
pub(crate) fn default_memory_limit(minimum: u64) -> u64 {
    crate::memory::default_writer_memory_limit_bytes(machine_memory(), minimum)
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

/// The first page of a file mapped shared, so every program that maps it reads and changes one
/// set of numbers; the page is unmapped when this is dropped. The file is never made shorter
/// while it is mapped: a page that is not there would end the program that touched it.
pub(crate) struct SharedPage(std::ptr::NonNull<std::sync::atomic::AtomicU64>);

// SAFETY: the page is only ever reached through its atomic numbers.
unsafe impl Send for SharedPage {}
// SAFETY: as above.
unsafe impl Sync for SharedPage {}

impl SharedPage {
    /// The bytes mapped, and the numbers they hold.
    pub(crate) const BYTES: u64 = 4096;
    const NUMBERS: usize = Self::BYTES as usize / 8;

    /// Maps the first page of `file`, open to read and write, which the caller has made at
    /// least a page long.
    pub(crate) fn map(file: &std::fs::File) -> std::io::Result<SharedPage> {
        use std::os::fd::AsRawFd;
        let (both, shared) = (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED);
        let null = std::ptr::null_mut();
        // SAFETY: a new mapping of a page the file holds; nothing else is mapped at its address.
        let at = unsafe { libc::mmap(null, Self::NUMBERS * 8, both, shared, file.as_raw_fd(), 0) };
        match std::ptr::NonNull::new(at.cast()) {
            Some(at) if at.as_ptr() != libc::MAP_FAILED.cast() => Ok(SharedPage(at)),
            _ => Err(std::io::Error::last_os_error()),
        }
    }

    /// The number at `n`, of the 512 the page holds.
    pub(crate) fn number(&self, n: usize) -> &std::sync::atomic::AtomicU64 {
        assert!(n < Self::NUMBERS, "a number on the page");
        // SAFETY: the page is mapped while `self` lives, aligned, and `n` is inside it.
        unsafe { &*self.0.as_ptr().add(n) }
    }
}

impl Drop for SharedPage {
    fn drop(&mut self) {
        // SAFETY: the page was mapped by `map` and no reference to it outlives `self`.
        unsafe { libc::munmap(self.0.as_ptr().cast(), Self::NUMBERS * 8) };
    }
}
