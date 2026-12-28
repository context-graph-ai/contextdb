//! Machine operations: the host's clock, bounded lock waits, and the maintenance worker.
//! Scheduling reads time only through `Clock`; a timer wake alone never makes a poll due.

mod launch;
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod tests;
pub(crate) use launch::{Threads, launch, run_at_low_priority};

use crate::types::{Error, StoreId, Uuid, excerpt};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::{ContextV7, Timestamp};

/// Where the engine gets the time of day, and the time that passes.
///
/// The default is the machine's clock. A host or a test supplies its own through
/// [`crate::DatabaseOpenOptions::clock`] or [`crate::ReadSessionOptions::clock`], and then
/// `NOW()` and `DEFAULT NOW()` answer with its time.
pub trait Clock: Send + Sync + 'static {
    /// The time of day. The engine stores it as whole milliseconds since the first moment of
    /// 1970, UTC.
    fn now(&self) -> SystemTime;

    /// The time since the machine was started. It only goes forward, whatever the time of day is
    /// set to, and every program of the machine reads the same. It measures the time limits of a
    /// read and of a cursor, how long a write waits for a trigger's code, and
    /// `STORAGE_COMPACTION MIN_INTERVAL`. Give your own only to move time by hand
    /// in a test; then every program that opens the store takes the same one.
    fn monotonic(&self) -> Duration {
        let mut at = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `at` is a valid place for the answer, alive for the whole call, which fails
        // only for another place or a clock the system does not have.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut at) };
        Duration::new(at.tv_sec as u64, at.tv_nsec as u32)
    }
}

pub(crate) struct MachineClock;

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
#[allow(
    clippy::disallowed_methods,
    reason = "a time of day is counted from 1970; time that passed is told by the clock's monotonic"
)]
pub(crate) fn now_millis(clock: &dyn Clock) -> i64 {
    match clock.now().duration_since(UNIX_EPOCH) {
        Ok(after) => after.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

/// [`Clock::monotonic`] in whole milliseconds, as a reader's file keeps the end of its cursor.
pub(crate) fn monotonic_millis(clock: &dyn Clock) -> u64 {
    clock.monotonic().as_millis() as u64
}

/// What `read` reads of a program's clock, whose code may panic.
pub(crate) fn sample<T>(clock: &dyn Clock, read: fn(&dyn Clock) -> T) -> std::thread::Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| read(clock)))
}

/// Makes a store's id.
pub(crate) fn new_store_id() -> StoreId {
    StoreId(random_uuid())
}

/// Random bytes of the operating system, which a forked process does not share.
#[allow(clippy::disallowed_methods, reason = "random ids are made only here")]
fn random_uuid() -> Uuid {
    Uuid::new_v4()
}

/// Makes the id of a row at `now`, the time of its statement in milliseconds, as a UUID of
/// version 7: the time, a count that rises, and random bits, so that no other machine makes it
/// too. The ids of one process rise, also while its clocks stand or go back; a time before 1970
/// counts as 1970.
pub(crate) fn new_row_id(now: i64) -> Uuid {
    static COUNT: Mutex<ContextV7> = Mutex::new(ContextV7::new());
    let now = Duration::from_millis(now.max(0) as u64);
    Uuid::new_v7(Timestamp::from_unix(
        &COUNT,
        now.as_secs(),
        now.subsec_nanos(),
    ))
}

/// What the ids are made from that the rows already there get in a column added with
/// `DEFAULT uuidv7()`: random bytes of the operating system, so that one row has the same id
/// however often it is asked for and no other machine or forked process makes it.
#[derive(Debug, Clone)]
pub struct RowIds(Uuid);

impl RowIds {
    pub(crate) fn new() -> Self {
        Self(random_uuid())
    }

    /// The UUID of version 7 of the row stored under `row`, in a column added at `now`.
    pub(crate) fn of(&self, now: i64, row: &[u8]) -> Uuid {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        let hashes = BuildHasherDefault::<DefaultHasher>::new();
        let half = |half: u8| hashes.hash_one((self.0, half, row)).to_ne_bytes();
        let random = [half(0), half(1)].concat();
        let random = random.first_chunk().expect("two halves of eight bytes");
        uuid::Builder::from_unix_timestamp_millis(now.max(0) as u64, random).into_uuid()
    }
}

/// Pause between attempts to take a file lock or read the writer's job report.
///
/// Timed retry waits (`pause` and timed `stopped_within`) are allowed only inside `system` and
/// only where the OS offers no wakeup event for the condition (`flock` with deadline/cancel, a missing job file, or
/// `EMFILE`/`ENFILE` descriptor recovery) — never to synchronize threads.
#[allow(clippy::disallowed_methods, reason = "caller bounds wait")]
pub(crate) fn pause(at_most: Duration) {
    std::thread::sleep(at_most);
}

/// Completes a possibly partial operation; a cancel wins over a wait that `late` ends.
pub(crate) fn wait_for(
    length: usize,
    late: impl Fn() -> bool,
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
        if late() {
            return Ok(Err(false));
        }
        if at == was {
            pause(Duration::from_millis(1));
        }
    }
    Ok(Ok(()))
}

pub(crate) const INDEX_DAMAGE: u32 = 1 << 31;

/// Every change that can end a wait advances the same counter, including returned memory.
pub(crate) struct Signal {
    pub(crate) notice: Arc<crate::memory::Notice>,
    pub(crate) work: std::sync::atomic::AtomicU32,
    pub(crate) purges: std::sync::atomic::AtomicUsize,
    stopped: std::sync::atomic::AtomicBool,
}
impl Signal {
    pub(crate) fn new(notice: Arc<crate::memory::Notice>) -> Self {
        Self {
            notice,
            work: u32::MAX.into(),
            purges: 0.into(),
            stopped: false.into(),
        }
    }
    pub(crate) fn wake(&self) {
        self.name(u32::MAX)
    }
    pub(crate) fn name(&self, work: u32) {
        self.work
            .fetch_or(work, std::sync::atomic::Ordering::SeqCst);
        self.changed();
    }
    pub(crate) fn changes(&self) -> u64 {
        let _change = crate::memory::Place::<7>::take();
        *locked(&self.notice.changes)
    }
    pub(crate) fn changed(&self) {
        self.notice.changed()
    }
    pub(crate) fn wait(&self, seen: u64, at_most: Duration) {
        let _change = crate::memory::Place::<7>::take();
        let _wait =
            self.notice
                .woken
                .wait_timeout_while(locked(&self.notice.changes), at_most, |n| {
                    *n == seen && !self.stopped()
                });
    }
    pub(crate) fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed()
    }
    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// What a caught panic said.
pub(crate) fn panic_text(payload: &(dyn std::any::Any + Send)) -> &str {
    let text = payload.downcast_ref::<&str>().copied();
    let text = text.or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    text.unwrap_or("non-string panic payload")
}

/// A caught panic of maintenance as its failure.
pub(crate) fn panicked(payload: &(dyn std::any::Any + Send)) -> Error {
    Error::MaintenancePanicked {
        panic: excerpt(panic_text(payload)),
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

/// Makes the folder `name` in the open `directory` when it is missing. One that another program
/// makes meanwhile is the same folder.
pub(crate) fn ensure_dir_in(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
    mode: libc::mode_t,
) -> std::io::Result<()> {
    match create_dir_in(directory, name, mode) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        made => made,
    }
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
    use std::os::{fd::IntoRawFd, unix::ffi::OsStrExt};
    /// The stream, closed however the walk ends, an unwinding `each` included.
    struct Stream(std::ptr::NonNull<libc::DIR>);
    impl Drop for Stream {
        fn drop(&mut self) {
            // SAFETY: the stream is open and closed only here.
            unsafe { libc::closedir(self.0.as_ptr()) };
        }
    }
    // Not `dup`: its copy would stay open in a program that another thread starts meanwhile.
    let copy = directory.try_clone()?.into_raw_fd();
    // SAFETY: the stream reads a copy of the open descriptor, which it owns once open; each
    // entry's name is used before the next read, and the thread's error number is cleared
    // before each read so that an end and a failure are told apart.
    unsafe {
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

#[derive(Default)]
pub(crate) struct Ordered<T, const N: usize>(Mutex<T>);
impl<T, const N: usize> Ordered<T, N> {
    pub(crate) fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }
}
pub(crate) fn ordered<T, const N: usize>(lock: &Ordered<T, N>) -> Guard<'_, T, N> {
    let place = crate::memory::Place::take();
    Guard(locked(&lock.0), place)
}
pub(crate) struct Guard<'a, T, const N: usize>(MutexGuard<'a, T>, crate::memory::Place<N>);
impl<T, const N: usize> std::ops::Deref for Guard<'_, T, N> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}
impl<T, const N: usize> std::ops::DerefMut for Guard<'_, T, N> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// Takes a lock. None of this part's locks is held across a step that can leave what the lock
/// guards half changed, so a holder that panicked left it whole.
pub(crate) fn locked<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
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
