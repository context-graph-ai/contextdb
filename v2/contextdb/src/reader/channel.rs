//! One bounded opaque exchange per connection; four listeners belong to the writer.
use super::ReadLimits;
use crate::memory::{Budget, Reservation};
use crate::system::locked;
use crate::system::{self, Clock};
use crate::types::{Error, MemoryLimit, Result, StoreFormat};
use std::cell::RefCell;
use std::fs::{File, Permissions};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::SystemTime;

/// Host code invoked outside database and channel locks.
pub trait OwnerRequestHandler: Send + Sync + 'static {
    /// Returns opaque bytes, or a refusal. Cooperate with cancellation before returning.
    fn handle(
        &self,
        namespace: &str,
        request: &[u8],
        cancel: &OwnerReadCancellation,
    ) -> Result<Vec<u8>>;
}
type Wake = Arc<dyn Fn() + Send + Sync>;
/// Cooperative cancellation of a writer's dispatched requests.
#[derive(Clone)]
pub struct OwnerReadCancellation(Arc<Mutex<(bool, Vec<Wake>, Reservation)>>);
/// What [`OwnerReadCancellation::tell_on_cancel`] returns. Holding it keeps the callback
/// registered and its bytes charged to the channel's budget; dropping it unregisters the
/// callback, which then never runs, and lets the charge go.
pub struct CancellationListener(OwnerReadCancellation, Wake, u64);
impl Drop for CancellationListener {
    fn drop(&mut self) {
        let mut state = locked(&self.0.0);
        state.1.retain(|wake| !Arc::ptr_eq(wake, &self.1));
        state.2.shrink(self.2);
    }
}
impl OwnerReadCancellation {
    /// Whether this writer is closing.
    pub fn is_cancelled(&self) -> bool {
        locked(&self.0).0
    }
    /// Registers a wake charged to the channel's budget, or calls it when closing already began.
    pub fn tell_on_cancel(
        &self,
        wake: impl Fn() + Send + Sync + 'static,
    ) -> Result<CancellationListener> {
        let mut state = locked(&self.0);
        let (closing, wakes, held) = &mut *state;
        let bytes = (2 * size_of::<usize>() + size_of_val(&wake)) as u64;
        held.room(wakes, usize::MAX)?;
        held.grow(bytes)?;
        let wake: Wake = Arc::new(wake);
        let listener = CancellationListener(self.clone(), wake.clone(), bytes);
        if *closing {
            drop(state);
            wake();
        } else {
            wakes.push(wake);
        }
        Ok(listener)
    }
    fn stop(&self) {
        let wakes = {
            let mut state = locked(&self.0);
            state.0 = true;
            std::mem::take(&mut state.1)
        };
        // Each wake runs on its own: one that panics is dropped, and the rest still run.
        for wake in wakes {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake()));
        }
    }
}
struct Endpoint {
    address: PathBuf,
    directory: PathBuf,
    opened: File,
    /// The socket's name when it lives in `directory`, where the open directory reaches it.
    inside: Option<String>,
}
impl Endpoint {
    fn new(directory: &Path, store: &Path) -> std::io::Result<Self> {
        let (device, file) = crate::store::data_identity(store)?;
        let name = format!("{device}-{file}.sock");
        let directory = std::fs::canonicalize(directory)?;
        let opened = File::open(&directory)?;
        #[cfg(target_os = "linux")]
        let (address, inside) = {
            use std::os::fd::AsRawFd;
            let address = format!("/proc/self/fd/{}/{name}", opened.as_raw_fd());
            (PathBuf::from(address), Some(name))
        };
        #[cfg(not(target_os = "linux"))]
        let (address, inside) = {
            let address = address_in(&directory, &name, &std::env::temp_dir())?;
            let inside = (address == directory.join(&name)).then_some(name);
            (address, inside)
        };
        Ok(Self {
            address,
            directory,
            opened,
            inside,
        })
    }
    /// Removes the socket: through the open directory when it lives there, so a renamed
    /// directory loses its own socket and a file that took the old name is left alone.
    fn unlink(&self) {
        let _ = match &self.inside {
            Some(name) => system::unlink_in(&self.opened, name.as_ref()),
            None => std::fs::remove_file(&self.address),
        };
    }
    fn connect(&self) -> std::io::Result<UnixStream> {
        UnixStream::connect(&self.address)
    }
}
/// Where a channel listens outside Linux: `name` in its directory when that whole path fits the
/// 103 bytes the operating system takes, otherwise a hashed name in `temp`.
#[cfg(any(test, not(target_os = "linux")))]
fn address_in(directory: &Path, name: &str, temp: &Path) -> std::io::Result<PathBuf> {
    use std::hash::{Hash, Hasher};
    let direct = directory.join(name);
    if direct.as_os_str().as_encoded_bytes().len() <= 103 {
        return Ok(direct);
    }
    let mut bytes = [0; 32];
    for seed in 0..4 {
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        (seed, directory, name).hash(&mut hash);
        bytes[seed * 8..seed * 8 + 8].copy_from_slice(&hash.finish().to_be_bytes());
    }
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut hashed = String::new();
    for chunk in bytes.chunks(3) {
        let word = chunk
            .iter()
            .fold(0_u32, |word, byte| (word << 8) | u32::from(*byte))
            << (8 * (3 - chunk.len()));
        for shift in (0..=chunk.len()).map(|i| 18 - i * 6) {
            hashed.push(alphabet[((word >> shift) & 63) as usize] as char);
        }
    }
    let address = temp.join(hashed);
    if address.as_os_str().len() > 103 {
        return Err(std::io::Error::other("channel address exceeds 103 bytes"));
    }
    Ok(address)
}
fn io(error: std::io::Error) -> Error {
    Error::StoreIo {
        operation: "channel",
        path: PathBuf::new(),
        reason: crate::types::excerpt(error),
    }
}
fn disconnected(_: std::io::Error) -> Error {
    Error::OwnerDisconnected
}
type Wait<'a> = Option<(SystemTime, &'a dyn Clock)>;
fn charge(budget: &Budget, bytes: usize) -> Result<Reservation> {
    budget.reserve(bytes as u64, "writer request channel")
}
fn wait_io(n: usize, w: Wait<'_>, f: impl FnMut(usize) -> std::io::Result<usize>) -> Result<()> {
    let canceled = Error::QueryCanceled {
        statement_timeout: true,
    };
    if w.is_some_and(|(deadline, clock)| clock.now() >= deadline) {
        return Err(canceled);
    }
    let waited = system::wait_for(n, w, None, f).map_err(disconnected)?;
    waited.map_err(|_| canceled)
}
fn write_frame(stream: &mut UnixStream, bytes: &[u8], wait: Wait<'_>) -> Result<()> {
    let length = u32::try_from(bytes.len()).map_err(|_| Error::OwnerLimitExceeded)?;
    for bytes in [&length.to_be_bytes()[..], bytes] {
        wait_io(bytes.len(), wait, |at| stream.write(&bytes[at..]))?;
    }
    Ok(())
}
fn read_frame(
    stream: &mut UnixStream,
    cap: u64,
    budget: &Budget,
    wait: Wait<'_>,
) -> Result<(Vec<u8>, Reservation)> {
    let mut header = [0; 4];
    wait_io(4, wait, |at| stream.read(&mut header[at..]))?;
    let length = u32::from_be_bytes(header) as usize;
    if length as u64 > cap {
        return Err(Error::OwnerLimitExceeded);
    }
    let held = charge(budget, length)?;
    let mut bytes = vec![0; length];
    wait_io(length, wait, |at| stream.read(&mut bytes[at..]))?;
    Ok((bytes, held))
}
struct Pool {
    cancel: Arc<OwnerReadCancellation>,
    streams: Mutex<[Option<UnixStream>; 4]>,
    /// The stop pipe's read end, held by the one listener waiting for a connection, with the
    /// descriptor that listener gives up to refuse a caller when the process has no other.
    accepting: Mutex<(std::io::PipeReader, Option<File>)>,
    handler: Arc<dyn OwnerRequestHandler>,
    namespace: String,
    _namespace: Reservation,
    budget: Budget,
}
/// The final teardown of a store whose last handle dropped where it could not wait for its
/// request channel's retirements, run by whichever thread ends the last of them.
pub(crate) type Teardown = Box<dyn FnOnce() + Send>;

/// A store's channel retirements in progress, and the teardown deferred until none is left.
#[derive(Default)]
pub(crate) struct Retirements {
    state: Mutex<(usize, Option<Teardown>)>,
    drained: Condvar,
}
impl Retirements {
    /// Waits until no retirement of this store's channels is in progress.
    pub(crate) fn wait(&self) {
        let mut state = locked(&self.state);
        while state.0 > 0 {
            state = self
                .drained
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// One retirement in progress: counted from its creation until it drops, an unwind included.
/// The drop that ends the last one runs the deferred teardown, with no lock held.
pub(crate) struct Retiring(Arc<Retirements>);
impl Retiring {
    fn new(retirements: &Arc<Retirements>) -> Self {
        locked(&retirements.state).0 += 1;
        Self(retirements.clone())
    }
}
impl Drop for Retiring {
    fn drop(&mut self) {
        let teardown = {
            let mut state = locked(&self.0.state);
            state.0 -= 1;
            self.0.drained.notify_all();
            if state.0 == 0 { state.1.take() } else { None }
        };
        if let Some(teardown) = teardown {
            teardown();
        }
    }
}

thread_local! {
    /// The stores whose listener this thread is, for the thread's whole life.
    static LISTENING: RefCell<Vec<Arc<Retirements>>> = const { RefCell::new(Vec::new()) };
    /// The retirements this thread drains, and those it keeps past the drain as the listener
    /// that drained itself, until it exits.
    static RETIRING: RefCell<Vec<Retiring>> = const { RefCell::new(Vec::new()) };
}

/// Whether this thread is a request listener of the store `retirements` belongs to.
pub(crate) fn listening_here(retirements: &Arc<Retirements>) -> bool {
    LISTENING.with_borrow(|stores| stores.iter().any(|r| Arc::ptr_eq(r, retirements)))
}

/// Whether this thread holds a retirement of one of the store's channels.
pub(crate) fn retiring_here(retirements: &Arc<Retirements>) -> bool {
    RETIRING.with_borrow(|held| held.iter().any(|r| Arc::ptr_eq(&r.0, retirements)))
}

/// Runs `teardown` once no retirement of the store is left: now if none is in progress,
/// otherwise in the drop of the guard that ends the last one.
pub(crate) fn defer(retirements: &Arc<Retirements>, teardown: Teardown) {
    let mut state = locked(&retirements.state);
    if state.0 == 0 {
        drop(state);
        teardown();
    } else {
        state.1 = Some(teardown);
    }
}

/// Takes this thread's retirement of a store out of `RETIRING` when dropped, an unwind
/// included, unless this thread is a listener that drained its own channel and keeps it.
struct Held(Arc<Retirements>, bool);
impl Drop for Held {
    fn drop(&mut self) {
        if !self.1 {
            let taken = RETIRING.with_borrow_mut(|held| {
                let at = held.iter().rposition(|r| Arc::ptr_eq(&r.0, &self.0));
                at.map(|at| held.remove(at))
            });
            drop(taken);
        }
    }
}

/// Owns the endpoint and its listeners. It is let go only by [`Channel::unlink`], under the
/// writer's slot lock, then [`Draining::finish`], with no lock held.
pub(crate) struct Channel {
    listener: UnixListener,
    endpoint: Endpoint,
    stop: std::io::PipeWriter,
    folder: PathBuf,
    pool: Arc<Pool>,
    threads: Vec<std::thread::JoinHandle<()>>,
    retirements: Arc<Retirements>,
}
/// A channel whose endpoint is gone, still to be drained: its listeners, its backlog and its
/// handler, with the retirement that counts it.
pub(crate) struct Draining {
    listener: UnixListener,
    pool: Arc<Pool>,
    threads: Vec<std::thread::JoinHandle<()>>,
    retiring: Retiring,
}
/// A channel that failed to start, and what of it is left to drain once the slot is let go.
pub(crate) struct Unstarted {
    pub(crate) draining: Option<Box<Draining>>,
    pub(crate) error: Error,
}
impl Channel {
    pub(crate) fn start(
        folder: &Path,
        directory: &Path,
        namespace: &str,
        handler: Arc<dyn OwnerRequestHandler>,
        budget: &Budget,
        retirements: &Arc<Retirements>,
    ) -> std::result::Result<Self, Unstarted> {
        let unstarted = |error| Unstarted {
            draining: None,
            error,
        };
        let mut channel = Self::bound(folder, directory, namespace, handler, budget, retirements)
            .map_err(unstarted)?;
        match channel.listen() {
            Ok(()) => Ok(channel),
            Err(error) => Err(Unstarted {
                draining: Some(Box::new(channel.unlink())),
                error,
            }),
        }
    }
    fn bound(
        folder: &Path,
        directory: &Path,
        namespace: &str,
        handler: Arc<dyn OwnerRequestHandler>,
        budget: &Budget,
        retirements: &Arc<Retirements>,
    ) -> Result<Self> {
        if namespace.len() > u16::MAX as usize {
            return Err(Error::OwnerLimitExceeded);
        }
        let mut made = std::fs::DirBuilder::new();
        made.recursive(true)
            .mode(0o700)
            .create(directory)
            .map_err(io)?;
        let endpoint = Endpoint::new(directory, folder).map_err(io)?;
        crate::store::remove_stale_socket(&endpoint.address).map_err(io)?;
        let namespace_held = charge(budget, namespace.len())?;
        let cancel = (false, Vec::new(), charge(budget, 0)?);
        let (stopped, stop) = std::io::pipe().map_err(io)?;
        let listener = UnixListener::bind(&endpoint.address).map_err(io)?;
        // From the bind on, a failure unlinks the socket, whatever fails next.
        Ok(Self {
            listener,
            endpoint,
            stop,
            folder: folder.into(),
            threads: Vec::new(),
            retirements: retirements.clone(),
            pool: Arc::new(Pool {
                cancel: Arc::new(OwnerReadCancellation(Arc::new(Mutex::new(cancel)))),
                streams: Mutex::new([None, None, None, None]),
                accepting: Mutex::new((stopped, system::spare_descriptor())),
                handler,
                namespace: namespace.into(),
                _namespace: namespace_held,
                budget: budget.clone(),
            }),
        })
    }
    fn listen(&mut self) -> Result<()> {
        let address = &self.endpoint.address;
        std::fs::set_permissions(address, Permissions::from_mode(0o600)).map_err(io)?;
        self.listener.set_nonblocking(true).map_err(io)?;
        for slot in 0..4 {
            let listener = self.listener.try_clone().map_err(io)?;
            let (pool, store) = (self.pool.clone(), self.retirements.clone());
            let run = move || {
                LISTENING.with_borrow_mut(|stores| stores.push(store.clone()));
                serve(listener, pool, slot);
                LISTENING.with_borrow_mut(|stores| stores.retain(|r| !Arc::ptr_eq(r, &store)));
                // A listener that drained its own channel ends its retirement only now.
                drop(RETIRING.take());
            };
            self.threads.push(system::launch(run).map_err(io)?);
        }
        crate::store::link_channel(&self.folder, &self.endpoint.directory).map_err(io)
    }
    /// Stops new connections, removes the endpoint and the folder's link to it, and counts the
    /// channel's retirement. It runs no host code and joins nothing, so a new channel may bind
    /// once it returns.
    pub(crate) fn unlink(mut self) -> Draining {
        // The listeners wake on the stop pipe, not on the socket's name, which a rename of its
        // directory may have moved; admission then closes before draining.
        let _ = self.stop.write_all(&[0]);
        crate::store::unlink_channel(&self.folder);
        self.endpoint.unlink();
        Draining {
            listener: self.listener,
            pool: self.pool,
            threads: self.threads,
            retiring: Retiring::new(&self.retirements),
        }
    }
}
impl Draining {
    /// Cancels the dispatched requests, joins every listener but this thread, which it leaves
    /// to finish its request, and answers the backlog. Its retirement ends when this returns,
    /// or, on a listener that drains its own channel, when that listener exits.
    pub(crate) fn finish(self) {
        let Draining {
            listener,
            pool,
            threads,
            retiring,
        } = self;
        let mut here = Held(retiring.0.clone(), false);
        RETIRING.with_borrow_mut(|held| held.push(retiring));
        pool.cancel.stop();
        // Unblock a read that has not reached the handler. The write half stays open so a
        // request already in a handler, and one cut off while its bytes were still arriving,
        // can still be answered with owner_not_serving instead of a severed connection.
        for stream in locked(&pool.streams).iter().flatten() {
            let _ = stream.shutdown(Shutdown::Read);
        }
        for thread in threads {
            if thread.thread().id() == std::thread::current().id() {
                here.1 = true;
            } else {
                let _ = thread.join();
            }
        }
        if listener.set_nonblocking(true).is_ok() {
            while let Ok((mut stream, _)) = listener.accept() {
                let _ = stream.write_all(&[1, 0, 0, 0, 0]);
            }
        }
        // The handler may hold the store's last handle; it drops while the retirement counts.
        drop(pool);
    }
}
/// How long a listener out of descriptors waits before it tries again.
const PAUSE: std::time::Duration = std::time::Duration::from_millis(10);
fn serve(listener: UnixListener, pool: Arc<Pool>, slot: usize) {
    loop {
        // One listener at a time waits, as one blocked in `accept` would; the stream blocks.
        let mut accepting = locked(&pool.accepting);
        let (stop, spare) = &mut *accepting;
        let mut stream = match system::wait_readable(&listener, stop) {
            Ok(false) => match listener.accept() {
                Ok((stream, _)) if stream.set_nonblocking(false).is_ok() => stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                // Out of descriptors, the listener stays: the spare is given up to take the
                // waiting caller, whose connection closes unanswered, and is taken back. With
                // no spare to give, it waits a moment for one, waking at once on close.
                Err(error) if system::out_of_descriptors(&error) => {
                    if spare.take().is_some() {
                        drop(listener.accept());
                    }
                    *spare = system::spare_descriptor();
                    if spare.is_none() {
                        match system::stopped_within(stop, PAUSE) {
                            Ok(false) => {}
                            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                            _ => return,
                        }
                    }
                    continue;
                }
                _ => return,
            },
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            _ => return,
        };
        drop(accepting);
        {
            let mut streams = locked(&pool.streams);
            if pool.cancel.is_cancelled() {
                let _ = stream.write_all(&[1, 0, 0, 0, 0]);
                return;
            }
            let Ok(copy) = stream.try_clone() else {
                continue;
            };
            streams[slot] = Some(copy);
        }
        let sent = (|| {
            let (status, _held, bytes) = match handle(&mut stream, &pool) {
                Ok(bytes) => (0, Some(charge(&pool.budget, bytes.len())?), bytes),
                Err(Error::OwnerNotServing) => (1, None, Vec::new()),
                Err(Error::OwnerLimitExceeded) => (3, None, Vec::new()),
                Err(error @ Error::MemoryBudgetExceeded { .. }) => return Err(error),
                Err(error) => refusal(&error, &pool.budget).map(|(b, h)| (2, Some(h), b))?,
            };
            stream.write_all(&[status]).map_err(disconnected)?;
            write_frame(&mut stream, &bytes, None)
        })();
        if let Err(Error::MemoryBudgetExceeded {
            requested_bytes: a,
            available_bytes: b,
            budget_limit_bytes: c,
            ..
        }) = sent
        {
            let nums = [a, b, c].map(u64::to_be_bytes);
            let _ = (stream.write_all(&[4, 0, 0, 0, 24]))
                .and_then(|()| stream.write_all(nums.as_flattened()));
        }
        locked(&pool.streams)[slot] = None;
    }
}
// Host error formatting is bounded too: truncating after to_string would first allocate
// the host's entire message. The four fixed scratch buffers fit the opening allowance.
fn refusal(error: &Error, budget: &Budget) -> Result<(Vec<u8>, Reservation)> {
    struct Reason([u8; u16::MAX as usize], usize);
    impl std::fmt::Write for Reason {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let mut end = text.len().min(self.0.len() - self.1);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            self.0[self.1..self.1 + end].copy_from_slice(&text.as_bytes()[..end]);
            self.1 += end;
            Ok(())
        }
    }
    let mut reason = Reason([0; u16::MAX as usize], 0);
    let _ = std::fmt::write(&mut reason, format_args!("{error}"));
    let held = charge(budget, reason.1)?;
    Ok((reason.0[..reason.1].to_vec(), held))
}
fn read_while_open(
    stream: &mut UnixStream,
    pool: &Pool,
    cap: u64,
) -> Result<(Vec<u8>, Reservation)> {
    read_frame(stream, cap, &pool.budget, None).map_err(|error| {
        // Close stops the read. That answer is the writer closing, not a severed connection.
        if pool.cancel.is_cancelled() && matches!(error, Error::OwnerDisconnected) {
            Error::OwnerNotServing
        } else {
            error
        }
    })
}
/// A writer's refusal of an asker of another store format: nothing was changed, and the request
/// goes from this writer's release.
fn another_format(asker: &StoreFormat) -> Error {
    let (this, id) = (StoreFormat::this(), crate::store::writer_id());
    let reason = format!(
        "the writer runs contextdb {} (store format {}, process {id}), and this contextdb {} \
         uses format {}. Nothing was changed. Send the request from contextdb {}.",
        this.release, this.number, asker.release, asker.number, this.release
    );
    Error::OwnerRefused { reason }
}
/// The first frame is the asker's store format line: an asker of another format is refused.
fn handle(stream: &mut UnixStream, pool: &Pool) -> Result<Vec<u8>> {
    let (line, _line) = read_while_open(stream, pool, 128)?;
    let asker = String::from_utf8_lossy(&line).parse::<StoreFormat>();
    let reason = "the request names no store format".into();
    let asker = asker.map_err(|_| Error::OwnerRefused { reason })?;
    if asker.number != StoreFormat::this().number {
        return Err(another_format(&asker));
    }
    let (namespace, _name) = read_while_open(stream, pool, u16::MAX.into())?;
    let (bytes, _held) = read_while_open(stream, pool, u32::MAX.into())?;
    if pool.cancel.is_cancelled() {
        return Err(Error::OwnerNotServing);
    }
    if namespace != pool.namespace.as_bytes() {
        return Err(Error::OwnerRefused {
            reason: "namespace has no handler".into(),
        });
    }
    pool.handler.handle(&pool.namespace, &bytes, &pool.cancel)
}
/// Sends opaque bytes to the writer found through the store path, under this request's limits.
/// No writer returns `OwnerNotRunning`; a cut connection returns `OwnerDisconnected`.
pub fn request_owner(
    path: impl AsRef<Path>,
    namespace: &str,
    bytes: &[u8],
    limits: &ReadLimits,
) -> Result<Vec<u8>> {
    let memory = limits.memory_limit();
    crate::settings::sized(memory)?;
    let size = namespace
        .len()
        .checked_add(bytes.len())
        .ok_or(Error::OwnerLimitExceeded)?;
    if namespace.len() > u16::MAX as usize
        || bytes.len() > u32::MAX as usize
        || matches!(memory, MemoryLimit::Bytes(m) if size as u64 > m)
    {
        return Err(Error::OwnerLimitExceeded);
    }
    let budget = Budget::new(None)?;
    let _request = charge(&budget, size)?;
    let directory = crate::store::channel_directory(path.as_ref());
    let endpoint = Endpoint::new(&directory, path.as_ref()).map_err(|_| Error::OwnerNotRunning)?;
    let stream = endpoint.connect().map_err(|_| Error::OwnerNotRunning)?;
    exchange(stream, namespace, bytes, limits, memory, &budget)
}
fn exchange(
    mut stream: UnixStream,
    namespace: &str,
    bytes: &[u8],
    limits: &ReadLimits,
    memory: MemoryLimit,
    budget: &Budget,
) -> Result<Vec<u8>> {
    stream.set_nonblocking(true).map_err(disconnected)?;
    let clock = system::machine_clock();
    let wait = limits
        .active
        .and_then(|allowance| clock.now().checked_add(allowance))
        .map(|at| (at, &*clock));
    // A writer can refuse before reading our frames. A failed write must still read
    // its status: orderly closure is distinct from a connection with no reply.
    let line = StoreFormat::this().to_string();
    let sent = write_frame(&mut stream, line.as_bytes(), wait)
        .and_then(|()| write_frame(&mut stream, namespace.as_bytes(), wait))
        .and_then(|()| write_frame(&mut stream, bytes, wait));
    if matches!(sent, Err(Error::QueryCanceled { .. })) {
        return sent.map(|()| Vec::new());
    }
    let mut status = [0];
    wait_io(1, wait, |at| stream.read(&mut status[at..]))?;
    if status[0] == 4 {
        let mut control = [0; 28];
        wait_io(28, wait, |at| stream.read(&mut control[at..]))?;
        if control[..4] != 24_u32.to_be_bytes() {
            return Err(Error::OwnerDisconnected);
        }
        let num = |at| u64::from_be_bytes(control[at..at + 8].try_into().expect("8"));
        return Err(Error::MemoryBudgetExceeded {
            subsystem: "writer request channel",
            operation: "writer request",
            requested_bytes: num(4),
            available_bytes: num(12),
            budget_limit_bytes: num(20),
            hint: "raise the writer memory limit or reduce the request",
        });
    }
    let cap = match memory {
        MemoryLimit::Bytes(m) => m - (namespace.len() + bytes.len()) as u64,
        MemoryLimit::Unlimited => u64::MAX,
        MemoryLimit::Default => unreachable!("reader memory limit is resolved before exchange"),
    };
    let (answer, _answer) = read_frame(
        &mut stream,
        cap.min(if status[0] == 0 {
            limits.result_bytes.unwrap_or(u64::MAX)
        } else {
            u16::MAX.into()
        }),
        budget,
        wait,
    )?;
    match status[0] {
        0 => sent.map(|()| answer),
        1 => Err(Error::OwnerNotServing),
        2 => Err(Error::OwnerRefused {
            reason: String::from_utf8_lossy(&answer).into(),
        }),
        3 => Err(Error::OwnerLimitExceeded),
        _ => Err(Error::OwnerDisconnected),
    }
}

#[cfg(test)]
mod tests;
