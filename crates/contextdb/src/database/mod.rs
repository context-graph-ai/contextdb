//! database: the handle a store is opened for writing with and its transactions, each
//! handed to the one commit function in `commit`.
//!
//! It never has a second way to commit: a statement run on its own, a transaction, a change of
//! the memory limit and every step of a maintenance cycle each build a change set and hand it
//! to the same function.

mod events;
pub use crate::commit::{
    CommitEvent, CommitSource, CorePlugin, DatabaseOpenOptions, DatabasePlugin, InSave,
    PluginHealth, QueryOutcome, SubscriptionMetrics, WorkDone,
};
use crate::commit::{CommitKind, Erasure, Open, Sent};
pub use crate::events::{
    EventBusStatus, EventTypeStatus, RouteStatus, ScheduleStatus, SinkMetrics, SinkStatus,
};
use crate::settings::{Declared, DiskLimit, MaintenancePollInterval, MemoryLimit};
pub use events::SinkConnection;
mod scoped;
#[cfg(test)]
use crate::sql::plan::KeptPlans;
pub(crate) use crate::sql::plan::Planned;
pub use crate::store::Create;
pub(crate) use crate::system::locked;
#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::maintenance::{self, Maintenance, MaintenanceReport};
use crate::memory::Quota;
use crate::query::{self, QueryResult};
use crate::reader::{Channel, Draining, OwnerRequestHandler, Retirements, Unstarted};
use crate::reader::{ReadLimits, ReadProgressObserver, ReadSession, ReadSessionOptions};
use crate::reader::{RowVersions, row_versions};
use crate::reader::{defer, listening_here, retiring_here};
use crate::schema;
use crate::sql::ast::{BinOp, ColumnRef};
use crate::sql::{self, Effect, Expr, Plan};
use crate::store::{Cell, Read};
use crate::system;
use crate::types::{Error, Result, StoreId, TableMeta, TxId, Value};

/// One store folder, held for writing.
///
/// One process holds a store for writing at a time. An open in another process waits until it
/// closes, the deadline passes or cancellation is set. An open of a store this process already
/// writes is refused at once unless you give a deadline or cancel; use `clone()` for a second
/// handle. Read sessions can read while a writer holds the store.
///
/// A handle can be cloned and shared between threads, and its calls block until they are done.
/// Every clone holds the store, which is let go when the last of them is closed or dropped.
///
/// Dropping the last handle lets go of the store as [`Database::close`] does, and ignores what
/// the store's last close found.
pub struct Database<A = Full> {
    inner: Handle,
    _access: PhantomData<A>,
}

/// The access of a handle the store was opened with: every call, administrative ones included.
pub struct Full;

/// The access of a handle narrowed with [`Database::scoped_with_constraints`]: it reads and
/// writes only the rows it may see, and is never administrative, whatever it was narrowed to.
pub struct Scoped;

/// A handle narrowed to the rows one reader may see and write.
pub type ScopedDatabase = Database<Scoped>;

/// What every clone of a handle shares, and who asks through it: every statement of it reads
/// and writes as this reader.
#[derive(Clone)]
struct Handle {
    writer: Arc<Writer>,
    reader: query::Reader,
}

impl<A> Clone for Database<A> {
    fn clone(&self) -> Self {
        Database::of(self.inner.clone())
    }
}

/// Why [`Database::close`] closed nothing.
pub enum CloseError<A = Full> {
    /// Another clone, an open transaction, or code running on this thread for the store still
    /// holds it; nothing was stopped, and the handle is given back.
    StillHeld(Database<A>),
    /// The close ran and failed: the drive's or the store's first failure, else the close
    /// hook's.
    Failed(Error),
}

impl<A> CloseError<A> {
    /// The refusal as an [`Error`]: `StillHeld` is a [`crate::Error::StoreIo`] that names the
    /// store, `Failed` its failure.
    pub fn into_error(self) -> Error {
        match self {
            CloseError::StillHeld(db) => Error::StoreIo {
                operation: "close",
                path: db.inner.writer.folder.clone(),
                reason: "the store is still held by another handle, an open transaction or \
                         code it is running"
                    .into(),
            },
            CloseError::Failed(error) => error,
        }
    }
}

impl<A> std::fmt::Debug for CloseError<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseError::StillHeld(_) => f.write_str("StillHeld(..)"),
            CloseError::Failed(error) => f.debug_tuple("Failed").field(error).finish(),
        }
    }
}

impl<A> std::fmt::Display for CloseError<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseError::StillHeld(_) => f.write_str(
                "the store is still held by another handle, an open transaction or code it is \
                 running; close it once they have let go",
            ),
            CloseError::Failed(error) => error.fmt(f),
        }
    }
}

impl<A> std::error::Error for CloseError<A> {}

/// A request handler's connection, as [`Database::serve_requests`] made it. It holds nothing of
/// the store, so it never keeps the store open; dropping it leaves the handler connected.
#[must_use = "dropping the connection leaves the handler connected; disconnect it to stop it"]
pub struct RequestConnection {
    requests: Weak<Requests>,
    generation: u64,
}

impl RequestConnection {
    /// Disconnects the handler, unless the store has closed. Its endpoint goes at once, so a
    /// new handler may connect, even from a cancellation callback. The requests in flight are
    /// then cancelled, the listeners are waited for, the one running this call from its handler
    /// aside, and connections still queued are answered as not serving. It may be called from
    /// any thread, the handler's own included.
    pub fn disconnect(self) {
        let requests = self.requests.upgrade();
        if let Some(draining) = requests.and_then(|r| r.retire(Some(self.generation))) {
            draining.finish();
        }
    }
}

/// The clones of a handle share this value; the worker thread holds the store only for its run.
struct Writer {
    /// What maintenance keeps between cycles, let go after the open store.
    state: Arc<maintenance::State>,
    open: Arc<Open>,
    worker: Option<std::thread::JoinHandle<()>>,
    requests: Arc<Requests>,
    /// The generation the next request connection is given.
    next: AtomicU64,
    channel_dir: PathBuf,
    folder: PathBuf,
}

/// The writer's request channel, which its connection reaches without holding the store.
struct Requests {
    /// The connected channel and its generation. It is held only to take the channel out and
    /// unlink it, or to bind a new one, so an old endpoint is gone before a new one binds.
    slot: Mutex<Option<(u64, Channel)>>,
    retirements: Arc<Retirements>,
}

impl Requests {
    /// Takes the connected channel out if it is `generation`'s, or whatever it is for `None`,
    /// and unlinks it under the slot lock. The caller drains it once the lock is let go.
    fn retire(&self, generation: Option<u64>) -> Option<Draining> {
        let mut slot = locked(&self.slot);
        let (_, channel) = slot.take_if(|(at, _)| generation.is_none_or(|g| g == *at))?;
        Some(channel.unlink())
    }
}

/// Whether `worker` is this thread, which nothing may join from itself.
fn is_here(worker: &std::thread::JoinHandle<()>) -> bool {
    worker.thread().id() == std::thread::current().id()
}

/// Stops maintenance and joins its worker, unless this is the worker's thread: it ends when its
/// call returns, and the store closes then.
fn stop(open: &Open, worker: Option<std::thread::JoinHandle<()>>) {
    open.signal.stop();
    if let Some(worker) = worker.filter(|worker| !is_here(worker)) {
        let _ = worker.join();
    }
}

impl Writer {
    /// Whether this is the maintenance worker's thread, which no close may join from itself.
    fn on_worker(&self) -> bool {
        self.worker.as_ref().is_some_and(is_here)
    }

    /// Whether this thread runs code the store's close would wait for: the worker's, a
    /// trigger's, a schedule's, a plug-in hook's, delivery code, a request listener's, or a
    /// request channel's drain.
    fn held_here(&self) -> bool {
        let retirements = &self.requests.retirements;
        self.on_worker()
            || crate::commit::running_here(&self.open)
            || listening_here(retirements)
            || retiring_here(retirements)
    }

    /// Stops the worker and the request listeners, then closes the store.
    fn shut(self) -> Result<()> {
        let (open, path) = (self.open.clone(), self.folder.clone());
        drop(self);
        let still = || Error::StoreIo {
            operation: "close",
            path,
            reason: "the store is still referenced, so it was not closed".into(),
        };
        Arc::into_inner(open).ok_or_else(still)?.close()
    }
}

/// The teardown of [`Writer::shut`], its result ignored: the request channel is retired and
/// drained, every retirement in progress is waited for, and the worker is stopped. On a request
/// listener of this store, or a thread draining one of its channels, nothing may be waited
/// for: the teardown is left to the end of the last retirement.
impl Drop for Writer {
    fn drop(&mut self) {
        let retirements = &self.requests.retirements;
        if let Some(draining) = self.requests.retire(None) {
            draining.finish();
        }
        let worker = self.worker.take();
        if listening_here(retirements) || retiring_here(retirements) {
            let open = self.open.clone();
            defer(retirements, Box::new(move || stop(&open, worker)));
        } else {
            retirements.wait();
            stop(&self.open, worker);
        }
    }
}

impl Database {
    /// Opens the store in this folder for writing. A folder that is missing or empty becomes a
    /// new store, so this never returns [`crate::Error::StoreMissing`].
    ///
    /// After a clean close this takes a few milliseconds whatever the store's size. After a
    /// writer that was killed, the open first reads every page the store has in use.
    ///
    /// # Errors
    ///
    /// Waits until a writer in another process closes.
    /// [`crate::Error::DatabaseLocked`] when the caller's open deadline passes while waiting,
    /// and [`crate::Error::OpenCancelled`] when the caller cancels that wait.
    /// [`crate::Error::DatabaseOpenInThisProcess`] when this process already writes the store
    /// and the open gives neither a deadline nor a cancel: use `clone()` for a second handle.
    /// Returns [`crate::Error::CallbackMissing`] if a stored Rust trigger
    /// or TX schedule needs code. SQL functions need no host registration.
    /// [`crate::Error::StoreIo`] when
    /// the folder or a file in it cannot be created, read or written, and
    /// [`crate::Error::StoreCorrupted`] when stored data fails its check.
    /// [`crate::Error::MemoryLimitExceeded`] when the memory limit is too small to open a
    /// store under.
    pub fn open(path: impl AsRef<Path>) -> Result<Database> {
        Database::open_with_options(path, DatabaseOpenOptions::default())
    }

    /// [`Database::open`] with options.
    ///
    /// The default waits without a deadline and starts a maintenance worker. For one
    /// attempt on contention, pass the current clock time as `deadline`; for host-driven
    /// maintenance use `Maintenance::Caller`. An open of a store this process already writes
    /// is refused at once unless you give a deadline or cancel; use `clone()` for a second
    /// handle.
    ///
    /// # Errors
    ///
    /// The open errors listed on `Database::open`, including `StoreIo` if path
    /// canonicalization or maintenance-thread creation fails.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mut options: DatabaseOpenOptions,
    ) -> Result<Database> {
        let (channel_dir, given) = (options.channel_dir.take(), options.disk_limit);
        let open = Open::start(path.as_ref(), options, maintenance::verify)?;
        let failed = |e: Error| e.past_damage(open.store.past_damage(), path.as_ref());
        let folder = crate::store::canonical(path.as_ref()).map_err(failed)?;
        let state = Arc::new(maintenance::State::default());
        let worker = if open.maintenance == Maintenance::Engine {
            let open = open.clone();
            let maintained = state.clone();
            let (poll_open, failing) = (open.clone(), open.clone());
            let default = MaintenancePollInterval.default();
            Some(
                system::worker(
                    open.signal.clone(),
                    open.clock.clone(),
                    (default, move || {
                        let (view, _) = poll_open.newest()?;
                        let declared = view.setting(MaintenancePollInterval as usize)?;
                        Ok(declared.number().unwrap_or(default))
                    }),
                    move |partial| {
                        maintenance::cycle(&open, &maintained, partial).map(|(_, again)| again)
                    },
                    move |reason| {
                        let failure = Some(reason);
                        maintenance::publish(
                            &failing,
                            MaintenanceReport {
                                failure,
                                ..Default::default()
                            },
                        );
                    },
                )
                .map_err(|error| Error::StoreIo {
                    operation: "open",
                    path: path.as_ref().into(),
                    reason: crate::types::excerpt(error),
                })
                .map_err(failed)?,
            )
        } else {
            None
        };
        let channel_dir = channel_dir.unwrap_or_else(|| folder.clone());
        open.store.admitted();
        let db = Database::of(Handle {
            writer: Arc::new(Writer {
                state,
                open,
                worker,
                folder,
                channel_dir,
                requests: Arc::new(Requests {
                    slot: Mutex::new(None),
                    retirements: Arc::default(),
                }),
                next: AtomicU64::new(0),
            }),
            reader: query::Reader::admin(),
        });
        // A limit given is saved as `SET` saves it, once the worker is there to answer a commit
        // that waits for room; one the store already remembers writes nothing.
        if let Some(limit) = given
            && limit != db.disk_limit()?
        {
            db.set_disk_limit(limit)?;
        }
        Ok(db)
    }

    /// Connects an opaque request handler on four listeners, and returns the connection that
    /// disconnects it. One handler is connected at a time: disconnect it before connecting
    /// another. Startup errors leave the writer usable. Handlers must return when their
    /// cancellation capability fires. A handler that keeps a clone of this handle keeps the
    /// store open until it is disconnected, and [`Database::close`] answers `StillHeld`.
    pub fn serve_requests(
        &self,
        namespace: &str,
        handler: Arc<dyn OwnerRequestHandler>,
    ) -> Result<RequestConnection> {
        self.opened()?;
        let writer = &self.inner.writer;
        let requests = &writer.requests;
        // Declared after `handler`, so the handler's last reference never drops under it.
        let mut slot = locked(&requests.slot);
        if slot.is_some() {
            return Err(Error::PlanError(
                "a request handler is already connected: disconnect it first".into(),
            ));
        }
        let (folder, quota) = (&writer.folder, &writer.open.quota);
        let handed = Arc::clone(&handler);
        match Channel::start(
            folder,
            &writer.channel_dir,
            namespace,
            handed,
            quota,
            &requests.retirements,
        ) {
            Ok(channel) => {
                let generation = writer.next.fetch_add(1, Relaxed);
                *slot = Some((generation, channel));
                Ok(RequestConnection {
                    requests: Arc::downgrade(requests),
                    generation,
                })
            }
            Err(Unstarted { draining, error }) => {
                drop(slot);
                if let Some(draining) = draining {
                    draining.finish();
                }
                Err(error)
            }
        }
    }

    /// Returns the normalized name and metadata of CREATE TABLE text without opening a store.
    pub fn declared_table(text: &str) -> Result<(String, TableMeta)> {
        let (plan, ..) = sql::parse(text, &Quota::new(crate::types::Ceiling::Bytes(2 << 20))?)?;
        match plan {
            Plan::CreateTable(table) => schema::Catalog::declared_table(&table),
            _ => Err(Error::PlanError("expected CREATE TABLE text".into())),
        }
    }

    /// Declares the memory limit: a size, [`crate::MemoryLimit::Unlimited`], or
    /// [`crate::MemoryLimit::Default`], which forgets the declaration exactly as
    /// `SET MEMORY_LIMIT DEFAULT` does. A `u64` is a size in bytes.
    ///
    /// The limit is committed and takes hold once its commit has succeeded, so the store
    /// remembers it for every later open whose options name no limit, exactly as
    /// `SET MEMORY_LIMIT` does. The page
    /// and plan caches keep the sizes this open gave them; the next open sizes them from the limit.
    ///
    /// # Errors
    ///
    /// [`crate::Error::MemoryLimitExceeded`] when the limit is below the smallest this open
    /// can take: 1 MiB, its page and plan caches, what open transactions and live results
    /// hold, and the room to commit one setting. That is never less than the open's floor, and is more for a store opened
    /// with no limit in force. The refusal names it; a limit below the caches of a store opened
    /// under a larger limit is given as [`DatabaseOpenOptions::memory_limit`] when the store is
    /// opened. [`crate::Error::StoreIo`] when the commit cannot be written. In both cases, and
    /// when a plug-in refuses or panics in its commit, the limit stays what it was.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// A damaged settings record can return `StoreCorrupted`; the prior limit remains in force.
    pub fn set_memory_limit(&self, limit: impl Into<crate::types::MemoryLimit>) -> Result<()> {
        let (open, limit) = (self.opened()?, Declared::from(limit.into()));
        open.set_and_delete_old_events(MemoryLimit, limit, false)
            .map(drop)
    }

    /// Changes the store's disk limit, the most its files may hold together: `data` and the
    /// working files of statements and cursors in `work/`. Exactly as `SET DISK_LIMIT` does.
    ///
    /// Pass a size in bytes (a `u64`), a [`crate::DiskLimit::Bytes`], or
    /// [`crate::DiskLimit::Unlimited`]. The new limit is saved inside the store by a commit, and
    /// every later open of the store uses it.
    ///
    /// A higher limit is in force for its own commit, so raising the limit of a store full at
    /// the old one succeeds without deleting a row. If the commit fails, the old limit stays in
    /// force. Once committed, the raise deletes the saved events past their size limit, which
    /// a full store could not delete before. If that deletion fails, the raise stays
    /// committed, the failure is returned, and the next write deletes those events.
    ///
    /// A lower limit takes effect only once its commit, made under the limit in force,
    /// succeeds. A limit smaller than the file's current size is accepted: the file keeps its
    /// size and does not grow. A growth refused at the limit leaves the handle usable.
    /// `Bytes(u64::MAX)` and `Bytes(u64::MAX - 1)` are refused, and the limit stays what it
    /// was.
    pub fn set_disk_limit(&self, limit: impl Into<crate::types::DiskLimit>) -> Result<()> {
        let (open, limit) = (self.opened()?, Declared::from(limit.into()));
        open.set_and_delete_old_events(DiskLimit, limit, false)
            .map(drop)
    }

    /// Checks one committed store without changing it, returning content bytes by table.
    /// Damaged records or inconsistent indexes and counts return `StoreCorrupted`.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// # Errors
    ///
    /// `StoreCorrupted` on damaged content or
    /// inconsistent indexes/counts; `StoreIo` on storage failures; `MemoryLimitExceeded`
    /// when verification cannot reserve its working memory, plus the control refusals above.
    pub fn verify(&self) -> Result<crate::Owned<crate::VerifyReport>> {
        let open = self.opened()?;
        let (view, catalog) = open.newest()?;
        maintenance::verify(&view, &catalog, &open.quota)
    }

    /// Exports one committed moment to a new store folder, retaining every record kind.
    /// The copy has a new store id and omits `identity.key`. Copy the whole folder with
    /// no writer open to keep `identity.key`.
    /// Refuses an existing destination, damaged source data, or insufficient MEMORY_LIMIT.
    pub fn export_snapshot(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        let open = self.opened()?;
        let view = open.store.view()?;
        maintenance::export(&view, dest.as_ref(), &open.quota, system::new_store_id())
    }

    /// Exports one committed moment as a backup that keeps the source's store id.
    pub fn export_backup(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        let open = self.opened()?;
        let view = open.store.view()?;
        maintenance::export(&view, dest.as_ref(), &open.quota, view.store_id()?)
    }

    /// Runs one cycle of maintenance and returns what it did.
    ///
    /// A cycle first advances every partition with an IVF due or being built
    /// by one step, each step in a commit of its own: a build begins, moves its centroids
    /// once over a sample of at most 64 vectors a group, gives the vectors of whole blocks their
    /// groups in at most 4,194,304 comparisons, packs whole groups of at most 4,096 vectors
    /// together into new blocks, measures at most 4,194,304 vectors or binary codes against its
    /// questions, or puts the new IVF in force. A step that goes past its bound does so
    /// by one block, one group or one question. A store with nothing to do is left as it is,
    /// and no commit is made. Next it expires due retained rows in batches of up to
    /// 1,024 keys, with at most 8,192 older backlog removals per cycle, then seals at
    /// most 4,096 pending vectors into blocks. Newly sealed vectors are available
    /// to the next cycle's build step. Expiry permanently removes rows through DELETE's
    /// rules; `SYNC SAFE` does not fence unsynced rows in this version.
    ///
    /// Vector maintenance preserves search answers; row expiry can remove due rows.
    ///
    /// Under a memory limit with no room to seal everything, a cycle seals the partitions it has
    /// room for, at least one. A step of a build that has no room is not an error: the cycle
    /// records the bytes the step needed, reports the partition as stalled, and goes on.
    ///
    /// The engine worker runs cycles by default. With [`Maintenance::Caller`] the host
    /// calls this while `work_remaining` is `Some(true)`. Yield while `compaction_waiting_on` names a reader; the worker
    /// waits for its next poll. Memory-stalled vector builds wait for room.
    /// A step is worked out with no lock held, so other calls on the handle wait only for a
    /// step's commit, as they wait for any other commit, and never for its arithmetic; readers
    /// do not wait.
    ///
    /// # Errors
    ///
    /// [`crate::Error::MemoryLimitExceeded`] when the memory limit has no room to seal the
    /// pending vectors of one partition, list build work, or expire rows. Sealing holds
    /// one block's bytes (256 KiB less 64) for its
    /// whole run, the keys of the pending vectors it collected (at most 4,096, each key's bytes
    /// plus 24), the partition's record, and one row with its vector at a time; then nothing
    /// was sealed. [`crate::Error::StoreIo`] or [`crate::Error::StoreCorrupted`] when the store
    /// cannot be read or written.
    /// The commits made before the error stay, and every vector is still found by a search.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn run_maintenance_cycle(&self) -> Result<MaintenanceReport> {
        let (open, state) = (self.opened()?, &self.inner.writer.state);
        maintenance::cycle(open, state, true).map(|(report, _)| report)
    }

    /// One step of the tidy-up now, whatever share of the file is free; `work_remaining` says
    /// whether its pass goes on. A reader holding moved pages is reported. After a crash the
    /// step is one of the free-page recovery it left owed, as `recovery_advanced` says.
    pub fn compact_now(&self) -> Result<MaintenanceReport> {
        let (open, state) = (self.opened()?, &self.inner.writer.state);
        let mut report = MaintenanceReport::default();
        let before = open.store.recovery_state()?.used_bytes;
        let more = maintenance::recover(open, &mut report)?.is_some()
            || maintenance::compact(open, state, true, &mut report)?;
        report.reclaimed_bytes =
            Some(before.saturating_sub(open.store.recovery_state()?.used_bytes));
        report.work_remaining = Some(more || report.compaction_waiting_on.is_some());
        Ok(report)
    }

    pub fn page_slack_ratio(&self) -> Option<f64> {
        let open = self.opened().ok()?;
        open.newest().ok()?.0.page_slack().ok()
    }

    /// Running work totals for this open.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// # Errors
    ///
    /// The control refusals above.
    pub fn work_done(&self) -> Result<WorkDone> {
        let open = self.opened()?;
        let work = *locked(&open.work);
        Ok(work)
    }
}

impl Handle {
    /// Count a refused write under the same principal a successful commit would record.
    fn note_denial(&self, error: &Error) {
        let open = &self.writer.open;
        let principal = CommitKind::User.principal(&self.reader);
        open.access_denials.note(&open.quota, principal, error);
    }

    /// The open store, refused on the firing thread during dispatch and after a failed write.
    fn opened(&self) -> Result<&Arc<Open>> {
        let open = &self.writer.open;
        if open.triggers.firing_here() || crate::commit::active(open) {
            return Err(Error::CallbackReentry {
                operation: "a database control operation".into(),
            });
        }
        open.store.valid()?;
        Ok(open)
    }
}

fn lock_delivery_outside_sink<'a>(open: &'a Open, statement: &str) -> Result<MutexGuard<'a, ()>> {
    if open.deliveries.in_sink_call() {
        let operation = format!("{statement} inside a sink");
        return Err(Error::CallbackReentry { operation });
    }
    Ok(locked(&open.deliveries.active))
}

impl<A> Database<A> {
    fn of(inner: Handle) -> Self {
        Database {
            inner,
            _access: PhantomData,
        }
    }

    /// The open store, refused as [`Handle::opened`] refuses it.
    fn opened(&self) -> Result<&Arc<Open>> {
        self.inner.opened()
    }

    /// The id kept by this store across reopen, move and restore.
    pub fn store_id(&self) -> Result<StoreId> {
        self.opened()?.newest()?.0.store_id()
    }

    fn subscription<T>(
        &self,
        capacity: usize,
        sent: fn(mpsc::SyncSender<T>) -> Sent,
    ) -> Result<Receiver<T>> {
        let open = self.opened()?;
        let bytes = (capacity as u64).saturating_mul((size_of::<T>() + 64) as u64);
        let held = open
            .quota
            .lease(bytes.saturating_add(128), "commit subscription")?;
        let (tx, rx) = mpsc::sync_channel(capacity);
        locked(&open.subscribers).0.push((sent(tx), held));
        Ok(rx)
    }

    /// Cancels the statement or the maintenance cycle this handle is running; later ones run.
    pub fn cancel(&self) {
        self.inner.writer.open.cancels(1);
    }

    /// Whether this open created or recreated its data file.
    pub fn created(&self) -> Result<bool> {
        Ok(self.opened()?.store.created())
    }

    /// When this open found the newest saved commit damaged on disk, it dropped it and opened
    /// on the commit before: `Some` of that commit's number, for the life of the handle. `None`
    /// otherwise, including after a kill that cut a commit short.
    pub fn opened_past_damage(&self) -> Result<Option<TxId>> {
        Ok(self.opened()?.past_damage)
    }

    /// Host-supplied health.
    pub fn plugin_health(&self) -> PluginHealth {
        self.inner.writer.open.host(|plugin| plugin.health())
    }

    /// Host-supplied description.
    pub fn plugin_describe(&self) -> serde_json::Value {
        self.inner.writer.open.host(|plugin| plugin.describe())
    }

    fn planned(&self, text: &str) -> Result<(Planned, &Arc<Open>)> {
        let open = self.opened()?;
        Ok((open.plans().planned(text, &open.quota)?, open))
    }

    /// Opens a bounded reader with its own memory and the narrowing of this handle.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// Inherits this handle's contexts, labels and principal. Opens the store files again
    /// and reserves separate page/plan caches; `limits.memory` must admit at least 11,018,240 bytes.
    ///
    /// # Errors
    ///
    /// `MemoryLimitExceeded` for the opening leases, `StoreMissing`, `StoreIo`
    /// or `StoreCorrupted` when files cannot be opened/read, plus the control refusals above.
    pub fn read_session(&self, limits: ReadLimits) -> Result<ReadSession> {
        self.session(limits, None)
    }
    /// Opens a bounded reader whose observer runs inline during each statement.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// Inherits this handle's contexts, labels and principal. Opens the store files again
    /// and reserves separate page/plan caches; `limits.memory` must admit at least 11,018,240 bytes.
    ///
    /// # Errors
    ///
    /// `MemoryLimitExceeded` for the opening leases, `StoreMissing`, `StoreIo`
    /// or `StoreCorrupted` when files cannot be opened/read, plus the control refusals above.
    pub fn read_session_with_progress(
        &self,
        limits: ReadLimits,
        observer: Arc<dyn ReadProgressObserver>,
    ) -> Result<ReadSession> {
        self.session(limits, Some(observer))
    }
    fn session(
        &self,
        limits: ReadLimits,
        observer: Option<Arc<dyn ReadProgressObserver>>,
    ) -> Result<ReadSession> {
        let open = self.opened()?;
        let options = ReadSessionOptions {
            limits,
            observer,
            clock: Some(open.clock.clone()),
            storage: open.storage().cloned(),
            contexts: None,
            scope_labels: None,
            principal: None,
        };
        ReadSession::live(open, open.path(), options, self.inner.reader.clone())
    }

    /// A table as it was declared, as of the newest commit: its columns, its UNIQUE rules, its
    /// indexes and the options `TableMeta` has fields for. A primary key column is not nullable, however the key was written.
    ///
    /// # Errors
    ///
    /// [`crate::Error::TableNotFound`] when the store has no table of this name.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// Metadata reads use the reader quota and bounds, as statement reads do.
    pub fn table_meta(&self, name: &str) -> Result<crate::Owned<TableMeta>> {
        let open = self.opened()?;
        locked(&open.newest).catalog.meta_answer(name, &open.quota)
    }

    /// The older versions of one row, as [`crate::ReadSession::row_versions`] lists them.
    pub fn row_versions(&self, table: &str, key: &[Value], n: usize) -> Result<RowVersions> {
        let (open, reader) = (self.opened()?, &self.inner.reader);
        let (view, catalog) = open.newest()?;
        row_versions(&view, &catalog, reader, &open.quota, (table, key, n))
    }

    /// Lists committed triggers, event types, sinks and routes in name order
    /// for administrators. A call on the firing thread returns CallbackReentry.
    /// Includes function and schedule names used by these declarations.
    /// No function body, schedule cursor or row history is returned.
    /// A narrowed handle receives [`crate::Error::AdminRequired`] for
    /// `declared_events` before any names are copied.
    pub fn declared_events(&self) -> Result<crate::Owned<crate::types::DeclaredEvents>> {
        use sql::ast::NamedDeclaration::*;
        let open = self.opened()?;
        query::admin(&self.inner.reader, Some("declared_events"))?;
        let newest = locked(&open.newest);
        let held = newest.catalog.answering(&open.quota, 1)?;
        let mut answer = crate::types::DeclaredEvents::default();
        for (event, _) in newest.catalog.named_values() {
            match event {
                Trigger(d) => answer.triggers.push(d.clone()),
                EventType(d) => answer.event_types.push(d.clone()),
                Sink(d) => answer.sinks.push(d.clone()),
                Route(d) => answer.routes.push(d.clone()),
                Schedule(_) | Function(_) => {}
            }
        }
        Ok(crate::Owned::charged(answer, held))
    }
    /// Runs one SQL statement in a transaction of its own and returns its result.
    ///
    /// A statement that changes something is committed before this returns: on `Ok` the change
    /// is on disk, on `Err` nothing of it is.
    ///
    /// Values are bound by name. `$name` in the statement takes the value kept under the key
    /// `name`, written without the `$`, in `params`; [`crate::params!`] writes the map. There
    /// is no positional form. A `$name` with no key in the map is refused with
    /// [`crate::Error::PlanError`], and a key the statement does not use is ignored.
    ///
    /// This may be called while a [`Transaction`] of the same handle is open, on the same
    /// thread too. The statement commits on its own, the open transaction does not see it, and
    /// the transaction's commit is then checked against it as [`Transaction::commit`] says.
    ///
    /// # Errors
    ///
    /// Whatever refuses the statement, each by its own kind of [`crate::Error`];
    /// [`crate::Error::StoreIo`] or [`crate::Error::StoreCorrupted`] when the store cannot be
    /// read or written.
    ///
    /// Triggers run before final constraint validation. DELETE supplies
    /// the removed row. A trigger may refuse the write with
    /// `TriggerCascadeDepthExceeded`, `TriggerCallbackFailed`,
    /// `TriggerFunctionFailed` or its own error. Missing Rust code for
    /// CREATE TRIGGER or a TX schedule gives `CallbackMissing`. Control
    /// calls on the firing thread can return `CallbackReentry`. SQL through
    /// [`crate::InSave`] belongs to the firing transaction. A later SQL
    /// sink failure leaves this commit intact. RAISE returns Raised directly
    /// or as the cause of TriggerFunctionFailed. SHOW SINKS reports saved
    /// function refusals. Maintenance returns engine and registration errors.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let open = self.opened()?;
        let generation = open.cancelled.load(Relaxed);
        let (mut seen, mut writes) = (None, false);
        let reader = &self.inner.reader;
        // The code a DROP SINK disconnects, let go once no lock is held.
        let mut released = None;
        let attempt = || {
            let (plan, mut parse, form) = open.plans().planned(sql, &open.quota)?;
            let effect = plan.effect();
            writes = effect != Effect::Reads;
            let alone = plan.runs_alone();
            match (&plan, alone) {
                (Plan::SkipEvent { sink, event, route }, Some(statement)) => {
                    query::admin(reader, alone)?;
                    events::commit_bookkeeping(
                        open,
                        statement,
                        Some((sink, crate::events::SinkMovement::Skip)),
                        |changes, catalog| {
                            catalog.require_sink(sink)?;
                            let now = system::now_millis(&*open.clock);
                            maintenance::skip_event(changes, sink, *event, route.as_deref(), now)
                        },
                    )?;
                    return Ok(QueryResult::affected(0, 0));
                }
                (Plan::RegenerateStoreId, Some(statement)) => {
                    query::admin(reader, alone)?;
                    events::commit_bookkeeping(open, statement, None, |changes, _| {
                        changes.put_store_id(system::new_store_id())
                    })?;
                    return Ok(QueryResult::affected(0, 0));
                }
                _ => {}
            }
            if let Effect::Sets(at, n) = effect {
                let quota = open.quota.for_statement();
                return open.recorded(form.as_deref(), generation, |_| {
                    let result = (|| {
                        parse.grow(sql::planning(sql))?;
                        open.admit_statement(&plan, reader, None)?;
                        quota.reset_peak(open.quota.used());
                        drop(parse);
                        open.set_sql(at, n, &quota, reader)
                    })();
                    (result, 0)
                });
            }
            if matches!(effect, Effect::Declares | Effect::WritesRows) {
                // Checked before the writing turn and before `on_ddl`, so an unauthorized
                // statement never waits for a turn, deletes old events, or reaches the plug-in.
                let admit = || open.admit_statement(&plan, reader, None);
                admit()?;
                if effect == Effect::Declares {
                    open.host(|plugin| plugin.on_ddl(sql))?;
                }
                // Taken before the statement reads anything, so no other commit can overtake it.
                let _delivery = alone
                    .map(|statement| lock_delivery_outside_sink(open, statement))
                    .transpose()?;
                let held = open.writing_turn_after_deleting_old_events(&|| {
                    admit()?;
                    open.check_sink_cascade_depth(open.deliveries.cause_here())
                })?;
                let through = !matches!(plan, Plan::Insert(_));
                let mut staged = held.stage(through, reader)?;
                staged.alone(alone.is_some());
                let quota = &staged.quota;
                let selection = match &plan {
                    Plan::Purge(selections) => Some((selections.as_slice(), Erasure::Purge)),
                    Plan::Delete(delete) => Some((std::slice::from_ref(delete), Erasure::Delete)),
                    _ => None,
                };
                let staging = if let Some((selections, mode)) = selection {
                    parse.grow(sql::planning(sql))?;
                    quota.reset_peak(open.quota.used().saturating_sub(quota.used()));
                    let now = system::now_millis(&*open.clock);
                    open.recorded(form.as_deref(), generation, |counted| {
                        let examined =
                            (mode == Erasure::Delete).then_some((&counted.examined, Some(counted)));
                        let staged = &mut staged;
                        let work = staged.work();
                        let result = crate::erase::stage(
                            open, selections, mode, params, work, now, examined,
                        )
                        .map(|count| QueryResult::affected(count, counted.examined.get()))
                        .map(|done| done.evaluated(counted.evaluations.get()));
                        let read = staged.changes.rows_read.get();
                        *staged.work().counted = read;
                        (result, read)
                    })
                } else {
                    staged.run(&plan, (sql, parse, form), params, generation)
                };
                let (staged, result) =
                    staged.finish_staging(staging).map_err(|r| r.into_error())?;
                let quota = staged.quota.clone();
                let (committed, detached) = match &plan {
                    Plan::DropNamed {
                        kind: crate::types::Kind::Sink,
                        name,
                        ..
                    } => staged.commit_dropping_sink(name),
                    _ => (staged.commit(CommitKind::User), None),
                };
                released = detached;
                committed?;
                Ok(result.measured(&quota, reader))
            } else {
                // Check the answer against the view the statement read.
                let mut staged = open.begin()?;
                seen = (!writes).then(|| staged.changes.base().clone());
                let text = (sql, parse, form);
                open.run(&plan, text, params, &mut staged, reader, generation)
            }
        };
        let result = open.observed(sql, attempt);
        drop(released);
        query::handed(result, seen.as_ref()).inspect_err(|error| {
            if writes {
                self.inner.note_denial(error);
            }
        })
    }

    /// Begins a transaction over the newest commit. Nothing it does is visible to anyone else
    /// until it commits. Several transactions of one handle may be open at once.
    ///
    /// # Errors
    ///
    /// [`crate::Error::StoreIo`] or [`crate::Error::StoreCorrupted`] when the store cannot be
    /// read.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn transaction(&self) -> Result<Transaction<'_>> {
        let open = self.opened()?;
        let staged = open.transaction_stage(&self.inner.reader)?;
        Ok(Transaction {
            staged: RefCell::new(staged),
            db: &self.inner,
        })
    }
    /// The memory limit in force: [`crate::MemoryLimit::Bytes`] or
    /// [`crate::MemoryLimit::Unlimited`], never [`crate::MemoryLimit::Default`], which is turned
    /// into a number when the store is opened or the limit is set. After
    /// `set_memory_limit(MemoryLimit::Default)` this is the machine default.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn memory_limit(&self) -> Result<crate::types::MemoryLimit> {
        Ok(self.opened()?.quota.ceiling().into())
    }

    /// The store's disk limit in force now: [`crate::DiskLimit::Bytes`], or
    /// [`crate::DiskLimit::Unlimited`] when none is set. Refuses the firing thread during
    /// trigger dispatch.
    pub fn disk_limit(&self) -> Result<crate::types::DiskLimit> {
        Ok((*locked(self.opened()?.disk())).into())
    }

    /// The bytes counted against the memory limit at this moment: what every open sets aside,
    /// and what open transactions and results not yet dropped hold. `SHOW MEMORY_LIMIT` reports
    /// the same number as `used`.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn memory_used(&self) -> Result<u64> {
        Ok(self.opened()?.quota.used())
    }

    /// The names of the store's tables as of the newest commit, in name order. A new store has
    /// none.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn table_names(&self) -> Result<crate::Owned<Vec<String>>> {
        let open = self.opened()?;
        locked(&open.newest).catalog.table_names(&open.quota, None)
    }

    /// A table's declaration as SQL text, as of the newest commit: the `CREATE TABLE` statement
    /// that would declare the table as it stands, with every clause left at its default not
    /// written (except `MAX_PARTITIONS`, which is printed for every column with a `PARTITION_KEY`), then one `CREATE INDEX` statement for each index that was made with one. Each
    /// statement ends with `;` and a new line.
    ///
    /// # Errors
    ///
    /// [`crate::Error::TableNotFound`] when the store has no table of this name. The answer is not read
    /// from the disk. Metadata reads are charged and bounded by the reader quota.
    /// `CallbackReentry` is also returned during trigger callback dispatch.
    pub fn declaration(&self, table: &str) -> Result<crate::memory::Owned<String>> {
        let open = self.opened()?;
        locked(&open.newest).declaration(table, &open.quota)
    }

    /// The number of the newest commit on disk: 0 for a store nothing was ever committed to,
    /// and higher with every commit since, by one or by more: a commit carries its
    /// transaction's number ([`Transaction::id`]). A transaction that commits nothing does not
    /// move it, and no number is ever reported for work that did not commit.
    ///
    /// The position is for comparing two moments of one store. No call of this library takes
    /// one.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    ///
    /// The default engine worker can commit maintenance and advance this number without any
    /// host write; a refused write whose triggers fired advances it by the commit that stores
    /// their rolled-back entries, past numbers other writes may hold.
    pub fn committed_watermark(&self) -> Result<TxId> {
        Ok(locked(&self.opened()?.newest).commit)
    }

    /// What a statement would do as of the newest commit, without running it, as text of one
    /// `name: value` to a line. For a similarity search it names the mode asked for and the one
    /// in force, and for each partition the filter selects how it is searched: every vector of
    /// it, or the groups of vectors nearest the one searched for. Nothing is read but the
    /// store's small records, and nothing changes. A transaction has no such call.
    ///
    /// # Errors
    ///
    /// Whatever refuses the statement before it reads a row, by its own kind;
    /// [`crate::Error::StoreIo`] or [`crate::Error::StoreCorrupted`] when the store cannot be
    /// read.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn explain(&self, sql: &str) -> Result<crate::Owned<String>> {
        let ((plan, parsing, _), open) = self.planned(sql)?;
        let (view, catalog) = open.newest()?;
        let now = system::now_millis(&*open.clock);
        let (reader, quota, at) = (
            &self.inner.reader,
            &open.quota,
            (now, None, parsing.bytes()),
        );
        query::explain(&plan, &HashMap::new(), &catalog, &view, reader, quota, at)
    }

    /// Lets go of the store, so that the next writer can open it. Every commit that returned is
    /// already on disk. Closing stops and joins the maintenance worker and the request
    /// listeners, then runs the close hook, finishes the rebuild of the free-page map an open
    /// after a kill left owed, commits the map, flushes and closes the file. A full store leaves
    /// the map unsaved, and the next open rebuilds it. It does not run a final maintenance
    /// cycle. Closing is optional: dropping the last handle does the same and ignores the
    /// result.
    ///
    /// # Errors
    ///
    /// [`CloseError::StillHeld`], with this handle given back and nothing stopped, while
    /// another clone is open, a transaction is open (one that was `mem::forget`-ed included),
    /// or the call is made from code the store runs: a trigger, a schedule, a plug-in hook,
    /// delivery code, a request handler or one of its cancellation callbacks, or the maintenance
    /// worker. [`CloseError::Failed`] with the drive's or the store's first failure, else the
    /// close hook's.
    pub fn close(self) -> std::result::Result<(), CloseError<A>> {
        if self.inner.writer.held_here() {
            return Err(CloseError::StillHeld(self));
        }
        let Handle { writer, reader } = self.inner;
        let held = |writer| {
            Err(CloseError::StillHeld(Database::of(Handle {
                writer,
                reader,
            })))
        };
        match Arc::try_unwrap(writer) {
            Ok(writer) if writer.open.transactions_open() == 0 => {
                writer.shut().map_err(CloseError::Failed)
            }
            Ok(writer) => held(Arc::new(writer)),
            Err(writer) => held(writer),
        }
    }
}

/// A transaction: statements that commit together or not at all.
///
/// It reads the store as of the commit it began at, together with what it has written itself;
/// nobody else sees its changes until [`Transaction::commit`] returns. Dropping it without
/// committing rolls it back.
///
/// A transaction can be moved to another thread and cannot be shared between two: it is `Send`
/// and not `Sync`.
///
/// ```compile_fail
/// fn shared<T: Sync>() {}
/// shared::<contextdb::Transaction<'static>>();
/// ```
pub struct Transaction<'db> {
    staged: RefCell<crate::commit::Draft>,
    db: &'db Handle,
}

impl Transaction<'_> {
    /// Runs one SQL statement inside the transaction. Values are bound by name, as
    /// [`Database::execute`] binds them.
    ///
    /// A refused statement changes nothing and leaves the transaction usable. A transaction
    /// either declares tables and indexes or writes rows: the other kind of statement is
    /// refused with [`crate::Error::MixedSchemaAndRowWrite`].
    ///
    /// # Errors
    ///
    /// Statement errors (including rule, memory and storage refusals), and `CallbackReentry`
    /// during trigger dispatch on the firing thread.
    ///
    /// `SET MEMORY_LIMIT` is not part of the transaction. It takes hold at once, and a rollback
    /// does not undo it.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let (open, mut effect) = (self.db.opened()?, None);
        let result = open.observed(sql, || {
            let (plan, parsing, form) = open.plans().planned(sql, &open.quota)?;
            effect = Some(plan.effect());
            if effect == Some(Effect::Declares) {
                // A declaration the handle may not run never reaches the plug-in.
                query::admin(&self.staged.borrow().reader, plan.admin_only())?;
                open.host(|plugin| plugin.on_ddl(sql))?;
            }
            let draft = &mut *self.staged.borrow_mut();
            let mark = draft.changes.mark();
            let generation = open.cancelled.load(Relaxed);
            let result = draft.run(&plan, (sql, parsing, form), params, generation);
            if result.is_err() {
                let work = draft.work();
                work.changes.rewind(mark);
                work.partitions.forget();
            }
            result
        });
        match effect {
            Some(Effect::Reads) => query::handed(result, Some(self.staged.borrow().changes.base())),
            Some(_) => result.inspect_err(|error| self.db.note_denial(error)),
            None => result,
        }
    }

    /// Commits and consumes this transaction. Success is on disk; refused growth writes nothing
    /// and leaves the store usable. Failed writes or syncs make the handle refuse every call;
    /// close and reopen to see the whole state before or after that commit.
    ///
    /// # Errors
    ///
    /// A transaction that was open while another commit landed is checked against that commit:
    ///
    /// - [`crate::Error::UniqueViolation`] when the other commit took a key, or a value of a
    ///   unique column, that this transaction inserted;
    /// - [`crate::Error::ConditionalUpdateConflict`] when the other commit changed or deleted a
    ///   row that this transaction changed or deleted, or a row it guarded no longer holds the
    ///   guarded values ([`Transaction::guard_row_conditions`]);
    /// - [`crate::Error::SchemaInvalid`] when a table or an index was declared meanwhile and
    ///   this transaction wrote rows;
    /// - for a transaction that declared tables or indexes, whatever would refuse its
    ///   statements if they were run now: for one, [`crate::Error::SchemaInvalid`] when a table
    ///   name it declared has been taken.
    ///
    /// A statement run with [`Database::execute`] is never overtaken and meets none of these.
    ///
    /// Also [`crate::Error::StoreIo`] when the commit cannot be written.
    ///
    /// Final validation can also return `ForeignKeyViolation` (references are deferred),
    /// `CycleDetected`, `VectorPartitionLimitExceeded`, `MemoryLimitExceeded` or
    /// `StoreCorrupted`. Trigger dispatch can return
    /// `TriggerCascadeDepthExceeded`, `TriggerCallbackFailed`, a callback's own error,
    /// or `CallbackReentry` or `CallbackActive`.
    pub fn commit(self) -> Result<()> {
        self.db.opened()?;
        self.staged
            .into_inner()
            .commit()
            .inspect_err(|error| self.db.note_denial(error))
    }

    /// The transaction's number, taken when it began: above every commit there was then and
    /// above the number of every transaction begun before it. It is the highest value a `TXID`
    /// column takes from this transaction; a higher one is refused with
    /// [`crate::Error::TxIdOutOfRange`]. The commit carries this number, or the next after the
    /// newest commit when another commit has taken this number or a higher one meanwhile.
    pub fn id(&self) -> TxId {
        self.staged.borrow().number
    }

    /// Answers whether the row that `key_column = key_value` names is shown to the handle and
    /// holds every `(column, value)` of `predicates` now, and if so asks the commit to stand
    /// only if the row still holds them then: otherwise the commit is refused with
    /// [`crate::Error::ConditionalUpdateConflict`]. Of several rows with that value it is the
    /// first one found. The guard writes nothing, so a guarded row is not a changed row.
    ///
    /// # Errors
    ///
    /// [`crate::Error::TableNotFound`] and [`crate::Error::ColumnNotFound`] for a name that is
    /// not declared, and whatever refuses a read of the table through this handle.
    ///
    /// Returns `CallbackReentry` on the firing thread during trigger dispatch.
    pub fn guard_row_conditions(
        &self,
        table: &str,
        key_column: &str,
        key_value: &Value,
        predicates: &[(String, Value)],
    ) -> Result<bool> {
        let open = self.db.opened()?;
        let staged = &mut *self.staged.borrow_mut();
        let found = staged
            .catalog
            .table(table)
            .ok_or_else(|| Error::TableNotFound(table.to_owned()))?;
        let columns = &found.meta.columns;
        let mut needed = vec![false; columns.len()];
        let mut held = Vec::new();
        for (name, value) in predicates {
            let at = found.column(name)?;
            needed[at] = true;
            held.push((at, crate::types::typed(table, &columns[at], value.clone())?));
        }
        let filter = Expr::BinaryOp {
            left: Box::new(Expr::Column(ColumnRef {
                table: None,
                column: key_column.to_owned(),
            })),
            op: BinOp::Eq,
            right: Box::new(Expr::Parameter("key".to_owned())),
        };
        let params = HashMap::from([("key".to_owned(), key_value.clone())]);
        let kept = query::Kept::new(open.quota.peak_lease("expression evaluation")?);
        let asked = query::Asked {
            keys: None,
            table: found,
            filter: Some(&filter),
            assigned: &[],
            needed: &needed,
            reader: &self.db.reader,
            examined: None,
            ctx: query::EvalContext::new(&params, 0, &kept),
        };
        let id = found.id;
        let rows =
            query::rows_for_write(&asked, None, &staged.catalog, &staged.changes, &open.quota)?;
        let read = staged.changes.rows_read.get();
        locked(&open.work).rows_read += read - std::mem::replace(staged.work().counted, read);
        let Some((key, cells)) = rows.and_then(|(rows, _)| rows.into_iter().next()) else {
            return Ok(false);
        };
        if held
            .iter()
            .any(|(at, value)| !matches!(&cells[*at], Cell::Here(holds) if query::sort_order(holds, value).is_eq()))
        {
            return Ok(false);
        }
        staged.work().changes.guard_row(id, key, held)?;
        Ok(true)
    }

    /// Rolls back now. What the transaction staged is held in memory only, so this drops it,
    /// writes nothing and cannot fail. Dropping the transaction does the same.
    pub fn rollback(self) {}
}

impl Database {
    /// The last completed cycle.
    pub fn last_maintenance_cycle(&self) -> Result<Option<MaintenanceReport>> {
        let open = self.opened()?;
        Ok(locked(&open.last_cycle).clone())
    }
    /// Best-effort commit wake-ups, with room for 1,024 events.
    pub fn subscribe(&self) -> Result<Receiver<CommitEvent>> {
        self.subscribe_with_capacity(1024)
    }
    /// A full channel drops its notification and never blocks a commit. Zero means one slot.
    pub fn subscribe_with_capacity(&self, capacity: usize) -> Result<Receiver<CommitEvent>> {
        self.subscription(capacity.max(1), Sent::Full)
    }
    /// The open subscriptions and the notices sent and dropped since the store was opened.
    pub fn subscription_health(&self) -> Result<SubscriptionMetrics> {
        let open = self.opened()?;
        let (subscribers, sent, dropped) = &*locked(&open.subscribers);
        Ok(SubscriptionMetrics {
            active_channels: subscribers.len(),
            events_sent: *sent,
            events_dropped: *dropped,
        })
    }
    /// Declared events and confirmed delivery counters.
    pub fn event_bus_status(&self) -> Result<crate::Owned<EventBusStatus>> {
        let open = self.opened()?;
        let (view, catalog) = open.newest()?;
        let mode = crate::events::StatusMode::Live {
            opened_without_code: open.triggers.without_code,
        };
        open.deliveries.status(&view, &catalog, &open.quota, mode)
    }
    /// Confirmed outcomes and committed pending depth.
    pub fn sink_metrics(&self, sink: &str) -> Result<SinkMetrics> {
        let open = self.opened()?;
        let (view, _) = open.newest()?;
        open.deliveries.metrics(&open.quota, &view, sink)
    }
}

impl Database<Scoped> {
    /// A best-effort wake-up carrying only the commit number, with one slot.
    pub fn subscribe_commit_ids(&self) -> Result<Receiver<TxId>> {
        self.subscription(1, Sent::Scoped)
    }
}
