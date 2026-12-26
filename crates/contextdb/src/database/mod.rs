//! database: the handle a store is opened for writing with and its transactions, each
//! handed to the one commit function in `commit`.
//!
//! It never has a second way to commit: a statement run on its own, a transaction, a change of
//! the memory limit and every background save each build a change set and hand it
//! to the same function.

mod events;
crate::maintenance::test_util::controls!();
impl Database {
    /// Lists the jobs of this open and what each needs to go on.
    pub fn maintenance_jobs(
        &self,
    ) -> Result<crate::memory::Owned<Vec<maintenance::MaintenanceJob>>> {
        let open = self.control("SHOW MAINTENANCE_JOBS")?;
        let mut held = open.quota.lease(0, "maintenance jobs")?;
        let jobs = open.jobs().report(&open, &mut held)?;
        Ok(crate::Owned::charged(jobs, held))
    }
}

pub use crate::commit::{
    CommitEvent, CommitSource, CorePlugin, DatabaseOpenOptions, DatabasePlugin, InSave,
    PluginHealth, QueryOutcome, SubscriptionMetrics, WorkDone,
};
use crate::commit::{CommitKind, CommittedState, Erasure, OpenStore, Sent};
pub use crate::events::{
    EventBusStatus, EventTypeStatus, RouteStatus, ScheduleStatus, SinkMetrics, SinkStatus,
};
use crate::settings::{Declared, DiskLimit, MemoryLimit};
use crate::types::excerpt;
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
use std::sync::{Arc, Mutex, Weak};

use crate::maintenance;
use crate::memory::Quota;
use crate::query::{self, QueryResult};
use crate::reader::{Channel, Draining, OwnerRequestHandler, Retirements, Unstarted};
use crate::reader::{ReadLimits, ReadProgressObserver, ReadSession, ReadSessionOptions};
use crate::reader::{RowVersions, row_versions};
use crate::reader::{defer, listening_here, retiring_here};
use crate::schema;
use crate::sql::{self, Effect, Plan};
use crate::system::{self, ordered};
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
    writer: Access,
    reader: query::Reader,
}

/// Owners share the right to start statements. A sink borrows it one statement at a time.
#[derive(Clone)]
enum Access {
    Owner(Arc<Owner>),
    // A saved handle can still report a closed store without keeping the writer alive.
    Sink(Arc<crate::commit::Gate>, Weak<Writer>),
}

/// Only the program owns the writer. Its last handle closes admission to new statements.
struct Owner(Arc<Writer>);

/// An owner's borrow keeps the store open. A sink holds the writer only
/// during its statement and releases it before the gate wakes close.
enum Statement<'a> {
    Owner(&'a Arc<Writer>, u64),
    Sink(Arc<Writer>, crate::commit::Statement<'a>),
}
impl Access {
    fn gate(&self) -> &Arc<crate::commit::Gate> {
        match self {
            Self::Owner(owner) => &owner.0.open.gate,
            Self::Sink(gate, _) => gate,
        }
    }
    fn enter(&self) -> Result<Statement<'_>> {
        match self {
            Self::Owner(owner) => Ok(Statement::Owner(&owner.0, owner.0.open.cancels_so_far())),
            Self::Sink(gate, writer) => {
                let held = gate.enter(false)?;
                let writer = writer.upgrade().ok_or_else(|| Error::StoreClosed {
                    path: gate.folder.clone(),
                })?;
                Ok(Statement::Sink(writer, held))
            }
        }
    }
}
impl Statement<'_> {
    fn writer(&self) -> &Arc<Writer> {
        match self {
            Self::Owner(writer, _) => writer,
            Self::Sink(writer, _) => writer,
        }
    }
    fn generation(&self) -> u64 {
        match self {
            Self::Owner(_, generation) => *generation,
            Self::Sink(_, held) => held.generation,
        }
    }
    fn worker(&self) -> &maintenance::BackgroundWorker {
        self.writer().worker.as_ref().unwrap()
    }
    fn jobs(&self) -> &maintenance::Jobs {
        &self.worker().jobs
    }
}
impl std::ops::Deref for Statement<'_> {
    type Target = Arc<OpenStore>;
    fn deref(&self) -> &Self::Target {
        &self.writer().open
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.open.finish();
    }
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
    /// The refusal as an [`Error`]: `StillHeld` is a [`crate::Error::StoreStillHeld`] that names
    /// the store, `Failed` its failure.
    pub fn into_error(self) -> Error {
        match self {
            CloseError::StillHeld(db) => Error::StoreStillHeld {
                path: db.inner.writer.gate().folder.clone(),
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
            CloseError::StillHeld(db) => {
                let path = db.inner.writer.gate().folder.clone();
                Error::StoreStillHeld { path }.fmt(f)
            }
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

/// The writer joins the worker and request listeners when the last statement releases it.
struct Writer {
    open: Arc<OpenStore>,
    worker: Option<maintenance::BackgroundWorker>,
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

impl Writer {
    /// Whether this thread runs code the store's close would wait for: the worker's, a
    /// trigger's, a schedule's, a plug-in hook's, delivery code, a request listener's, or a
    /// request channel's drain.
    fn held_here(&self) -> bool {
        let retirements = &self.requests.retirements;
        self.open.maintenance_signal.notice.here()
            || crate::commit::is_in_callback(&self.open)
            || listening_here(retirements)
            || retiring_here(retirements)
    }

    /// Stops the worker and the request listeners, then closes the store.
    fn shut(self) -> Result<()> {
        let (open, path) = (self.open.clone(), self.folder.clone());
        drop(self);
        let open = Arc::into_inner(open).ok_or(Error::StoreStillHeld { path })?;
        open.close()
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
            defer(retirements, Box::new(move || drop(worker)));
        } else {
            retirements.wait();
            drop(worker);
        }
    }
}

impl Database {
    /// Opens the store in this folder for writing. A folder that is missing or empty becomes a
    /// new store, so this never returns [`crate::Error::StoreMissing`].
    ///
    /// After a clean close this takes a few milliseconds whatever the store's size. After a
    /// writer that was killed, the open reads the pages of the newest commit. A background
    /// job finds the free pages.
    ///
    /// # Errors
    ///
    /// Waits until a writer in another process closes, and until readers let the store go.
    /// When the caller's open deadline passes while waiting, [`crate::Error::DatabaseLocked`]
    /// for a writer and [`crate::Error::HeldByReaders`] for readers;
    /// [`crate::Error::OpenCancelled`] when the caller cancels that wait.
    /// [`crate::Error::DatabaseOpenInThisProcess`] when this process already writes the store
    /// and the open gives neither a deadline nor a cancel: use `clone()` for a second handle.
    /// Returns [`crate::Error::CallbackMissing`] if a stored Rust trigger
    /// or callback schedule needs code. SQL functions need no host registration.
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
    /// The default waits without a deadline and starts the background jobs. For one attempt on
    /// contention, pass the current clock time as `deadline`. An open of a store this process
    /// already writes is refused at once unless you give a deadline or cancel; use `clone()` for
    /// a second handle.
    ///
    /// # Errors
    ///
    /// The open errors listed on `Database::open`, including `StoreIo` if path
    /// canonicalization or the start of the background worker fails.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mut options: DatabaseOpenOptions,
    ) -> Result<Database> {
        let (channel_dir, given) = (options.channel_dir.take(), options.disk_limit);
        let (open, pending) = OpenStore::start(path.as_ref(), options, maintenance::verify)?;
        let failed = |e: Error| e.past_damage(open.store.past_damage(), path.as_ref());
        let folder = crate::store::canonical(path.as_ref()).map_err(failed)?;
        let worker = maintenance::BackgroundWorker::start(&open)
            .map_err(|error| Error::StoreIo {
                operation: "open",
                path: path.as_ref().into(),
                reason: crate::types::excerpt(error),
            })
            .map_err(failed)?;
        let channel_dir = channel_dir.unwrap_or_else(|| folder.clone());
        let db = Database::of(Handle {
            writer: Access::Owner(Arc::new(Owner(Arc::new(Writer {
                open: open.clone(),
                worker: Some(worker),
                folder,
                channel_dir,
                requests: Arc::new(Requests {
                    slot: Mutex::new(None),
                    retirements: Arc::default(),
                }),
                next: AtomicU64::new(0),
            })))),
            reader: query::Reader::admin(),
        });
        // A raise needed for definitions is already saved. A lower limit can wait for
        // maintenance now that the worker is running.
        if let Some(limit) = given
            && limit != db.disk_limit().map_err(failed)?
        {
            db.set_disk_limit(limit).map_err(failed)?;
        }
        pending.publish_new_file(&open.store).map_err(failed)?;
        open.store.admitted();
        db.opened()?.worker().let_jobs_start();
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
        let open = self.control("serve_requests")?;
        let writer = open.writer();
        let requests = &writer.requests;
        // Declared after `handler`, so the handler's last reference never drops under it.
        let mut slot = locked(&requests.slot);
        if slot.is_some() {
            return Err(Error::HandlerConnected);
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
            _ => Err(Error::NotCreateTable),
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
    /// [`crate::Error::MemoryLimitExceeded`] when the limit is below the smallest this open can
    /// take: 1 MiB, its page and plan caches, what open transactions and live results hold, and
    /// the room to commit one setting. That is never less than the open's floor, and is more for
    /// a store opened with no limit in force. The refusal names it; a limit below the caches of a
    /// store opened under a larger limit is given as [`DatabaseOpenOptions::memory_limit`] when
    /// the store is opened. [`crate::Error::StoreIo`] when the commit cannot be written. In both
    /// cases, and when a plug-in refuses or panics in its commit, the limit stays what it was.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// A damaged settings record can return `StoreCorrupted`; the prior limit remains in force.
    pub fn set_memory_limit(&self, limit: impl Into<crate::types::MemoryLimit>) -> Result<()> {
        let (open, limit) = (
            self.control("set_memory_limit")?,
            Declared::from(limit.into()),
        );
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
        let (open, limit) = (
            self.control("set_disk_limit")?,
            Declared::from(limit.into()),
        );
        open.set_and_delete_old_events(DiskLimit, limit, false)
            .map(drop)
    }

    /// Checks one committed store without changing it, returning content bytes by table.
    /// Damaged records or inconsistent indexes and counts return `StoreCorrupted`.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// # Errors
    ///
    /// `StoreCorrupted` on damaged content or
    /// inconsistent indexes/counts; `StoreIo` on storage failures; `MemoryLimitExceeded`
    /// when verification cannot reserve its working memory, plus the control refusals above.
    pub fn verify(&self) -> Result<crate::Owned<crate::VerifyReport>> {
        let open = self.control("verify")?;
        let CommittedState { view, catalog } = open.last_committed_state()?;
        maintenance::verify(&view, &catalog, &open.quota)
    }

    /// Exports one committed moment to a new store folder, retaining every record kind.
    /// The copy has a new store id and omits `identity.key`. Copy the whole folder with
    /// no writer open to keep `identity.key`.
    /// Refuses an existing destination, damaged source data, or insufficient MEMORY_LIMIT.
    pub fn export_snapshot(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        let open = self.control("export_snapshot")?;
        let view = open.store.view()?;
        maintenance::export(&view, dest.as_ref(), &open.quota, system::new_store_id())
    }

    /// Exports one committed moment as a backup that keeps the source's store id.
    pub fn export_backup(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        let open = self.control("export_backup")?;
        let view = open.store.view()?;
        maintenance::export(&view, dest.as_ref(), &open.quota, view.store_id()?)
    }

    pub fn page_slack_ratio(&self) -> Option<f64> {
        let open = self.opened().ok()?;
        open.last_committed_state().ok()?.view.page_slack().ok()
    }

    /// Running work totals for this open.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// # Errors
    ///
    /// The control refusals above.
    pub fn work_done(&self) -> Result<WorkDone> {
        let open = self.control("work_done")?;
        let work = *ordered(&open.work_done);
        Ok(work)
    }
}

impl Handle {
    /// Count a refused write under the same principal a successful commit would record.
    fn note_denial(&self, open: &OpenStore, error: &Error) {
        let principal = CommitKind::User.principal(&self.reader);
        open.access_denials.note(&open.quota, principal, error);
        open.maintenance_signal.name(crate::commit::REFUSED);
    }

    /// The open store, refused on the firing thread during dispatch and after a failed write.
    fn opened(&self) -> Result<Statement<'_>> {
        let open = self.writer.enter()?;
        if open.triggers.firing_here() || crate::commit::is_in_plug_in_call(&open) {
            return Err(Error::ControlInCallback);
        }
        open.store.valid()?;
        Ok(open)
    }
}

impl<A> Database<A> {
    fn of(inner: Handle) -> Self {
        Database {
            inner,
            _access: PhantomData,
        }
    }

    /// The open store for the control operation `name`, which only a handle that sees everything
    /// may ask for.
    fn control(&self, name: &str) -> Result<Statement<'_>> {
        query::admin(&self.inner.reader, Some(name))?;
        self.opened()
    }

    /// The open store, refused as [`Handle::opened`] refuses it.
    fn opened(&self) -> Result<Statement<'_>> {
        self.inner.opened()
    }

    /// The id kept by this store across reopen, move and restore.
    pub fn store_id(&self) -> Result<StoreId> {
        self.opened()?.last_committed_state()?.view.store_id()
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
        ordered(&open.subscribers).0.push((sent(tx), held));
        Ok(rx)
    }

    /// Cancels the statements and background runs under way. Later ones can run.
    pub fn cancel(&self) {
        if let Ok(open) = self.inner.writer.enter() {
            open.cancel_statements();
            open.maintenance_signal.changed();
        }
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
        self.inner.writer.enter().map_or_else(
            |e| PluginHealth::Unhealthy(e.to_string()),
            |open| open.call_plug_in(|plugin| plugin.health()),
        )
    }

    /// Host-supplied description.
    pub fn plugin_describe(&self) -> serde_json::Value {
        self.inner.writer.enter().map_or_else(
            |_| serde_json::json!({}),
            |open| open.call_plug_in(|plugin| plugin.describe()),
        )
    }

    fn planned(&self, text: &str) -> Result<(Planned, Statement<'_>)> {
        let open = self.opened()?;
        Ok((open.plans().planned(text, &open.quota)?, open))
    }

    /// Opens a bounded reader with its own memory and the narrowing of this handle.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// Inherits this handle's contexts, labels and principal. Opens the store files again and
    /// reserves separate page/plan caches; `limits.memory` must admit at least 11,018,240 bytes.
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
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// Inherits this handle's contexts, labels and principal. Opens the store files again and
    /// reserves separate page/plan caches; `limits.memory` must admit at least 11,018,240 bytes.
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
        ReadSession::live(&open, open.path(), options, self.inner.reader.clone())
    }

    /// A table as it was declared, as of the newest commit: its columns, its UNIQUE rules, its
    /// indexes and the options `TableMeta` has fields for. A primary key column is not nullable,
    /// however the key was written.
    ///
    /// # Errors
    ///
    /// [`crate::Error::TableNotFound`] when the store has no table of this name.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// Metadata reads use the reader quota and bounds, as statement reads do.
    pub fn table_meta(&self, name: &str) -> Result<crate::Owned<TableMeta>> {
        let open = self.opened()?;
        ordered(&open.last_committed_state)
            .catalog
            .meta_answer(name, &open.quota)
    }

    /// The older versions of one row, as [`crate::ReadSession::row_versions`] lists them.
    pub fn row_versions(&self, table: &str, key: &[Value], n: usize) -> Result<RowVersions> {
        let (open, reader) = (self.opened()?, &self.inner.reader);
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let work = query::Work::unlimited(reader, open.stop(open.generation()));
        let gateway = work.gateway(&catalog);
        let versions = row_versions(&view, gateway, &open.quota, (table, key, n));
        query::handed(versions, Some(&view))
    }

    /// Lists committed triggers, event types, sinks and routes in name order
    /// for administrators. A call on the firing thread returns ControlInCallback.
    /// Includes function and schedule names used by these declarations.
    /// No function body, schedule cursor or row history is returned.
    /// A narrowed handle receives [`crate::Error::AdminRequired`] for
    /// `declared_events` before any names are copied.
    pub fn declared_events(&self) -> Result<crate::Owned<crate::types::DeclaredEvents>> {
        use sql::ast::NamedDeclaration::*;
        let open = self.control("declared_events")?;
        let newest = ordered(&open.last_committed_state);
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
    /// [`crate::Error::ParameterNotBound`], and a key the statement does not use is ignored.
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
    /// CREATE TRIGGER or a callback schedule gives `CallbackMissing`. Control
    /// calls on the firing thread can return `ControlInCallback`. SQL through
    /// [`crate::InSave`] belongs to the firing transaction. A later SQL
    /// sink failure leaves this commit intact. RAISE returns Raised directly
    /// or as the cause of TriggerFunctionFailed. SHOW SINKS reports saved
    /// function refusals. See [`Database::maintenance_jobs`] for background failures.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let open = self.opened()?;
        let generation = open.generation();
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
                (Plan::Vacuum, Some(statement)) => {
                    query::admin(reader, Some(statement))?;
                    let (bytes, readers) = open.jobs().vacuum(&open)?;
                    return Ok(QueryResult::answer(
                        vec!["given_back_bytes".into(), "waits_for".into()],
                        vec![vec![
                            Value::Int64(bytes as i64),
                            if readers {
                                Value::from("readers")
                            } else {
                                Value::Null
                            },
                        ]],
                        open.quota.lease(256, "VACUUM")?,
                    ));
                }
                (Plan::ResumeSchedule(name), Some(statement)) => {
                    query::admin(reader, Some(statement))?;
                    let mut stage = open.acquire_commit_lock()?.begin()?;
                    let mut due = stage.catalog.schedules.get(name).copied().ok_or_else(|| {
                        Error::DeclarationNotFound {
                            kind: crate::types::Kind::Schedule.words().0,
                            name: excerpt(name),
                        }
                    })?;
                    due.suspended = false;
                    due.failures_in_a_row = 0;
                    stage.work().save_due(name, due)?;
                    stage.commit(CommitKind::Bookkeeping)?;
                    open.maintenance_signal.wake();
                    return Ok(QueryResult::affected(0));
                }
                (Plan::ResumeSink(sink), Some(_)) => {
                    query::admin(reader, alone)?;
                    events::commit_bookkeeping(&open, None, |changes, catalog| {
                        catalog.require_sink(sink)?;
                        if let Some(mut position) = changes.staged_position(sink)? {
                            position.suspended = false;
                            position.failures_in_a_row = 0;
                            changes.put_sink_position(sink, &position)?;
                        }
                        Ok(())
                    })?;
                    open.sink_changed(sink);
                    return Ok(QueryResult::affected(0));
                }
                (Plan::SkipEvent { sink, event, route }, Some(statement)) => {
                    query::admin(reader, alone)?;
                    events::outside_sink(&open, statement)?;
                    events::commit_bookkeeping(
                        &open,
                        Some((sink, crate::events::SinkMovement::Skip)),
                        |changes, catalog| {
                            catalog.require_sink(sink)?;
                            let now = system::now_millis(&*open.clock);
                            maintenance::skip_event(changes, sink, *event, route.as_deref(), now)
                        },
                    )?;
                    return Ok(QueryResult::affected(0));
                }
                (Plan::RegenerateStoreId, Some(statement)) => {
                    query::admin(reader, alone)?;
                    events::outside_sink(&open, statement)?;
                    events::commit_bookkeeping(&open, None, |changes, _| {
                        changes.put_store_id(system::new_store_id())
                    })?;
                    return Ok(QueryResult::affected(0));
                }
                _ => {}
            }
            if let Effect::Sets(at, n) = effect {
                let quota = open.quota.for_statement();
                return open.with_work_recorded(
                    form.as_deref(),
                    generation,
                    (reader, &quota),
                    |work| {
                        let result = (|| {
                            parse.grow(sql::planning(sql))?;
                            open.admit_statement(&plan, None, work)?;
                            quota.reset_peak(open.quota.used());
                            drop(parse);
                            open.set_sql(at, n, &quota)
                        })();
                        (result, 0)
                    },
                );
            }
            if matches!(effect, Effect::Declares | Effect::WritesRows) {
                // Checked before the commit lock and before `on_ddl`, so an unauthorized
                // statement never waits for the lock, deletes old events, or reaches the plug-in.
                let trial = query::Work::unlimited(reader, open.stop(generation));
                let admit = || open.admit_statement(&plan, None, &trial);
                admit()?;
                if effect == Effect::Declares {
                    open.call_plug_in(|plugin| plugin.on_ddl(sql))?;
                }
                if let Some(statement) = alone {
                    events::outside_sink(&open, statement)?;
                }
                // Taken before the statement reads anything, so no other commit can overtake it.
                let guard = open.acquire_commit_lock_with_room(&admit)?;
                let mut staged = crate::commit::begin_statement(guard, &plan, reader)?;
                staged.alone(alone.is_some());
                let quota = staged.quota.clone();
                let selection = match &plan {
                    Plan::Purge(selections) => Some((selections.as_slice(), Erasure::Purge)),
                    Plan::Delete(delete) => Some((std::slice::from_ref(delete), Erasure::Delete)),
                    _ => None,
                };
                let staging = if let Some((selections, mode)) = selection {
                    parse.grow(sql::planning(sql))?;
                    quota.reset_peak(open.quota.used().saturating_sub(quota.used()));
                    let now = system::now_millis(&*open.clock);
                    open.with_work_recorded(form.as_deref(), generation, (reader, &quota), |work| {
                        let staged = &mut staged;
                        let catalog = staged.catalog.clone();
                        let gateway = work.gateway(&catalog);
                        let work = staged.work();
                        let result = crate::erase::stage(
                            &open, selections, mode, params, work, now, gateway,
                        )
                        .map(QueryResult::affected);
                        let read = staged.changes.rows_read.get();
                        *staged.work().counted = read;
                        (result, read)
                    })
                } else {
                    staged.run(&plan, (sql, parse, form), params, generation)
                };
                let (staged, result) =
                    staged.finish_staging(staging).map_err(|r| r.into_error())?;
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
                if matches!(plan, Plan::Purge(_)) {
                    open.jobs().purge(&open)?;
                }
                Ok(result.measured(&quota, reader))
            } else {
                // Check the answer against the view the statement read.
                let mut staged = crate::commit::Staged::on_last_committed_state(&open)?;
                seen = (!writes).then(|| staged.changes.base().clone());
                let text = (sql, parse, form);
                open.run(&plan, text, params, &mut staged, reader, generation)
            }
        };
        let result = open.run_with_query_hooks(sql, attempt);
        drop(released);
        query::handed(result, seen.as_ref()).inspect_err(|error| {
            if writes {
                self.inner.note_denial(&open, error);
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
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn transaction(&self) -> Result<Transaction<'_>> {
        let open = self.opened()?;
        let staged = crate::commit::begin_transaction(
            &open,
            &self.inner.reader,
            matches!(self.inner.writer, Access::Owner(_)),
        )?;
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
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn memory_limit(&self) -> Result<crate::types::MemoryLimit> {
        Ok(self.opened()?.quota.ceiling().into())
    }

    /// The store's disk limit in force now: [`crate::DiskLimit::Bytes`], or
    /// [`crate::DiskLimit::Unlimited`] when none is set. Refuses the firing thread during
    /// trigger dispatch.
    pub fn disk_limit(&self) -> Result<crate::types::DiskLimit> {
        Ok((*locked(self.opened()?.disk_limit())).into())
    }

    /// The bytes counted against the memory limit at this moment: what every open sets aside,
    /// and what open transactions and results not yet dropped hold. `SHOW MEMORY_LIMIT` reports
    /// the same number as `used`.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn memory_used(&self) -> Result<u64> {
        Ok(self.opened()?.quota.used())
    }

    /// The names of the store's tables as of the newest commit, in name order. A new store has
    /// none.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn table_names(&self) -> Result<crate::Owned<Vec<String>>> {
        let open = self.opened()?;
        ordered(&open.last_committed_state)
            .catalog
            .table_names(&open.quota, None)
    }

    /// A table's declaration as SQL text, as of the newest commit: the `CREATE TABLE` statement
    /// that would declare the table as it stands, with every clause left at its default not
    /// written (except `MAX_PARTITIONS`, which is printed for every column with a
    /// `PARTITION_KEY`), then one `CREATE INDEX` statement for each index that was made with one.
    /// Each statement ends with `;` and a new line.
    ///
    /// # Errors
    ///
    /// [`crate::Error::TableNotFound`] when the store has no table of this name. The answer is
    /// not read from the disk. Metadata reads are charged and bounded by the reader quota.
    /// `ControlInCallback` is also returned during trigger callback dispatch.
    pub fn declaration(&self, table: &str) -> Result<crate::memory::Owned<String>> {
        let open = self.opened()?;
        ordered(&open.last_committed_state).declaration(table, &open.quota)
    }

    /// The number of the newest commit on disk: 0 for a store nothing was ever committed to,
    /// and higher with every commit since, by one or by more: a commit carries its
    /// transaction's number ([`Transaction::id`]). A transaction that commits nothing does not
    /// move it, and no number is ever reported for work that did not commit.
    ///
    /// The position is for comparing two moments of one store. No call of this library takes
    /// one.
    ///
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    ///
    /// Background jobs can commit and advance this number without any host write.
    /// A refused write whose triggers fired advances it by the commit that stores
    /// their rolled-back entries, past numbers other writes may hold.
    pub fn committed_watermark(&self) -> Result<TxId> {
        Ok(ordered(&self.opened()?.last_committed_state).commit)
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
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn explain(&self, sql: &str) -> Result<crate::Owned<String>> {
        let ((plan, parsing, _), open) = self.planned(sql)?;
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let now = system::now_millis(&*open.clock);
        let work = query::Work::unlimited(&self.inner.reader, open.stop(open.generation()));
        let gateway = work.gateway(&catalog);
        let at = (now, parsing.bytes());
        query::explain(&plan, &HashMap::new(), gateway, &view, &open.quota, at)
    }

    /// Lets go of the store, so that the next writer can open it. Every commit that returned is
    /// already on disk. Closing stops the background worker and the request listeners and waits
    /// for them. It lets a save finish, including its triggers. A program sink or schedule can
    /// still be running. If a view still holds the file, the next writer recovers the free pages.
    /// Dropping the last handle also closes the store and ignores the result.
    ///
    /// # Errors
    ///
    /// [`CloseError::StillHeld`], with this handle given back and nothing stopped, while
    /// another owner or its transaction holds the store,
    /// or the call is made from code the store runs: a trigger, a schedule, a plug-in hook,
    /// delivery code, a request handler or one of its cancellation callbacks, or the maintenance
    /// worker. [`CloseError::Failed`] with the drive's or the store's first failure, else the
    /// close hook's.
    pub fn close(self) -> std::result::Result<(), CloseError<A>> {
        let Access::Owner(owner) = &self.inner.writer else {
            return Err(CloseError::StillHeld(self));
        };
        let writer = &owner.0;
        if Arc::strong_count(owner) > 1
            || writer.open.gate.here()
            || writer.held_here()
            || writer.open.transactions_open() != 0
        {
            return Err(CloseError::StillHeld(self));
        }
        let writer = writer.clone();
        drop(self);
        Arc::into_inner(writer)
            .unwrap()
            .shut()
            .map_err(CloseError::Failed)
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
    staged: RefCell<crate::commit::OpenTransaction>,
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
    /// Statement errors (including rule, memory and storage refusals), and `ControlInCallback`
    /// during trigger dispatch on the firing thread.
    ///
    /// `SET MEMORY_LIMIT` is not part of the transaction. It takes hold at once, and a rollback
    /// does not undo it.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let (open, mut effect) = (self.db.opened()?, None);
        let result = open.run_with_query_hooks(sql, || {
            let (plan, parsing, form) = open.plans().planned(sql, &open.quota)?;
            effect = Some(plan.effect());
            let _stage = crate::memory::Place::<0>::take();
            let transaction = &mut *self.staged.borrow_mut();
            let mark = transaction.changes.mark();
            let generation = open.generation();
            let result = transaction.run(&open, &plan, (sql, parsing, form), params, generation);
            if result.is_err() {
                let work = transaction.work();
                work.changes.rewind(mark);
                work.partitions.forget();
            }
            result
        });
        match effect {
            Some(Effect::Reads) => {
                let _stage = crate::memory::Place::<0>::take();
                query::handed(result, Some(self.staged.borrow().changes.base()))
            }
            Some(_) => result.inspect_err(|error| self.db.note_denial(&open, error)),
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
    /// - [`crate::Error::SchemaChanged`] when a table or an index was declared meanwhile and
    ///   this transaction wrote rows;
    /// - for a transaction that declared tables or indexes, whatever would refuse its
    ///   statements if they were run now: for one, [`crate::Error::TableExists`] when a table
    ///   name it declared has been taken.
    ///
    /// A statement run with [`Database::execute`] is never overtaken and meets none of these.
    ///
    /// Also [`crate::Error::StoreIo`] when the commit cannot be written.
    ///
    /// Final validation can also return `ParentRowMissing` or `RowStillReferenced` (references
    /// are deferred), `CycleDetected`, `VectorPartitionLimitExceeded`, `MemoryLimitExceeded` or
    /// `StoreCorrupted`. Trigger dispatch can return `TriggerCascadeDepthExceeded`,
    /// `TriggerCallbackFailed`, a callback's own error, or `ControlInCallback` or
    /// `CallbackActive`.
    pub fn commit(self) -> Result<()> {
        let open = self.db.opened()?;
        self.staged
            .into_inner()
            .commit(&open)
            .inspect_err(|error| self.db.note_denial(&open, error))
    }

    /// The transaction's number, taken when it began: above every commit there was then and
    /// above the number of every transaction begun before it. It is the highest value a `TXID`
    /// column takes from this transaction; a higher one is refused with
    /// [`crate::Error::TxIdOutOfRange`]. The commit carries this number, or the next after the
    /// newest commit when another commit has taken this number or a higher one meanwhile.
    pub fn id(&self) -> TxId {
        let _stage = crate::memory::Place::<0>::take();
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
    /// Returns `ControlInCallback` on the firing thread during trigger dispatch.
    pub fn guard_row_conditions(
        &self,
        table: &str,
        key_column: &str,
        key_value: &Value,
        predicates: &[(String, Value)],
    ) -> Result<bool> {
        let open = self.db.opened()?;
        let _stage = crate::memory::Place::<0>::take();
        open.guard(
            &mut self.staged.borrow_mut().staged,
            (&self.db.reader, open.generation()),
            table,
            key_column,
            key_value,
            predicates,
        )
    }

    /// Rolls back now. What the transaction staged is held in memory only, so this drops it,
    /// writes nothing and cannot fail. Dropping the transaction does the same.
    pub fn rollback(self) {}
}

impl Database {
    /// Best-effort commit wake-ups, with room for 1,024 events.
    pub fn subscribe(&self) -> Result<Receiver<CommitEvent>> {
        self.subscribe_with_capacity(1024)
    }
    /// A full channel drops its notification and never blocks a commit. Zero means one slot.
    pub fn subscribe_with_capacity(&self, capacity: usize) -> Result<Receiver<CommitEvent>> {
        query::admin(&self.inner.reader, Some("subscribe_with_capacity"))?;
        self.subscription(capacity.max(1), Sent::Full)
    }
    /// The open subscriptions and the notices sent and dropped since the store was opened.
    pub fn subscription_health(&self) -> Result<SubscriptionMetrics> {
        let open = self.control("subscription_health")?;
        let (subscribers, sent, dropped) = &*ordered(&open.subscribers);
        Ok(SubscriptionMetrics {
            active_channels: subscribers.len(),
            events_sent: *sent,
            events_dropped: *dropped,
        })
    }
    /// Declared events and confirmed delivery counters.
    pub fn event_bus_status(&self) -> Result<crate::Owned<EventBusStatus>> {
        let open = self.control("event_bus_status")?;
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let mode = crate::events::StatusMode::Live {
            opened_without_code: open.triggers.without_code,
        };
        open.deliveries.status(&view, &catalog, &open.quota, mode)
    }
    /// Confirmed outcomes and committed pending depth.
    pub fn sink_metrics(&self, sink: &str) -> Result<SinkMetrics> {
        let open = self.control("sink_metrics")?;
        let view = open.last_committed_state()?.view;
        open.deliveries.metrics(&open.quota, &view, sink)
    }
}

impl Database<Scoped> {
    /// A best-effort wake-up carrying only the commit number, with one slot.
    pub fn subscribe_commit_ids(&self) -> Result<Receiver<TxId>> {
        self.subscription(1, Sent::Scoped)
    }
}
