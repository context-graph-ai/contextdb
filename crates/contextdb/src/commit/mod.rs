//! commit: one store held for writing, what a transaction stages on it, and the one commit
//! function every write goes through, with the triggers it fires on the way.

mod define;
mod disk_control;
/// Work a committed change may have left.
pub(crate) const FREED: u32 = 1;
pub(crate) const OWED: u32 = 64;
pub(crate) const EXPIRY: u32 = 128;
pub(crate) const MAKE_ROOM: u32 = 256;
pub(crate) const SPACE: u32 = 512;
pub(crate) const VECTORS: u32 = 2;
pub(crate) const ROUTED: u32 = 4;
pub(crate) const ROOM: u32 = 8;
pub(crate) const RETIRE: u32 = 16;
pub(crate) const REFUSED: u32 = 32;

mod observers;
mod open;
mod plugin;
mod triggers;
mod turn;
pub use crate::events::CommitEvent;
pub use observers::SubscriptionMetrics;
pub(crate) use observers::{Sent, active};
pub use triggers::InSave;
pub(crate) use triggers::{ScheduleAnswer, Triggers, fire, running_here};
pub(crate) use turn::{CommitKind, Draft, Stage};

use crate::settings::{Declared, DiskLimit, MemoryLimit, StatementStatisticsLimit};
use crate::types::excerpt;
use crate::user_texts::OpenOption;
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, SystemTime};

use crate::memory::{Lease, Quota};
use crate::query::{self, QueryResult, Statements, admin};
use crate::schema::{self, Catalog};
use crate::sql::plan::KeptPlans;
use crate::sql::{self, Effect, Plan};
use crate::stage;
use crate::store::{ChangeSet, Create, Read, Store, Unnamed, View, WrapStorage};
use crate::system::{self, Clock, Ordered, locked, ordered};
pub use crate::types::CommitSource;
use crate::types::{Ceiling, Definition, Error, Result, TriggerContext, TxId, Value};
use crate::vector::{self, Tally};
pub use plugin::{CorePlugin, DatabasePlugin, PluginHealth, QueryOutcome};

/// The ceiling a declared memory limit puts in force for a writer; the file's bytes are read
/// for the default alone, which they size.
fn memory_ceiling(declared: Declared, file_bytes: impl FnOnce() -> Result<u64>) -> Result<Ceiling> {
    let limit = declared.into();
    let least = match limit {
        crate::types::MemoryLimit::Default => minimum_writer_memory_bytes(file_bytes()?),
        _ => 0,
    };
    Ok(crate::memory::writer_ceiling(limit, || {
        crate::system::default_memory_limit(least)
    }))
}

/// The least memory a writer on a file of `file_bytes` can open with, and commit one setting.
fn minimum_writer_memory_bytes(file_bytes: u64) -> u64 {
    let least = crate::memory::StartupBaseline::new(
        crate::memory::statement_plan_cache_bytes(Some(0)),
        crate::memory::writer_page_cache_bytes(crate::types::MemoryLimit::Bytes(0)),
        crate::store::writer_file_index_bytes(file_bytes),
    );
    least.total_bytes() + crate::store::SETTING_COMMIT_BYTES
}

/// What a host may say when it opens a store for writing.
///
/// Start from `DatabaseOpenOptions::default()` and assign the fields that matter. The struct may
/// gain fields in a later version, so it cannot be written out field by field outside this
/// crate.
///
/// ```
/// let mut options = contextdb::DatabaseOpenOptions::default();
/// options.memory_limit = contextdb::MemoryLimit::from_mib(64);
/// ```
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct DatabaseOpenOptions {
    /// The most memory, in bytes, that this open may hold for its page cache, its transactions
    /// and its results.
    ///
    /// [`crate::MemoryLimit::Default`], the default, takes the limit the store remembers from the
    /// last `SET MEMORY_LIMIT` or [`crate::Database::set_memory_limit`]; its page cache is a
    /// quarter of that limit, at least 8 MiB. If never declared, the limit is a quarter of known
    /// Linux machine/cgroup-v2 memory, or 2 GiB when unknown, and the page cache is 8 MiB.
    /// Detection uses Linux procfs; macOS uses the 2 GiB fallback.
    /// [`crate::MemoryLimit::Bytes`] is this session's limit, with a quarter of it as page cache,
    /// at least 8 MiB; [`crate::MemoryLimit::Unlimited`] gives this session no limit and an
    /// 8 MiB page cache. A limit given here holds until the store is closed, and the store keeps
    /// what it remembers in all three cases. `Bytes(u64::MAX)` is refused.
    ///
    /// Every open sets aside 1 MiB, its page cache and its statement plan cache. The page cache
    /// is a quarter of a declared limit, at least 8 MiB; the plan cache is a thirty-second,
    /// between 1 and 8 MiB. With no declaration both take their minima and keep their opening
    /// size. A writer also holds 768 KiB for each started 4 GiB of its file. A limit below the
    /// sum, 11,272,192 bytes for a file under 4 GiB, is refused with
    /// [`crate::Error::MemoryLimitExceeded`] and opens no store.
    ///
    /// A [`crate::ReadSession`] uses its own declared `ReadLimits::memory` limit.
    pub memory_limit: crate::types::MemoryLimit,
    /// The store's disk limit: the largest size its data file may grow to.
    ///
    /// The disk limit belongs to the store, not to this open: it is saved inside the store and
    /// every later open uses it. Left out (`None`), the open uses the limit the store has saved,
    /// or no limit if none was ever set. Given, it is saved exactly as `SET DISK_LIMIT` saves
    /// it: by a commit made once the store is open. When it equals the saved limit, nothing is
    /// written. The command line's `--disk-limit` sets this field.
    ///
    /// A higher limit is in force for that commit, so raising the limit of a store full at the
    /// old one succeeds without deleting anything; a lower limit takes effect only after its
    /// commit succeeds. The open fails with the commit's error when a lower limit's commit finds
    /// the store full and maintenance frees nothing, when the memory limit leaves no room for
    /// one commit, or when a plug-in refuses the write; a refused raise leaves the old limit in
    /// force. To get out of that, open without a disk limit, free room, and run
    /// `SET DISK_LIMIT`.
    /// `Bytes(u64::MAX)` and `Bytes(u64::MAX - 1)` are refused.
    pub disk_limit: Option<crate::types::DiskLimit>,
    /// Whether the open may make a store, or must replace one. The default,
    /// [`Create::IfMissing`], opens the store that is there or makes a new one;
    /// [`Create::Never`] only opens the `data` file that is there, making a store in it when it
    /// is empty; [`Create::Fresh`] replaces the `data` file that is there with a new, empty
    /// store. Either of the last two returns [`crate::Error::StoreMissing`] when the folder holds
    /// no `data` file.
    pub create: Create,
    /// Host hooks; None uses CorePlugin. The same plug-in serves every scoped handle.
    pub plugin: Option<Arc<dyn DatabasePlugin>>,
    /// Where the time comes from for `NOW()` and `DEFAULT NOW()`. `None`, the default, is the
    /// machine's clock.
    pub clock: Option<Arc<dyn Clock>>,
    /// Stop waiting for ownership at this time on `clock`; `None` waits until free.
    /// A passed deadline still opens a free store. Otherwise the open returns `DatabaseLocked`
    /// while a writer holds the store, or `HeldByReaders` while readers do.
    pub deadline: Option<SystemTime>,
    /// Stop waiting when set, returning `OpenCancelled`. `None` never cancels.
    pub cancel: Option<Arc<AtomicBool>>,
    /// A wrapper around the store's data file: the store opens the file, hands it to this, and
    /// reads, writes and syncs it only through what this returns. `None`, the default, uses the
    /// file as it is.
    pub storage: Option<WrapStorage>,
    pub(crate) held: bool,
    /// How long a write on another thread waits for a running callback; `None` is 60 seconds.
    pub callback_wait: Option<std::time::Duration>,
    /// Directory for the optional writer request channel; None uses the store folder. On macOS,
    /// when the full socket path in it exceeds 103 bytes, the writer uses a hashed address in the
    /// temporary directory instead.
    pub channel_dir: Option<PathBuf>,
    /// The code of the store's triggers and schedules, given with [`Self::trigger`] and
    /// [`Self::schedule`].
    pub(crate) code: triggers::Code,
    /// The definitions given with [`Self::definition`], in the order they were added.
    pub(crate) definitions: Vec<Definition>,
}

impl DatabaseOpenOptions {
    /// Registers code for a Rust trigger, replacing earlier code with the same
    /// name. Rust triggers on DELETE receive the removed row. Missing code
    /// for a required registration gives [`crate::Error::CallbackMissing`].
    pub fn trigger<F>(&mut self, name: &str, code: F) -> &mut Self
    where
        F: Fn(&InSave<'_>, &TriggerContext) -> Result<()> + Send + Sync + 'static,
    {
        self.code.triggers.insert(name.into(), Arc::new(code));
        self
    }

    /// Registers the code for `EXECUTE CALLBACK name`. A later registration
    /// replaces an earlier one. A schedule that saves ticks needs no code.
    pub fn schedule<F>(&mut self, name: &str, code: F) -> &mut Self
    where
        F: Fn(&InSave<'_>) -> Result<()> + Send + Sync + 'static,
    {
        self.code.schedules.insert(name.into(), Arc::new(code));
        self
    }

    /// Adds a definition: declarations as SQL text, with `;` between them. Definitions are
    /// applied in the order they were added. `name` is what a refusal calls this text.
    ///
    /// A definition holds CREATE TABLE, CREATE INDEX, CREATE FUNCTION, CREATE TRIGGER, CREATE
    /// EVENT TYPE, CREATE SINK, CREATE ROUTE and CREATE SCHEDULE. A declaration the store
    /// already holds is left alone. A table or an index that differs from the store refuses
    /// the open. Any other declaration that differs takes the stored one's place; when two
    /// definitions declare it, the one added last counts. A declaration that no definition
    /// names stays in the store.
    ///
    /// Everything new or replaced is saved in one commit. When nothing is, no commit is made.
    /// A refused statement refuses the open with [`crate::Error::DefinitionLineRefused`], which
    /// holds the name, the line and the statement's own error, and text that does not read with
    /// [`crate::Error::DefinitionRefused`]. A refusal for memory, for the disk or by a cancel is its own kind. None of the
    /// declarations and none of their events is then saved, and a store this open would have
    /// created is not left behind.
    ///
    /// ```
    /// let folder = std::env::temp_dir().join(format!("definition-doc-{}", std::process::id()));
    /// let mut options = contextdb::DatabaseOpenOptions::default();
    /// options.definition("base.sql", "CREATE TABLE checks (id INTEGER PRIMARY KEY);");
    /// let db = contextdb::Database::open_with_options(&folder, options)?;
    /// assert!(db.table_names()?.iter().any(|name| name == "checks"));
    /// # drop(db);
    /// # std::fs::remove_dir_all(&folder).ok();
    /// # Ok::<(), contextdb::Error>(())
    /// ```
    pub fn definition(&mut self, name: &str, text: &str) -> &mut Self {
        self.definitions.push(Definition {
            name: name.into(),
            text: text.into(),
        });
        self
    }

    /// Opens for administration even when stored Rust code is missing.
    /// Callback schedules pause without consuming ticks. Event schedules, SQL
    /// triggers and SQL sinks still run. A write to a table with an
    /// unregistered Rust trigger fails with [`crate::Error::CallbackMissing`].
    pub fn without_code(&mut self) -> &mut Self {
        self.code.without = true;
        self
    }
}

/// The options a writable open of the store folder reads.
impl<'a> From<&'a DatabaseOpenOptions> for crate::store::WriteOpenOptions<'a> {
    fn from(options: &'a DatabaseOpenOptions) -> Self {
        Self {
            create: options.create,
            memory_limit: options.memory_limit,
            clock: options.clock.as_ref(),
            deadline: options.deadline,
            cancel: options.cancel.as_deref(),
            storage: options.storage.as_ref(),
        }
    }
}

/// Work performed since this store was opened; available only to the full handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkDone {
    /// Rows read, including maintenance's sealed or packed vectors.
    pub rows_read: u64,
    /// Full-precision vector distance evaluations, and maintenance's slot-to-centroid ones.
    pub vectors_compared: u64,
}

#[derive(Default)]
pub(crate) struct Routed {
    pub(crate) events: std::collections::BTreeSet<String>,
    pub(crate) changed: std::collections::BTreeSet<String>,
}

/// One store held for writing. A call holds it for as long as the call runs, so the folder is
/// let go when the handle has let go and the last running call has returned.
pub(crate) struct OpenStore {
    /// The first field, so that the close hook runs before the store is let go.
    closes: Closes,
    pub(crate) gate: Arc<Gate>,
    pub(crate) expiry: Mutex<std::collections::BTreeMap<crate::store::TableId, i64>>,
    pub(crate) routed: Mutex<Routed>,
    pub(crate) disk_jobs: Ordered<disk_control::DiskJobs, 4>,
    pub(crate) sink_calls: Arc<crate::events::Calls<crate::events::SinkAnswer>>,
    pub(crate) schedule_calls: Arc<crate::events::Calls<ScheduleAnswer>>,
    pub(crate) interval: std::sync::atomic::AtomicU64,
    plans: KeptPlans,
    pub(crate) statements: Arc<Statements>,
    /// The content check `SHOW VERIFY` runs, given by the layer that owns it.
    verify: query::Verify,
    plugin: Option<Arc<dyn DatabasePlugin>>,
    pub(crate) subscribers: Ordered<observers::Subscribers, 4>,
    pub(crate) deliveries: Arc<crate::events::Deliveries>,
    pub(crate) access_denials: crate::events::AccessDenials,
    pub(crate) triggers: Triggers,
    path: PathBuf,
    storage: Option<WrapStorage>,
    pub(crate) quota: Quota,
    pub(crate) live: Ordered<vector::Totals, 4>,
    pub(crate) work: Ordered<WorkDone, 4>,
    pub(crate) signal: Arc<system::Signal>,
    pub(crate) held: bool,
    pub(crate) clock: Arc<dyn Clock>,
    /// The limit this open started under, which a later `SET MEMORY_LIMIT` may not go above.
    started_under: Option<u64>,
    /// The commit this open stood on after dropping a damaged newest commit.
    pub(crate) past_damage: Option<TxId>,
    disk: Mutex<Ceiling>,
    /// The commit lock: held from before a commit looks at the newest moment until it has
    /// replaced it.
    pub(crate) committing: turn::Turn,
    callback_wait: Duration,
    /// What every statement and every transaction begins from. Held to copy it, to replace it
    /// and to read it again after a read that failed, never while a commit goes to the disk.
    pub(crate) newest: Ordered<Core, 3>,
    /// The highest number a transaction was given or a commit carries.
    numbered: Ordered<u64, 4>,
    /// The free pages to make before the next write, `ROOM_PAGES` included, after a write ran
    /// out of room; zero when there is none. It is cleared when enough pages are free, a reader
    /// holds enough pages freed by deleting events, or no saved events remain.
    extra_room_target: std::sync::atomic::AtomicU64,
    /// Committed retention scan progress. Only the turn's holder exchanges it under this mutex.
    retention: Mutex<crate::store::Retention>,
    pub(crate) cancelled: std::sync::atomic::AtomicU64,
    /// A trigger in a save observes explicit cancellation, never shutdown.
    trigger_cancels: std::sync::atomic::AtomicU64,
    /// One count for each open transaction, beside this one.
    transactions: Arc<()>,
    /// The last field, so that the view above is dropped before the folder is let go.
    pub(crate) store: Store,
}

/// The removal a transaction stages: none, a DELETE, or a PURGE, which takes what is owed even
/// when it matches no row.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Erasure {
    Normal,
    Delete,
    Purge,
}

/// What a transaction's statements have staged so far: nothing yet, declarations (even ones
/// that changed no record), or rows. A row statement that changed nothing leaves it as it was.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Staging {
    Empty,
    Schema,
    Rows,
}

/// The parts of staged work that a statement, an erasure or a maintenance step changes, lent
/// by a [`turn::Stage`] or a [`Draft`] that keeps the work itself, so no work is put in another's place.
pub(crate) struct Work<'a> {
    pub(crate) changes: &'a mut ChangeSet,
    pub(crate) catalog: &'a mut Arc<Catalog>,
    pub(crate) passes: &'a mut Option<vector::Committed>,
    pub(crate) partitions: &'a mut Tally,
    pub(crate) erasing: &'a mut Erasure,
    pub(crate) counted: &'a mut u64,
    pub(crate) quota: &'a Quota,
    pub(crate) reader: &'a query::Reader,
    pub(crate) number: TxId,
}
impl Work<'_> {
    pub(crate) fn save_due(&mut self, name: &str, next: schema::NextDue) -> Result<()> {
        let mut catalog = self.catalog.next(self.quota)?;
        catalog.advance_schedule(name, next, self.changes)?;
        *self.catalog = Arc::new(catalog);
        Ok(())
    }
}
impl Staged {
    fn work(&mut self) -> Work<'_> {
        Work {
            changes: &mut self.changes,
            catalog: &mut self.catalog,
            passes: &mut self.passes,
            partitions: &mut self.partitions,
            erasing: &mut self.erasing,
            counted: &mut self.counted,
            quota: &self.quota,
            reader: &self.reader,
            number: self.number,
        }
    }

    /// Lets the refused write's storage transaction and memory go, returning the pages it missed.
    fn release(self) -> Option<std::num::NonZeroU64> {
        self.changes.missing_pages
    }
}

/// What one transaction has staged.
pub(crate) struct Staged {
    pub(crate) kind: Staging,
    pub(crate) erasing: Erasure,
    pub(crate) passes: Option<vector::Committed>,
    pub(crate) quota: Quota,
    pub(crate) reader: query::Reader,
    pub(crate) changes: ChangeSet,
    /// The tables as the transaction sees them: those of the moment it began at and those it
    /// has declared since.
    pub(crate) catalog: Arc<Catalog>,
    /// The declarations it ran, in order, for a commit that has to run them again.
    pub(crate) declared: Vec<Declaration>,
    /// The vector partitions its statements have made and emptied, for the limit a statement
    /// is refused by. The commit function does not read it: it counts again.
    pub(crate) partitions: Tally,
    /// The transaction's number; zero for one that runs no statement of a host.
    pub(crate) number: TxId,
    pub(crate) source: CommitSource,
    /// The plug-in already approved these definitions before any saved event was deleted.
    definitions_approved: bool,
    /// How much of `changes.rows_read` the handle's total work already has.
    pub(crate) counted: u64,
    /// The memory limit a `SET MEMORY_LIMIT` resolved and checked, put in force once committed.
    pub(crate) memory_limit: Option<Ceiling>,
    /// The higher disk limit a `SET DISK_LIMIT` raises to, in force for its own commit.
    pub(crate) raise: Option<Ceiling>,
    /// Set only for a statement run alone with delivery held, the one place a statement that
    /// [`crate::sql::Plan::runs_alone`] names may run.
    pub(crate) alone: bool,
}

/// Code disconnected by a drop or a change of sink kind. Release it outside the locks,
/// since a destructor of something it holds may run another statement.
pub(crate) type Detached = Option<Arc<crate::events::ConnectedSink>>;

/// One declaration a transaction ran. It is kept so that a commit another commit overtook can
/// run it again over the newest catalog, and so that the commit can save its event.
pub(crate) struct Declaration {
    pub(crate) plan: Plan,
    /// The statement's text, which its saved event keeps.
    pub(crate) text: Box<str>,
    /// The memory parsing the statement took, held while the declaration is kept.
    pub(crate) _parsing: Lease,
    /// The time the declaration read, read again when it runs again.
    pub(crate) now: i64,
    /// What its last run did to the catalog. One that changed nothing, such as `CREATE TABLE
    /// IF NOT EXISTS` on a table that exists, saves no event.
    pub(crate) effect: CatalogEffect,
    /// A replaced callback, kept here until the writer's turn has been released.
    pub(crate) detached: Detached,
}

/// What one run of a declaration did to the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CatalogEffect {
    /// Nothing: it stages no schema record and saves no event.
    Unchanged,
    /// It changed the catalog without taking the place of a declaration of its kind and name.
    Changed,
    /// It took the place of a declaration of its kind and name.
    Replaced,
}

/// A matching committed view and catalog. Writers publish it under their commit lock;
/// file readers acquire their view independently and reuse catalogs by schema commit.
#[derive(Clone)]
pub(crate) struct Core {
    pub(crate) commit: TxId,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) view: Option<View>,
}
impl Core {
    pub(crate) fn load(
        view: View,
        kept: &mut Option<(TxId, Arc<Catalog>)>,
        quota: &Quota,
    ) -> Result<Self> {
        let declared = view.schema_commit()?;
        let catalog = match kept {
            Some((at, catalog)) if *at == declared => catalog.clone(),
            _ => Arc::new(Catalog::load(&view, quota)?),
        };
        *kept = Some((declared, catalog.clone()));
        Ok(Self {
            commit: view.commit(),
            catalog,
            view: Some(view),
        })
    }
    pub(crate) fn newest(
        &mut self,
        store: &impl crate::store::Viewing,
        quota: &Quota,
    ) -> Result<(View, Arc<Catalog>)> {
        if self.view.is_none() {
            self.view = Some(store.view_on(quota.standing(), false)?);
        }
        Ok((
            self.view.as_ref().expect("loaded view").clone(),
            self.catalog.clone(),
        ))
    }
    pub(crate) fn declaration(
        &self,
        table: &str,
        quota: &Quota,
    ) -> Result<crate::memory::Owned<String>> {
        self.catalog.declaration(table, quota)
    }
}

/// The close hook, run once by whichever close takes it first: `OpenStore::close`, or the drop of a
/// store let go otherwise, whose result is ignored.
struct Closes(Option<Arc<dyn DatabasePlugin>>);
impl Closes {
    fn take(&mut self) -> Option<Arc<dyn DatabasePlugin>> {
        self.0.take()
    }
}
impl Drop for Closes {
    fn drop(&mut self) {
        let hook = || self.take().map(|plugin| plugin.on_close());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(hook));
    }
}

/// A program statement holds the store until it ends. Between statements a sink
/// or schedule holds only this gate. A trigger belongs to a save already admitted.
pub(crate) struct Gate {
    store: Weak<OpenStore>,
    pub(crate) folder: PathBuf,
    signal: Arc<system::Signal>,
    active: Mutex<Vec<std::thread::ThreadId>>,
    ended: std::sync::Condvar,
}
pub(crate) struct Statement<'a> {
    pub(crate) open: Arc<OpenStore>,
    pub(crate) generation: u64,
    // Drop the store reference before waking a closing owner.
    _end: End<'a>,
}
struct End<'a>(&'a Gate);
impl Drop for End<'_> {
    fn drop(&mut self) {
        let mut active = locked(&self.0.active);
        let here = std::thread::current().id();
        let index = active.iter().position(|id| *id == here).unwrap();
        active.swap_remove(index);
        self.0.ended.notify_all();
    }
}
impl Gate {
    pub(crate) fn enter(&self, saving: bool) -> Result<Statement<'_>> {
        let mut active = locked(&self.active);
        let closed = || Error::StoreClosed {
            path: self.folder.clone(),
        };
        if !saving && self.signal.stopped() {
            return Err(closed());
        }
        let open = self.store.upgrade().ok_or_else(closed)?;
        let generation = open.statement_cancels().load(Relaxed);
        active.push(std::thread::current().id());
        Ok(Statement {
            open,
            generation,
            _end: End(self),
        })
    }
    pub(crate) fn here(&self) -> bool {
        locked(&self.active).contains(&std::thread::current().id())
    }
}
impl OpenStore {
    /// Has the sink's job look again after its code, its place or its suspension changed.
    pub(crate) fn sink_changed(&self, sink: &str) {
        locked(&self.routed).changed.insert(sink.to_owned());
        self.signal.name(ROUTED);
    }

    pub(crate) fn finish(&self) {
        let mut active = locked(&self.gate.active);
        self.cancelled.fetch_add(1, Relaxed);
        self.signal.stop();
        // A statement dropping the last owner lets the writer go when it ends.
        if !active.contains(&std::thread::current().id()) {
            while !active.is_empty() {
                active = self
                    .gate
                    .ended
                    .wait(active)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
    }
}

impl OpenStore {
    /// The store's close by its last holder: the hook, taken before it runs so an unwinding hook
    /// is not run again by the drop, then the storage library's last work, whose failure
    /// outranks the hook's.
    pub(crate) fn close(mut self) -> Result<()> {
        let taken = self.closes.take();
        let hook = taken.map_or(Ok(()), |_| self.host(|plugin| plugin.on_close()));
        let store = { self }.store;
        store.close().and(hook)
    }
}

impl OpenStore {
    pub(crate) fn plans(&self) -> &KeptPlans {
        &self.plans
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn storage(&self) -> Option<&WrapStorage> {
        self.storage.as_ref()
    }

    pub(crate) fn disk(&self) -> &Mutex<Ceiling> {
        &self.disk
    }

    /// The transactions open on this store, `mem::forget`-ed ones included.
    pub(crate) fn transactions_open(&self) -> usize {
        Arc::strong_count(&self.transactions) - 1
    }

    /// Opens the store in `path` for writing under `options`, with `verify` as its content
    /// check; its close hook runs first on every later let-go.
    pub(crate) fn start(
        path: &Path,
        options: DatabaseOpenOptions,
        verify: query::Verify,
    ) -> Result<(Arc<OpenStore>, Unnamed)> {
        // The opening option is the session's ceiling, and the only one. A disk limit given is
        // refused, as `SET DISK_LIMIT` refuses it, before a file is touched or replaced.
        crate::settings::sized(options.memory_limit, OpenOption::MemoryLimit)?;
        let given = &options.definitions;
        let named_before = |at: usize| given[..at].iter().any(|d| d.name == given[at].name);
        if let Some(at) = (0..given.len()).find(|at| named_before(*at)) {
            return Err(Error::DefinitionNamedTwice {
                name: excerpt(&given[at].name),
            });
        }
        if let Some(limit) = options.disk_limit {
            let unset = [Declared::Default; crate::settings::SETTINGS.len()];
            crate::settings::check(DiskLimit, limit.into(), &unset)?;
        }
        // "You choose" is resolved once the store's remembered limit can be read.
        let ceiling = match options.memory_limit {
            crate::types::MemoryLimit::Bytes(b) => Ceiling::Bytes(b),
            crate::types::MemoryLimit::Default | crate::types::MemoryLimit::Unlimited => {
                Ceiling::Unlimited
            }
        };
        // A recreate throws the old file away and starts empty.
        let file = match options.create {
            Create::Fresh => 0,
            _ => crate::store::data_len(path).unwrap_or(0),
        };
        let cache = crate::memory::writer_page_cache_bytes(options.memory_limit);
        let baseline = crate::memory::StartupBaseline::new(
            crate::memory::statement_plan_cache_bytes(ceiling.bytes()),
            cache,
            crate::store::writer_file_index_bytes(file),
        );
        crate::memory::ensure_ceiling_covers_baseline(ceiling, &baseline)?;
        let quota = Quota::new(ceiling)?;
        let opened = Store::open_for_writing(path, &quota, &options)?;
        let dropped = opened.0.past_damage();
        Self::start_on(opened, quota, ceiling.bytes(), path, options, verify)
            .map_err(|e| e.past_damage(dropped, path))
    }

    /// The rest of [`OpenStore::start`], on the store it opened.
    fn start_on(
        (store, unnamed): (Store, Unnamed),
        quota: Quota,
        ceiling: Option<u64>,
        path: &Path,
        mut options: DatabaseOpenOptions,
        verify: query::Verify,
    ) -> Result<(Arc<OpenStore>, Unnamed)> {
        let mut cache_limit = ceiling;
        let view = crate::store::Viewing::view_on(&store, quota.standing(), false)?;
        let settings = view.settings()?;
        // With none named, the limit is the one the store remembers, or the default.
        if options.memory_limit.is_default() {
            let remembered = settings[MemoryLimit as usize];
            cache_limit = remembered.number();
            quota.set_ceiling(memory_ceiling(remembered, || view.file_bytes())?)?;
        }
        let disk_started_under = crate::settings::disk_ceiling(settings[DiskLimit as usize]);
        store.set_disk_ceiling(disk_started_under);
        let definitions = std::mem::take(&mut options.definitions);
        let listed = Self::read_definitions(&definitions, &quota)?;
        let catalog = Arc::new(Catalog::load(&view, &quota)?);
        let triggers = Triggers::new(&quota, std::mem::take(&mut options.code))?;
        if definitions.is_empty() {
            triggers.check_callbacks(&catalog)?;
        }
        let live = vector::Totals::load(&view, &catalog)?;
        let past_damage = store.past_damage().then_some(view.commit());
        let newest = Core {
            commit: view.commit(),
            catalog,
            view: Some(view),
        };
        let plans = KeptPlans::new(&quota, cache_limit)?;
        if let Some(plugin) = &options.plugin {
            plugin.on_open()?;
        }
        let deliveries = Arc::new(crate::events::Deliveries::default());
        // Keep the commit workspace out of the reserve. Deleting even one event needs it.
        let signal = Arc::new(system::Signal::new(quota.notice(crate::store::DRAIN_BYTES)));
        store.wake_for_index(&signal);
        let poll = crate::settings::MaintenancePollInterval;
        let open = Arc::new_cyclic(|this| OpenStore {
            closes: Closes(options.plugin.clone()),
            gate: Arc::new(Gate {
                store: this.clone(),
                folder: path.into(),
                signal: signal.clone(),
                active: Mutex::default(),
                ended: Default::default(),
            }),
            expiry: Mutex::default(),
            routed: Mutex::default(),
            disk_jobs: Ordered::default(),
            interval: settings[poll as usize]
                .number()
                .unwrap_or(poll.default())
                .into(),
            sink_calls: Arc::new(crate::events::Calls::new(signal.clone())),
            schedule_calls: Arc::new(crate::events::Calls::new(signal.clone())),
            plans,
            statements: Arc::new(Statements::new(
                &quota,
                settings[StatementStatisticsLimit as usize].number(),
            )),
            verify,
            plugin: options.plugin,
            subscribers: Default::default(),
            triggers,
            access_denials: crate::events::AccessDenials::new(
                deliveries.access_denials_dropped.clone(),
            ),
            deliveries,
            retention: Mutex::default(),
            path: path.into(),
            storage: options.storage.clone(),
            live: Ordered::new(live),
            work: Ordered::new(WorkDone::default()),
            signal,
            held: options.held,
            numbered: Ordered::new(newest.commit.0),
            extra_room_target: Default::default(),
            cancelled: Default::default(),
            trigger_cancels: Default::default(),
            transactions: Arc::default(),
            started_under: ceiling,
            past_damage,
            disk: Mutex::new(disk_started_under),
            quota,
            clock: options.clock.unwrap_or_else(system::machine_clock),
            committing: turn::Turn::default(),
            callback_wait: options.callback_wait.unwrap_or(Duration::from_secs(60)),
            newest: Ordered::new(newest),
            store,
        });
        // On failure, discard the temporary files before giving up writer ownership.
        let pending = unnamed;
        drop(open.turn()?);
        if !definitions.is_empty() && open.rehearse(&listed)? {
            // Only a raise can help these definitions fit. It takes the turn immediately.
            if let Some(limit) = options.disk_limit.map(Declared::from)
                && crate::settings::disk_ceiling(limit) > disk_started_under
            {
                open.set_and_delete_old_events(DiskLimit, limit, false)?;
            }
            // Jobs start only after the definitions are committed.
            let turn = open.turn()?.delete_old_events_without_waiting()?;
            open.define(turn, listed)?;
        }
        if open.store.recovery_state()?.finding.is_some() {
            open.signal.wake();
        }
        Ok((open, pending))
    }
}
