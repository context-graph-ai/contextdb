//! commit: one store held for writing, what a transaction stages on it, and the one commit path
//! every write takes, with the triggers it fires on the way. `transaction.rs` shows the path.

mod conflicts;
mod declarations;
mod definitions;
mod disk_control;
mod lock;
mod observers;
mod plugin;
mod purge;
mod save;
mod saved_events;
pub(crate) mod settings;
mod staged;
mod state;
mod statement;
mod transaction;
mod triggers;
mod write_parts;
pub use crate::events::CommitEvent;
pub(crate) use lock::Guard;
pub use observers::SubscriptionMetrics;
pub(crate) use observers::{Sent, is_in_plug_in_call};
use save::ToStore;
pub(crate) use staged::{
    CatalogEffect, Declaration, Erasure, OpenTransaction, Staged, StagedUnderLock, Staging, Work,
};
pub(crate) use state::{CommittedState, KeptCommittedState};
pub(crate) use statement::{execute_in_own_transaction, execute_in_transaction};
pub(crate) use transaction::{CommitKind, begin_statement, begin_transaction};
pub use triggers::InSave;
use triggers::fire;
pub(crate) use triggers::{ScheduleAnswer, Triggers, is_in_callback};

use crate::settings::{Declared, DiskLimit, MemoryLimit, StatementStatisticsLimit};
use crate::types::excerpt;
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
use crate::vector::{self, PartitionLimit};
pub use plugin::{CorePlugin, DatabasePlugin, PluginHealth, QueryOutcome};

/// Work a committed change may have left.
pub(crate) const FREED: u32 = 1;
pub(crate) const DROPPED: u32 = 64;
pub(crate) const EXPIRY: u32 = 128;
pub(crate) const MAKE_ROOM: u32 = 256;
pub(crate) const SPACE: u32 = 512;
pub(crate) const VECTORS: u32 = 2;
pub(crate) const ROUTED: u32 = 4;
pub(crate) const ROOM: u32 = 8;
pub(crate) const RETIRE: u32 = 16;
pub(crate) const REFUSED: u32 = 32;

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
    /// [`crate::MemoryLimit::Default`], the default, takes the limit a definition sets, else the
    /// one the store remembers from the last `SET MEMORY_LIMIT` or
    /// [`crate::Database::set_memory_limit`]; its page cache is a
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
    /// written. A `SET DISK_LIMIT` in a definition is passed over in this open. The command line's
    /// `--disk-limit` sets this field.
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
    /// EVENT TYPE, CREATE SINK, CREATE ROUTE and CREATE SCHEDULE, and `SET` of any setting. A
    /// setting that a definition names has the value given there at each open, the last one's
    /// when several name it; a limit given to the open goes before it. A declaration the store
    /// already holds is left alone. A table or an index that differs from the store refuses
    /// the open. Any other declaration that differs takes the stored one's place; when two
    /// definitions declare it, the one added last counts. A declaration that no definition
    /// names stays in the store.
    ///
    /// Everything new or replaced is saved in one commit. When nothing is, no commit is made. A
    /// refused statement refuses the open with [`crate::Error::DefinitionLineRefused`], which
    /// holds the name, the line and the statement's own error, and text that does not read with
    /// [`crate::Error::DefinitionRefused`]. A refusal for memory, for the disk or by a cancel is
    /// its own kind. None of the declarations and none of their events is then saved, and a store
    /// this open would have created is not left behind.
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
            memory_limit: Some(options.memory_limit).filter(|limit| !limit.is_default()),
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
    /// Rows read, including the vectors maintenance wrote into blocks.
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
    pub(crate) vector_totals: Ordered<vector::Totals, 4>,
    pub(crate) work_done: Ordered<WorkDone, 4>,
    pub(crate) maintenance_signal: Arc<system::Signal>,
    pub(crate) held: bool,
    pub(crate) clock: Arc<dyn Clock>,
    /// The limit this open started under, which a later `SET MEMORY_LIMIT` may not go above.
    memory_limit_at_open: Option<u64>,
    /// The commit this open stood on after dropping a damaged newest commit.
    pub(crate) past_damage: Option<TxId>,
    disk_limit: Mutex<Ceiling>,
    /// The commit lock: held from before a commit looks at the last committed state until it
    /// has replaced it.
    pub(crate) commit_lock: lock::Lock,
    callback_wait: Duration,
    /// What every statement and every transaction begins from. Held to copy it, to replace it
    /// and to read it again after a read that failed, never while a commit goes to the disk.
    pub(crate) last_committed_state: Ordered<KeptCommittedState, 3>,
    /// The highest number a transaction was given or a commit carries.
    numbered: Ordered<u64, 4>,
    /// The free pages to make before the next write, `ROOM_PAGES` included, after a write ran
    /// out of room; zero when there is none. It is cleared when enough pages are free, a reader
    /// holds enough pages freed by deleting events, or no saved events remain.
    free_pages_target: std::sync::atomic::AtomicU64,
    /// Committed retention scan progress. Only the holder of the commit lock exchanges it under
    /// this mutex.
    old_event_scan: Mutex<crate::store::Retention>,
    pub(crate) cancels_so_far: std::sync::atomic::AtomicU64,
    /// A trigger in a save observes explicit cancellation, never shutdown.
    trigger_cancels: std::sync::atomic::AtomicU64,
    /// One count for each open transaction, beside this one.
    transactions: Arc<()>,
    /// The last field, so that the view above is dropped before the folder is let go.
    pub(crate) store: Store,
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
        self.maintenance_signal.name(ROUTED);
    }

    pub(crate) fn finish(&self) {
        let mut active = locked(&self.gate.active);
        self.cancels_so_far.fetch_add(1, Relaxed);
        self.maintenance_signal.stop();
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
        let hook = taken.map_or(Ok(()), |_| self.call_plug_in(|plugin| plugin.on_close()));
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

    pub(crate) fn disk_limit(&self) -> &Mutex<Ceiling> {
        &self.disk_limit
    }

    /// The transactions open on this store, `mem::forget`-ed ones included.
    pub(crate) fn transactions_open(&self) -> usize {
        Arc::strong_count(&self.transactions) - 1
    }

    /// Reads the state of the store just opened: its limits, its schema, its newest commit.
    /// `quota` is unlimited until the limit the store remembers is read here.
    pub(crate) fn load(
        (store, unnamed): (Store, Unnamed),
        quota: Quota,
        mut options: DatabaseOpenOptions,
        path: &Path,
        definitions: &Option<definitions::ReadDefinitions<'_>>,
        verify: query::Verify,
    ) -> Result<(Arc<OpenStore>, Unnamed)> {
        let ceiling = quota.ceiling().bytes();
        let mut cache_limit = ceiling;
        let view = crate::store::Viewing::view_on(&store, quota.standing(), false)?;
        let settings = view.settings()?;
        // With none named, the limit is the definitions', else the one the store remembers, or
        // the default.
        if options.memory_limit.is_default() {
            let defined = definitions.as_ref().and_then(|d| d.setting(MemoryLimit));
            let declared = defined.unwrap_or(settings[MemoryLimit as usize]);
            cache_limit = declared.number();
            quota.set_ceiling(settings::resolve_memory_limit(declared, || {
                view.file_bytes()
            })?)?;
        }
        let disk_started_under = crate::settings::disk_ceiling(settings[DiskLimit as usize]);
        store.put_disk_limit_in_force(disk_started_under);
        let catalog = Arc::new(Catalog::load(&view, &quota)?);
        let triggers = Triggers::new(&quota, std::mem::take(&mut options.code))?;
        // Definitions may drop a trigger. So with definitions, missing code is looked for when they
        // are rehearsed, for the triggers that are left.
        if definitions.is_none() {
            triggers.check_callbacks(&catalog)?;
        }
        let live = vector::Totals::load(&view, &catalog)?;
        let past_damage = store.past_damage().then_some(view.commit());
        let last_committed = KeptCommittedState {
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
            old_event_scan: Mutex::default(),
            path: path.into(),
            storage: options.storage.clone(),
            vector_totals: Ordered::new(live),
            work_done: Ordered::new(WorkDone::default()),
            maintenance_signal: signal,
            held: options.held,
            numbered: Ordered::new(last_committed.commit.0),
            free_pages_target: Default::default(),
            cancels_so_far: Default::default(),
            trigger_cancels: Default::default(),
            transactions: Arc::default(),
            memory_limit_at_open: ceiling,
            past_damage,
            disk_limit: Mutex::new(disk_started_under),
            quota,
            clock: options.clock.unwrap_or_else(system::machine_clock),
            commit_lock: lock::Lock::default(),
            callback_wait: options.callback_wait.unwrap_or(Duration::from_secs(60)),
            last_committed_state: Ordered::new(last_committed),
            store,
        });
        Ok((open, unnamed))
    }
}
