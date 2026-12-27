//! A read session: its options, how it opens, and every read a caller makes through it.

use std::cell::OnceCell;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use super::{Cursor, RowVersions, row_versions};
use crate::commit::{CommittedState, KeptCommittedState, OpenStore};
use crate::memory::Quota;
use crate::query::{self, QueryResult, ReadLimits, ReadProgressObserver, Statements, admin};
use crate::schema::Catalog;
use crate::settings::StatementStatisticsLimit;
use crate::sql::plan::KeptPlans;
use crate::sql::{Effect, Plan};
use crate::store::{Health, Read, ReadStore, Stamp, View, Viewing, WrapStorage};
use crate::system::{self, Clock, locked};
use crate::types::{
    ContextId, Error, MemoryLimit, Principal, Result, ScopeLabel, StatusMode, TableMeta, TxId,
    Value, excerpt,
};
use crate::user_texts::{MemoryHelp, OpenOption, Quantity};

/// Whether an answer built from `view` may still go out: not after the writer that the session was
/// opened through has failed, nor after a `PURGE` that was saved since the view was made. The
/// refusal takes the place of an error of the statement's own.
pub(super) fn check_still_readable(
    (store, writer): (&ReadStore, Option<&Health>),
    view: &View,
) -> Result<()> {
    writer.map_or(Ok(()), Health::valid)?;
    check_purge_finished(store, view)?;
    view.valid()
}

/// `AuthoritativeErasure` when a `PURGE` was saved after `view` and is not finished yet. Only a later commit is read, so a store that nobody wrote to since costs no second view.
pub(super) fn check_purge_finished(store: &ReadStore, view: &View) -> Result<()> {
    if !store.past(view)? {
        return Ok(());
    }
    let newest = store.view()?;
    if newest.commit() > view.commit() && newest.purge_unfinished()? {
        return Err(Error::AuthoritativeErasure);
    }
    Ok(())
}

/// Options for a file reader. Start from the default and assign the fields to change.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct ReadSessionOptions {
    pub limits: ReadLimits,
    pub observer: Option<Arc<dyn ReadProgressObserver>>,
    /// Admitted Contexts; None is unconstrained, Some(empty) admits none.
    pub contexts: Option<BTreeSet<ContextId>>,
    /// Admitted scope labels; None is unconstrained, Some(empty) admits none.
    pub scope_labels: Option<BTreeSet<ScopeLabel>>,
    /// Who the session reads as, whose grants it uses; None declares no principal. A declared
    /// principal, the host included, is held to its grants.
    pub principal: Option<Principal>,
    /// Clock for NOW() and the time limits of reads and cursors; None uses the machine clock. An
    /// idle cursor is let go by the writer's clock.
    pub clock: Option<Arc<dyn Clock>>,
    /// Wraps the opened data file before any store page is read.
    pub storage: Option<WrapStorage>,
}

/// A bounded reader. Each statement acquires the newest commit and releases its view
/// before returning; retained results stay charged to this session's own memory quota.
pub struct ReadSession {
    pub(super) plans: KeptPlans,
    /// Its own record when opened by path; the writer's when opened through it.
    pub(super) statements: Arc<Statements>,
    pub(super) store: Arc<ReadStore>,
    pub(super) live: Option<Live>,
    /// Through a writer, whether its store can still be read: a session opened through a
    /// handle refuses as the handle does until it is reopened.
    pub(super) writer: Option<Health>,
    pub(super) quota: Quota,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) catalog: Mutex<Option<(TxId, Arc<Catalog>)>>,
    pub(super) reader: query::Reader,
    pub(super) limits: ReadLimits,
    pub(super) observer: Option<Arc<dyn ReadProgressObserver>>,
    pub(super) stop: Arc<AtomicU64>,
    /// The one moment every read answers from, once `into_one_moment` has taken it. Its file in
    /// `readers/` says that nobody is reading: each read holds the moment with a file of its own.
    pub(super) pinned: Option<KeptCommittedState>,
}
/// What a session asks the writer it was opened through: its delivery registry; its status mode,
/// which says whether it was opened without code; and the bytes of the empty pages of `data`.
pub(super) type Live = (
    Weak<crate::events::Deliveries>,
    StatusMode,
    Arc<dyn Fn() -> Result<Option<u64>> + Send + Sync>,
);
/// The sinks of the writer a session was opened through, while that writer is open. `SHOW SINKS`
/// asks it whether each sink has code connected: false when the writer has none for a sink, and
/// NULL when the writer is not open.
pub(super) struct WriterSinks<'a>(Option<(Arc<crate::events::Deliveries>, &'a Live)>);

impl<'a> WriterSinks<'a> {
    /// The writer's sinks and what else it is asked, while it is open.
    pub(super) fn new(live: Option<&'a Live>) -> Self {
        Self(live.and_then(|live| Some((live.0.upgrade()?, live))))
    }

    /// The question a statement is given, `None` when no writer is open.
    pub(super) fn connected(&self) -> Option<impl Fn(&crate::types::SinkDecl) -> bool + '_> {
        let deliveries = self.0.as_ref()?.0.as_ref();
        Some(move |sink: &crate::types::SinkDecl| deliveries.connected(sink))
    }

    /// What a `SHOW` is answered from: the statistics and the limits of the session, and the
    /// status mode, which is the writer's while it is open and offline otherwise.
    pub(super) fn reports(
        &self,
        (statements, limits): (&'a Statements, &'a ReadLimits),
        connected: Option<query::Connected<'a>>,
    ) -> query::Reports<'a> {
        query::Reports {
            statements: Some(statements),
            verify: crate::maintenance::verify,
            connected,
            status_mode: (self.0.as_ref()).map_or(StatusMode::Offline, |(_, live)| live.1),
            settings: None,
            empty_bytes: self.0.as_ref().map(|(_, live)| &*live.2 as _),
            limits: Some(limits),
        }
    }
}

impl ReadSession {
    /// Opens an existing store for bounded reading; never creates a store.
    ///
    /// Use `open_with_options` to declare contexts, labels and principal, or
    /// `Database::read_session` on a narrowed database handle.
    ///
    /// # Errors
    ///
    /// `StoreMissing` if absent; `StoreCorrupted` on damaged records; `StoreIo` on file
    /// failures; `MemoryLimitExceeded` when the separate opening caches cannot fit.
    pub fn open(path: impl AsRef<Path>, limits: ReadLimits) -> Result<Self> {
        Self::open_with_options(
            path,
            ReadSessionOptions {
                limits,
                ..Default::default()
            },
        )
    }
    /// Opens a file reader with declared limits, clock and storage wrapper.
    /// Refuses a missing/damaged store or a memory cap below the opening lease.
    ///
    /// Use `open_with_options` to declare contexts, labels and principal, or
    /// `Database::read_session` on a narrowed database handle.
    ///
    /// # Errors
    ///
    /// `StoreMissing` if absent; `StoreCorrupted` on damaged records; `StoreIo` on file
    /// failures; `MemoryLimitExceeded` when the separate opening caches cannot fit.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mut options: ReadSessionOptions,
    ) -> Result<Self> {
        let share = options.limits.cache_share.unwrap_or(0);
        Quantity::Count {
            least: 0,
            most: 100,
        }
        .check(OpenOption::CacheShare.rust_name(), share, &[])?;
        crate::settings::sized(options.limits.memory, OpenOption::Memory)?;
        let ceiling = crate::memory::reader_ceiling(options.limits.memory);
        options.limits.memory = ceiling.into();
        let cache = crate::memory::reader_page_cache_bytes(ceiling, options.limits.cache_share);
        let baseline = crate::memory::StartupBaseline::new(
            crate::memory::statement_plan_cache_bytes(ceiling.bytes()),
            cache,
            crate::store::reader_commit_check_bytes(),
        );
        let help = MemoryHelp::RaiseReadMemory;
        crate::memory::ensure_ceiling_covers_baseline(ceiling, &baseline, help)?;
        let quota = Quota::for_reads(ceiling)?;
        let store = ReadStore::open(
            path.as_ref(),
            &quota,
            options.limits.cache_share,
            options.storage.as_ref(),
        )?;
        Ok(Self {
            plans: KeptPlans::new(&quota, quota.ceiling().bytes())?,
            statements: Arc::new(Statements::new(&quota, None)),
            store: Arc::new(store),
            quota,
            limits: options.limits,
            clock: options.clock.unwrap_or_else(system::machine_clock),
            // A path open has no handle to inherit from: unrestricted, it is the store's
            // administrator for reads.
            reader: query::Reader {
                admin: options.contexts.is_none()
                    && options.scope_labels.is_none()
                    && options.principal.is_none(),
                contexts: options.contexts.map(Arc::new),
                scope_labels: options.scope_labels.map(Arc::new),
                principal: options.principal.map(Arc::new),
            },
            observer: options.observer,
            live: None,
            writer: None,
            catalog: Mutex::new(None),
            stop: Arc::new(AtomicU64::new(0)),
            pinned: None,
        })
    }
    pub(crate) fn live(
        open: &Arc<OpenStore>,
        path: &Path,
        mut options: ReadSessionOptions,
        reader: query::Reader,
    ) -> Result<Self> {
        let limits = &mut options.limits;
        if limits.memory.is_default() {
            let memory = crate::memory::reader_default_beside(open.quota.ceiling());
            limits.memory = MemoryLimit::Bytes(memory);
            if memory < crate::memory::READER_DEFAULT_MEMORY {
                limits.cache_share.get_or_insert(0);
            }
        }
        let mut session = Self::open_with_options(path, options)?;
        session.reader = reader;
        let mode = StatusMode::Live {
            opened_without_code: open.triggers.without_code,
        };
        let gate = open.gate.clone();
        let empty_bytes = move || match gate.enter(false) {
            Ok(writer) => writer.open.store.empty_bytes(),
            Err(_) => Ok(None),
        };
        let deliveries = Arc::downgrade(&open.deliveries);
        session.live = Some((deliveries, mode, Arc::new(empty_bytes)));
        session.writer = Some(open.store.health());
        session.statements = open.statements.clone();
        Ok(session)
    }
    /// This session, answering every later row, declaration and version read from the newest
    /// commit now, or from the moment an earlier call took; `export_snapshot` still takes its
    /// own.
    ///
    /// The moment keeps the old versions of rows that were changed since. When a write finds no
    /// room on the disk, or under `DISK_LIMIT`, the moment is given up for it, and every later
    /// read of this session is refused with `ReadEndedForWrite`.
    pub fn into_one_moment(mut self) -> Result<Self> {
        if self.pinned.is_none() {
            let state = self.committed_state()?.held_again(&self.store)?;
            if let Some(view) = &state.view {
                view.stamp(Stamp::WriteDeadline(u64::MAX))?;
            }
            self.pinned = Some(state);
        }
        Ok(self)
    }
    /// Runs a read-only statement. A limit refusal or cancellation leaves this session usable.
    ///
    /// # Errors
    ///
    /// SQL parse/plan, name, visibility and vector refusals as for `Database::execute`;
    /// `ReadOnlySession` for a statement that is not read-only (execute only);
    /// `ReadLimitExceeded` for `work`, `result_rows` or `result_bytes`; `MemoryLimitExceeded`;
    /// `StatementTimeout` past the active time; `QueryCanceled` on cancellation; `StoreIo` or
    /// `StoreCorrupted` when the current view cannot be read.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        self.answer(sql, params, false)
    }
    /// The answer of the statement `sql`, or its explanation.
    fn answer(
        &self,
        sql: &str,
        params: &HashMap<String, Value>,
        explain: bool,
    ) -> Result<QueryResult> {
        let seen = OnceCell::new();
        let work = query::Work::new(
            &self.reader,
            &self.limits,
            &*self.clock,
            query::Stop::from_now(&self.stop),
            self.observer.as_deref(),
        )
        .paged(self.store.page_cache_counts())
        .of(&seen);
        let sinks = WriterSinks::new(self.live.as_ref());
        let connected = sinks.connected();
        let reports = sinks.reports(
            (&self.statements, &self.limits),
            connected.as_ref().map(|c| c as query::Connected<'_>),
        );
        let quota = self.quota.for_statement();
        let mut form = None;
        let result = (|| {
            work.breaker.check_not_canceled()?;
            let (mut plan, mut parsing, formed) = self.plans.planned(sql, &self.quota)?;
            if explain {
                plan = Plan::Explain(Box::new(plan));
            } else {
                form = formed;
            }
            let parse_bytes = parsing.bytes();
            parsing.grow(crate::sql::planning(sql))?;
            self.admit(&plan, None)?;
            let mut core = self.committed_state()?;
            let CommittedState { view, catalog } = core.newest(&*self.store, &self.quota)?;
            let view = seen.get_or_init(|| view);
            self.admit(&plan, Some(&catalog))?;
            let now = system::now_millis(&*self.clock);
            query::run(
                &plan,
                params,
                work.gateway(&catalog),
                view,
                &quota,
                &reports,
                (now, (parsing.bytes(), parse_bytes)),
            )
        })();
        let result = work.completed(result);
        let (result, cost) = work.finish(result, &quota);
        self.statements.ran(form.as_deref(), cost, 0);
        // The rows are read. A `PURGE` or a failed writer meanwhile: that error, and not the answer.
        if let Some(view) = seen.get() {
            check_still_readable((&self.store, self.writer.as_ref()), view)?;
        }
        result
    }
    /// Copies the newest committed view through the purge-fenced exporter, giving it a new store
    /// id. A `PURGE` makes the copy start over: the session's observer is told each time, see
    /// [`ReadProgressObserver::copy_starts_over`].
    pub fn export_snapshot(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        admin(&self.reader, Some("export_snapshot"))?;
        crate::maintenance::export(
            || self.store.view_on(&self.quota, true),
            dest.as_ref(),
            &self.quota,
            Some(system::new_store_id()),
            self.observer.as_deref(),
        )
    }
    /// The store format its data file's lines name, read now.
    pub fn store_format(&self) -> Result<crate::StoreFormat> {
        self.store.format()
    }
    /// The store id at this session's current view, including a pinned view.
    pub fn store_id(&self) -> Result<crate::StoreId> {
        let view = self
            .committed_state()?
            .newest(&*self.store, &self.quota)?
            .view;
        let id = view.store_id();
        check_still_readable((&self.store, self.writer.as_ref()), &view)?;
        id
    }
    /// Whether a writer currently holds this store, independent of reader admission.
    pub fn writer_running(&self) -> Result<bool> {
        self.store.writer_running()
    }
    /// The newest readable commit.
    pub fn committed_watermark(&self) -> Result<TxId> {
        Ok(self.committed_state()?.commit)
    }
    /// As [`crate::Database::opened_past_damage`], for a session that opened the store with no
    /// writer under its shared lock; `None` beside a writer.
    pub fn opened_past_damage(&self) -> Result<Option<TxId>> {
        let past = self.store.past_damage();
        past.then(|| self.committed_watermark()).transpose()
    }
    /// Stored event declarations and queue counts; the owner's live counters when it is running.
    pub fn event_bus_status(&self) -> Result<crate::Owned<crate::events::EventBusStatus>> {
        admin(&self.reader, Some("event_bus_status"))?;
        self.check_store_wide()?;
        let CommittedState { view, catalog } =
            self.committed_state()?.newest(&*self.store, &self.quota)?;
        // The writer's registry is held for this one call, which runs no host code.
        let live = WriterSinks::new(self.live.as_ref()).0;
        let (deliveries, mode) = live.map_or_else(Default::default, |(d, live)| (d, live.1));
        let result = deliveries
            .status(&view, &catalog, &self.quota, mode)
            .and_then(|all| {
                self.fits(all.text_bytes())?;
                Ok(all)
            });
        check_still_readable((&self.store, self.writer.as_ref()), &view)?;
        result
    }
    /// Opens a cursor at one commit; its first fetch returns the first page.
    pub fn open_cursor(&self, sql: &str, params: &HashMap<String, Value>) -> Result<Cursor> {
        Cursor::open(self, sql, params)
    }
    /// Cancels statements currently executing through this session; later statements can run.
    pub fn cancel(&self) {
        self.stop.fetch_add(1, Ordering::Relaxed);
    }
    /// Explains a statement under the same session limits as execute.
    ///
    /// # Errors
    ///
    /// SQL parse/plan, name, visibility and vector refusals as for `Database::execute`;
    /// `ReadOnlySession` for a statement that is not read-only (execute only);
    /// `ReadLimitExceeded` for `work`, `result_rows` or `result_bytes`; `MemoryLimitExceeded`;
    /// `StatementTimeout` past the active time; `QueryCanceled` on cancellation; `StoreIo` or
    /// `StoreCorrupted` when the current view cannot be read.
    pub fn explain(&self, sql: &str) -> Result<crate::Owned<String>> {
        let result = self.answer(sql, &HashMap::new(), true)?;
        let bytes = result
            .rows()
            .iter()
            .flatten()
            .map(crate::types::heap_bytes)
            .sum::<u64>()
            + (result.rows().len() * (3 * size_of::<&str>() + 1)) as u64;
        let mut held = self.quota.lease(bytes, "explanation")?;
        let text = result
            .rows()
            .iter()
            .filter_map(|row| match row.first() {
                Some(Value::Text(line)) => Some(line.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        held.shrink(held.bytes().saturating_sub(text.capacity() as u64));
        Ok(crate::Owned::charged(text, held))
    }
    /// The newest table names, in name order.
    ///
    /// # Errors
    ///
    /// `StoreIo` or `StoreCorrupted` when loading the newest view/catalog;
    /// reader memory and limit refusals. `declaration` also returns `TableNotFound`.
    /// Metadata reads are charged and bounded under the session's reader contract.
    pub fn table_names(&self) -> Result<crate::Owned<Vec<String>>> {
        let all = (self.committed_state()?.catalog)
            .table_names(&self.quota, self.limits.tables.as_ref())?;
        self.fits(all.iter().map(String::len).sum())?;
        Ok(all)
    }
    /// An answer past `result_bytes` is refused whole.
    fn fits(&self, bytes: usize) -> Result<()> {
        let bytes = if self.limits.caller_checks_metadata {
            0
        } else {
            bytes as u64
        };
        query::check_read_limit(OpenOption::ResultBytes, bytes, self.limits.result_bytes)
    }
    /// The newest stored table metadata, including typed scope rules, within table admission.
    pub fn table_meta(&self, name: &str) -> Result<crate::Owned<TableMeta>> {
        self.check_tables(std::iter::once(name))?;
        self.committed_state()?
            .catalog
            .meta_answer(name, &self.quota)
    }
    /// The older versions of one row, newest first: each the row as it stood before a commit
    /// replaced or removed it, at most `n`, with `more` when there are others. `key` is
    /// the primary key's values in order. A version the reader may not see is left out, and
    /// `more` says nothing of it.
    pub fn row_versions(&self, table: &str, key: &[Value], n: usize) -> Result<RowVersions> {
        self.check_tables(std::iter::once(table))?;
        let CommittedState { view, catalog } =
            self.committed_state()?.newest(&*self.store, &self.quota)?;
        let work = query::Work::unlimited(&self.reader, query::Stop::from_now(&self.stop));
        let gateway = work.gateway(&catalog);
        let versions = row_versions(&view, gateway, &self.quota, (table, key, n));
        check_still_readable((&self.store, self.writer.as_ref()), &view)?;
        versions
    }
    /// The newest declaration, as executable SQL.
    ///
    /// # Errors
    ///
    /// `StoreIo` or `StoreCorrupted` when loading the newest view/catalog;
    /// reader memory and limit refusals. `declaration` also returns `TableNotFound`.
    /// Metadata reads are charged and bounded under the session's reader contract.
    pub fn declaration(&self, table: &str) -> Result<crate::memory::Owned<String>> {
        self.check_tables(std::iter::once(table))?;
        let ddl = self.committed_state()?.declaration(table, &self.quota)?;
        self.fits(ddl.len())?;
        Ok(ddl)
    }
    /// Sorted stored tables read by the statement, including declared rank joins.
    pub fn tables_read(&self, sql: &str) -> Result<crate::Owned<Vec<String>>> {
        let (plan, ..) = self.plans.planned(sql, &self.quota)?;
        let core = self.committed_state()?;
        let held = core.catalog.answering(&self.quota, 2)?;
        let read = query::tables_read(&plan, Some(&core.catalog), self.limits.tables.as_ref())?;
        Ok(crate::Owned::charged(read.into_iter().collect(), held))
    }
    pub(super) fn admit(&self, plan: &Plan, catalog: Option<&Catalog>) -> Result<()> {
        if plan.effect() != Effect::Reads {
            return Err(Error::ReadOnlySession);
        }
        admin(&self.reader, plan.admin_only())?;
        let tables = query::tables_read(plan, catalog, self.limits.tables.as_ref())?;
        self.check_tables(tables.iter().map(String::as_str))?;
        use crate::sql::ast::Report::{Events, Functions, Schedules, Sinks};
        if matches!(plan, Plan::ShowReport(show) if matches!(show.report, Events | Functions | Schedules | Sinks))
        {
            self.check_store_wide()?;
        }
        Ok(())
    }
    /// Reports that include declarations or events from across the store require access to it all.
    fn check_store_wide(&self) -> Result<()> {
        match &self.limits.tables {
            Some(_) => Err(Error::ReportNotAllowed),
            None => Ok(()),
        }
    }
    fn check_tables<'a>(&self, tables: impl IntoIterator<Item = &'a str>) -> Result<()> {
        let Some(allowed) = &self.limits.tables else {
            return Ok(());
        };
        match tables.into_iter().find(|table| !allowed.contains(*table)) {
            Some(table) => Err(Error::TableNotAllowed {
                table: excerpt(table),
            }),
            None => Ok(()),
        }
    }
    fn committed_state(&self) -> Result<KeptCommittedState> {
        let writer = || self.writer.as_ref().map_or(Ok(()), Health::valid);
        writer()?;
        if let Some(core) = &self.pinned {
            return core.held_again(&self.store);
        }
        // A writer whose `PURGE` failed cut the view off too: its failure is what is told.
        let view = (self.store.view_on(self.quota.standing(), false))
            .or_else(|error| writer().and(Err(error)))?;
        self.state_of(view)
    }
    /// The state of the commit that `view` reads, whose limit on the statistics holds from now.
    pub(super) fn state_of(&self, view: View) -> Result<KeptCommittedState> {
        // Through a writer the record is the writer's, which sets the limit itself.
        if self.writer.is_none() {
            let limit = view.effective(StatementStatisticsLimit)?;
            self.statements.set_limit(limit.unwrap_or(0));
        }
        KeptCommittedState::load(view, &mut locked(&self.catalog), &self.quota)
    }
}
