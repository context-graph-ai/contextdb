//! reader: bounded sessions over the newest committed view, from a file or a live writer.
//! Sessions own their memory quota and their store's views, and never write to the store.

use crate::settings::StatementStatisticsLimit;
use crate::types::StatusMode;
use crate::user_texts::{OpenOption, Quantity};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

pub(crate) use crate::commit::Core;
use crate::commit::OpenStore;
use crate::query::{Statements, admin};
use crate::sql::plan::KeptPlans;
use crate::system::locked;
mod cursor;
mod writer_sock;
pub use cursor::Cursor;
pub use writer_sock::{
    CancellationListener, OwnerReadCancellation, OwnerRequestHandler, request_owner,
};
pub(crate) use writer_sock::{
    Channel, Draining, Retirements, Unstarted, defer, listening_here, retiring_here,
};

use crate::memory::Quota;
use crate::query::{self, QueryResult};
pub use crate::query::{ReadLimits, ReadPhase, ReadProgress, ReadProgressObserver};
use crate::schema::Catalog;
use crate::sql::{Effect, Plan};
use crate::store::{Cell, Health, Key, Read, ReadStore, View, Viewing, WrapStorage};
use crate::system::{self, Clock};
use crate::types::{
    ContextId, Error, Principal, Result, ScopeLabel, TableMeta, TxId, Value, excerpt, typed,
};

/// The one way a session's answer reaches its caller. Once the call acquired `view`, an
/// erasure since then refuses whatever it built, an error included: a newer commit still owed
/// its purge's publication (a sweep that failed), or `view`'s own protection emptied (a sweep
/// that finished). With no view acquired, `result` is returned as it is. A session opened
/// through a writer whose store has failed refuses as that writer does.
pub(crate) fn handoff<T>(
    (store, writer): (&ReadStore, Option<&Health>),
    view: Option<&View>,
    result: Result<T>,
) -> Result<T> {
    if let Some(view) = view {
        published((store, writer), view)?;
    }
    query::handed(result, view)
}

/// `StoreIo` when the writer a session was opened through has failed, and
/// `AuthoritativeErasure` when a commit after `view`'s still owes its purge's publication.
/// Only a later commit is read, so a store nobody wrote to since costs no second moment.
fn published((store, writer): (&ReadStore, Option<&Health>), view: &View) -> Result<()> {
    writer.map_or(Ok(()), Health::valid)?;
    if !store.past(view)? {
        return Ok(());
    }
    let newest = store.view()?;
    if newest.commit() > view.commit() && newest.publication_owed()? {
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

/// Older versions of one row, newest first, as [`ReadSession::row_versions`] lists them: the
/// columns `replaced_by_commit` and then the table's, and whether there are more.
#[non_exhaustive]
pub struct RowVersions {
    pub rows: QueryResult,
    pub more: bool,
}

pub(crate) fn row_versions(
    view: &View,
    gateway: query::Gateway<'_>,
    quota: &Quota,
    (name, key, limit): (&str, &[Value], usize),
) -> Result<RowVersions> {
    let table = gateway.policy().require_table(name)?;
    if key.len() != table.key.len() || key.is_empty() {
        return Err(Error::KeyValueCount {
            table: excerpt(name),
            values: table.key.len(),
        });
    }
    let columns = table.key.iter().map(|&at| &table.meta.columns[at]);
    let key = columns
        .zip(key)
        .map(|(column, value)| typed(name, column, value.clone()));
    let key = Key::from_values(&key.collect::<Result<Vec<_>>>()?, &[])?;
    let mut held = quota.lease(0, "versions")?;
    let mut seeing = quota.lease(0, "visibility")?;
    let mut visible = query::Visible::new(table, gateway, &mut seeing)?;
    let width = table.meta.columns.len();
    let _mask = quota.lease(width as u64, "visibility columns")?;
    let mut needed = vec![false; width];
    visible.reads(&mut needed);
    let (mut cover, mut rows, mut more) = (quota.peak_lease("versions")?, Vec::new(), false);
    for row in view.versions(table.id, &key, &mut cover)? {
        let (commit, row) = row?;
        gateway.breaker().passed(1, row.bytes)?;
        let mut decoded = held.split(0);
        decoded.grow(((width + 1) * size_of::<Value>()) as u64)?;
        let mut values = vec![Value::Null; width + 1];
        values[0] = Value::TxId(commit);
        let mut load = |at| {
            let value = match row.cells.get(at) {
                Some(Cell::Here(value)) => value,
                Some(Cell::Beside(beside)) => return view.load(beside, &mut decoded),
                None => &table.missing[at],
            };
            decoded.grow(crate::types::heap_bytes(value))?;
            Ok(value.clone())
        };
        for (at, _) in needed.iter().enumerate().filter(|(_, used)| **used) {
            values[at + 1] = load(at)?;
        }
        if let Some(refusal) = visible.hidden(&values[1..], view)? {
            return Err(refusal);
        }
        if rows.len() == limit {
            more = true;
            break;
        }
        for (at, _) in needed.iter().enumerate().filter(|(_, used)| !**used) {
            values[at + 1] = load(at)?;
        }
        held.room(&mut rows, usize::MAX)?;
        let bytes = decoded.bytes();
        decoded.give(&mut held, bytes);
        rows.push(values);
    }
    let names = table.meta.columns.iter().map(|column| column.name.clone());
    let columns = std::iter::once("replaced_by_commit".into()).chain(names);
    let rows = QueryResult::answer(columns.collect(), rows, held);
    Ok(RowVersions { rows, more })
}

/// A bounded reader. Each statement acquires the newest commit and releases its view
/// before returning; retained results stay charged to this session's own memory quota.
pub struct ReadSession {
    plans: KeptPlans,
    /// Its own record when opened by path; the writer's when opened through it.
    statements: Arc<Statements>,
    store: Arc<ReadStore>,
    /// Through a writer, its delivery registry and its status mode, which says whether it was
    /// opened without code, for `event_bus_status` alone.
    live: Option<(Weak<crate::events::Deliveries>, StatusMode)>,
    /// Through a writer, whether its store can still be read: a session opened through a
    /// handle refuses as the handle does until it is reopened.
    writer: Option<Health>,
    quota: Quota,
    clock: Arc<dyn Clock>,
    catalog: Mutex<Option<(TxId, Arc<Catalog>)>>,
    reader: query::Reader,
    limits: ReadLimits,
    observer: Option<Arc<dyn ReadProgressObserver>>,
    stop: Arc<AtomicU64>,
    /// The one moment every read answers from, once `into_one_moment` has taken it.
    pinned: Option<Core>,
}
/// The sinks of the writer a session was opened through, while that writer is open. `SHOW SINKS`
/// asks it whether each sink has code connected: false when the writer has none for a sink, and
/// NULL when the writer is not open.
pub(crate) struct WriterSinks(Option<(Arc<crate::events::Deliveries>, StatusMode)>);

impl WriterSinks {
    /// The writer's sinks and its status mode, while it is open.
    pub(crate) fn new(live: Option<&(Weak<crate::events::Deliveries>, StatusMode)>) -> Self {
        Self(live.and_then(|(deliveries, mode)| Some((deliveries.upgrade()?, *mode))))
    }

    /// The question a statement is given, `None` when no writer is open.
    pub(crate) fn connected(&self) -> Option<impl Fn(&crate::types::SinkDecl) -> bool + '_> {
        let deliveries = self.0.as_ref()?.0.as_ref();
        Some(move |sink: &crate::types::SinkDecl| deliveries.connected(sink))
    }

    /// What a `SHOW` is answered from: the status mode is the writer's while it is open, and
    /// offline otherwise.
    fn reports<'a>(&self, connected: Option<query::Connected<'a>>) -> query::Reports<'a> {
        query::Reports {
            statements: None,
            verify: crate::maintenance::verify,
            connected,
            status_mode: (self.0.as_ref()).map_or(StatusMode::Offline, |(_, mode)| *mode),
            settings: None,
            limits: None,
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
        crate::memory::ensure_ceiling_covers_baseline(ceiling, &baseline)?;
        let quota = Quota::new(ceiling)?;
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
        options: ReadSessionOptions,
        reader: query::Reader,
    ) -> Result<Self> {
        let mut session = Self::open_with_options(path, options)?;
        session.reader = reader;
        let mode = StatusMode::Live {
            opened_without_code: open.triggers.without_code,
        };
        session.live = Some((Arc::downgrade(&open.deliveries), mode));
        session.writer = Some(open.store.health());
        session.statements = open.statements.clone();
        Ok(session)
    }
    /// This session, answering every later row, declaration and version read from the newest
    /// commit now, or from the moment an earlier call took; `export_snapshot` still takes its
    /// own.
    pub fn into_one_moment(mut self) -> Result<Self> {
        if self.pinned.is_none() {
            self.pinned = Some(self.committed_state()?);
        }
        Ok(self)
    }
    /// Runs a read-only statement. A limit refusal or cancellation leaves this session usable.
    ///
    /// # Errors
    ///
    /// SQL parse/plan, name, visibility and vector refusals as for `Database::execute`;
    /// `ReadOnlySession` for a statement that is not read-only (execute only);
    /// `ReadLimitExceeded` for `work`, `result_rows` or `result_bytes`;
    /// `MemoryLimitExceeded`; `StatementTimeout` past the active time; `QueryCanceled` on cancellation;
    /// `StoreIo` or `StoreCorrupted` when the current view cannot be read.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let work = query::Work::new(
            &self.reader,
            &self.limits,
            &*self.clock,
            query::Stop::from_now(&self.stop),
            self.observer.as_deref(),
        )
        .paged(self.store.page_cache_counts());
        let sinks = WriterSinks::new(self.live.as_ref());
        let connected = sinks.connected();
        let reports = query::Reports {
            statements: Some(&self.statements),
            limits: Some(&self.limits),
            ..sinks.reports(connected.as_ref().map(|c| c as query::Connected<'_>))
        };
        let quota = self.quota.for_statement();
        let (mut seen, mut form) = (None, None);
        let result = (|| {
            work.breaker.look(None)?;
            let (plan, mut parsing, formed) = self.plans.planned(sql, &self.quota)?;
            form = formed;
            let parse_bytes = parsing.bytes();
            parsing.grow(crate::sql::planning(sql))?;
            self.admit(&plan, None)?;
            let mut core = self.committed_state()?;
            let (view, catalog) = core.newest(&*self.store, &self.quota)?;
            let view = &*seen.insert(view);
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
        handoff((&self.store, self.writer.as_ref()), seen.as_ref(), result)
    }
    /// Copies the newest committed view through the purge-fenced exporter, giving it a new store id.
    pub fn export_snapshot(&self, dest: impl AsRef<Path>) -> Result<crate::ExportReport> {
        admin(&self.reader, Some("export_snapshot"))?;
        crate::maintenance::export(
            &self.store.view()?,
            dest.as_ref(),
            &self.quota,
            system::new_store_id(),
        )
    }
    /// The store format its data file's lines name, read now.
    pub fn store_format(&self) -> Result<crate::StoreFormat> {
        self.store.format()
    }
    /// The store id at this session's current view, including a pinned view.
    pub fn store_id(&self) -> Result<crate::StoreId> {
        let (view, _) = self.committed_state()?.newest(&*self.store, &self.quota)?;
        handoff(
            (&self.store, self.writer.as_ref()),
            Some(&view),
            view.store_id(),
        )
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
        let (view, catalog) = self.committed_state()?.newest(&*self.store, &self.quota)?;
        // The writer's registry is held for this one call, which runs no host code.
        let live = WriterSinks::new(self.live.as_ref()).0;
        let (deliveries, mode) = live.unwrap_or_else(|| (Default::default(), StatusMode::Offline));
        let result = deliveries
            .status(&view, &catalog, &self.quota, mode)
            .and_then(|all| {
                self.fits(all.text_bytes())?;
                Ok(all)
            });
        handoff((&self.store, self.writer.as_ref()), Some(&view), result)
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
    /// `ReadLimitExceeded` for `work`, `result_rows` or `result_bytes`;
    /// `MemoryLimitExceeded`; `StatementTimeout` past the active time; `QueryCanceled` on cancellation;
    /// `StoreIo` or `StoreCorrupted` when the current view cannot be read.
    pub fn explain(&self, sql: &str) -> Result<crate::Owned<String>> {
        let result = self.execute(&format!("EXPLAIN {sql}"), &HashMap::new())?;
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
        query::limit(OpenOption::ResultBytes, bytes, self.limits.result_bytes)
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
    /// the primary key's values in order. A version the reader may not see refuses the call
    /// with its row rule's refusal.
    pub fn row_versions(&self, table: &str, key: &[Value], n: usize) -> Result<RowVersions> {
        self.check_tables(std::iter::once(table))?;
        let (view, catalog) = self.committed_state()?.newest(&*self.store, &self.quota)?;
        let work = query::Work::unlimited(&self.reader, query::Stop::from_now(&self.stop));
        let gateway = work.gateway(&catalog);
        let versions = row_versions(&view, gateway, &self.quota, (table, key, n));
        handoff((&self.store, self.writer.as_ref()), Some(&view), versions)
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
    fn admit(&self, plan: &Plan, catalog: Option<&Catalog>) -> Result<()> {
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
    fn committed_state(&self) -> Result<Core> {
        self.writer.as_ref().map_or(Ok(()), Health::valid)?;
        if let Some(core) = &self.pinned {
            return Ok(core.clone());
        }
        let view = self.store.view_on(self.quota.standing(), false)?;
        if let Some(limit) = view.setting(StatementStatisticsLimit as usize)?.number() {
            self.statements.set_limit(limit);
        }
        Core::load(view, &mut locked(&self.catalog), &self.quota)
    }
}
