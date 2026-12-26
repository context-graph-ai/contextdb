//! What an open store does for its handles.

use super::*;
use crate::query::Gateway;
use crate::settings::{Declared, MemoryLimit, Setting};
use crate::sql::ast::{AlterAction, NamedDeclaration};
use crate::store::DiskMeasurement;
use crate::types::{Damage, excerpt};

impl Staged {
    /// Rows use the index entries of the tables as they were declared when staged, and a
    /// guard holds the cells as they lay then. A later declaration could invalidate either.
    fn check_row_schema(&self, newest: &View) -> Result<()> {
        let rows = self.kind != Staging::Schema && !self.changes.is_empty();
        if (rows || !self.changes.guards().is_empty())
            && self.changes.commit() != newest.commit()
            && self.changes.base().schema_commit()? != newest.schema_commit()?
        {
            return Err(Error::SchemaChanged);
        }
        Ok(())
    }

    /// Keeps a declaration, with `catalog` the tables after it, once its answer, the indexes it
    /// `dropped`, is made: a refusal of the answer leaves the kind, the tables and the
    /// declarations to run again as they were.
    pub(crate) fn keep_declaration(
        &mut self,
        catalog: Catalog,
        dropped: Vec<String>,
        kept: Declaration,
    ) -> Result<Option<(Vec<Vec<Value>>, Lease)>> {
        let mut held = self.quota.lease(0, "dropped indexes answer")?;
        let mut rows = Vec::new();
        for index in dropped {
            let row = vec![Value::Text(index)];
            query::result_row(&row, Some(&mut held), None)?;
            held.room(&mut rows, usize::MAX)?;
            rows.push(row);
        }
        (self.kind, self.catalog) = (Staging::Schema, Arc::new(catalog));
        self.declared.push(kept);
        Ok((!rows.is_empty()).then_some((rows, held)))
    }
}

/// What running one declaration made: the tables after it, the indexes a `DROP COLUMN ...
/// CASCADE` dropped, and what it did to the catalog.
struct DeclarationResult {
    catalog: Catalog,
    dropped: Vec<String>,
    effect: CatalogEffect,
}

/// Hard representation bound: `u64::MAX` takes at most 20 ASCII decimal digits.
const MAX_U64_DECIMAL_DIGITS: u64 = 20;

impl OpenStore {
    pub(crate) fn cancels(&self, add: u64) -> u64 {
        if add == 0 {
            return self.cancelled.load(Relaxed);
        }
        self.trigger_cancels.fetch_add(add, Relaxed);
        self.cancelled.fetch_add(add, Relaxed)
    }
    pub(super) fn statement_cancels(&self) -> &std::sync::atomic::AtomicU64 {
        if self.triggers.firing_here() {
            &self.trigger_cancels
        } else {
            &self.cancelled
        }
    }
    /// What stops a statement that began when the count of cancels was `generation`.
    pub(crate) fn stop(&self, generation: u64) -> query::Stop<'_> {
        query::Stop::Cancel(self.statement_cancels(), generation)
    }
    /// What stops a job.
    pub(crate) fn closing(&self) -> query::Stop<'_> {
        query::Stop::Closing(&self.signal, self.path())
    }
    /// A view of the newest commit and the tables declared as of it.
    pub(crate) fn newest(&self) -> Result<(View, Arc<Catalog>)> {
        self.store.valid()?;
        ordered(&self.newest).newest(&self.store, &self.quota)
    }

    /// An empty transaction over the newest commit.
    pub(crate) fn begin(&self) -> Result<Staged> {
        let (view, catalog) = self.newest()?;
        let quota = self.quota.for_statement();
        Ok(Staged {
            kind: Staging::Empty,
            erasing: Erasure::Normal,
            passes: None,
            changes: ChangeSet::new(view, &quota)?,
            catalog,
            declared: Vec::new(),
            partitions: Tally::new(&quota)?,
            quota,
            number: TxId(0),
            source: CommitSource::AutoCommit,
            definitions_approved: false,
            counted: 0,
            reader: query::Reader::admin(),
            memory_limit: None,
            raise: None,
            alone: false,
        })
    }

    pub(crate) fn transaction_stage(
        &self,
        reader: &query::Reader,
        count: bool,
    ) -> Result<turn::Draft> {
        let mut staged = self.begin()?;
        staged.number = self.execution_number(staged.changes.base())?;
        staged.source = CommitSource::User;
        staged.reader = reader.clone();
        Ok(turn::Draft {
            staged,
            transaction: count.then(|| self.transactions.clone()),
            next: None,
        })
    }

    pub(super) fn execution_number(&self, view: &View) -> Result<TxId> {
        let mut last = ordered(&self.numbered);
        if *last >= u64::MAX - 1 {
            return Err(view.damaged(Damage::TransactionNumbers));
        }
        *last += 1;
        Ok(TxId(*last))
    }

    /// Runs one planned statement inside a transaction. A refusal may leave part of the
    /// statement staged: the caller rewinds the change set or drops it.
    pub(crate) fn run(
        &self,
        plan: &Plan,
        (text, parsing, form): (&str, Lease, Option<Arc<str>>),
        params: &HashMap<String, Value>,
        staged: &mut Staged,
        reader: &query::Reader,
        generation: u64,
    ) -> Result<QueryResult> {
        self.recorded(form.as_deref(), generation, |counted| {
            let before = staged.changes.rows_read.get();
            let result = self.statement(plan, (text, parsing), params, staged, reader, counted);
            staged.changes.end_statement();
            let delta = staged.changes.rows_read.get() - before;
            staged.counted += delta;
            (result, delta)
        })
    }

    /// Runs a statement of the writer under no read limit, and adds its run and work to the record.
    pub(crate) fn recorded(
        &self,
        form: Option<&str>,
        generation: u64,
        run: impl FnOnce(&query::Work) -> (Result<QueryResult>, u64),
    ) -> Result<QueryResult> {
        let connected = |sink: &crate::types::SinkDecl| self.deliveries.connected(sink);
        let mut counted = query::Work::unlimited(self.stop(generation));
        counted.verify = Some(self.verify);
        counted.connected = Some(&connected);
        let opened_without_code = self.triggers.without_code;
        counted.status_mode = crate::types::StatusMode::Live {
            opened_without_code,
        };
        counted.checkpoint(false)?;
        counted.statements = Some(&self.statements);
        let (result, rows_read) = run(&counted);
        let affected = result.as_ref().map_or(0, QueryResult::rows_affected);
        self.statements.ran(form, &counted, affected);
        let mut work = ordered(&self.work);
        work.rows_read += rows_read;
        work.vectors_compared += counted.evaluations.get();
        result
    }

    /// Checks authority and required host code for a statement before it runs or waits for a turn.
    /// Before taking a turn, check dependencies against the latest declarations. In a
    /// transaction the final declarations are checked together and its own triggers apply.
    pub(crate) fn admit_statement(
        &self,
        plan: &Plan,
        reader: &query::Reader,
        staged: Option<&Staged>,
        work: &query::Work<'_>,
    ) -> Result<()> {
        admin(reader, plan.admin_only())?;
        if let Plan::DeclareNamed(decl, _) = plan {
            self.triggers.require_callback(decl)?;
        }
        let newest;
        let (catalog, view) = match staged {
            Some(stage) => (&stage.catalog, None),
            None => {
                newest = self.newest()?;
                (&newest.1, Some(&newest.0))
            }
        };
        query::check_write_grant_table(plan, catalog, reader)?;
        if let Some(stage) = staged {
            if matches!(
                (stage.kind, plan.effect()),
                (Staging::Schema, Effect::WritesRows) | (Staging::Rows, Effect::Declares)
            ) {
                return Err(Error::MixedSchemaAndRowWrite);
            }
        } else if let Some(view) = view {
            schema::check_statement_dependencies(plan, catalog, &self.quota)?;
            self.check_sink_kind(view, catalog, plan, None)?;
            if plan.effect() == Effect::Declares {
                self.rehearse_declaration(plan, (catalog, view), work)?;
            }
        }
        if self.triggers.without_code
            && let Some(name) = plan.written_table()
        {
            self.triggers.admit(catalog, name)?;
        }
        Ok(())
    }

    /// Rehearse the catalog change before the writing turn deletes old events.
    /// Only execution fills indexes and kept counts from the existing rows.
    fn rehearse_declaration(
        &self,
        plan: &Plan,
        (catalog, view): (&Catalog, &View),
        work: &query::Work<'_>,
    ) -> Result<()> {
        // An existing sink with no dependencies left can be dropped. Staging its removal
        // here would hold the whole backlog in memory instead of streaming it under the turn.
        if let Plan::DropNamed {
            kind: crate::types::Kind::Sink,
            name,
            ..
        } = plan
            && catalog.sink(name).is_some()
        {
            return Ok(());
        }
        let mut resolved = std::borrow::Cow::Borrowed(plan);
        if matches!(plan, Plan::DropIndex(_)) {
            schema::named(resolved.to_mut(), catalog)?;
        }
        // Only a schedule can be refused by the time it reads (its first due time).
        let now = match plan {
            Plan::DeclareNamed(NamedDeclaration::Schedule(_), _) => {
                system::now_millis(&*self.clock)
            }
            _ => 0,
        };
        let mut changes = ChangeSet::new(view.clone(), &self.quota)?;
        let declared =
            Self::declare_schema(&resolved, catalog, &mut changes, (&self.quota, now, work))?;
        schema::check_declared(&resolved, &declared.catalog)
    }

    fn statement(
        &self,
        plan: &Plan,
        parsed: (&str, Lease),
        params: &HashMap<String, Value>,
        staged: &mut Staged,
        reader: &query::Reader,
        counted: &query::Work<'_>,
    ) -> Result<QueryResult> {
        if let Some(statement) = plan.runs_alone()
            && (!staged.alone || plan.effect() == Effect::Bookkeeps)
        {
            return Err(Error::RequiresStandaloneExecution { statement });
        }
        let (text, mut parsing) = parsed;
        let parse_bytes = parsing.bytes();
        parsing.grow(sql::planning(text))?;
        // One time for the whole statement.
        let now = system::now_millis(&*self.clock);
        self.admit_statement(plan, reader, Some(staged), counted)?;
        if !matches!(plan.effect(), Effect::Reads) {
            staged
                .quota
                .reset_peak(self.quota.used().saturating_sub(staged.quota.used()));
        }
        let result = match plan.effect() {
            Effect::Declares => {
                // Standalone statements and definitions notified the host before taking the
                // turn. A transaction or callback first has to admit this statement above.
                if staged.source == CommitSource::User || self.triggers.firing_here() {
                    self.host(|plugin| plugin.on_ddl(text))?;
                }
                let mut plan = plan.clone();
                schema::named(&mut plan, &staged.catalog)?;
                let declared = Self::declare(
                    &plan,
                    &staged.catalog,
                    &mut staged.changes,
                    (&staged.quota, now, counted),
                )?;
                let kept = Declaration {
                    plan,
                    text: text.into(),
                    _parsing: parsing,
                    now,
                    effect: declared.effect,
                    detached: None,
                };
                match staged.keep_declaration(declared.catalog, declared.dropped, kept)? {
                    None => Ok(QueryResult::affected(0, 0).measured(&staged.quota, reader)),
                    Some((rows, held)) => {
                        let columns = vec!["dropped_indexes".to_owned()];
                        Ok(QueryResult::answer(columns, rows, held))
                    }
                }
            }
            Effect::WritesRows => {
                let (catalog, changes) = (&staged.catalog, &mut staged.changes);
                let partitions = &mut staged.partitions;
                let kept = query::Kept::new(staged.quota.peak_lease("expression evaluation")?);
                let passes = std::cell::RefCell::new(&mut staged.passes);
                let part = |changes: &mut ChangeSet| {
                    self.part(changes, catalog, &staged.quota, &mut passes.borrow_mut())
                };
                // A callback's statement is staged in memory, over the rows its commit wrote.
                let part: stage::Part = &part;
                let given = stage::Given {
                    part: (!self.triggers.firing_here()).then_some(part),
                    params,
                    gateway: query::Gateway::new(reader, catalog, counted),
                    quota: &staged.quota,
                    kept: &kept,
                    now,
                    number: staged.number,
                };
                let applied = stage::apply(plan, &given, changes, partitions);
                if applied.is_ok() && !changes.is_empty() {
                    staged.kind = Staging::Rows;
                }
                applied
                    .map(|rows| QueryResult::affected(rows, counted.examined.get()))
                    .map(|done| done.evaluated(counted.evaluations.get()))
            }
            Effect::Bookkeeps => unreachable!("bookkeeping runs outside a staged statement"),
            Effect::Reads => {
                let settings = || self.settings();
                let (catalog, changes) = (&staged.catalog, &staged.changes);
                let charge = (parsing.bytes(), parse_bytes);
                query::run(
                    plan,
                    params,
                    query::Gateway::new(reader, catalog, counted),
                    changes,
                    &self.quota,
                    (now, Some(&settings), charge),
                )
            }
            // A setting is not part of the transaction: it takes hold once its own commit has
            // succeeded, and a rollback does not undo it. A disk limit answers with its row.
            Effect::Sets(at, n) => {
                drop(parsing);
                return self.set_sql(at, n, &staged.quota, reader);
            }
        };
        result.map(|result| match plan.effect() {
            Effect::Reads => result,
            _ => result.measured(&staged.quota, reader),
        })
    }

    /// Stages the schema records and binds SQL against the resulting catalog, without
    /// building indexes or counts. Admission and execution use the same checks.
    fn declare_schema(
        plan: &Plan,
        catalog: &Catalog,
        changes: &mut ChangeSet,
        (quota, now, work): (&Quota, i64, &query::Work<'_>),
    ) -> Result<schema::Declared> {
        let mut declared = schema::declare(plan, catalog, changes, now, quota)?;
        let next = &mut declared.catalog;
        next.fit()?;
        if let Plan::DeclareNamed(NamedDeclaration::Function(function), _) = plan {
            let function = next.function(&function.name).expect("declared above");
            query::check_function(function, Gateway::engine(next, work), changes, quota)?;
        }
        Self::check_function_targets(plan, catalog, Gateway::engine(next, work), changes, quota)?;
        Ok(declared)
    }

    /// A firing row is supplied by a trigger or route. The tables in the SQL itself are
    /// separate dependencies, even for a sink with no route. Bind the statement when it
    /// is attached, then rebind it when a table it uses loses a name.
    fn check_function_targets(
        plan: &Plan,
        catalog: &Catalog,
        gateway: Gateway<'_>,
        changes: &ChangeSet,
        quota: &Quota,
    ) -> Result<()> {
        let next = gateway.policy();
        let check = |decl: &NamedDeclaration, changed: Option<&str>| {
            let function = match decl {
                NamedDeclaration::Trigger(d) => d.trigger_type.function(),
                NamedDeclaration::Sink(d) => d.sink_type.function(),
                _ => None,
            };
            let Some(name) = function else { return Ok(()) };
            let function = next.function_entry(name, changes)?;
            let _held = quota.lease(function.bytes(), "binding a function")?;
            if let Some(table) = changed
                && !query::tables_read(&function.plan, Some(catalog), None)?.contains(table)
            {
                return Ok(());
            }
            query::check_function(function, gateway, changes, quota).map_err(|error| {
                if error.is_engine_error() {
                    return error;
                }
                let (kind, user) = decl.identity();
                Error::FunctionCannotRun {
                    kind: kind.words().0,
                    name: excerpt(user),
                    function: excerpt(name),
                    error: Box::new(error),
                }
            })
        };
        let table = match plan {
            Plan::DeclareNamed(decl, _) => return check(decl, None),
            Plan::DropTable(drop) if catalog.table(&drop.name).is_some() => &drop.name,
            Plan::AlterTable(alter)
                if matches!(
                    alter.action,
                    AlterAction::DropColumn { .. } | AlterAction::RenameColumn { .. }
                ) =>
            {
                &alter.table
            }
            _ => return Ok(()),
        };
        // DROP TABLE removes its own triggers. Only attachments that survive can object.
        next.named_values()
            .try_for_each(|(decl, _)| check(decl, Some(table)))
    }

    /// Stages one declaration, with the entries of each index and the records of each kept
    /// count it makes for the rows already there. Returns the tables as they will be, the names
    /// of the indexes a `DROP COLUMN ... CASCADE` dropped, and what it did to the catalog.
    fn declare(
        plan: &Plan,
        catalog: &Catalog,
        changes: &mut ChangeSet,
        (quota, now, work): (&Quota, i64, &query::Work<'_>),
    ) -> Result<DeclarationResult> {
        let mark = changes.mark();
        let declared = Self::declare_schema(plan, catalog, changes, (quota, now, work))?;
        // A declaration that changes the catalog stages its schema record; a no-op stages none.
        let effect = match (changes.mark() > mark, declared.replaced) {
            (false, _) => CatalogEffect::Unchanged,
            (true, false) => CatalogEffect::Changed,
            (true, true) => CatalogEffect::Replaced,
        };
        for vector in &declared.dropped_vectors {
            let pending = vector::pending_count(changes, vector)?;
            changes.stage_drop(crate::store::Dropped::Vectors(vector.id, pending))?;
        }
        let catalog = declared.catalog;
        // A statement of SQL is judged on its own; the declarations of a write that replaces
        // (`OR REPLACE`, a definition) are judged together when the write commits.
        if let Plan::DeclareNamed(_, sql::ast::IfDeclared::Refuse) = plan {
            schema::check_declared(plan, &catalog)?;
        }
        // What a declaration made is on its own table, which is filled.
        if let Some(table) = schema::subject(plan).and_then(|name| catalog.table(name)) {
            let gateway = Gateway::engine(&catalog, work);
            stage::fill_kept_count(&declared.counts, table, gateway, changes, quota)?;
            let mut made = declared.indexes;
            if let Plan::CreateIndex(_) = plan {
                made.push(table.index_ids[table.meta.indexes.len() - 1]);
            }
            for index in made {
                stage::fill_index(table, index, gateway, changes, quota)?;
            }
            if let Plan::AlterTable(alter) = plan
                && let AlterAction::AddColumn(added) = &alter.action
                && let Some(column) = table.vector(&added.name)
            {
                let passed = |bytes| work.passed(1, bytes);
                vector::fill_default(changes, &catalog, table, column, quota, passed)?;
            }
        }
        work.last_look()?;
        Ok(DeclarationResult {
            catalog,
            dropped: declared.dropped,
            effect,
        })
    }

    /// Checks the schema the rows used and the transaction's own declarations against the
    /// newest declarations with the transaction's own run again over them in order, so a
    /// refusal comes before any old event is deleted for room. When no declaration has been
    /// committed since the transaction began, its own catalog is that catalog already.
    pub(super) fn schema_still_valid(&self, staged: &Staged) -> Result<()> {
        let (view, newest) = self.newest()?;
        staged.check_row_schema(&view)?;
        if staged.declared.is_empty() {
            return Ok(());
        }
        let catalog = match view.schema_commit()? == staged.changes.base().schema_commit()? {
            true => staged.catalog.clone(),
            false => {
                let mut changes = ChangeSet::new(view.clone(), &staged.quota)?;
                let again = staged.declared.iter().map(|d| (&d.plan, d.now, None));
                Self::declare_again(again, newest.clone(), &mut changes, &staged.quota)?
            }
        };
        self.check_declarations(&staged.declared, &catalog, &view, &newest)
    }

    /// Runs declarations again, in order, over `catalog`, staging what they stage in `changes`,
    /// and answers the catalog they make. Each declaration's effect on the catalog is written
    /// where one is named. A refusal of any one refuses them all.
    fn declare_again<'d>(
        declared: impl Iterator<Item = (&'d Plan, i64, Option<&'d mut CatalogEffect>)>,
        mut catalog: Arc<Catalog>,
        changes: &mut ChangeSet,
        quota: &Quota,
    ) -> Result<Arc<Catalog>> {
        // The commit that asks for them has begun: no cancel is looked at.
        let work = query::Work::unlimited(query::Stop::Never);
        for (plan, now, effect) in declared {
            let declared = Self::declare(plan, &catalog, changes, (quota, now, &work))?;
            if let Some(effect) = effect {
                *effect = declared.effect;
            }
            catalog = Arc::new(declared.catalog);
        }
        Ok(catalog)
    }

    /// Lays a transaction over the newest moment when another commit overtook it, that is when
    /// it began before the newest commit. Answers the moment it began at, or `None` when
    /// nothing overtook it.
    ///
    /// - Its rows and row guards stay staged. If a table or an index was declared since it
    ///   began, they were staged against the old declarations, so the commit is refused.
    /// - Its declarations run again over the newest tables, because a table's and an index's
    ///   number come from the newest catalog, and a new index is filled from the newest rows.
    ///   A refusal of that second run refuses the commit.
    /// - Every row it changed or guarded must be as it was when the transaction began. If a
    ///   commit since changed one, the commit is refused as a conflict.
    pub(crate) fn rebase(&self, staged: &mut Staged) -> Result<Option<View>> {
        let (view, tables) = self.newest()?;
        staged.check_row_schema(&view)?;
        let (changes, catalog, declared, quota) = (
            &mut staged.changes,
            &mut staged.catalog,
            &mut staged.declared,
            &staged.quota,
        );
        let mut overtaken = None;
        if changes.commit() != view.commit() {
            // What the declarations staged is taken back, to be staged again below. A rewind
            // leaves the row guards.
            if staged.kind == Staging::Schema {
                changes.rewind(0);
            }
            let before = changes.rebase(view);
            let again = declared
                .iter_mut()
                .map(|d| (&d.plan, d.now, Some(&mut d.effect)));
            *catalog = Self::declare_again(again, tables, changes, quota)?;
            stage::check_provenance(changes, &before, quota)?;
            overtaken = Some(before);
        }
        Ok(overtaken)
    }

    pub(crate) fn set_sql(
        &self,
        at: Setting,
        n: Declared,
        quota: &Quota,
        reader: &query::Reader,
    ) -> Result<QueryResult> {
        let mut held = if at == DiskLimit {
            // Reserve the returned row's maximum possible size before committing.
            let worst = query::row_overhead(query::MEMORY_FIELDS.len())
                + (query::MEMORY_FIELDS.len() as u64) * MAX_U64_DECIMAL_DIGITS
                + query::MEMORY_FIELDS
                    .iter()
                    .map(|f| (size_of::<String>() + f.len()) as u64)
                    .sum::<u64>();
            quota.lease(worst, "materialize_answer")?
        } else {
            quota.lease(0, "query")?
        };
        let result = match self.set_and_delete_old_events(at, n, true)? {
            // The row of the limit committed, from the folder as it committed.
            Some(measured) => {
                let fields = query::MEMORY_FIELDS.map(str::to_owned).to_vec();
                let row = query::disk_row(crate::settings::disk_ceiling(n).bytes(), measured);
                let actual = query::row_overhead(row.len())
                    + row.iter().map(crate::types::heap_bytes).sum::<u64>()
                    + fields
                        .iter()
                        .map(|f| (size_of::<String>() + f.len()) as u64)
                        .sum::<u64>();
                held.shrink(held.bytes().saturating_sub(actual));
                QueryResult::answer(fields, vec![row], held)
            }
            None => QueryResult::affected(0, 0),
        };
        Ok(result.measured(quota, reader))
    }

    pub(crate) fn settings(&self) -> Result<(View, Ceiling)> {
        let view = self.newest()?.0;
        Ok((view, *locked(&self.disk)))
    }

    /// Every setter validates, stages and commits its row; a value takes effect once committed.
    /// The saved events past the log's limits are deleted too: before the commit, or for a
    /// raised disk limit, which may be what gives a full store room, after it. A disk limit that
    /// `answers` gives the bytes of the folder and free on its disk as the commit left them.
    pub(crate) fn set_and_delete_old_events(
        &self,
        at: Setting,
        n: Declared,
        answers: bool,
    ) -> Result<Option<DiskMeasurement>> {
        let (held, (memory_limit, raise)) = self.checked_writing_turn(&|| {
            let current = self.newest()?.0;
            crate::settings::check(at, n, &current.settings()?)?;
            let memory_limit = if at == MemoryLimit {
                let next = memory_ceiling(n, || current.file_bytes())?;
                self.memory_limit_before_commit(next)?;
                Some(next)
            } else {
                None
            };
            let raise = (at == DiskLimit)
                .then(|| crate::settings::disk_ceiling(n))
                .filter(|next| *next > *locked(&self.disk));
            Ok((raise.is_some(), (memory_limit, raise)))
        })?;
        let mut staged = held.begin()?;
        staged.0.memory_limit = memory_limit;
        staged.0.changes.put_setting(at as usize, n)?;
        staged.0.raise = raise;
        let reply = if at == DiskLimit && answers {
            staged.commit_measured()?
        } else {
            staged.commit(CommitKind::User)?;
            None
        };
        if at == crate::settings::MaintenancePollInterval {
            self.interval
                .store(n.number().unwrap_or(at.default()), Relaxed);
        }
        self.signal.wake();
        Ok(reply)
    }

    /// Before the commit of a changed memory limit: refuses a limit this session cannot run
    /// under. It changes nothing.
    fn memory_limit_before_commit(&self, next: Ceiling) -> Result<()> {
        let over = |c: &u64| next.bytes().is_none_or(|l| l > *c);
        if let Some(ceiling) = self.started_under.filter(over) {
            return Err(Error::MemoryLimitAboveOpen {
                limit_bytes: ceiling,
            });
        }
        self.store.count_cache_under(next.bytes())
    }

    /// After the commit of a changed memory limit: puts the committed limit in force.
    pub(super) fn memory_limit_after_commit(&self, next: Ceiling) {
        self.quota.commit_ceiling(next);
    }

    /// After the commit of a changed disk limit: puts the committed limit in force.
    pub(super) fn disk_limit_after_commit(&self, next: Ceiling) {
        self.store.set_disk_ceiling(next);
        *locked(&self.disk) = next;
    }
}
