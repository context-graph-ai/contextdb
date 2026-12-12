//! What an open store does for its handles.

use super::*;
use crate::settings::{Declared, MemoryLimit, Setting, StatementStatisticsLimit};

impl Staged {
    /// Keeps a declaration, with `catalog` the tables after it, once its answer, the indexes it
    /// `dropped`, is made: a refusal of the answer leaves the kind, the tables and the
    /// declarations to run again as they were.
    pub(crate) fn keep_declaration(
        &mut self,
        catalog: Catalog,
        dropped: Vec<String>,
        kept: (Plan, Box<str>, Lease, i64),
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

/// Hard representation bound: `u64::MAX` takes at most 20 ASCII decimal digits.
const MAX_U64_DECIMAL_DIGITS: u64 = 20;
/// The pages kept free for a write at a disk limit: a measured allowance for one commit and its
/// event, which take 5 pages typically and 8 at the most.
const ROOM_PAGES: u64 = 8;
const GAVE_WAY: &str = "the oldest saved events gave way for the room it missed; run it again";

/// What reclaiming saved events' pages for a write found: the bytes used and the limit when the
/// write must wait for room, and whether any event was retired.
struct Reclaimed {
    room: Option<(u64, u64)>,
    retired: bool,
}

impl Open {
    pub(crate) fn cancels(&self, add: u64) -> u64 {
        self.cancelled.fetch_add(add, Relaxed)
    }
    /// A view of the newest commit and the tables declared as of it.
    pub(crate) fn newest(&self) -> Result<(View, Arc<Catalog>)> {
        self.store.valid()?;
        locked(&self.newest).newest(&self.store, &self.quota)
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
            audit: (Default::default(), quota.lease(0, "trigger audit")?),
            quota,
            number: TxId(0),
            source: CommitSource::AutoCommit,
            counted: 0,
            reader: query::Reader::admin(),
            memory_limit: None,
            raise: None,
        })
    }

    /// Starts every host-write transaction through the same number allocator. A writer at the
    /// disk limit wakes maintenance and, after each cycle, retakes the turn and looks for room
    /// again; it waits for another cycle only when that one moved what frees room.
    pub(crate) fn writing_turn(&self) -> Result<turn::Held<'_>> {
        let mut waited = false;
        loop {
            let held = self.turn()?;
            let Some((current_bytes, limit_bytes)) = self.reclaim_event_pages(&held)?.room else {
                self.drain_events_to_cap(&held, u64::MAX)?;
                return Ok(held);
            };
            let refused = |hint| Error::DiskLimitExceeded {
                operation: "write",
                current_bytes,
                limit_bytes,
                hint,
            };
            let r = locked(&self.last_cycle).clone().unwrap_or_default();
            let n = |field: Option<u64>| field.unwrap_or(0);
            let stuck = || {
                refused(match r {
                    _ if self.store.readers_hold() => crate::store::READERS,
                    _ if r.memory_refused == Some(true) => {
                        "maintenance was refused memory and could free no space; raise the memory limit"
                    }
                    _ => "nothing is left to give back; raise the disk limit or remove data",
                })
            };
            if self.maintenance == Maintenance::Caller {
                let finding = |_| refused("free space is being found; run maintenance");
                return Err(self.store.recovery_state()?.0.map_or_else(stuck, finding));
            }
            if waited
                && r.recovery_advanced != Some(true)
                && r.removal_advanced != Some(true)
                && r.compaction_advanced != Some(true)
                && n(r.removed_records) + n(r.expired_rows) == 0
            {
                return Err(stuck());
            }
            let generation = self.signal.generation();
            drop(held);
            self.signal.wake();
            if !self.signal.wait_progress(generation) {
                return Err(stuck());
            }
            waited = true;
        }
    }

    pub(crate) fn transaction_stage(&self, reader: &query::Reader) -> Result<turn::Draft> {
        let mut staged = self.begin()?;
        (staged.number, staged.source) = (self.number(), CommitSource::User);
        staged.reader = reader.clone();
        Ok(turn::Draft(
            self.this.clone(),
            staged,
            self.transactions.clone(),
        ))
    }

    /// Keeps the saved events within `EVENT_LOG_MAX` before a write under the turn: retires the
    /// oldest in commits of their own, `RETIRE_BATCH_KEYS` at a time, none newer than `last`.
    pub(crate) fn drain_events_to_cap(&self, held: &turn::Held<'_>, last: u64) -> Result<()> {
        while self.retire_batch(held, crate::store::EVENT_LOG_MAX, last)? {}
        Ok(())
    }

    /// Commits the retirement of the oldest saved events, `RETIRE_BATCH_KEYS` at most, until
    /// those kept take `keep` bytes, in a commit of its own synced so the next write takes the
    /// pages it freed; false when they take no more than `keep` or none up to `last` is left. At
    /// the disk limit a write may leave fewer pages free than a whole batch's commit needs, so a
    /// batch refused for room is tried again at half its keys, down to one.
    fn retire_batch(&self, _held: &turn::Held<'_>, keep: u64, last: u64) -> Result<bool> {
        let (view, catalog) = self.newest()?;
        if view.saved_events()?.2 <= keep {
            return Ok(false);
        }
        let mut keys = crate::store::RETIRE_BATCH_KEYS;
        let commit = loop {
            let mut changes = ChangeSet::new(view.clone(), &self.quota)?;
            if !changes.stage_event_retirement(keep, keys, last)? {
                return Ok(false);
            }
            match self.store.commit(&mut changes) {
                Err(Error::DiskLimitExceeded { .. }) if keys > 1 => keys /= 2,
                done => break done?,
            }
        };
        self.adopt(commit, catalog, Default::default());
        Ok(true)
    }

    /// Keeps room for a write at a disk limit, under the turn: while fewer pages are free than
    /// `ROOM_PAGES` or what the store's own refusal showed is owed, retires the oldest saved
    /// events a batch at a time, until no event is left or a reader holds what they free. What
    /// was owed is paid once that room is reached or no event is left.
    fn reclaim_event_pages(&self, held: &turn::Held<'_>) -> Result<Reclaimed> {
        let (need, mut retired) = (self.owed.load(Relaxed).max(ROOM_PAGES), false);
        loop {
            let (room, short) = self.store.recovery_wait(need)?;
            if short && self.store.readers_hold() {
                return Ok(Reclaimed { room, retired });
            }
            if !short || !self.retire_batch(held, 0, u64::MAX)? {
                self.owed.store(0, Relaxed);
                return Ok(Reclaimed { room, retired });
            }
            retired = true;
        }
    }

    /// Gives a write the store refused for room the pages it missed, once its set is gone: they
    /// are owed, and the oldest saved events give way for them at once. A hook's, a reader's, a
    /// raise's or a never-fitting refusal owes nothing.
    pub(crate) fn reclaim_after_refusal(
        &self,
        held: &turn::Held<'_>,
        short: u64,
        mut error: Error,
    ) -> Result<Error> {
        if let Error::DiskLimitExceeded { hint, .. } = &mut error
            && short > 0
            && ![crate::store::READERS, turn::RAISE_REFUSED].contains(hint)
        {
            self.owed.fetch_max(ROOM_PAGES + short, Relaxed);
            if self.reclaim_event_pages(held)?.retired {
                *hint = GAVE_WAY;
            }
        }
        Ok(error)
    }

    /// The next transaction's number: one past every number given out and every commit.
    pub(crate) fn number(&self) -> TxId {
        let mut last = locked(&self.numbered);
        *last += 1;
        TxId(*last)
    }

    /// Runs one planned statement inside a transaction. A refusal may leave part of the
    /// statement staged: the caller rewinds the change set or drops it.
    pub(crate) fn run(
        &self,
        plan: Plan,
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
        let limits = crate::query::ReadLimits::unlimited();
        let mut counted =
            query::Work::new(&limits, &*self.clock, &self.cancelled, (None, self.verify))
                .since(generation);
        counted.checkpoint(false)?;
        counted.statements = Some(&self.statements);
        let (result, rows_read) = run(&counted);
        let affected = result.as_ref().map_or(0, QueryResult::rows_affected);
        self.statements.ran(form, &counted, affected);
        let mut work = locked(&self.work);
        work.rows_read += rows_read;
        work.vectors_compared += counted.evaluations.get();
        result
    }

    fn statement(
        &self,
        mut plan: Plan,
        parsed: (&str, Lease),
        params: &HashMap<String, Value>,
        staged: &mut Staged,
        reader: &query::Reader,
        counted: &query::Work<'_>,
    ) -> Result<QueryResult> {
        if matches!(plan, Plan::Purge(_)) {
            return Err(Error::PurgeRequiresStandaloneExecution);
        }
        let (text, mut parsing) = parsed;
        let parse_bytes = parsing.bytes();
        parsing.grow(sql::planning(text))?;
        // One time for the whole statement.
        let now = system::now_millis(&*self.clock);
        admin(reader, plan.admin_only())?;
        if !matches!(plan.effect(), Effect::Reads) {
            staged
                .quota
                .reset_peak(self.quota.used().saturating_sub(staged.quota.used()));
        }
        let result = match plan.effect() {
            Effect::Declares => {
                if staged.kind == Staging::Rows {
                    return Err(Error::MixedSchemaAndRowWrite);
                }
                if let Plan::DeclareEvent(event) = &plan {
                    self.triggers.declares(event)?;
                }
                schema::named(&mut plan, &staged.catalog)?;
                let (catalog, dropped) = Self::declare(
                    &plan,
                    &staged.catalog,
                    &mut staged.changes,
                    &staged.quota,
                    now,
                )?;
                let kept = (plan.clone(), text.into(), parsing, now);
                match staged.keep_declaration(catalog, dropped, kept)? {
                    None => Ok(QueryResult::affected(0, 0).measured(&staged.quota, reader)),
                    Some((rows, held)) => {
                        let columns = vec!["dropped_indexes".to_owned()];
                        Ok(QueryResult::answer(columns, rows, held))
                    }
                }
            }
            Effect::WritesRows => {
                if staged.kind == Staging::Schema {
                    return Err(Error::MixedSchemaAndRowWrite);
                }
                let (catalog, changes) = (&staged.catalog, &mut staged.changes);
                let partitions = &mut staged.partitions;
                let kept = query::Kept::new(staged.quota.peak_lease("expression evaluation")?);
                let passes = std::cell::RefCell::new(&mut staged.passes);
                let part = |changes: &mut ChangeSet| {
                    self.part(changes, catalog, &staged.quota, &mut passes.borrow_mut())
                };
                // A callback's statement is staged in memory, over the rows its commit wrote.
                let part: stage::Part = &part;
                let admit = |catalog: &Catalog, table: &str| self.triggers.admit(catalog, table);
                let given = stage::Given {
                    part: (!self.triggers.firing_here()).then_some(part),
                    params,
                    catalog,
                    quota: &staged.quota,
                    kept: &kept,
                    reader,
                    now,
                    number: staged.number,
                    examined: Some((&counted.examined, Some(counted))),
                    absent: self.triggers.without_code.then_some(&admit),
                };
                let applied = stage::apply(&plan, &given, changes, partitions);
                if applied.is_ok() && !changes.is_empty() {
                    staged.kind = Staging::Rows;
                }
                applied
                    .map(|rows| QueryResult::affected(rows, counted.examined.get()))
                    .map(|done| done.evaluated(counted.evaluations.get()))
            }
            Effect::Reads => {
                let settings = || self.settings();
                let (catalog, changes) = (&staged.catalog, &staged.changes);
                let charge = (parsing.bytes(), parse_bytes);
                query::run(
                    &plan,
                    params,
                    catalog,
                    changes,
                    reader,
                    &self.quota,
                    (now, Some(counted), Some(&self.figures(&settings)), charge),
                )
            }
            // A setting is not part of the transaction: it takes hold once its own commit has
            // succeeded, and a rollback does not undo it. A disk limit answers with its row.
            Effect::Sets(at, n) => {
                drop(plan);
                drop(parsing);
                let mut held = if at == DiskLimit {
                    // Reserve the returned row's maximum possible size before committing.
                    let worst = query::row_overhead(query::MEMORY_FIELDS.len())
                        + (query::MEMORY_FIELDS.len() as u64) * MAX_U64_DECIMAL_DIGITS
                        + query::MEMORY_FIELDS
                            .iter()
                            .map(|f| (size_of::<String>() + f.len()) as u64)
                            .sum::<u64>();
                    staged.quota.lease(worst, "materialize_answer")?
                } else {
                    staged.quota.lease(0, "query")?
                };
                let result = match self.set(at, n, true)? {
                    // The row of the limit committed, from the folder as it committed.
                    Some(measured) => {
                        let fields = query::MEMORY_FIELDS.map(str::to_owned).to_vec();
                        let row =
                            query::disk_row(crate::settings::disk_ceiling(n).bytes(), measured);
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
                return Ok(result.measured(&staged.quota, reader));
            }
        };
        result.map(|result| match plan.effect() {
            Effect::Reads => result,
            _ => result.measured(&staged.quota, reader),
        })
    }

    /// Stages one declaration, with the entries of each index and the records of each kept
    /// count it makes for the rows already there. Returns the tables as they will be, and the
    /// names of the indexes a `DROP COLUMN ... CASCADE` dropped.
    fn declare(
        plan: &Plan,
        catalog: &Catalog,
        changes: &mut ChangeSet,
        quota: &Quota,
        now: i64,
    ) -> Result<(Catalog, Vec<String>)> {
        let declared = schema::declare(plan, catalog, changes, now, quota)?;
        for vector in &declared.dropped_vectors {
            let pending = vector::pending_count(changes, vector)?;
            changes.stage_drop(crate::store::Dropped::Vectors(vector.id, pending))?;
        }
        let mut catalog = declared.catalog;
        catalog.fit()?;
        // What a declaration made is on its own table, which is filled.
        if let Some(table) = schema::subject(plan).and_then(|name| catalog.table(name)) {
            stage::fill_kept_count(&declared.counts, table, &catalog, changes, quota)?;
            let mut made = declared.indexes;
            if let Plan::CreateIndex(_) = plan {
                made.push(table.index_ids[table.meta.indexes.len() - 1]);
            }
            for index in made {
                stage::fill_index(table, index, &catalog, changes, quota)?;
            }
        }
        Ok((catalog, declared.dropped))
    }

    /// The one commit function: everything that changes the store is written here, one commit
    /// at a time. `_held` is the commit lock.
    ///
    /// A transaction that began before the newest commit was overtaken. One that declared runs
    /// its declarations again over the newest moment, because a table's and an index's number
    /// are counted on from the catalog and a new index is filled from the rows that are there;
    /// a refusal of that second run is the commit's refusal. One that wrote rows is laid over
    /// the newest moment and `write` checks its rows against it. Every row guard it took is
    /// checked there too, whatever else it staged. Then the vector part stages
    /// what the rows mean for it, so a row and its place in a search commit together. The
    /// commit carries the transaction's number, or the next after the newest commit when that
    /// is higher.
    pub(crate) fn rebase(&self, staged: &mut Staged) -> Result<Option<View>> {
        let (changes, catalog, declared, quota) = (
            &mut staged.changes,
            &mut staged.catalog,
            &staged.declared,
            &staged.quota,
        );
        let (view, tables) = self.newest()?;
        let mut overtaken = None;
        if changes.commit() != view.commit() {
            // What the declarations staged is taken back, to be staged again below. A rewind
            // leaves the row guards.
            if staged.kind == Staging::Schema {
                changes.rewind(0);
            }
            let before = changes.rebase(view);
            // The rows were staged with the index entries of the tables as they were declared
            // then, and a guard holds the cells of its row as they lay then; an index or a
            // column declared since would leave either wrong.
            if !(changes.is_empty() && changes.guards().is_empty())
                && before.schema_commit()? != changes.base().schema_commit()?
            {
                return Err(Error::SchemaInvalid {
                    reason: "a table or an index was declared while this transaction was \
                             open, so nothing of it was committed; run it again"
                        .to_owned(),
                });
            }
            *catalog = tables;
            for (plan, _text, _held, now) in declared {
                *catalog = Arc::new(Self::declare(plan, catalog, changes, quota, *now)?.0);
            }
            stage::check_provenance(changes, &before, quota)?;
            overtaken = Some(before);
        }
        Ok(overtaken)
    }

    /// What this handle tells a `SHOW` of itself, its settings read by `settings` when asked.
    pub(crate) fn figures<'a>(
        &self,
        settings: &'a dyn Fn() -> Result<(View, Ceiling)>,
    ) -> query::Figures<'a> {
        query::Figures {
            settings,
            maintenance: self.maintenance,
        }
    }

    pub(crate) fn settings(&self) -> Result<(View, Ceiling)> {
        let view = self.newest()?.0;
        Ok((view, *locked(&self.disk)))
    }

    /// Every setter validates, stages and commits its row; a value takes effect once committed.
    /// A disk limit that `answers` gives the bytes of the folder and free on its disk as the
    /// commit left them.
    pub(crate) fn set(
        &self,
        at: Setting,
        n: Declared,
        answers: bool,
    ) -> Result<Option<(u64, u64)>> {
        let held = self.turn()?;
        // A raise, which may be what gives a full store room, drains a backlog once saved; any
        // other setting, a lower disk limit too, drains it before it commits.
        let raise = (at == DiskLimit)
            .then(|| crate::settings::disk_ceiling(n))
            .filter(|next| *next > *locked(&self.disk));
        if raise.is_none() {
            self.drain_events_to_cap(&held, u64::MAX)?;
            self.reclaim_event_pages(&held)?;
        }
        let mut staged = held.begin()?;
        crate::settings::check(
            at,
            n,
            &crate::settings::load(|at| staged.changes.setting(at))?,
        )?;
        if at == MemoryLimit {
            let next = memory_ceiling(n, || staged.changes.base().file_bytes())?;
            self.memory_limit_before_commit(next)?;
            staged.1.memory_limit = Some(next);
        }
        staged.1.changes.put_setting(at as usize, n)?;
        staged.1.raise = raise;
        let reply = if at == DiskLimit && answers {
            staged.commit_measured()?
        } else {
            staged.commit(CommitKind::User)?;
            None
        };
        if at == StatementStatisticsLimit {
            self.statements.set_limit(match n {
                Declared::Value(kept) => kept,
                Declared::Default => StatementStatisticsLimit.default(),
                Declared::Unlimited => 0,
            });
        }
        self.signal.wake();
        Ok(reply)
    }

    /// Before the commit of a changed memory limit: refuses a limit this session cannot run
    /// under. It changes nothing.
    fn memory_limit_before_commit(&self, next: Ceiling) -> Result<()> {
        let over = |c: &u64| next.bytes().is_none_or(|l| l > *c);
        if let Some(ceiling) = self.started_under.filter(over) {
            let refused = format!(
                "SET MEMORY_LIMIT is above the {ceiling}-byte limit this session was opened with"
            );
            return Err(Error::PlanError(refused));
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
