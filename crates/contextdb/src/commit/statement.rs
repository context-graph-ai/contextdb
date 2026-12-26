//! The life of one SQL statement, from its text to its answer. It comes in by one of five ways,
//! and the caller chooses, by what it calls. A read session only reads, and runs nothing of this
//! file.

use super::*;

/// A statement's text, the memory its parsing holds, and its normal form.
pub(crate) type Text<'t> = (&'t str, Lease, Option<Arc<str>>);

pub(crate) type Params = HashMap<String, Value>;

// ==== BEGIN .. COMMIT

/// Runs one statement of an open transaction. Refused, only this statement is undone.
pub(crate) fn execute_in_transaction(
    open: &OpenStore,
    transaction: &RefCell<OpenTransaction>,
    sql: &str,
    params: &Params,
    (reader, generation): (&query::Reader, u64),
) -> Result<QueryResult> {
    let mut effect = None;
    let result = open.run_with_query_hooks(sql, || {
        let (plan, parsing, form) = open.plans().planned(sql, &open.quota)?;
        effect = Some(plan.effect());
        let _stage = crate::memory::Place::<0>::take();
        let staged = &mut transaction.borrow_mut().staged;
        open.run_or_undo(
            &plan,
            (sql, parsing, form),
            params,
            staged,
            (reader, generation),
        )
    });
    match effect {
        Some(Effect::Reads) => {
            let _stage = crate::memory::Place::<0>::take();
            query::handed(result, Some(transaction.borrow().changes.base()))
        }
        Some(_) => result.inspect_err(|error| open.note_denial(reader, error)),
        None => result,
    }
}

// ==== One statement, in its own transaction

/// Runs one statement in its own transaction. What it changed is on the disk when this returns
/// without an error. The caller hands in what only the layers above this one can do.
pub(crate) fn execute_in_own_transaction(
    open: &OpenStore,
    sql: &str,
    params: &Params,
    (reader, generation): (&query::Reader, u64),
    erase: impl FnOnce(&mut StagedUnderLock<'_>, &Plan, Text<'_>) -> Result<QueryResult>,
    after_purge: impl FnOnce() -> Result<()>,
    change_admin: impl FnOnce(&Plan) -> Result<QueryResult>,
) -> Result<QueryResult> {
    let (mut seen, mut writes) = (None, false);
    let result = open.run_with_query_hooks(sql, || {
        let (plan, mut parsing, form) = open.plans().planned(sql, &open.quota)?;
        writes = plan.effect() != Effect::Reads;
        match plan.effect() {
            // It sees the last committed state, and takes no lock.
            Effect::Reads => {
                let mut staged = Staged::on_last_committed_state(open)?;
                // The answer is checked against the view the statement read.
                seen = Some(staged.changes.base().clone());
                let text = (sql, parsing, form);
                open.run_without_undo(&plan, text, params, &mut staged, (reader, generation))
            }
            // A commit of its own, in settings.rs.
            Effect::Sets(at, n) => {
                let quota = open.quota.for_statement();
                let counted = (reader, &quota);
                open.with_work_recorded(form.as_deref(), generation, counted, |work| {
                    let result = (|| {
                        parsing.grow(sql::planning(sql))?;
                        open.check_may_run_on_its_own(&plan, work)?;
                        quota.reset_peak(open.quota.used());
                        drop(parsing);
                        open.set_sql(at, n, &quota)
                    })();
                    (result, 0)
                })
            }
            // VACUUM, or an administrator's change of a sink, a schedule or the store's id.
            Effect::Bookkeeps => change_admin(&plan),
            Effect::Declares | Effect::WritesRows => {
                let text = (sql, parsing, form);
                let stage = |staged: &mut StagedUnderLock<'_>| match &plan {
                    Plan::Delete(_) | Plan::Purge(_) => erase(staged, &plan, text),
                    _ => staged.run_without_undo(&plan, text, params, generation),
                };
                let by = (reader, generation);
                transaction::run_in_own_transaction(open, &plan, sql, by, stage, after_purge)
            }
        }
    });
    query::handed(result, seen.as_ref()).inspect_err(|error| {
        if writes {
            open.note_denial(reader, error);
        }
    })
}

impl InSave<'_> {
    // ==== The Rust code of a trigger or a schedule

    /// Runs one SQL statement inside the firing transaction, as [`crate::Transaction::execute`]
    /// runs one. To refuse the save, return an error from the code.
    ///
    /// # Errors
    ///
    /// The statement's own refusals, and [`crate::Error::CallbackReentry`] for a `SET` or a
    /// `DROP TRIGGER`.
    pub fn execute(&self, sql: &str, params: &HashMap<String, Value>) -> Result<QueryResult> {
        let held = self.store()?;
        let open = &held.open;
        let (plan, parsing, form) = open.plans().planned(sql, &open.quota)?;
        let refused = plan
            .admin_only()
            .filter(|n| n.starts_with("SET ") || *n == "DROP TRIGGER");
        if let Some(operation) = refused {
            return Err(Error::CallbackReentry {
                operation: operation.into(),
            });
        }
        self.run_planned(held, &plan, (sql, parsing, form), params)
    }

    // ==== The SQL function of a trigger

    /// Runs a planned statement inside the firing transaction: the plug-in's `on_query` hears
    /// it, it is staged, and a refusal undoes only it.
    pub(super) fn run_planned(
        &self,
        held: super::Statement<'_>,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
    ) -> Result<QueryResult> {
        held.open.run_with_query_hooks(text.0, || {
            let staged = &mut **self.staged.borrow_mut();
            let by = (self.reader, held.generation);
            held.open.run_or_undo(plan, text, params, staged, by)
        })
    }
}

impl StagedUnderLock<'_> {
    // ==== The SQL function of a sink. A statement in its own transaction runs through here too

    /// Runs one planned statement through the store whose commit lock this holds.
    pub(crate) fn run_without_undo(
        &mut self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let (open, staged) = (self.guard.open, &mut self.staged);
        let reader = staged.reader.clone();
        open.run_without_undo(plan, text, params, staged, (&reader, generation))
    }
}

// ==== The common part: every way in goes on here

impl OpenStore {
    /// Runs one statement beside work that is staged already. Refused, only this statement is
    /// undone.
    pub(super) fn run_or_undo(
        &self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        staged: &mut Staged,
        by: (&query::Reader, u64),
    ) -> Result<QueryResult> {
        let mark = staged.changes.mark();
        let result = self.run_without_undo(plan, text, params, staged, by);
        if result.is_err() {
            staged.changes.rewind(mark);
            staged.partitions.forget();
        }
        result
    }

    /// Runs one statement and counts the rows it read. Refused, a part of it may stay staged: the
    /// caller undoes it, or rolls the whole transaction back.
    pub(super) fn run_without_undo(
        &self,
        plan: &Plan,
        (text, parsing, form): Text<'_>,
        params: &Params,
        staged: &mut Staged,
        (reader, generation): (&query::Reader, u64),
    ) -> Result<QueryResult> {
        let quota = match plan.effect() {
            Effect::Reads => self.quota.for_statement(),
            _ => staged.quota.clone(),
        };
        self.with_work_recorded(form.as_deref(), generation, (reader, &quota), |work| {
            let before = staged.changes.rows_read.get();
            let result = self.run_checked(plan, (text, parsing), params, staged, &quota, work);
            staged.changes.end_statement();
            let delta = staged.changes.rows_read.get() - before;
            staged.counted += delta;
            (result, delta)
        })
    }

    /// Checks the statement against what is staged, then runs it as its kind asks.
    fn run_checked(
        &self,
        plan: &Plan,
        parsed: (&str, Lease),
        params: &Params,
        staged: &mut Staged,
        quota: &Quota,
        work: &query::Work<'_>,
    ) -> Result<QueryResult> {
        let beside_others = staged.source == CommitSource::User || self.triggers.firing_here();
        if let Some(statement) = plan.runs_alone().filter(|_| beside_others) {
            return Err(Error::RequiresStandaloneExecution { statement });
        }
        let (text, mut parsing) = parsed;
        let parse_bytes = parsing.bytes();
        parsing.grow(sql::planning(text))?;
        // One time for the whole statement.
        let now = system::now_millis(&*self.clock);
        self.check_against_staged(plan, staged, work)?;
        if !matches!(plan.effect(), Effect::Reads) {
            staged
                .quota
                .reset_peak(self.quota.used().saturating_sub(staged.quota.used()));
        }
        match plan.effect() {
            Effect::Declares => {
                // Standalone statements and definitions notified the host before taking the
                // commit lock. A transaction or callback first has to admit this statement above.
                if staged.source == CommitSource::User || self.triggers.firing_here() {
                    self.call_plug_in(|plugin| plugin.on_ddl(text))?;
                }
                let mut plan = plan.clone();
                schema::fill_in_table_of_drop_index(&mut plan, &staged.catalog)?;
                let declared = Self::declare(
                    &plan,
                    &staged.catalog,
                    &mut staged.changes,
                    (&staged.quota, now, work),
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
                    None => Ok(QueryResult::affected(0)),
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
                    self.end_part(changes, catalog, &staged.quota, &mut passes.borrow_mut())
                };
                // A callback's statement is staged in memory, over the rows its commit wrote.
                let part: stage::Part = &part;
                let given = stage::Given {
                    part: (!self.triggers.firing_here()).then_some(part),
                    params,
                    gateway: work.gateway(catalog),
                    quota: &staged.quota,
                    kept: &kept,
                    now,
                    number: staged.number,
                };
                let applied = stage::apply(plan, &given, changes, partitions);
                if applied.is_ok() && !changes.is_empty() {
                    staged.kind = Staging::Rows;
                }
                applied.map(QueryResult::affected)
            }
            Effect::Bookkeeps => unreachable!("bookkeeping runs outside a staged statement"),
            Effect::Reads => {
                let settings = || self.settings();
                let connected = |sink: &crate::types::SinkDecl| self.deliveries.connected(sink);
                let reports = query::Reports {
                    statements: Some(&self.statements),
                    verify: self.verify,
                    connected: Some(&connected),
                    status_mode: crate::types::StatusMode::Live {
                        opened_without_code: self.triggers.without_code,
                    },
                    settings: Some(&settings),
                    limits: None,
                };
                let (catalog, changes) = (&staged.catalog, &staged.changes);
                let charge = (parsing.bytes(), parse_bytes);
                query::run(
                    plan,
                    params,
                    work.gateway(catalog),
                    changes,
                    quota,
                    &reports,
                    (now, charge),
                )
            }
            // A setting is not part of the transaction: it takes hold once its own commit has
            // succeeded, and a rollback does not undo it. A disk limit answers with its row.
            Effect::Sets(at, n) => {
                drop(parsing);
                self.set_sql(at, n, quota)
            }
        }
    }

    /// Runs a statement of the writer under no read limit, its peak that of `quota`, and adds
    /// its run and what it cost to the record.
    pub(crate) fn with_work_recorded(
        &self,
        form: Option<&str>,
        generation: u64,
        (reader, quota): (&query::Reader, &Quota),
        run: impl FnOnce(&query::Work) -> (Result<QueryResult>, u64),
    ) -> Result<QueryResult> {
        let work = query::Work::unlimited(reader, self.stop(generation));
        work.breaker.look(None)?;
        let (result, rows_read) = run(&work);
        let (result, cost) = work.finish(result, quota);
        let [.., compared] = cost.counts();
        let affected = result.as_ref().map_or(0, QueryResult::rows_affected);
        self.statements.ran(form, cost, affected);
        let mut done = ordered(&self.work_done);
        done.rows_read += rows_read;
        done.vectors_compared += compared;
        result
    }

    /// May it run, as the tables are now? Asked before the commit lock is taken, and once more
    /// under it.
    pub(super) fn check_may_run_on_its_own(
        &self,
        plan: &Plan,
        work: &query::Work<'_>,
    ) -> Result<()> {
        self.check_rights_and_code(plan, work)?;
        let CommittedState { view, catalog } = &self.last_committed_state()?;
        query::check_write_grant_table(plan, catalog, work.reader)?;
        schema::check_statement_dependencies(plan, catalog, &self.quota)?;
        self.check_sink_kind(view, catalog, plan, None)?;
        if plan.effect() == Effect::Declares {
            self.rehearse_declaration(plan, (catalog, view), work)?;
        }
        self.triggers.admit(catalog, plan)
    }

    /// May it run beside what is staged? Whether its declarations fit together is asked at the
    /// commit.
    fn check_against_staged(
        &self,
        plan: &Plan,
        staged: &Staged,
        work: &query::Work<'_>,
    ) -> Result<()> {
        self.check_rights_and_code(plan, work)?;
        query::check_write_grant_table(plan, &staged.catalog, work.reader)?;
        if matches!(
            (staged.kind, plan.effect()),
            (Staging::Schema, Effect::WritesRows) | (Staging::Rows, Effect::Declares)
        ) {
            return Err(Error::MixedSchemaAndRowWrite);
        }
        self.triggers.admit(&staged.catalog, plan)
    }

    fn check_rights_and_code(&self, plan: &Plan, work: &query::Work<'_>) -> Result<()> {
        admin(work.reader, plan.admin_only())?;
        match plan {
            Plan::DeclareNamed(declared, _) => self.triggers.require_callback(declared),
            _ => Ok(()),
        }
    }

    /// Adds the rows the commit read to the handle's total, once.
    pub(super) fn count_rows_read(&self, staged: &Staged) {
        ordered(&self.work_done).rows_read += staged.changes.rows_read.get() - staged.counted;
    }

    /// How often the running statements were cancelled.
    pub(crate) fn cancels_so_far(&self) -> u64 {
        self.cancels_so_far.load(Relaxed)
    }

    /// Cancels every statement that runs now.
    pub(crate) fn cancel_statements(&self) {
        self.trigger_cancels.fetch_add(1, Relaxed);
        self.cancels_so_far.fetch_add(1, Relaxed);
    }

    pub(super) fn statement_cancels(&self) -> &std::sync::atomic::AtomicU64 {
        if self.triggers.firing_here() {
            &self.trigger_cancels
        } else {
            &self.cancels_so_far
        }
    }

    /// What stops a statement that began when the count of cancels was `generation`.
    pub(crate) fn stop(&self, generation: u64) -> query::Stop<'_> {
        query::Stop::Cancel(self.statement_cancels(), generation)
    }

    /// What stops a job.
    pub(crate) fn closing(&self) -> query::Stop<'_> {
        query::Stop::Closing(&self.maintenance_signal, self.path())
    }
}
