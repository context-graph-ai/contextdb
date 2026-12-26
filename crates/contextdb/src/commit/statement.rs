//! Runs one SQL statement.

use super::*;

/// A statement's text, the memory its parsing holds, and its normal form.
pub(super) type Text<'t> = (&'t str, Lease, Option<Arc<str>>);

pub(super) type Params = HashMap<String, Value>;

impl OpenTransaction {
    /// Runs one planned statement in the transaction, through the store that began it.
    pub(crate) fn run(
        &mut self,
        open: &OpenStore,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.staged.reader.clone();
        open.run(plan, text, params, &mut self.staged, &reader, generation)
    }
}

impl InSave<'_> {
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

    /// Runs a planned statement inside the firing transaction: the plug-in's `on_query` hears
    /// it, it is staged, and a refusal rewinds it.
    pub(super) fn run_planned(
        &self,
        held: super::Statement<'_>,
        plan: &Plan,
        (sql, parsing, form): (&str, Lease, Option<Arc<str>>),
        params: &HashMap<String, Value>,
    ) -> Result<QueryResult> {
        let open = &held.open;
        open.run_with_query_hooks(sql, || {
            let staged = &mut **self.staged.borrow_mut();
            let mark = staged.changes.mark();
            let generation = held.generation;
            let text = (sql, parsing, form);
            let result = open.run(plan, text, params, staged, self.reader, generation);
            if result.is_err() {
                staged.changes.rewind(mark);
                staged.partitions.forget();
            }
            result
        })
    }
}

impl StagedUnderLock<'_> {
    /// Runs one planned statement through the store whose commit lock this holds.
    pub(crate) fn run(
        &mut self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.staged.reader.clone();
        let open = self.guard.open;
        open.run(plan, text, params, &mut self.staged, &reader, generation)
    }
}

impl OpenStore {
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

    fn run_checked(
        &self,
        plan: &Plan,
        parsed: (&str, Lease),
        params: &HashMap<String, Value>,
        staged: &mut Staged,
        quota: &Quota,
        work: &query::Work<'_>,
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
        self.admit_statement(plan, Some(staged), work)?;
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

    /// Adds the rows the commit read to the handle's total, once.
    pub(super) fn count_rows_read(&self, staged: &Staged) {
        ordered(&self.work_done).rows_read += staged.changes.rows_read.get() - staged.counted;
    }

    /// Checks authority and required host code for a statement before it runs or waits for the
    /// lock. Before taking the lock, check dependencies against the latest declarations. In a
    /// transaction the final declarations are checked together and its own triggers apply.
    pub(crate) fn admit_statement(
        &self,
        plan: &Plan,
        staged: Option<&Staged>,
        work: &query::Work<'_>,
    ) -> Result<()> {
        admin(work.reader, plan.admin_only())?;
        if let Plan::DeclareNamed(decl, _) = plan {
            self.triggers.require_callback(decl)?;
        }
        let newest;
        let (catalog, view) = match staged {
            Some(stage) => (&stage.catalog, None),
            None => {
                newest = self.last_committed_state()?;
                (&newest.catalog, Some(&newest.view))
            }
        };
        query::check_write_grant_table(plan, catalog, work.reader)?;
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
