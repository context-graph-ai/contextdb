//! Host code and functions: what a write's triggers run inside its own transaction. A trigger
//! that runs a function needs no code from the program that opened the store.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use super::{OpenStore, Staged};
use crate::events::triggers_on;
use crate::memory::{Lease, Quota};
use crate::query::{QueryResult, Reader};
use crate::schema::{Catalog, Function, Table};
use crate::settings::{CascadeDepthLimit, Setting};
use crate::sql::Plan;
use crate::sql::ast::NamedDeclaration;
use crate::store::{Key, Read, StagedValues, TableId, TriggerRow};
use crate::system::{locked, ordered};
use crate::types::{
    Damage, Error, Result, RowOperation, ScheduleDecl, ScheduleKind, TriggerContext, TriggerType,
    Value, excerpt, heap_bytes,
};

pub(crate) type TriggerCode = dyn Fn(&InSave<'_>, &TriggerContext) -> Result<()> + Send + Sync;
pub(crate) type ScheduleCode = dyn Fn(&InSave<'_>) -> Result<()> + Send + Sync;
/// A callback on the stack: the thread it runs on, and its name.
type ActiveCallback = (ThreadId, String);

/// The code a store's triggers and schedules run, named at open: a trigger's by the trigger, a
/// schedule's by its callback name. `without` opens with none of it.
#[derive(Clone, Default)]
pub(crate) struct Code {
    pub(crate) triggers: BTreeMap<String, Arc<TriggerCode>>,
    pub(crate) schedules: BTreeMap<String, Arc<ScheduleCode>>,
    pub(crate) without: bool,
}

pub(crate) struct Triggers {
    code: Code,
    _held: Lease,
    /// Opened without code: schedules are paused and a write to a table whose triggers have no
    /// code is refused when its statement is admitted.
    pub(crate) without_code: bool,
    /// The trigger firing now and its thread.
    firing: Mutex<Option<ActiveCallback>>,
}

impl Triggers {
    /// The code given at open, charged before any definitions are staged.
    pub(super) fn new(quota: &Quota, code: Code) -> Result<Self> {
        let triggers = code
            .triggers
            .iter()
            .map(|(n, c)| n.len() + size_of_val(&**c));
        let schedules = code
            .schedules
            .iter()
            .map(|(n, c)| n.len() + size_of_val(&**c));
        let bytes = triggers.chain(schedules).map(|b| b + 160).sum::<usize>();
        Ok(Self {
            _held: quota.lease(bytes as u64, "trigger and schedule code")?,
            without_code: code.without,
            code,
            firing: Mutex::new(None),
        })
    }

    /// Check the triggers and schedules that will remain after the open's definitions.
    pub(super) fn check_callbacks(&self, catalog: &Catalog) -> Result<()> {
        if !self.without_code {
            for (event, _) in catalog.named_values() {
                self.require_callback(event)?;
            }
        }
        Ok(())
    }

    /// Checks the Rust code needed to declare a trigger or callback schedule.
    /// SQL triggers and event schedules require no registration.
    pub(crate) fn require_callback(&self, declared: &NamedDeclaration) -> Result<()> {
        match declared {
            NamedDeclaration::Trigger(trigger) if trigger.trigger_type == TriggerType::Callback => {
                self.trigger_callback(&trigger.name).map(|_| ())
            }
            NamedDeclaration::Schedule(ScheduleDecl {
                name,
                kind: ScheduleKind::Callback { name: code, .. },
                ..
            }) if !self.code.schedules.contains_key(code) => Err(Error::CallbackMissing {
                declaration: excerpt(name),
                code: excerpt(code),
            }),
            _ => Ok(()),
        }
    }

    /// Refuses a write to `table`, as the statement is admitted, while one of its triggers
    /// that run Rust code has no code in this open. A trigger that runs a function needs no
    /// code given at open and is not asked.
    pub(crate) fn admit(&self, catalog: &Catalog, table: &str) -> Result<()> {
        let Some(table) = catalog.table(table) else {
            return Ok(());
        };
        catalog
            .on(table.id, crate::types::Kind::Trigger)
            .try_for_each(|(event, _)| self.require_callback(event))
    }

    pub(crate) fn firing_here(&self) -> bool {
        matches!(&*locked(&self.firing), Some((on, ..)) if *on == std::thread::current().id())
    }

    pub(crate) fn firing_elsewhere(&self) -> Option<String> {
        let here = std::thread::current().id();
        let on = locked(&self.firing).clone();
        on.filter(|on| on.0 != here).map(|on| on.1)
    }

    fn trigger_callback(&self, name: &str) -> Result<&TriggerCode> {
        self.code
            .triggers
            .get(name)
            .map(Arc::as_ref)
            .ok_or_else(|| Error::CallbackMissing {
                declaration: excerpt(name),
                code: excerpt(name),
            })
    }

    /// Finds the Rust code registered for a schedule under `callback`. If absent,
    /// CallbackMissing names both the schedule and the missing registration.
    pub(crate) fn schedule_callback(
        &self,
        schedule: &str,
        callback: &str,
    ) -> Result<Arc<ScheduleCode>> {
        let code = self.code.schedules.get(callback).cloned();
        code.ok_or_else(|| Error::CallbackMissing {
            declaration: excerpt(schedule),
            code: excerpt(callback),
        })
    }
}

/// Whether this thread runs code of `open`'s store: a trigger, a schedule, a plug-in hook or
/// delivery code.
pub(crate) fn running_here(open: &OpenStore) -> bool {
    open.triggers.firing_here() || super::active(open) || open.deliveries.in_sink_call()
}

/// What trigger and schedule code is handed while it runs: the transaction of the save that
/// fired it, with the permissions of the handle that submitted the save. It lives only for
/// the call, on the thread the call runs on.
///
/// It cannot be sent to another thread:
///
/// ```compile_fail
/// fn sent<T: Send>() {}
/// sent::<contextdb::InSave<'static>>();
/// ```
///
/// nor shared between two:
///
/// ```compile_fail
/// fn shared<T: Sync>() {}
/// shared::<contextdb::InSave<'static>>();
/// ```
pub struct InSave<'s> {
    gate: &'s super::Gate,
    /// The count of cancels when the save that fires the code began; `None` for a schedule.
    begun: Option<u64>,
    staged: &'s RefCell<Staged>,
    reader: &'s Reader,
    _here: PhantomData<*const ()>,
}

pub(crate) enum ScheduleAnswer {
    Wrote(Box<super::Draft>),
    Failed(Error),
    Panicked(String),
}
impl super::Draft {
    pub(crate) fn schedule(
        self,
        gate: Arc<super::Gate>,
        next: crate::schema::NextDue,
        code: &ScheduleCode,
    ) -> ScheduleAnswer {
        let mut rows = self.staged;
        rows.kind = super::Staging::Rows;
        let staged = RefCell::new(rows);
        let save = InSave {
            gate: &gate,
            begun: None,
            staged: &staged,
            reader: &Reader::admin(),
            _here: PhantomData,
        };
        match catch_unwind(AssertUnwindSafe(|| code(&save))) {
            Ok(Ok(())) => ScheduleAnswer::Wrote(Box::new(super::Draft {
                staged: staged.into_inner(),
                transaction: None,
                next: Some(next),
            })),
            Ok(Err(e)) => ScheduleAnswer::Failed(e),
            Err(p) => ScheduleAnswer::Panicked(crate::system::panic_text(&*p).into()),
        }
    }
}
impl OpenStore {
    pub(crate) fn guard(
        &self,
        staged: &mut Staged,
        (reader, generation): (&Reader, u64),
        table: &str,
        key_column: &str,
        key_value: &Value,
        predicates: &[(String, Value)],
    ) -> Result<bool> {
        use crate::{
            query,
            sql::{
                Expr,
                ast::{BinOp, ColumnRef},
            },
            store::Cell,
        };
        let found = staged.catalog.require_table(table)?;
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
        let kept = query::Kept::new(self.quota.peak_lease("expression evaluation")?);
        let work = query::Work::unlimited(self.stop(generation));
        let asked = query::Asked {
            keys: None,
            table: found,
            filter: Some(&filter),
            assigned: &[],
            needed: &needed,
            gateway: query::Gateway::new(reader, &staged.catalog, &work),
            ctx: query::EvalContext::new(&params, 0, &kept),
        };
        let id = found.id;
        let rows = query::rows_for_write(&asked, None, &staged.changes, &self.quota)?;
        let read = staged.changes.rows_read.get();
        ordered(&self.work).rows_read += read - std::mem::replace(staged.work().counted, read);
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
}
impl InSave<'_> {
    fn store(&self) -> Result<super::Statement<'_>> {
        let mut held = self.gate.enter(self.begun.is_some())?;
        held.generation = self.begun.unwrap_or(held.generation);
        Ok(held)
    }

    /// Guards the row until the commit of this save.
    pub fn guard_row_conditions(
        &self,
        table: &str,
        key_column: &str,
        key_value: &Value,
        predicates: &[(String, Value)],
    ) -> Result<bool> {
        let held = self.store()?;
        held.open.guard(
            &mut self.staged.borrow_mut(),
            (self.reader, held.generation),
            table,
            key_column,
            key_value,
            predicates,
        )
    }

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
    fn run_planned(
        &self,
        held: super::Statement<'_>,
        plan: &Plan,
        (sql, parsing, form): (&str, Lease, Option<Arc<str>>),
        params: &HashMap<String, Value>,
    ) -> Result<QueryResult> {
        let open = &held.open;
        open.observed(sql, || {
            let staged = &mut *self.staged.borrow_mut();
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

/// Clears the firing thread's marker on return and on unwinding.
struct Firing<'a>(&'a OpenStore);
impl Drop for Firing<'_> {
    fn drop(&mut self) {
        set_firing(self.0, None);
    }
}

/// One trigger firing queued for one row.
struct Fired<'c> {
    trigger_name: String,
    parent_depth: u32,
    run: FiredRun<'c>,
}

/// What one trigger runs for one row.
enum FiredRun<'c> {
    /// The program's code, handed the row.
    Code {
        table: String,
        operation: RowOperation,
        values: BTreeMap<String, Value>,
    },
    /// A function, with the values of the row it reads, each under `table.column`.
    Function {
        function: &'c Function,
        name: &'c str,
        params: HashMap<String, Value>,
    },
}

struct Dispatch<'c> {
    catalog: &'c Catalog,
    table: Option<&'c Table>,
    /// The initial rows' firings, fired before any a callback's writes give (`pending`).
    initial: VecDeque<(Fired<'c>, Lease)>,
    pending: VecDeque<(Fired<'c>, Lease)>,
    seen: BTreeSet<(&'c str, TableId, Key)>,
    held: Lease,
    /// The row operation the rows of a set written through fire, each read from its note.
    through: Option<RowOperation>,
}

/// A write after host code ran on it. The write comes back even when the code failed, so that
/// the caller can undo it and let go of its storage transaction.
pub(crate) struct HostRun {
    pub(crate) write: Staged,
    pub(crate) result: Result<()>,
}

/// Fires every trigger that listens to what `staged` changed.
///
/// When no changed table has a trigger for the kinds of statement that wrote it, the write
/// comes back at once: no row is read and no memory is taken.
///
/// A trigger fires once for each table and key, however often the row was staged. A row written
/// by a trigger's code is looked at after that code returns, one level deeper. A firing beyond
/// `CASCADE_DEPTH_LIMIT` refuses the write with `TriggerCascadeDepthExceeded`. Written through,
/// the statement's rows are read one at a time from their notes, as the statement left them,
/// or, for a DELETE, as the statement found them.
///
/// A trigger that runs a function runs the catalog's plan of it inside the firing transaction,
/// by the part of `InSave::execute` that runs a planned statement. Only the columns the
/// statement names are read from the firing row and bound as `$table.column`, each with the
/// value as the statement left it, or, for a DELETE, as the statement found it. A large value stored outside the row is read only when it is
/// named. The function's plan is borrowed from the catalog, not copied; its text and the bound
/// values are charged to the write before the statement runs and let go when it returns. The
/// statement's answer is thrown away. Its refusal refuses the write with
/// `TriggerFunctionFailed`, unless it is `Error::is_engine_error`, which is handed on as it is.
/// The rows it wrote fire triggers one level deeper.
pub(crate) fn fire(open: &OpenStore, staged: Staged) -> HostRun {
    let (changes, catalog) = (&staged.changes, &staged.catalog);
    let fires = |op| {
        changes.changed_tables().any(|table| {
            table.written_by.may_include(op) && triggers_on(catalog, table.id, op).next().is_some()
        })
    };
    use RowOperation::{Delete, Insert, Update};
    if staged.erasing == super::Erasure::Purge || ![Insert, Update, Delete].into_iter().any(fires) {
        return HostRun {
            write: staged,
            result: Ok(()),
        };
    }
    let quota = staged.quota.clone();
    let begun = open.trigger_cancels.load(Relaxed);
    let through = changes
        .operation
        .filter(|&op| changes.streaming() && fires(op));
    // Row writes cannot change declarations, so dispatch borrows one fixed catalog.
    let catalog = Arc::clone(&staged.catalog);
    with_bound(open, staged, begun, |save| {
        let mut dispatch = Dispatch {
            catalog: &catalog,
            table: None,
            initial: VecDeque::new(),
            pending: VecDeque::new(),
            seen: BTreeSet::new(),
            held: quota.lease(0, "trigger dispatch identities")?,
            through,
        };
        let first = save.staged.borrow();
        let tx = first.number;
        let limit = first.changes.setting(CascadeDepthLimit as usize)?;
        dispatch.enqueue(&first, first.changes.rows_changed_since(0), 0)?;
        drop(first);
        let mut after = vec![b'N'];
        loop {
            dispatch.noted(&save.staged.borrow(), &mut after)?;
            let next = dispatch.initial.pop_front();
            let Some((fired, _held)) = next.or_else(|| dispatch.pending.pop_front()) else {
                break;
            };
            let Fired {
                trigger_name,
                parent_depth,
                run,
            } = fired;
            // At the largest representable depth, only an actual child refuses the write.
            let depth = parent_depth.saturating_add(1);
            if parent_depth == u32::MAX || Setting::cascade_limit_exceeded(limit, depth) {
                return Err(Error::TriggerCascadeDepthExceeded {
                    trigger_name: excerpt(trigger_name),
                    depth,
                });
            }
            let mark = save.staged.borrow().changes.mark();
            match run {
                FiredRun::Code {
                    table,
                    operation,
                    values,
                } => run_code(
                    open,
                    save,
                    TriggerContext {
                        trigger_name,
                        table,
                        operation,
                        tx,
                        depth,
                        values,
                    },
                )?,
                FiredRun::Function {
                    function,
                    name,
                    params,
                } => {
                    set_firing(open, Some(trigger_name.clone()));
                    run_function(save, trigger_name, function, name, &params)?;
                }
            }
            (open.trigger_cancels.load(Relaxed) == begun)
                .then_some(())
                .ok_or(Error::QueryCanceled)?;
            let staged = &*save.staged.borrow();
            let rows = staged.changes.rows_changed_since(mark);
            dispatch.enqueue(staged, rows, depth)?;
        }
        Ok(())
    })
}

/// Runs the program's code for one row; a panic of it refuses the write.
fn run_code(open: &OpenStore, save: &InSave<'_>, context: TriggerContext) -> Result<()> {
    let callback = open.triggers.trigger_callback(&context.trigger_name)?;
    set_firing(open, Some(context.trigger_name.clone()));
    let _locks = crate::memory::OuterLocks::take();
    catch_unwind(AssertUnwindSafe(|| callback(save, &context))).map_err(|payload| {
        let text = crate::system::panic_text(&*payload);
        Error::TriggerCallbackFailed {
            trigger_name: excerpt(context.trigger_name),
            panic: excerpt(text),
        }
    })?
}

/// Runs the catalog's plan of `function` for one row, borrowed from the catalog, with the
/// function's text charged as any statement's text is.
fn run_function(
    save: &InSave<'_>,
    trigger_name: String,
    function: &Function,
    name: &str,
    params: &HashMap<String, Value>,
) -> Result<()> {
    let text = &function.declared.text;
    let parsing = crate::sql::charge(text, &save.staged.borrow().quota)?;
    let ran = save.run_planned(save.store()?, &function.plan, (text, parsing, None), params);
    ran.map(drop)
        .map_err(|error| match error.is_engine_error() {
            true => error,
            false => Error::TriggerFunctionFailed {
                trigger_name: excerpt(trigger_name),
                function_name: excerpt(name),
                error: Box::new(error),
            },
        })
}

/// What one trigger runs for a row of `table`. The memory for the trigger's names and the row's
/// values is charged first, and only then are they copied; the lease is returned with them. A
/// function gets only the columns it reads.
fn fired<'c>(
    catalog: &'c Catalog,
    trigger: &'c crate::types::TriggerDecl,
    table: &Table,
    row: (StagedValues<'_>, &dyn Read),
    staged: &Staged,
    parent_depth: u32,
) -> Result<(Fired<'c>, Lease)> {
    let mut held = staged.quota.lease(
        (trigger.name.len() + trigger.table.len()) as u64,
        "trigger row context",
    )?;
    let ((values, left), from) = row;
    let read = |at: usize, _: &str, held: &mut Lease| {
        if let Some((_, beside)) = left.iter().find(|(slot, _)| *slot == at) {
            return from.load(beside, held).map(Some);
        }
        if let Some(value) = values.get(at) {
            held.grow(heap_bytes(value))?;
            return Ok(Some(value.clone()));
        }
        Ok(None)
    };
    let run = match &trigger.trigger_type {
        TriggerType::Function { name } => {
            let function = catalog.function_entry(name, &staged.changes)?;
            FiredRun::Function {
                function,
                name,
                params: function.reads.bind(table, &mut held, read)?,
            }
        }
        _ => {
            let mut row = BTreeMap::new();
            for (at, column) in table.meta.columns.iter().enumerate() {
                held.grow(column.name.len() as u64 + 128)?;
                let value = match read(at, &column.name, &mut held)? {
                    Some(value) => value,
                    None => table.default_value(at, &mut held)?,
                };
                row.insert(column.name.clone(), value);
            }
            FiredRun::Code {
                table: trigger.table.clone(),
                operation: trigger.operation,
                values: row,
            }
        }
    };
    let fired = Fired {
        trigger_name: trigger.name.clone(),
        parent_depth,
        run,
    };
    Ok((fired, held))
}

/// Changes the firing marker under the commit lock. The first callback wakes indefinite
/// waiters so they can apply the rules for waiting behind a callback.
fn set_firing(open: &OpenStore, name: Option<String>) {
    let _turn = locked(&open.committing.0);
    let on = std::thread::current().id();
    let mut firing = locked(&open.triggers.firing);
    let starting = firing.is_none() && name.is_some();
    *firing = name.map(|name| (on, name));
    if starting {
        open.committing.1.notify_all();
    }
}

/// Lends the write to `run`, host code, and takes it back when the code returns or panics.
fn with_bound(
    open: &OpenStore,
    mut staged: Staged,
    begun: u64,
    run: impl FnOnce(&InSave<'_>) -> Result<()>,
) -> HostRun {
    // To its callbacks, what was staged before they run is rows, as a statement's rows are.
    if staged.kind == super::Staging::Empty && !staged.changes.is_empty() {
        staged.kind = super::Staging::Rows;
    }
    // A callback's statements are nested even if the firing statement ran alone.
    staged.alone = false;
    let reader = staged.reader.clone();
    let staged = RefCell::new(staged);
    let _firing = Firing(open);
    let result = run(&InSave {
        gate: &open.gate,
        begun: Some(begun),
        staged: &staged,
        reader: &reader,
        _here: PhantomData,
    });
    HostRun {
        write: staged.into_inner(),
        result,
    }
}

impl<'c> Dispatch<'c> {
    /// Queues the triggers `rows` fire; a row read from its note fires once and is not remembered.
    /// A DELETE may remove a row that this transaction never changed in memory. In that case,
    /// we read the row's last committed values from storage so its triggers get the removed row.
    fn enqueue<'s>(
        &mut self,
        staged: &'s Staged,
        rows: impl Iterator<Item = (TableId, &'s Key, TriggerRow<'s>)>,
        parent_depth: u32,
    ) -> Result<()> {
        let noted = parent_depth == 0 && self.through.is_some();
        let changes = &staged.changes;
        for (table_id, key, row) in rows {
            let operation = match row {
                TriggerRow::Staged { operation, .. } | TriggerRow::Read { operation, .. } => {
                    operation
                }
                TriggerRow::DeletedFromBase => RowOperation::Delete,
            };
            let mut triggers = triggers_on(self.catalog, table_id, operation).peekable();
            if triggers.peek().is_none() {
                continue;
            }
            let Some(table) = self
                .table
                .filter(|table| table.id == table_id)
                .or_else(|| self.catalog.by_id(table_id))
            else {
                continue;
            };
            self.table = Some(table);
            // This key's triggers already ran when the statement wrote it straight to storage.
            // Skip it so they don't run twice. For a delete, that means the row existed before
            // the statement and is gone now.
            if !noted
                && self.through == Some(operation)
                && changes.noted(b'N', table_id, key, &staged.quota)?
                && from_note(staged, operation, table_id, key)?
            {
                continue;
            }
            // The removed row read from storage stays charged until its values are copied.
            let (read, mut cover);
            let row: (StagedValues<'_>, &dyn Read) = match row {
                TriggerRow::Staged { values, .. } => (values, changes),
                TriggerRow::Read { values, from, .. } => (values, from),
                TriggerRow::DeletedFromBase => {
                    cover = staged.quota.peak_lease("trigger row")?;
                    let stored = changes.committed().row(table_id, key, &mut cover)?;
                    let stored = stored.ok_or_else(|| changes.damaged(Damage::ChangedRow))?;
                    read = crate::store::split_cells(stored.cells);
                    ((&read.0[..], &read.1[..]), changes.committed())
                }
            };
            for trigger in triggers {
                // Charge the identity, temporary lookup key and queue slot before allocating.
                if !noted {
                    let bytes = (trigger.name.len() + key.as_bytes().len() + 512) as u64;
                    self.held.grow(bytes)?;
                    if !self
                        .seen
                        .insert((trigger.name.as_str(), table_id, key.clone()))
                    {
                        self.held.shrink(bytes);
                        continue;
                    }
                }
                let fired = fired(self.catalog, trigger, table, row, staged, parent_depth)?;
                let queue = match parent_depth {
                    0 => &mut self.initial,
                    _ => &mut self.pending,
                };
                self.held.room(queue, usize::MAX)?;
                queue.push_back(fired);
            }
        }
        Ok(())
    }

    /// Queues the firings of the next noted row whose table fires, while none initial wait.
    fn noted(&mut self, staged: &Staged, after: &mut Vec<u8>) -> Result<()> {
        let (Some(operation), false) = (self.through, after.is_empty()) else {
            return Ok(());
        };
        let (changes, quota) = (&staged.changes, &staged.quota);
        let catalog = self.catalog;
        let fires = |id| triggers_on(catalog, id, operation).next().is_some();
        let mut cover = quota.peak_lease("trigger row")?;
        while self.initial.is_empty() && !after.is_empty() {
            let view = changes.committed();
            let (id, key, row, from) =
                match changes.next_written(view, after, &fires, (quota, &mut cover))? {
                    // A removed key is read as the statement found it, and only if it was there.
                    Some((id, key, None)) if operation == RowOperation::Delete => {
                        let row = changes.first().row(id, &key, &mut cover)?;
                        (id, key, row, changes.first())
                    }
                    Some((id, key, row)) if operation != RowOperation::Delete => {
                        (id, key, row, view)
                    }
                    Some(_) => continue,
                    None => {
                        after.clear();
                        continue;
                    }
                };
            let Some(row) = row else { continue };
            let (values, left) = crate::store::split_cells(row.cells);
            let values = (&values[..], &left[..]);
            let row = TriggerRow::Read {
                operation,
                values,
                from,
            };
            self.enqueue(staged, std::iter::once((id, &key, row)), 0)?;
        }
        Ok(())
    }
}

/// Some statements write rows straight to storage and leave a note for each key they touched.
/// Those keys already fired their triggers when the note was taken, so we must not fire them
/// again. An inserted or updated key counts as already fired if its row exists after the
/// statement. A deleted key counts if its row existed before the statement and is gone after.
fn from_note(staged: &Staged, operation: RowOperation, table: TableId, key: &Key) -> Result<bool> {
    let changes = &staged.changes;
    let left = changes.committed().contains(table, key)?;
    Ok(match operation {
        RowOperation::Delete => !left && changes.first().contains(table, key)?,
        _ => left,
    })
}
