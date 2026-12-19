//! Host code and functions: what a write's triggers run inside its own transaction. A trigger
//! that runs a function needs no code from the program that opened the store.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;

use super::{Open, Staged};
use crate::events::{CASCADE_DEPTH_CAP, audit_fired, triggers_on};
use crate::memory::{Lease, Quota};
use crate::query::{QueryResult, Reader};
use crate::schema::{Catalog, RowRead, Table};
use crate::sql::ast::NamedDeclaration;
use crate::sql::{Effect, Plan};
use crate::store::{Key, Read, StagedValues, TableId, TriggerRow};
use crate::system::locked;
use crate::types::{
    Error, Result, RowOperation, ScheduleDecl, ScheduleKind, TriggerContext, TriggerType, TxId,
    Value, heap_bytes,
};

pub(crate) type TriggerCode = dyn Fn(&InSave<'_>, &TriggerContext) -> Result<()> + Send + Sync;
pub(crate) type ScheduleCode = dyn Fn(&InSave<'_>) -> Result<()> + Send + Sync;
/// A callback on the stack: the thread it runs on, its name, and whether it is a schedule.
type ActiveCallback = (ThreadId, String, bool);

/// The code a store's triggers and schedules run, named at open: a trigger's by the trigger, a
/// schedule's by its `TX` name. `without` opens with none of it.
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
    /// What is firing now, on which thread: a SQL trigger function, a Rust trigger or a
    /// schedule's callback.
    firing: Mutex<Option<ActiveCallback>>,
    pub(crate) running: Mutex<()>,
}

impl Triggers {
    /// The code given at open, charged; unless opened without code, the first stored trigger
    /// or schedule of `catalog` that runs Rust code and has none refuses the open.
    pub(crate) fn new(quota: &Quota, code: Code, catalog: &Catalog) -> Result<Self> {
        let triggers = code
            .triggers
            .iter()
            .map(|(n, c)| n.len() + size_of_val(&**c));
        let schedules = code
            .schedules
            .iter()
            .map(|(n, c)| n.len() + size_of_val(&**c));
        let bytes = triggers.chain(schedules).map(|b| b + 160).sum::<usize>();
        let triggers = Self {
            _held: quota.lease(bytes as u64, "trigger and schedule code")?,
            without_code: code.without,
            code,
            firing: Mutex::new(None),
            running: Mutex::new(()),
        };
        if !triggers.without_code {
            for (event, _) in catalog.named_values() {
                triggers.require_callback(event)?;
            }
        }
        Ok(triggers)
    }

    /// Checks the Rust code needed to declare a trigger or TX schedule.
    /// SQL triggers and event schedules require no registration.
    pub(crate) fn require_callback(&self, declared: &NamedDeclaration) -> Result<()> {
        match declared {
            NamedDeclaration::Trigger(trigger) if trigger.trigger_type == TriggerType::Callback => {
                self.trigger_callback(&trigger.name).map(drop)
            }
            NamedDeclaration::Schedule(ScheduleDecl {
                name,
                kind: ScheduleKind::Callback { name: code, .. },
                ..
            }) => self.schedule_callback(name, code).map(drop),
            _ => Ok(()),
        }
    }

    /// Refuses a write to `table`, as the statement is admitted, while one of its triggers
    /// that run Rust code has no code in this open. A trigger that runs a function needs no
    /// code given at open and is not asked.
    pub(crate) fn admit(&self, catalog: &Catalog, table: &str) -> Result<()> {
        for (event, _) in catalog.named_values() {
            if let NamedDeclaration::Trigger(trigger) = event
                && trigger.table == table
                && trigger.trigger_type == TriggerType::Callback
            {
                self.trigger_callback(&trigger.name)?;
            }
        }
        Ok(())
    }

    pub(crate) fn firing_here(&self) -> bool {
        matches!(&*locked(&self.firing), Some((on, ..)) if *on == std::thread::current().id())
    }

    pub(crate) fn firing_elsewhere(&self) -> Option<(String, bool)> {
        let here = std::thread::current().id();
        let on = locked(&self.firing).clone();
        on.filter(|on| on.0 != here).map(|on| (on.1, on.2))
    }

    pub(crate) fn trigger_callback(&self, name: &str) -> Result<Arc<TriggerCode>> {
        self.code
            .triggers
            .get(name)
            .cloned()
            .ok_or_else(|| Error::CallbackMissing {
                declaration: name.into(),
                code: name.into(),
            })
    }

    /// Finds the Rust code registered under `callback` for TX. If absent,
    /// CallbackMissing names both the schedule and the missing registration.
    pub(crate) fn schedule_callback(
        &self,
        schedule: &str,
        callback: &str,
    ) -> Result<Arc<ScheduleCode>> {
        let code = self.code.schedules.get(callback).cloned();
        code.ok_or_else(|| Error::CallbackMissing {
            declaration: schedule.into(),
            code: callback.into(),
        })
    }
}

/// Whether this thread runs code of `open`'s store: a trigger, a schedule, a plug-in hook or
/// delivery code.
pub(crate) fn running_here(open: &Open) -> bool {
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
    open: &'s Open,
    staged: &'s RefCell<Staged>,
    reader: &'s Reader,
    _here: PhantomData<*const ()>,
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
        let open = self.open;
        let (plan, parsing, form) = open.plans().planned(sql, &open.quota)?;
        let refused = plan
            .admin_only()
            .filter(|n| n.starts_with("SET ") || *n == "DROP TRIGGER");
        if let Some(operation) = refused {
            return Err(Error::CallbackReentry {
                operation: operation.into(),
            });
        }
        self.run_planned(&plan, (sql, parsing, form), params)
    }

    /// Runs a planned statement inside the firing transaction: the plug-in's `on_query` hears
    /// it, it is staged, and a refusal rewinds it.
    fn run_planned(
        &self,
        plan: &Plan,
        (sql, parsing, form): (&str, Lease, Option<Arc<str>>),
        params: &HashMap<String, Value>,
    ) -> Result<QueryResult> {
        let open = self.open;
        open.observed(sql, || {
            if matches!(plan.effect(), Effect::Declares) {
                // A declaration the trigger's reader may not run never reaches the plug-in.
                crate::query::admin(self.reader, plan.admin_only())?;
                open.host(|plugin| plugin.on_ddl(sql))?;
            }
            let staged = &mut *self.staged.borrow_mut();
            let mark = staged.changes.mark();
            let generation = open.cancelled.load(Relaxed);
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

/// Clears the firing thread's marker and wakes the writes waiting behind it, on return and on
/// unwinding.
struct Firing<'a>(&'a Open);
impl Drop for Firing<'_> {
    fn drop(&mut self) {
        set_firing(self.0, None, false);
    }
}

/// One trigger firing queued for one row.
struct Fired {
    trigger_name: String,
    tx: TxId,
    depth: u32,
    run: FiredRun,
}

/// What one trigger runs for one row.
enum FiredRun {
    /// The program's code, handed the row.
    Code {
        table: String,
        operation: RowOperation,
        values: BTreeMap<String, Value>,
    },
    /// A function, with the values of the row it reads, each under `table.column`.
    Function {
        function: String,
        params: HashMap<String, Value>,
    },
}

struct Dispatch {
    /// The initial rows' firings, fired before any a callback's writes give (`pending`).
    initial: VecDeque<(Fired, Lease)>,
    pending: VecDeque<(Fired, Lease)>,
    seen: BTreeSet<(String, TableId, Key)>,
    held: Lease,
    /// The row operation the rows of a set written through fire, each read from its note.
    through: Option<RowOperation>,
}

/// A write after host code ran on it. The write comes back even when the code failed, so that
/// the caller can undo it and let go of its storage transaction.
pub(crate) struct HostRun<W> {
    pub(crate) write: W,
    pub(crate) result: Result<()>,
}

/// Fires every trigger that listens to what `staged` changed.
///
/// When no changed table has a trigger for the kinds of statement that wrote it, the write
/// comes back at once: no row is read and no memory is taken.
///
/// A trigger fires once for each table and key, however often the row was staged. A row written
/// by a trigger's code is looked at after that code returns, one level deeper. Past 16 levels the
/// whole write is refused with `TriggerCascadeDepthExceeded`. Written through, the statement's
/// rows are read one at a time from their notes, as the statement left them, or, for a DELETE,
/// as the statement found them.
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
pub(crate) fn fire(open: &Open, staged: Staged) -> HostRun<Staged> {
    let (changes, catalog) = (&staged.changes, &staged.catalog);
    let fires = |op: RowOperation| {
        move |table: &crate::store::ChangedTable| {
            table.written_by.may_include(op) && triggers_on(catalog, table.id, op).next().is_some()
        }
    };
    let any = [
        RowOperation::Insert,
        RowOperation::Update,
        RowOperation::Delete,
    ];
    if !any
        .into_iter()
        .any(|op| changes.changed_tables().any(|t| fires(op)(&t)))
    {
        return HostRun {
            write: staged,
            result: Ok(()),
        };
    }
    let quota = staged.quota.clone();
    let begun = open.cancels(0);
    let through = changes
        .operation
        .filter(|&op| changes.streaming() && changes.changed_tables().any(|t| fires(op)(&t)));
    with_bound(open, staged, |save| {
        let mut dispatch = Dispatch {
            initial: VecDeque::new(),
            pending: VecDeque::new(),
            seen: BTreeSet::new(),
            held: quota.lease(0, "trigger dispatch identities")?,
            through,
        };
        let first = save.staged.borrow();
        dispatch.enqueue(&first, first.changes.rows_changed_since(0), 1)?;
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
                tx,
                depth,
                run,
            } = fired;
            audit_fired(
                &mut save.staged.borrow_mut().audit,
                &trigger_name,
                tx,
                depth,
            )?;
            if depth > CASCADE_DEPTH_CAP {
                return Err(Error::TriggerCascadeDepthExceeded {
                    trigger_name,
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
                FiredRun::Function { function, params } => {
                    set_firing(open, Some(trigger_name.clone()), false);
                    run_function(save, trigger_name, function, &params)?;
                }
            }
            (open.cancels(0) == begun)
                .then_some(())
                .ok_or(Error::QueryCanceled {
                    statement_timeout: false,
                })?;
            let staged = &mut *save.staged.borrow_mut();
            let written = staged.changes.rows_written_since(mark);
            let last = staged.audit.0.0.last_mut().expect("this firing's entry");
            last.2 = u32::try_from(written).unwrap_or(u32::MAX);
            let rows = staged.changes.rows_changed_since(mark);
            dispatch.enqueue(staged, rows, depth + 1)?;
        }
        Ok(())
    })
}

/// Runs the program's code for one row; a panic of it refuses the write.
fn run_code(open: &Open, save: &InSave<'_>, context: TriggerContext) -> Result<()> {
    let callback = open.triggers.trigger_callback(&context.trigger_name)?;
    set_firing(open, Some(context.trigger_name.clone()), false);
    catch_unwind(AssertUnwindSafe(|| callback(save, &context))).or_else(|payload| {
        let text = crate::system::panic_text(&*payload);
        // The engine's copy is charged to the write's firings, before it is made.
        let bytes = "panic: ".len() + text.len();
        save.staged.borrow_mut().audit.1.grow(bytes as u64)?;
        Err(Error::TriggerCallbackFailed {
            trigger_name: context.trigger_name,
            reason: format!("panic: {text}"),
        })
    })?
}

/// Runs the catalog's plan of `function` for one row, borrowed from the catalog, with the
/// function's text charged as any statement's text is.
fn run_function(
    save: &InSave<'_>,
    trigger_name: String,
    function: String,
    params: &HashMap<String, Value>,
) -> Result<()> {
    let catalog = Arc::clone(&save.staged.borrow().catalog);
    let found = catalog
        .function(&function)
        .expect("a trigger's function is declared");
    let text = &found.declared.text;
    let parsing = crate::sql::charge(text, &save.staged.borrow().quota)?;
    let ran = save.run_planned(&found.plan, (text, parsing, None), params);
    ran.map(drop)
        .map_err(|error| match error.is_engine_error() {
            true => error,
            false => Error::TriggerFunctionFailed {
                trigger_name,
                function_name: function,
                error: Box::new(error),
            },
        })
}

/// The values of `columns` of a firing row, each under its name as `name` gives it, charged to
/// `held` with what reading a value stored outside the row takes. A column the stored row has
/// no cell for reads as the table's stored default.
fn row_values<Row: Default + Extend<(String, Value)>>(
    columns: impl Iterator<Item = (usize, String)>,
    ((values, left), from): (StagedValues<'_>, &dyn Read),
    table: &Table,
    held: &mut Lease,
) -> Result<Row> {
    let mut row = Row::default();
    for (at, name) in columns {
        let value = match left.iter().find(|(slot, _)| *slot == at) {
            Some((_, beside)) => Some(from.load(beside, held)?),
            None => values.get(at).or_else(|| table.missing.get(at)).cloned(),
        }
        .unwrap_or(Value::Null);
        row.extend([(name, value)]);
    }
    Ok(row)
}

/// What one trigger runs for a row of `table`. The memory for the trigger's names and the row's
/// values is charged first, and only then are they copied; the lease is returned with them. A
/// function gets only the columns it reads.
fn fired(
    trigger: &crate::types::TriggerDecl,
    table: &Table,
    row: (StagedValues<'_>, &dyn Read),
    staged: &Staged,
    (operation, depth): (RowOperation, u32),
) -> Result<(Fired, Lease)> {
    let reads = match &trigger.trigger_type {
        TriggerType::Function { name: function } => {
            let found = staged.catalog.function(function);
            Some(&found.expect("a trigger's function").reads)
        }
        _ => None,
    };
    // Each column handed on, borrowed: its place in the row, the table a function names it
    // with, and its name. Walked once to charge, and once more to make the names.
    let columns = |each: &mut dyn FnMut(usize, Option<&str>, &str)| -> Result<()> {
        match reads {
            Some(RowRead::Columns { table: of, columns }) => {
                for column in columns {
                    each(table.column(column)?, Some(of), column);
                }
            }
            Some(RowRead::Nothing) => {}
            None => {
                for (at, column) in table.meta.columns.iter().enumerate() {
                    each(at, None, &column.name);
                }
            }
        }
        Ok(())
    };
    let mut bytes = (trigger.name.len() + trigger.table.len()) as u64;
    columns(&mut |at, of, name| {
        let named = of.map_or(0, |of| of.len() + 1) + name.len() + 128;
        let value = row.0.0.get(at).or_else(|| table.missing.get(at));
        bytes += named as u64 + value.map_or(0, heap_bytes);
    })?;
    let mut held = staged.quota.lease(bytes, "trigger row context")?;
    let mut named = Vec::new();
    columns(&mut |at, of, name| {
        named.push((
            at,
            of.map_or_else(|| name.to_owned(), |of| crate::schema::param_name(of, name)),
        ));
    })?;
    let named = named.into_iter();
    let run = match &trigger.trigger_type {
        TriggerType::Function { name: function } => FiredRun::Function {
            function: function.clone(),
            params: row_values(named, row, table, &mut held)?,
        },
        _ => FiredRun::Code {
            table: trigger.table.clone(),
            operation,
            values: row_values(named, row, table, &mut held)?,
        },
    };
    let fired = Fired {
        trigger_name: trigger.name.clone(),
        tx: staged.number,
        depth,
        run,
    };
    Ok((fired, held))
}

/// Sets what is firing on this thread, `None` once it returns, under the commit lock, and wakes
/// the threads waiting on that lock.
pub(crate) fn set_firing(open: &Open, name: Option<String>, schedule: bool) {
    let _turn = locked(&open.committing.0);
    let on = std::thread::current().id();
    *locked(&open.triggers.firing) = name.map(|name| (on, name, schedule));
    open.committing.1.notify_all();
}

/// Lends the write to `run`, host code, and takes it back when the code returns or panics.
pub(crate) fn with_bound(
    open: &Open,
    mut staged: Staged,
    run: impl FnOnce(&InSave<'_>) -> Result<()>,
) -> HostRun<Staged> {
    // To its callbacks, what was staged before they run is rows, as a statement's rows are.
    if staged.kind == super::Staging::Empty && !staged.changes.is_empty() {
        staged.kind = super::Staging::Rows;
    }
    let reader = staged.reader.clone();
    let staged = RefCell::new(staged);
    let _firing = Firing(open);
    let result = run(&InSave {
        open,
        staged: &staged,
        reader: &reader,
        _here: PhantomData,
    });
    HostRun {
        write: staged.into_inner(),
        result,
    }
}

impl Dispatch {
    /// Queues the triggers `rows` fire; a row read from its note fires once and is not remembered.
    /// A DELETE may remove a row that this transaction never changed in memory. In that case,
    /// we read the row's last committed values from storage so its triggers get the removed row.
    fn enqueue<'s>(
        &mut self,
        staged: &'s Staged,
        rows: impl Iterator<Item = (TableId, &'s Key, TriggerRow<'s>)>,
        depth: u32,
    ) -> Result<()> {
        let noted = depth == 1 && self.through.is_some();
        let changes = &staged.changes;
        for (table_id, key, row) in rows {
            let operation = match row {
                TriggerRow::Staged { operation, .. } | TriggerRow::Read { operation, .. } => {
                    operation
                }
                TriggerRow::DeletedFromBase => RowOperation::Delete,
            };
            let Some(table) = staged.catalog.by_id(table_id) else {
                continue;
            };
            if triggers_on(&staged.catalog, table_id, operation)
                .next()
                .is_none()
            {
                continue;
            }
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
                    let stored = stored
                        .ok_or_else(|| changes.damaged("a changed row is not where it was"))?;
                    read = crate::store::split_cells(stored.cells);
                    ((&read.0[..], &read.1[..]), changes.committed())
                }
            };
            for trigger in triggers_on(&staged.catalog, table_id, operation) {
                // Charge the identity, temporary lookup key and queue slot before allocating.
                if !noted {
                    let bytes = (trigger.name.len() + key.as_bytes().len() + 512) as u64;
                    self.held.grow(bytes)?;
                    if !self
                        .seen
                        .insert((trigger.name.clone(), table_id, key.clone()))
                    {
                        self.held.shrink(bytes);
                        continue;
                    }
                }
                let fired = fired(trigger, table, row, staged, (operation, depth))?;
                let queue = match depth {
                    1 => &mut self.initial,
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
        let fires = |id| triggers_on(&staged.catalog, id, operation).next().is_some();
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
            self.enqueue(staged, std::iter::once((id, &key, row)), 1)?;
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
