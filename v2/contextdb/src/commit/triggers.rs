//! Host code: the triggers' and schedules' code named at open, and the firing of a write's
//! triggers inside its own transaction.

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
use crate::schema::Catalog;
use crate::sql::Effect;
use crate::sql::ast::EventDeclaration;
use crate::store::{Key, Read, StagedValues, TableId};
use crate::system::locked;
use crate::types::{
    Error, EventTypeTrigger, Result, ScheduleDecl, TriggerContext, TriggerEvent, Value, heap_bytes,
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
    firing: Mutex<Option<ActiveCallback>>,
    pub(crate) running: Mutex<()>,
}

impl Triggers {
    /// The code given at open, charged; unless opened without code, the first stored trigger
    /// or schedule of `catalog` with no code refuses the open.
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
            for (event, _) in catalog.event_values() {
                triggers.declares(event)?;
            }
        }
        Ok(triggers)
    }

    /// Refuses a trigger or schedule declaration whose code this open was not given.
    pub(crate) fn declares(&self, event: &EventDeclaration) -> Result<()> {
        match event {
            EventDeclaration::Trigger(trigger) => self.callback(&trigger.name).map(drop),
            EventDeclaration::Schedule(schedule) => self.schedule(schedule).map(drop),
            _ => Ok(()),
        }
    }

    /// Refuses a write to `table`, as the statement is admitted, while one of the triggers
    /// `catalog` declares on it has no code in this open.
    pub(crate) fn admit(&self, catalog: &Catalog, table: &str) -> Result<()> {
        for (event, _) in catalog.event_values() {
            if let EventDeclaration::Trigger(trigger) = event
                && trigger.table == table
            {
                self.callback(&trigger.name)?;
            }
        }
        Ok(())
    }

    pub(crate) fn firing_here(&self) -> bool {
        matches!(&*locked(&self.firing), Some((on, ..)) if *on == std::thread::current().id())
    }

    pub(crate) fn running_elsewhere(&self) -> Option<(String, bool)> {
        let here = std::thread::current().id();
        let on = locked(&self.firing).clone();
        on.filter(|on| on.0 != here).map(|on| (on.1, on.2))
    }

    pub(crate) fn callback(&self, name: &str) -> Result<Arc<TriggerCode>> {
        self.code
            .triggers
            .get(name)
            .cloned()
            .ok_or_else(|| Error::CallbackMissing {
                declaration: name.into(),
                code: name.into(),
            })
    }

    pub(crate) fn schedule(&self, schedule: &ScheduleDecl) -> Result<Arc<ScheduleCode>> {
        let code = self.code.schedules.get(&schedule.callback).cloned();
        code.ok_or_else(|| Error::CallbackMissing {
            declaration: schedule.name.clone(),
            code: schedule.callback.clone(),
        })
    }
}

/// Whether this thread runs code of `open`'s store: a trigger, a schedule, a plug-in hook or
/// delivery code.
pub(crate) fn running_here(open: &Open) -> bool {
    open.triggers.firing_here() || super::active(open) || crate::events::in_sink_call()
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
        open.observed(sql, || {
            if matches!(plan.effect(), Effect::Declares) {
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
        running(self.0, None, false);
    }
}

struct Dispatch {
    /// The initial rows' firings, fired before any a callback's writes give (`pending`).
    initial: VecDeque<(TriggerContext, Lease)>,
    pending: VecDeque<(TriggerContext, Lease)>,
    seen: BTreeSet<(String, TableId, Key)>,
    held: Lease,
    /// The event the rows of a set written through fire, each read from its note.
    through: Option<TriggerEvent>,
}

/// A write after host code ran on it. The write comes back even when the code failed, so that
/// the caller can undo it and let go of its storage transaction.
pub(crate) struct HostRun<W> {
    pub(crate) write: W,
    pub(crate) result: Result<()>,
}

/// Fires every trigger that listens to what `staged` changed.
///
/// When no changed table has a trigger for its kinds of change, the write comes back at once:
/// no row is read and no memory is taken.
///
/// A trigger fires once for each table and key, however often the row was staged. A row written
/// by a trigger's code is looked at after that code returns, one level deeper. Past 16 levels the
/// whole write is refused with `TriggerCascadeDepthExceeded`. Written through, the statement's
/// rows are read one at a time from their notes, as it left them.
pub(crate) fn fire(open: &Open, staged: Staged) -> HostRun<Staged> {
    let (changes, catalog) = (&staged.changes, &staged.catalog);
    let fires = |op: TriggerEvent| {
        let op = EventTypeTrigger::from(op);
        move |table: &crate::store::ChangedTable| {
            table.ops.may_include(op) && triggers_on(catalog, table.id, op).next().is_some()
        }
    };
    let any = [TriggerEvent::Insert, TriggerEvent::Update];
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
            let Some((context, _held)) = next.or_else(|| dispatch.pending.pop_front()) else {
                break;
            };
            let (name, tx, depth) = (&context.trigger_name, context.tx, context.depth);
            audit_fired(&mut save.staged.borrow_mut().audit, name, tx, depth)?;
            if context.depth > CASCADE_DEPTH_CAP {
                return Err(Error::TriggerCascadeDepthExceeded {
                    trigger_name: context.trigger_name,
                    depth: context.depth,
                });
            }
            let callback = open.triggers.callback(&context.trigger_name)?;
            running(open, Some(context.trigger_name.clone()), false);
            let mark = save.staged.borrow().changes.mark();
            catch_unwind(AssertUnwindSafe(|| callback(save, &context))).or_else(|payload| {
                let text = crate::system::panic_text(&*payload);
                // The engine's copy is charged to the write's firings, before it is made.
                let bytes = "panic: ".len() + text.len();
                save.staged.borrow_mut().audit.1.grow(bytes as u64)?;
                Err(Error::TriggerCallbackFailed {
                    trigger_name: context.trigger_name,
                    reason: format!("panic: {text}"),
                })
            })??;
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
            dispatch.enqueue(staged, rows, context.depth + 1)?;
        }
        Ok(())
    })
}

pub(crate) fn running(open: &Open, name: Option<String>, schedule: bool) {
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
    fn enqueue<'s>(
        &mut self,
        staged: &'s Staged,
        rows: impl Iterator<Item = (TableId, &'s Key, StagedValues<'s>, TriggerEvent)>,
        depth: u32,
    ) -> Result<()> {
        let noted = depth == 1 && self.through.is_some();
        for (table_id, key, (values, left), event) in rows {
            let Some(table) = staged.catalog.by_id(table_id) else {
                continue;
            };
            // A key with a note and a row in the view the statement left fired from its note.
            let changes = &staged.changes;
            if !noted
                && self.through == Some(event)
                && changes.noted(b'N', table_id, key, &staged.quota)?
                && changes.committed().contains(table_id, key)?
            {
                continue;
            }
            for trigger in triggers_on(&staged.catalog, table_id, event.into()) {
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
                let mut row_held = staged.quota.lease(
                    (trigger.name.len()
                        + trigger.table.len()
                        + table
                            .meta
                            .columns
                            .iter()
                            .map(|c| c.name.len() + 128)
                            .sum::<usize>()) as u64
                        + values.iter().map(heap_bytes).sum::<u64>(),
                    "trigger row context",
                )?;
                let mut row_values = HashMap::with_capacity(table.meta.columns.len());
                for (at, column) in table.meta.columns.iter().enumerate() {
                    let value = if let Some((_, beside)) = left.iter().find(|(slot, _)| *slot == at)
                    {
                        staged.changes.load(beside, &mut row_held)?
                    } else {
                        values[at].clone()
                    };
                    row_values.insert(column.name.clone(), value);
                }
                let queue = match depth {
                    1 => &mut self.initial,
                    _ => &mut self.pending,
                };
                self.held.room(queue, usize::MAX)?;
                queue.push_back((
                    TriggerContext {
                        trigger_name: trigger.name.clone(),
                        table: trigger.table.clone(),
                        event,
                        tx: staged.number,
                        depth,
                        row_values,
                    },
                    row_held,
                ));
            }
        }
        Ok(())
    }

    /// Queues the firings of the next noted row whose table fires, while none initial wait.
    fn noted(&mut self, staged: &Staged, after: &mut Vec<u8>) -> Result<()> {
        let (Some(event), false) = (self.through, after.is_empty()) else {
            return Ok(());
        };
        let (changes, quota) = (&staged.changes, &staged.quota);
        let fires = |id| {
            triggers_on(&staged.catalog, id, event.into())
                .next()
                .is_some()
        };
        let mut cover = quota.peak_lease("trigger row")?;
        while self.initial.is_empty() && !after.is_empty() {
            let view = changes.committed();
            match changes.next_written(view, after, &fires, (quota, &mut cover))? {
                Some((id, key, Some(row))) => {
                    let (values, left) = crate::store::split_cells(row.cells);
                    let row = (id, &key, (&values[..], &left[..]), event);
                    self.enqueue(staged, std::iter::once(row), 1)?;
                }
                Some(_) => {}
                None => after.clear(),
            }
        }
        Ok(())
    }
}
