//! Hands saved events to their sinks after their commit: to the host code connected to a callback
//! sink, and to the SQL function a function sink runs.
//!
//! A SQL function runs under the writer's turn, and its writes commit together with the sink's
//! bookmark, so a delivery is done exactly when its effects are saved. A refused function leaves
//! the delivery owed and saves `function failed` as the sink's last failure.
//!
//! Each host call takes three steps: choose the next delivery, call the sink, save its answer. Before
//! the call, a commit saves that the delivery is in flight. That commit looks again whether the
//! delivery is still owed, since a write may have removed the event or dropped its table after it
//! was chosen. The sink is called only once the mark is saved. During the call, no view of the
//! store, no lock on the connections and no writer's turn is held. If the program is killed before
//! the answer is saved, the next open finds the delivery in flight, counts it uncertain and makes
//! the call again under the same id. An answer is counted delivered only once it is saved.

use crate::commit::CommitKind::{Bookkeeping, Engine};
use crate::commit::{Open, Refusal};
use crate::events::ConnectedSink;
use crate::memory::{Lease, Owned};
use crate::query::{Reader, Visible};
use crate::schema::{Catalog, Function, RowRead};
use crate::sql::ast::NamedDeclaration;
use crate::store::{
    ChangeSet, DeliveryFailure, PendingDelivery, PendingId, PendingState, Read as _, SinkPosition,
    StoredEvent, View, read_event,
};
use crate::system::{locked, try_locked};
use crate::types::event::EventId;
use crate::types::{
    Error, Kind, MaintenanceReport, Result, RowOperation, SinkError, SinkEvent, SinkPayload, Value,
};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

/// The most host calls and SQL attempts one pass makes.
const PASS_CALLS: usize = 256;

/// A catalog entry: a declaration and the version it was declared at.
type Named = (NamedDeclaration, u64);

/// Work confirmed by a delivery pass and work left for the next cycle.
pub(crate) struct DeliveryPass {
    /// At least one attempt made progress in this pass.
    pub(crate) progressed: bool,
    /// Host calls saved as Delivered and SQL deliveries committed successfully.
    /// Permanent host failures finish an obligation without adding to this count.
    pub(crate) delivered: u64,
    /// Attempts left unfinished and deliveries awaiting a disconnected callback.
    pub(crate) deferred: u64,
    /// The deliveries this pass tried and left owed: a host call to be tried again, a row too
    /// large for memory, a refused SQL function. Each is passed over while the same code or
    /// function would run it again.
    tried: Vec<Tried>,
    /// The count of passes and seeks this pass began at. A later seek makes `tried` stale.
    began: u64,
    /// Counts the memory used by `tried` against the store's memory limit.
    held: Lease,
}

/// A delivery a pass tried and left owed, and what ran it.
struct Tried {
    sink: String,
    id: (EventId, String),
    by: Identity,
}

impl DeliveryPass {
    /// A pass that has done nothing yet, begun at `began` passes and seeks.
    fn new(open: &Open, began: u64) -> Result<Self> {
        Ok(Self {
            progressed: false,
            delivered: 0,
            deferred: 0,
            tried: Vec::new(),
            began,
            held: open.quota.lease(0, "delivery retries")?,
        })
    }

    /// Notes that `(sink, id)` was tried by `runner` and is left owed.
    fn note_tried_and_owed(
        &mut self,
        sink: &str,
        (event, route): (EventId, &str),
        runner: &Runner,
    ) -> Result<()> {
        self.held.grow((sink.len() + route.len() + 128) as u64)?;
        self.held.room(&mut self.tried, usize::MAX)?;
        self.tried.push(Tried {
            sink: sink.to_owned(),
            id: (event, route.to_owned()),
            by: runner.identity(),
        });
        Ok(())
    }

    /// Returns true if another delivery pass would find something to deliver right now,
    /// including ticks that were just routed. It uses the same selection a real pass uses, but
    /// changes nothing.
    ///
    /// A delivery that this pass already tried and failed is ignored until the sink's code or
    /// function changes, or a seek moves a sink.
    ///
    /// Returns `None` if another pass, a PURGE or a seek is delivering right now. Returns
    /// `false` when called from inside a sink's callback, because the pass that made that call
    /// will check again after the callback returns.
    pub(crate) fn has_more_deliveries(&self, open: &Open) -> Result<Option<bool>> {
        if open.deliveries.in_sink_call() {
            return Ok(Some(false));
        }
        let Some(_active) = try_locked(&open.deliveries.active) else {
            return Ok(None);
        };
        let unmoved = open.deliveries.passes_and_seeks.load(Relaxed) == self.began;
        let tried = if unmoved { &self.tried[..] } else { &[] };
        let mut held = open.quota.lease(0, "delivery readiness")?;
        let (view, catalog) = open.newest()?;
        for mut sink in owed_sinks(open, &mut held, &mut 0)? {
            let Some(runner) = Runner::of(open, &sink.name)? else {
                continue;
            };
            if has_ready_delivery((open, &view, &catalog), &runner, &mut sink, tried)? {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }
}

/// What runs a sink's deliveries, as the declarations and connections are now.
enum Runner {
    /// Host code, handed every value its reader may see. A row too large for memory waits.
    Code(Arc<ConnectedSink>),
    /// A SQL function, which reads as an administrator only the values it binds. A memory
    /// refusal is returned.
    Function {
        sink: Arc<Owned<Named>>,
        function: Arc<Owned<Function>>,
    },
}

impl Runner {
    /// The runner of sink `name`: `None` for a sink not declared, or a callback sink with no
    /// code connected. A function sink whose function the store does not hold is damage.
    fn of(open: &Open, name: &str) -> Result<Option<Self>> {
        let (view, catalog) = open.newest()?;
        let Some(entry) = catalog.named.get(&(Kind::Sink, name.to_owned())) else {
            return Ok(None);
        };
        let (NamedDeclaration::Sink(sink), _) = &***entry else {
            return Ok(None);
        };
        let Some(function) = sink.sink_type.function() else {
            return Ok(locked(&open.deliveries.callbacks)
                .get(name)
                .cloned()
                .map(Self::Code));
        };
        let missing = || view.damaged("invalid stored event dependency");
        let function = catalog.function_entry(function).ok_or_else(missing)?;
        Ok(Some(Self::Function {
            sink: Arc::clone(entry),
            function: Arc::clone(function),
        }))
    }

    /// Where this runner was read.
    fn identity(&self) -> Identity {
        match self {
            Self::Code(code) => Identity::Code(code.generation),
            Self::Function { sink, function } => {
                Identity::Function(Arc::downgrade(sink), Arc::downgrade(function))
            }
        }
    }
}

/// Where a runner was read, kept without keeping it alive: the connection's generation, or the
/// sink's declaration and its function's entry. A new connection or declaration is a new one.
enum Identity {
    Code(u64),
    Function(Weak<Owned<Named>>, Weak<Owned<Function>>),
}

impl Identity {
    /// Whether `runner` was read from the same connection, or the same declaration and function.
    fn is(&self, runner: &Runner) -> bool {
        match (self, runner) {
            (Self::Code(generation), Runner::Code(code)) => *generation == code.generation,
            (
                Self::Function(sink, function),
                Runner::Function {
                    sink: s,
                    function: f,
                },
            ) => {
                std::ptr::eq(sink.as_ptr(), Arc::as_ptr(s))
                    && std::ptr::eq(function.as_ptr(), Arc::as_ptr(f))
            }
            _ => false,
        }
    }
}

/// Makes at most 256 host calls and SQL attempts in total, taking sinks in turn. A disconnected
/// callback contributes its waiting count without reading events. Does nothing while another
/// pass, a PURGE or a seek runs. Every failure of a refused SQL write is named in `report`.
pub(crate) fn deliver(open: &Open, report: &mut MaintenanceReport) -> Result<DeliveryPass> {
    report.delivered = Some(0);
    let Some(_pass) = try_locked(&open.deliveries.active) else {
        return DeliveryPass::new(open, open.deliveries.passes_and_seeks.load(Relaxed));
    };
    let mut pass = PassState::begin(open)?;
    let called = calls(open, &mut pass);
    // The last answer and the skipped deliveries are saved however the calls end, so code that
    // has answered is not called again for the same delivery.
    let saved = pass.flush(open);
    // Confirmed deliveries are reported however the pass ends.
    report.delivered = Some(pass.report.delivered);
    let ran = match (called, saved) {
        (Ok(()), saved) => saved,
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(save)) => {
            let failed = format!("delivery stopped, and then saving host answers failed: {save}");
            pass.failure.get_or_insert(failed);
            Err(error)
        }
    };
    if let Some(failure) = pass.failure.take() {
        report.failure = Some(failure);
    }
    ran?;
    // Only a pass whose answers and skipped deliveries are saved keeps its scans for the next.
    pass.end(open);
    Ok(pass.report)
}

/// Makes the pass's calls, one sink after another.
fn calls(open: &Open, pass: &mut PassState) -> Result<()> {
    let mut calls = 0;
    while calls < PASS_CALLS && pass.sinks.iter().any(|sink| !sink.done) {
        for at in 0..pass.sinks.len() {
            if calls == PASS_CALLS || pass.sinks[at].done {
                continue;
            }
            pass.at = at;
            // Looked up before every call: code connected or disconnected, or a sink declared
            // again, during the pass is what the next call uses.
            let Some(runner) = Runner::of(open, &pass.sinks[at].name)? else {
                pass.sinks[at].done = true;
                continue;
            };
            if let Runner::Function { .. } = runner {
                // Host answers and skipped deliveries are saved before SQL takes the turn.
                pass.flush(open)?;
            }
            let state = &mut pass.sinks[at];
            let Some(next) = take_delivery(open, &runner, state, &mut pass.report)? else {
                state.done = true;
                continue;
            };
            // Made before anything commits, so counting the delivery afterwards cannot fail.
            open.deliveries.reserve_counters(&open.quota, &next.sink)?;
            match &runner {
                Runner::Function { function, .. } => {
                    // Checked before the saved values are bound, and again under the turn.
                    admit_code(open, function)?;
                    calls += 1;
                    run_sql_delivery(open, (&runner, function), next, pass)?;
                }
                Runner::Code(code) => {
                    // The answer stays in `last` until the commit that saves it succeeds.
                    let admitted = admit_delivery(open, &runner, pass.last.as_ref(), next)?;
                    if let Some(last) = pass.last.take().filter(|_| admitted.last_settled) {
                        pass.confirm(open, &last);
                    }
                    if admitted.reconnected {
                        // Chosen for code no longer connected: the sink goes back to its saved
                        // place and waits for the next pass, which runs the code connected then.
                        pass.reselect(open)?;
                        pass.sinks[at].done = true;
                        continue;
                    }
                    let Some(marked) = admitted.marked else {
                        continue;
                    };
                    calls += 1;
                    pass.report.progressed = true;
                    pass.last = Some(invoke_sink(open, code, marked));
                    pass.answered(&runner)?;
                }
            }
        }
    }
    Ok(())
}

/// Runs the sink's SQL function for `selected` and commits its writes with the sink's bookmark.
///
/// The saved values are bound before the writer's turn is taken, since that reads only the
/// chosen event. Under the turn it checks that the Rust code the function's write needs is
/// here, and that the delivery is still owed by the same sink and function. Only then are old
/// events deleted for room, without waiting, and the check of the delivery is made again, since
/// that can delete the event. A delivery no longer owed is chosen afresh from the sink's saved
/// place.
fn run_sql_delivery(
    open: &Open,
    (runner, function): (&Runner, &Function),
    mut selected: Selected,
    pass: &mut PassState,
) -> Result<()> {
    let generation = open.cancelled.load(Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut held = open.quota.lease(0, "SQL delivery")?;
    let params = match bind(&function.reads, &mut selected.event.payload, &mut held) {
        Ok(params) => params,
        Err(error) => return save_refused_delivery(open, runner, &selected, pass, error.into()),
    };
    let turn = open.turn()?;
    admit_code(open, function)?;
    if !still_bound(open, runner, &selected)? {
        drop(turn);
        return pass.reselect(open);
    }
    pass.report.progressed = true;
    let turn = turn.delete_old_events_without_waiting()?;
    if !still_bound(open, runner, &selected)? {
        drop(turn);
        return pass.reselect(open);
    }
    let mut stage = turn.stage(true, &Reader::admin())?;
    let text = function.declared.text.as_str();
    let ran = crate::sql::charge(text, &stage.quota).and_then(|parsing| {
        open.observed(text, || {
            stage.run(&function.plan, (text, parsing, None), &params, generation)
        })
    });
    let committed = match ran {
        Err(error) if stage.changes.missing_pages.is_some() => {
            Err(stage.release_and_delete_old_events(error))
        }
        Err(error) => {
            drop(stage);
            Err(Refusal::from(error))
        }
        Ok(_) => match complete(stage.work().changes, &mut held, &selected, now) {
            Ok(()) => stage.commit_delivery(Engine),
            Err(error) => {
                drop(stage);
                Err(Refusal::from(error))
            }
        },
    };
    let Err(refusal) = committed else {
        pass.report.delivered += 1;
        open.deliveries.update_counters(&selected.sink, |c| {
            c.metrics.delivered += 1;
            c.metrics.retried += u64::from(selected.source.found().attempts > 0);
        });
        return Ok(());
    };
    save_refused_delivery(open, runner, &selected, pass, refusal)
}

/// Refuses with `CallbackMissing`, changing nothing, a SQL delivery whose function writes a
/// table with a trigger that runs Rust code this open was not given. The delivery stays owed.
fn admit_code(open: &Open, function: &Function) -> Result<()> {
    if !open.triggers.without_code {
        return Ok(());
    }
    match function.plan.written_table() {
        Some(table) => open.triggers.admit(&open.newest()?.1, table),
        None => Ok(()),
    }
}

/// Handles a SQL sink delivery that failed.
///
/// If the SQL function itself refused (for example, it broke a rule) and nothing went wrong
/// while cleaning up, `function failed` is recorded on the sink in a separate commit. Delivery
/// to this sink stops for the rest of the pass and the sink is rewound, so the same delivery is
/// tried again in a later cycle and no later delivery goes ahead of it.
///
/// Any other error is returned and nothing is saved. Missing Rust code and out-of-memory errors
/// come back unchanged. If cleanup failed, the cleanup error is returned instead of the
/// function's error. The report names each failure without row values.
fn save_refused_delivery(
    open: &Open,
    runner: &Runner,
    selected: &Selected,
    pass: &mut PassState,
    refusal: Refusal,
) -> Result<()> {
    let Refusal {
        error,
        reclaim,
        rollback,
    } = refusal;
    if reclaim.is_some() || rollback.is_some() {
        let steps = [
            (&reclaim, "deleting old events"),
            (&rollback, "saving the rolled-back firings"),
        ];
        let failed: Vec<_> = steps
            .iter()
            .filter(|(error, _)| error.is_some())
            .map(|(_, step)| *step)
            .collect();
        let sink = &selected.sink;
        pass.failure = Some(format!(
            "sink '{sink}': the function's write was refused, and then {} failed",
            failed.join(" and ")
        ));
    }
    if is_memory_or_missing_code(&error) {
        return Err(error);
    }
    if let Some(cleanup) = rollback.or(reclaim) {
        return Err(*cleanup);
    }
    if !is_function_refusal(&error) {
        return Err(error);
    }
    let now = crate::system::now_millis(&*open.clock);
    // Saved only while the same sink and function still owe the same delivery.
    let saved = with_outcome_saved(open, None, |changes, _| {
        if !same_runner(open, runner, &selected.sink)? || !still_owed(changes, selected)? {
            return Ok(false);
        }
        save_function_failure(changes, selected, now).map(|()| true)
    })?
    .stage_result;
    pass.reselect(open)?;
    if saved {
        pass.sinks[pass.at].done = true;
        pass.report.deferred += 1;
        let id = (selected.id.0, selected.id.1.as_str());
        pass.report
            .note_tried_and_owed(&selected.sink, id, runner)?;
    }
    Ok(())
}

/// Whether `error` is the function's own refusal: a statement error, a broken rule, a veto. An
/// engine error, missing Rust code or a memory refusal is not, even inside a trigger's failure.
fn is_function_refusal(error: &Error) -> bool {
    match error {
        Error::CallbackMissing { .. } => false,
        Error::TriggerFunctionFailed { error, .. } => is_function_refusal(error),
        error => !error.is_engine_error(),
    }
}

/// Whether `error` is returned as it is, ahead of any failure to clean up after it: a memory
/// refusal or missing Rust code, even inside a trigger's failure.
fn is_memory_or_missing_code(error: &Error) -> bool {
    match error {
        Error::MemoryLimitExceeded { .. } | Error::CallbackMissing { .. } => true,
        Error::TriggerFunctionFailed { error, .. } => is_memory_or_missing_code(error),
        _ => false,
    }
}

/// The parameters of a SQL sink's function: the saved values of the columns it reads, moved
/// out of `payload` under `table.column`. The map is charged to `held` before any value moves.
/// A function that reads no row takes none.
fn bind(
    reads: &RowRead,
    payload: &mut SinkPayload,
    held: &mut Lease,
) -> Result<HashMap<String, Value>> {
    let RowRead::Columns { table, columns } = reads else {
        return Ok(HashMap::new());
    };
    let values = match payload {
        SinkPayload::Row {
            table: saved,
            values,
            ..
        } if *saved == *table => values,
        _ => {
            let detail = format!("saved event does not supply table '{table}'");
            return Err(Error::PlanError(detail));
        }
    };
    let keys: usize = columns
        .iter()
        .map(|column| table.len() + 1 + column.len())
        .sum();
    let entries = columns.len() as u64 * crate::memory::node::<(String, Value)>();
    held.grow(entries + keys as u64)?;
    let mut params = HashMap::with_capacity(columns.len());
    for column in columns {
        let Some(value) = values.remove(column) else {
            let detail = format!("saved event does not contain column '{table}.{column}'");
            return Err(Error::PlanError(detail));
        };
        params.insert(format!("{table}.{column}"), value);
    }
    Ok(params)
}

/// Marks a SQL delivery as done, in the same commit as the function's writes. If the delivery
/// came from the event log, the sink's bookmark moves past that event, and any other deliveries
/// it passes are saved as pending. If the delivery was already pending, its pending record is
/// deleted. Either way the sink's waiting count drops by one and its last-delivery time is set.
fn complete(
    changes: &mut ChangeSet,
    held: &mut Lease,
    selected: &Selected,
    now: i64,
) -> Result<()> {
    if selected.source == Source::Log {
        let to = (selected.sink.as_str(), selected.id.0.following());
        advance_sink_and_save_pending(changes, held, to, Some(selected.pending_id()))?;
    }
    let found = selected.source.pending();
    settle(
        changes,
        selected.pending_id(),
        found,
        DeliveryOutcome::Delivered,
        now,
    )
}

/// Saves `function failed` as the sink's last failure, and one more attempt on a delivery that is
/// already pending. The delivery stays owed.
fn save_function_failure(changes: &mut ChangeSet, selected: &Selected, now: i64) -> Result<()> {
    let found = selected.source.pending();
    settle(
        changes,
        selected.pending_id(),
        found,
        DeliveryOutcome::FunctionFailed,
        now,
    )
}

/// Calls the sink's code, once the mark is saved. Changes nothing in the store.
fn invoke_sink(open: &Open, sink: &ConnectedSink, marked: Marked) -> Finished {
    let Marked(selected) = marked;
    let called = open
        .deliveries
        .during_sink_call(|| (sink.code)(&selected.event));
    let Selected {
        sink,
        id,
        source,
        identity,
        ..
    } = selected;
    let panicked = |_| Err(SinkError::OutcomeUncertain("host callback panicked".into()));
    let outcome = match called.unwrap_or_else(panicked) {
        Ok(()) => DeliveryOutcome::Delivered,
        Err(SinkError::Transient(_)) => DeliveryOutcome::Retry,
        Err(SinkError::OutcomeUncertain(_)) => DeliveryOutcome::Uncertain,
        Err(SinkError::Permanent(_)) => DeliveryOutcome::Permanent,
    };
    Finished {
        sink,
        id,
        found: source.found(),
        outcome,
        _identity: identity,
    }
}

/// Where this pass stands in each sink's pending records and in the log.
struct PassState {
    sinks: Vec<SinkState>,
    /// The sink being chosen for.
    at: usize,
    /// The answer not saved yet.
    last: Option<Finished>,
    report: DeliveryPass,
    /// The failures of a refused SQL write and of cleaning up after it, when cleaning up failed.
    failure: Option<String>,
    /// Charges `sinks`.
    _held: Lease,
}

/// Where the pass stands for one sink.
struct SinkState {
    name: String,
    /// The last pending delivery looked at or called.
    pending_after: Option<(EventId, String)>,
    /// The pending ones are all looked at; the log is next.
    in_log: bool,
    /// The first event the scan has not looked at.
    scan: EventId,
    /// The scan skipped a delivery it could not make now: the sink's reader may not see the
    /// row, or the row did not fit in memory. It is saved as pending when the pass next saves.
    skipped: bool,
    /// A row did not fit in memory.
    refused: bool,
    /// Nothing more to choose in this pass.
    done: bool,
    /// Charges the name and the pending place.
    held: Lease,
}

/// The sinks a pass can deliver to that are owed something, each at the later of its saved
/// place and the scan an earlier pass kept. A callback sink with no code connected adds its
/// `waiting` to `deferred`.
fn owed_sinks(open: &Open, held: &mut Lease, deferred: &mut u64) -> Result<Vec<SinkState>> {
    let (view, catalog) = open.newest()?;
    let mut sinks = Vec::new();
    for (declared, _) in catalog.named_values() {
        let NamedDeclaration::Sink(sink) = declared else {
            continue;
        };
        let Some(position) = view.sink_position(&sink.name, held)? else {
            continue;
        };
        let runnable = sink.sink_type.function().is_some() || open.deliveries.connected(&sink.name);
        if !runnable || position.waiting == 0 {
            *deferred += position.waiting;
            continue;
        }
        let scan = open.deliveries.kept_scan(&sink.name);
        held.room(&mut sinks, usize::MAX)?;
        let named = open
            .quota
            .lease((sink.name.len() + 128) as u64, "delivery pass")?;
        sinks.push(SinkState {
            name: sink.name.clone(),
            pending_after: None,
            in_log: false,
            scan: scan.map_or(position.next, |scan| scan.max(position.next)),
            skipped: false,
            refused: false,
            done: false,
            held: named,
        });
    }
    Ok(sinks)
}

impl SinkState {
    /// Notes `(event, route)` as the last pending delivery looked at. The new route's memory is
    /// counted against the memory limit before it is copied, and the old route's only once the
    /// old copy is gone.
    fn passed(&mut self, event: EventId, route: &str) -> Result<()> {
        let before = self
            .pending_after
            .as_ref()
            .map_or(0, |(_, route)| route.len());
        self.held.grow(route.len() as u64)?;
        self.pending_after = Some((event, route.to_owned()));
        self.held.shrink(before as u64);
        Ok(())
    }
}

impl PassState {
    /// The sinks that are owed something and can run, for a pass that begins now.
    fn begin(open: &Open) -> Result<Self> {
        let began = open.deliveries.passes_and_seeks.fetch_add(1, Relaxed) + 1;
        let mut report = DeliveryPass::new(open, began)?;
        let mut held = open.quota.lease(0, "delivery pass")?;
        let sinks = owed_sinks(open, &mut held, &mut report.deferred)?;
        Ok(Self {
            sinks,
            at: 0,
            last: None,
            report,
            failure: None,
            _held: held,
        })
    }

    /// Notes the answer in `last` before it is saved: the sink's place among its pending
    /// deliveries moves past it, and one to be tried again is deferred and left out of readiness.
    fn answered(&mut self, runner: &Runner) -> Result<()> {
        let Some(finished) = &self.last else {
            return Ok(());
        };
        let state = &mut self.sinks[self.at];
        if state
            .pending_after
            .as_ref()
            .is_none_or(|after| *after < finished.id)
        {
            state.passed(finished.id.0, &finished.id.1)?;
        }
        let outcome = finished.outcome;
        if matches!(outcome, DeliveryOutcome::Retry | DeliveryOutcome::Uncertain) {
            self.report.deferred += 1;
            let id = (finished.id.0, finished.id.1.as_str());
            self.report
                .note_tried_and_owed(&finished.sink, id, runner)?;
        }
        Ok(())
    }

    /// Counts a host call's answer, once the commit that settled it is saved, in the pass's and
    /// the sink's counters, which were made when the delivery was chosen. Allocates nothing.
    fn confirm(&mut self, open: &Open, finished: &Finished) {
        let outcome = finished.outcome;
        let delivered = outcome == DeliveryOutcome::Delivered;
        self.report.delivered += u64::from(delivered);
        let found = finished.found;
        let uncertain =
            outcome == DeliveryOutcome::Uncertain || found.state == PendingState::InFlight;
        open.deliveries.update_counters(&finished.sink, |counters| {
            let metrics = &mut counters.metrics;
            metrics.delivered += u64::from(delivered);
            metrics.window_refused &= !delivered;
            metrics.retried += u64::from(found.attempts > 0);
            metrics.uncertain += u64::from(uncertain);
            metrics.permanent_failures += u64::from(outcome == DeliveryOutcome::Permanent);
        });
    }

    /// Saves, in one bookkeeping commit, the last host call's answer, each sink's skipped
    /// deliveries as pending with its `next` moved to the end of its scan, and `out of memory`
    /// for a sink whose row did not fit. Once saved, the answer is counted if it settled its
    /// delivery, and the skips are cleared, so nothing is saved twice.
    fn flush(&mut self, open: &Open) -> Result<()> {
        let last = self.last.take();
        let moved = |sink: &&SinkState| sink.skipped || sink.refused;
        if last.is_none() && !self.sinks.iter().any(|sink| moved(&sink)) {
            return Ok(());
        }
        let sinks = &self.sinks;
        let saved = with_outcome_saved(open, last.as_ref(), |changes, held| {
            for sink in sinks.iter().filter(moved) {
                if sink.skipped {
                    advance_sink_and_save_pending(changes, held, (&sink.name, sink.scan), None)?;
                }
                if let Some(mut position) = changes.staged_position(&sink.name)?
                    && sink.refused
                {
                    position.last_failure = Some(DeliveryFailure::OutOfMemory);
                    changes.put_sink_position(&sink.name, &position)?;
                }
            }
            Ok(())
        })?;
        for sink in &mut self.sinks {
            (sink.skipped, sink.refused) = (false, false);
        }
        if let Some(last) = last.filter(|_| saved.last_settled) {
            self.confirm(open, &last);
        }
        Ok(())
    }

    /// Puts the current sink back at its saved place: its pending deliveries from the first,
    /// then the log from its `next`.
    fn reselect(&mut self, open: &Open) -> Result<()> {
        let state = &mut self.sinks[self.at];
        let mut held = open.quota.lease(0, "sink")?;
        let position = open.newest()?.0.sink_position(&state.name, &mut held)?;
        state.scan = position.map_or(state.scan, |position| position.next);
        state.held.shrink(
            state
                .pending_after
                .take()
                .map_or(0, |(_, route)| route.len()) as u64,
        );
        (state.in_log, state.skipped) = (false, false);
        Ok(())
    }

    /// Keeps each sink's scan for the next pass.
    fn end(&self, open: &Open) {
        for sink in &self.sinks {
            // A sink whose counters cannot be kept is scanned again from its `next`.
            let _ =
                open.deliveries
                    .with_or_create_sink_counters(&open.quota, &sink.name, |counters| {
                        counters.scan = Some(sink.scan);
                    });
        }
    }
}

/// How a delivery ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeliveryOutcome {
    Delivered,
    /// The sink gave up on the event for good. It is finished.
    Permanent,
    /// It is tried again in a later pass.
    Retry,
    /// The sink said so, or it panicked: it may have acted. It is tried again.
    Uncertain,
    /// The sink's SQL function was refused. It is tried again in a later cycle.
    FunctionFailed,
}

/// What `next_candidate` found at a sink's next owed delivery.
enum Candidate {
    /// Its event, ready to hand over.
    Chosen(Selected),
    /// A delivery that cannot be made now and stays owed: its row is gone or hidden from the
    /// sink's reader, or, with `stalled`, did not fit in memory for host code.
    Passed {
        from_log: bool,
        stalled: Option<Stalled>,
    },
    /// No delivery is left, or a SQL sink reached one it may not pass.
    End,
}

/// A delivery whose row did not fit in memory, with the memory its route takes.
struct Stalled {
    event: EventId,
    route: String,
    _held: Lease,
}

/// Chooses the sink's next delivery for the pass. Counts each log entry it examines and each
/// delivery it passes over as deferred. For a row that did not fit in memory it also moves the
/// sink's memory-refusal counters, marks `out of memory` to be saved as its last failure when
/// the pass next saves, and notes the delivery as tried and owed.
fn take_delivery(
    open: &Open,
    runner: &Runner,
    state: &mut SinkState,
    pass: &mut DeliveryPass,
) -> Result<Option<Selected>> {
    let examined = |sink: &str| {
        open.deliveries
            .with_or_create_sink_counters(&open.quota, sink, |counters| {
                counters.metrics.entries_examined += 1
            })
    };
    // One view for the whole choice, let go before the writer's turn is taken.
    let (view, catalog) = open.newest()?;
    let looked = (open, &view, &*catalog);
    loop {
        let (from_log, stalled) = match next_candidate(looked, runner, state, &|_, _, _| false)? {
            Candidate::End => return Ok(None),
            Candidate::Chosen(selected) => {
                if selected.source == Source::Log {
                    examined(&state.name)?;
                }
                return Ok(Some(selected));
            }
            Candidate::Passed { from_log, stalled } => (from_log, stalled),
        };
        if from_log {
            examined(&state.name)?;
        }
        if let Some(stalled) = stalled {
            state.refused = true;
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |counters| {
                    counters.metrics.window_refusals += 1;
                    counters.metrics.window_refused = true;
                })?;
            let id = (stalled.event, stalled.route.as_str());
            pass.note_tried_and_owed(&state.name, id, runner)?;
        }
        pass.deferred += 1;
    }
}

/// Whether the sink has a delivery ready now, found as a pass would find it. A delivery in
/// `tried` that the same runner tried and left owed is passed over. Counts nothing.
fn has_ready_delivery(
    looked: (&Open, &View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    tried: &[Tried],
) -> Result<bool> {
    let skip = |sink: &str, event: EventId, route: &str| {
        let same = |tried: &&Tried| tried.sink == sink && tried.id.0 == event;
        tried
            .iter()
            .filter(same)
            .any(|tried| tried.id.1 == route && tried.by.is(runner))
    };
    loop {
        match next_candidate(looked, runner, state, &skip)? {
            Candidate::Chosen(_) => return Ok(true),
            Candidate::End => return Ok(false),
            Candidate::Passed { .. } => {}
        }
    }
}

/// The sink's next owed delivery: first what is pending, then the log from where its scan
/// stands. The sink's place moves past each delivery looked at. Of an event's routes to the
/// sink, the first by name is chosen; the others become pending with it and are chosen next. A
/// delivery `skip` names is passed over without a look, except that a SQL sink stops there,
/// since a refused SQL delivery holds back the sink's deliveries after it. A SQL function's
/// memory refusal is returned. Whether a reader may see a row is checked against the tables and
/// grants as they are now, not as they were when the event was saved. Counts nothing.
fn next_candidate(
    looked: (&Open, &View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    skip: &dyn Fn(&str, EventId, &str) -> bool,
) -> Result<Candidate> {
    let (open, view, _) = looked;
    // Charges the copy of the sink's name, and the route last read.
    let mut probe = open
        .quota
        .lease(state.name.len() as u64, "delivery choice")?;
    let name = state.name.clone();
    let named = probe.bytes();
    let stops = matches!(runner, Runner::Function { .. });
    while !state.in_log {
        probe.shrink(probe.bytes() - named);
        let mut next = None;
        let after = state
            .pending_after
            .as_ref()
            .map(|(event, route)| PendingId {
                sink: &name,
                event: *event,
                route,
            });
        view.pending_deliveries(&name, after, &mut |id, delivery| {
            probe.grow(id.route.len() as u64)?;
            next = Some((id.event, id.route.to_owned(), delivery));
            Ok(false)
        })?;
        let Some((event, route, found)) = next else {
            state.in_log = true;
            break;
        };
        state.passed(event, &route)?;
        if skip(&name, event, &route) {
            if stops {
                return Ok(Candidate::End);
            }
            continue;
        }
        let choice = choose(looked, runner, (&name, event, &route))?;
        if let Choice::Chosen { event, held } = choice {
            let source = Source::Pending(found);
            return Selected::new(&name, event, source, held).map(Candidate::Chosen);
        }
        let stalled = Stalled::of(&choice, event, route, &mut probe);
        return Ok(Candidate::Passed {
            from_log: false,
            stalled,
        });
    }
    loop {
        probe.shrink(probe.bytes() - named);
        let mut candidate = None;
        view.events_oldest_first((Included(state.scan), Unbounded), &mut |id, bytes| {
            state.scan = id.following();
            let route = view
                .routes_to_sink(bytes, &name)?
                .map(|route| route.route)
                .min();
            if let Some(route) = route {
                probe.grow(route.len() as u64)?;
                candidate = Some((id, route.to_owned()));
            }
            Ok(candidate.is_none())
        })?;
        let Some((event, route)) = candidate else {
            return Ok(Candidate::End);
        };
        if skip(&name, event, &route) {
            if stops {
                return Ok(Candidate::End);
            }
            state.skipped = true;
            continue;
        }
        let choice = choose(looked, runner, (&name, event, &route))?;
        if let Choice::Chosen { event, held } = choice {
            // Its other routes, pending once it is marked, are looked at next.
            state.in_log = false;
            return Selected::new(&name, event, Source::Log, held).map(Candidate::Chosen);
        }
        state.skipped = true;
        let stalled = Stalled::of(&choice, event, route, &mut probe);
        return Ok(Candidate::Passed {
            from_log: true,
            stalled,
        });
    }
}

impl Stalled {
    /// The delivery `(event, route)` when `choice` is a memory refusal. The route's memory,
    /// counted against the memory limit in `probe`, moves with it.
    fn of(choice: &Choice, event: EventId, route: String, probe: &mut Lease) -> Option<Self> {
        if !matches!(choice, Choice::MemoryRefused) {
            return None;
        }
        let held = probe.split(route.len() as u64);
        Some(Self {
            event,
            route,
            _held: held,
        })
    }
}

/// What `choose` found for one delivery.
enum Choice {
    /// The event to hand over, with the memory it holds.
    Chosen { event: SinkEvent, held: Lease },
    /// The event is gone, erased, no longer routed to the sink, or hidden from its reader.
    Unavailable,
    /// The row does not fit in memory now, for host code.
    MemoryRefused,
}

/// The event `id` for the sink by `route`, read while the store lends its record.
fn choose(
    (open, view, catalog): (&Open, &View, &Catalog),
    runner: &Runner,
    (name, id, route): (&str, EventId, &str),
) -> Result<Choice> {
    let mut held = open.quota.lease(0, "delivery")?;
    let mut event = None;
    let read = view.events_oldest_first((Included(id), Included(id)), &mut |_, bytes| {
        let record = read_event(bytes).ok_or_else(|| view.damaged("an invalid event record"))?;
        let looked = (view, catalog);
        event = sink_event(looked, runner, (name, id, route), record, &mut held)?;
        Ok(false)
    });
    match read {
        Err(Error::MemoryLimitExceeded { .. }) if matches!(runner, Runner::Code(_)) => {
            Ok(Choice::MemoryRefused)
        }
        read => {
            read?;
            Ok(event.map_or(Choice::Unavailable, |event| Choice::Chosen { event, held }))
        }
    }
}

/// Builds the `SinkEvent` for the sink by `route` and charges its memory to `held`. Returns
/// `None` unless the saved event is kept and lists this sink and route, and either it is a row
/// whose table still exists, or it is a tick. Host code is handed a row its reader can see, with
/// every value, and a tick only when an administrator connected it. A SQL function is handed only
/// the values it reads.
fn sink_event(
    (view, catalog): (&View, &Catalog),
    runner: &Runner,
    (name, id, route): (&str, EventId, &str),
    record: StoredEvent<'_>,
    held: &mut Lease,
) -> Result<Option<SinkEvent>> {
    let StoredEvent::Kept(record) = record else {
        return Ok(None);
    };
    let Some(listened) = record.routes_to(name).find(|r| r.route == route) else {
        return Ok(None);
    };
    let event = |payload| SinkEvent {
        event_id: id,
        route: route.to_owned(),
        event_type: listened.event_type.to_owned(),
        payload,
        tx: id.commit(),
    };
    held.grow((route.len() + listened.event_type.len()) as u64)?;
    let Some(header) = record.row_header() else {
        let handed = match runner {
            Runner::Code(code) => code.reader.is_admin(),
            Runner::Function { .. } => true,
        };
        let (Some(schedule), true) = (record.subject(), handed) else {
            return Ok(None);
        };
        held.grow(schedule.len() as u64)?;
        let schedule = schedule.to_owned();
        return Ok(Some(event(SinkPayload::ScheduleDue { schedule })));
    };
    let Some(table) = catalog.by_id(header.table) else {
        return Ok(None);
    };
    let values = match runner {
        Runner::Code(code) => {
            let values = record.row_values(view, held, |_| true)?;
            let mut seeing = held.split(0);
            let seen = match Visible::new(table, catalog, &code.reader, &mut seeing) {
                Ok(mut visible) => visible.sees(view, |at| {
                    let column = &table.meta.columns[at].name;
                    values.get(column).or_else(|| table.missing.get(at))
                })?,
                Err(Error::PrincipalRequired { .. }) => false,
                Err(error) => return Err(error),
            };
            if !seen {
                return Ok(None);
            }
            values
        }
        Runner::Function { function, .. } => match &function.reads {
            RowRead::Columns { columns, .. } => {
                let wanted = |name: &str| columns.iter().any(|column| column == name);
                record.row_values(view, held, wanted)?
            }
            RowRead::Nothing => BTreeMap::new(),
        },
    };
    let Some(operation) = RowOperation::from_event_type(record.event_type()) else {
        return Ok(None);
    };
    held.grow(header.table_name.len() as u64)?;
    Ok(Some(event(SinkPayload::Row {
        table: header.table_name.to_owned(),
        operation,
        values,
    })))
}

/// In one commit, saves the last call's outcome and marks `next` in flight, so each delivery costs
/// one sync. Under the writer's turn it first looks again whether `next` is still owed. An
/// outcome for a delivery removed meanwhile changes neither `waiting` nor a pending record.
/// When `next` is no longer owed, the sink is not called and the pass chooses again.
fn admit_delivery(
    open: &Open,
    runner: &Runner,
    last: Option<&Finished>,
    next: Selected,
) -> Result<Admitted> {
    let saved = with_outcome_saved(open, last, |changes, held| {
        if !same_runner(open, runner, &next.sink)? {
            return Ok(None);
        }
        advance_sink_and_mark_in_flight(changes, held, &next).map(Some)
    })?;
    Ok(Admitted {
        last_settled: saved.last_settled,
        reconnected: saved.stage_result.is_none(),
        marked: (saved.stage_result == Some(true)).then_some(Marked(next)),
    })
}

/// What `admit_delivery` committed.
struct Admitted {
    /// The last call's answer was saved against its delivery.
    last_settled: bool,
    /// The sink's code was disconnected or replaced after the delivery was chosen, so nothing
    /// was marked.
    reconnected: bool,
    /// The next delivery, marked in flight; `None` when it is no longer owed.
    marked: Option<Marked>,
}

/// What `with_outcome_saved` committed.
struct OutcomeSaved<T> {
    /// The last call's answer was saved against its delivery.
    last_settled: bool,
    /// What the commit's own staging returned.
    stage_result: T,
}

/// Stages `stage` in one bookkeeping commit that first saves the outcome of the call `last`.
fn with_outcome_saved<T>(
    open: &Open,
    last: Option<&Finished>,
    stage: impl FnOnce(&mut ChangeSet, &mut Lease) -> Result<T>,
) -> Result<OutcomeSaved<T>> {
    let mut held = open.quota.lease(0, "skipped deliveries")?;
    let mut staged = open.turn()?.begin()?;
    let changes = &mut *staged.work().changes;
    let settled = match last {
        Some(last) => finish(changes, last, crate::system::now_millis(&*open.clock))?,
        None => false,
    };
    let staged_value = stage(changes, &mut held)?;
    staged.commit(Bookkeeping)?;
    Ok(OutcomeSaved {
        last_settled: settled,
        stage_result: staged_value,
    })
}

/// Saves the answer of a call whose delivery is still marked in flight, and answers whether it
/// did. A delivery erased or moved past by a seek meanwhile is left as it is.
fn finish(changes: &mut ChangeSet, last: &Finished, now: i64) -> Result<bool> {
    let id = PendingId {
        sink: &last.sink,
        event: last.id.0,
        route: &last.id.1,
    };
    let marked = PendingDelivery {
        attempts: last.found.attempts,
        state: PendingState::InFlight,
    };
    if changes.staged_pending(id)? != Some(marked) {
        return Ok(false);
    }
    settle(changes, id, Some(last.found), last.outcome, now).map(|()| true)
}

/// Stages the end of delivery `id` with `outcome`: its sink's position, and its pending record.
/// `found` is the record as the delivery was chosen, `None` for one taken from the log that has
/// none. A position missing, or with nothing waiting for a finished delivery, is damage.
fn settle(
    changes: &mut ChangeSet,
    id: PendingId<'_>,
    found: Option<PendingDelivery>,
    outcome: DeliveryOutcome,
    now: i64,
) -> Result<()> {
    let damaged = || changes.base().damaged("inconsistent sink position");
    let position = changes.staged_position(id.sink)?.ok_or_else(damaged)?;
    let update = after_outcome(position, found, outcome, now).ok_or_else(damaged)?;
    match (update.pending, found) {
        (Some(pending), _) => changes.put_pending(id, pending)?,
        (None, Some(_)) => changes.remove_pending(id)?,
        (None, None) => {}
    }
    changes.put_sink_position(id.sink, &update.position)
}

/// The sink's position after a delivery ended with `outcome`, and its pending record. `found` is
/// the record as the delivery was chosen, `None` for one taken from the log that has none. A
/// finished delivery leaves `waiting`, and `None` is answered if nothing was waiting; one
/// delivered sets the time of the last delivery. A failed SQL function keeps the delivery owed
/// and counts one more attempt only on a record it already has.
fn after_outcome(
    mut position: SinkPosition,
    found: Option<PendingDelivery>,
    outcome: DeliveryOutcome,
    now: i64,
) -> Option<OutcomeUpdate> {
    use DeliveryOutcome::*;
    let tried = found.unwrap_or(PendingDelivery {
        attempts: 0,
        state: PendingState::Waiting,
    });
    let again = |state| PendingDelivery {
        attempts: tried.attempts + 1,
        state,
    };
    let retried = match tried.state {
        PendingState::Waiting => PendingState::Waiting,
        _ => PendingState::Uncertain,
    };
    let (pending, failure) = match outcome {
        Delivered => (None, None),
        Permanent => (None, Some(DeliveryFailure::Permanent)),
        Retry => (Some(again(retried)), Some(DeliveryFailure::Transient)),
        Uncertain => (
            Some(again(PendingState::Uncertain)),
            Some(DeliveryFailure::Uncertain),
        ),
        FunctionFailed => (
            found.map(|found| again(found.state)),
            Some(DeliveryFailure::Function),
        ),
    };
    if matches!(outcome, Delivered | Permanent) {
        position.waiting = position.waiting.checked_sub(1)?;
    }
    if outcome == Delivered {
        position.last_delivered_at_ms = Some(now);
    }
    position.last_failure = failure.or(position.last_failure);
    Some(OutcomeUpdate { position, pending })
}

/// A sink's position after a delivery, and the delivery's pending record: `None` removes it.
struct OutcomeUpdate {
    position: SinkPosition,
    pending: Option<PendingDelivery>,
}

/// Marks `next` in flight when it is still owed. One chosen from the log moves the sink's `next`
/// past it, and the deliveries it passes become pending.
fn advance_sink_and_mark_in_flight(
    changes: &mut ChangeSet,
    held: &mut Lease,
    next: &Selected,
) -> Result<bool> {
    if !still_owed(changes, next)? {
        return Ok(false);
    }
    let id = next.pending_id();
    if next.source == Source::Log {
        let to = (next.sink.as_str(), next.id.0.following());
        advance_sink_and_save_pending(changes, held, to, Some(id))?;
    }
    let marked = PendingDelivery {
        attempts: next.source.found().attempts,
        state: PendingState::InFlight,
    };
    changes.put_pending(id, marked)?;
    Ok(true)
}

/// Whether `selected` is still owed and its sink still run by `runner`, as the store is now.
fn still_bound(open: &Open, runner: &Runner, selected: &Selected) -> Result<bool> {
    if !same_runner(open, runner, &selected.sink)? {
        return Ok(false);
    }
    let changes = ChangeSet::new(open.newest()?.0, &open.quota)?;
    still_owed(&changes, selected)
}

/// Whether `sink` is still run by `runner`: the same connection, or the same declaration and
/// function.
fn same_runner(open: &Open, runner: &Runner, sink: &str) -> Result<bool> {
    let now = Runner::of(open, sink)?;
    Ok(now.is_some_and(|now| runner.identity().is(&now)))
}

/// Whether `next` is still owed: its event is kept and still routed to the sink by its route,
/// the sink waits for something, and the sink has not looked past it or, for one chosen from
/// the pending ones, its pending record is as it was found and before the sink's `next`.
fn still_owed(changes: &ChangeSet, next: &Selected) -> Result<bool> {
    let event = next.id.0;
    let base = changes.base();
    let mut routed = false;
    base.events_oldest_first((Included(event), Included(event)), &mut |_, bytes| {
        let record = read_event(bytes).ok_or_else(|| base.damaged("an invalid event record"))?;
        routed = match record {
            StoredEvent::Kept(record) => record
                .routes_to(&next.sink)
                .any(|route| route.route == next.id.1),
            _ => false,
        };
        Ok(false)
    })?;
    let Some(position) = changes.staged_position(&next.sink)? else {
        return Ok(false);
    };
    let owed = match next.source {
        Source::Log => event >= position.next,
        Source::Pending(found) => {
            event < position.next && changes.staged_pending(next.pending_id())? == Some(found)
        }
    };
    Ok(routed && position.waiting > 0 && owed)
}

/// Advances the sink's `next` to `to`, and saves each delivery it skips as pending, except
/// `taken`, which the caller marks in flight itself. `waiting` does not change.
fn advance_sink_and_save_pending(
    changes: &mut ChangeSet,
    held: &mut Lease,
    (sink, to): (&str, EventId),
    taken: Option<PendingId<'_>>,
) -> Result<()> {
    let Some(mut position) = changes.staged_position(sink)? else {
        return Ok(());
    };
    if to <= position.next {
        return Ok(());
    }
    let skipped = skipped_deliveries(changes.base(), held, (sink, position.next, to), taken)?;
    let waiting = PendingDelivery {
        attempts: 0,
        state: PendingState::Waiting,
    };
    for skipped in &skipped {
        let id = PendingId {
            sink,
            event: skipped.event,
            route: &skipped.route,
        };
        changes.put_pending(id, waiting)?;
    }
    position.next = to;
    changes.put_sink_position(sink, &position)
}

/// The deliveries of `sink` from `from` up to `to`, `taken` left out, charged to `held`.
fn skipped_deliveries(
    base: &View,
    held: &mut Lease,
    (sink, from, to): (&str, EventId, EventId),
    taken: Option<PendingId<'_>>,
) -> Result<Vec<SkippedDelivery>> {
    let mut skipped = Vec::new();
    base.events_oldest_first((Included(from), Excluded(to)), &mut |id, bytes| {
        for route in base.routes_to_sink(bytes, sink)? {
            if taken.is_some_and(|taken| (taken.event, taken.route) == (id, route.route)) {
                continue;
            }
            held.grow((route.route.len() + 64) as u64)?;
            held.room(&mut skipped, usize::MAX)?;
            let route = route.route.to_owned();
            skipped.push(SkippedDelivery { event: id, route });
        }
        Ok(true)
    })?;
    Ok(skipped)
}

/// A delivery a sink's scan skipped: the event and the route it is owed by.
struct SkippedDelivery {
    event: EventId,
    route: String,
}

/// Where a chosen delivery came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    /// The log, at or past the sink's `next`: never tried.
    Log,
    /// A pending record, in the state it was found in.
    Pending(PendingDelivery),
}

impl Source {
    /// The pending record the delivery was chosen from, `None` for one taken from the log.
    fn pending(self) -> Option<PendingDelivery> {
        match self {
            Self::Log => None,
            Self::Pending(found) => Some(found),
        }
    }

    /// The delivery as it stood when it was chosen.
    fn found(self) -> PendingDelivery {
        match self {
            Self::Log => PendingDelivery {
                attempts: 0,
                state: PendingState::Waiting,
            },
            Self::Pending(found) => found,
        }
    }
}

/// A chosen delivery: its id, its SinkEvent with the memory it holds, and where it came from.
struct Selected {
    sink: String,
    id: (EventId, String),
    event: Box<SinkEvent>,
    source: Source,
    /// Charges `sink` and the route in `id`, which outlive the event as a call's answer.
    identity: Lease,
    _held: Lease,
}

impl Selected {
    /// The event is boxed, its box charged to `held`, so a Marked moves as a pointer. The sink's
    /// name and the route are charged before they are copied.
    fn new(sink: &str, event: SinkEvent, source: Source, mut held: Lease) -> Result<Self> {
        let names = (sink.len() + event.route.len()) as u64;
        held.grow(std::mem::size_of::<SinkEvent>() as u64 + names)?;
        let identity = held.split(names);
        Ok(Self {
            sink: sink.to_owned(),
            id: (event.event_id, event.route.clone()),
            event: Box::new(event),
            source,
            identity,
            _held: held,
        })
    }

    /// The delivery's key among its sink's pending records.
    fn pending_id(&self) -> PendingId<'_> {
        PendingId {
            sink: &self.sink,
            event: self.id.0,
            route: &self.id.1,
        }
    }
}

/// A Selected whose mark is saved. Only `admit_delivery` makes one, so no call goes ahead of its
/// mark.
struct Marked(Selected);

/// A delivery whose call has returned: its id, the state it was found in, and its outcome.
struct Finished {
    sink: String,
    id: (EventId, String),
    found: PendingDelivery,
    outcome: DeliveryOutcome,
    /// Charges `sink` and the route in `id`.
    _identity: Lease,
}
