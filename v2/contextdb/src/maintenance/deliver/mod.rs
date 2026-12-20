//! Hands saved events to their sinks after their commit: to the callback connected to a callback
//! sink, and to the SQL function a function sink runs.
//!
//! A SQL function runs under the writer's turn, and its writes commit together with the sink's
//! position, so a delivery is done exactly when its effects are saved. A refused function leaves
//! the delivery owed and saves `function failed` as the sink's last failure.
//!
//! Each host call takes three steps: choose the next delivery, call the sink, save its outcome.
//! Before the call, a commit saves that the delivery is in flight. That commit looks again
//! whether the delivery is still owed, since a write may have deleted the event or dropped its
//! table after it was chosen. The sink is called only once the mark is saved. During the call,
//! no view of the store, no lock on the connections and no writer's turn is held. If the program
//! is killed before the outcome is saved, the next open finds the delivery in flight, counts it
//! uncertain and makes the call again under the same id. An outcome is counted delivered only
//! once it is saved.

mod sql;

use crate::commit::CommitKind::{Bookkeeping, Engine};
use crate::commit::{Open, Refusal};
use crate::events::{ConnectedSink, Resume, Stop};
use crate::memory::{Lease, Owned};
use crate::query::{Reader, Visible};
use crate::schema::{Catalog, Function, Named, RowRead, Table};
use crate::store::{
    ChangeSet, DeliveryFailure, OwnedPendingId, PendingDelivery, PendingId, PendingState,
    Read as _, SinkPosition, StoredEvent, View,
};
use crate::system::{locked, try_locked};
use crate::types::event::EventId;
use crate::types::{
    Error, MaintenanceReport, Result, RowOperation, SinkError, SinkEvent, SinkPayload, TxId, Value,
};
use sql::{admit_code, run_sql_delivery};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

/// The most host calls and SQL attempts one pass makes.
const PASS_CALLS: usize = 256;

/// Bounds log work before a resumed sink returns to earlier pending deliveries.
/// A failed call pauses the sink immediately, whatever share remains.
const LOG_SHARE: usize = PASS_CALLS / 2;

/// Work confirmed by a delivery pass and work left for the next cycle.
pub(crate) struct PassReport {
    /// At least one attempt made progress in this pass.
    pub(crate) progressed: bool,
    /// Host calls saved as Delivered and SQL deliveries committed successfully.
    /// Permanent host failures finish an obligation without adding to this count.
    pub(crate) delivered: u64,
    /// Attempts left unfinished and deliveries awaiting a disconnected callback.
    pub(crate) deferred: u64,
    /// The deliveries this pass tried and left owed: a host call to be tried again, a row too
    /// large for memory, a refused SQL function. Each is skipped while the same callback or
    /// function would run it again. Sorted by delivery once the pass ends.
    tried: Vec<Tried>,
    /// The count of passes and seeks this pass began at. A later seek makes `tried` stale.
    began: u64,
    /// Counts the memory used by `tried` against the store's memory limit.
    held: Lease,
}

/// A delivery a pass tried and left owed, and what ran it.
struct Tried {
    id: OwnedPendingId,
    by: Identity,
    action: OnRetry,
}

/// How the readiness check treats an attempt by the same runner.
#[derive(Clone, Copy)]
enum OnRetry {
    Pause,
    Skip,
}

impl PassReport {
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

    /// Notes that `id` was tried by `runner` and is left owed.
    fn note_tried_and_owed(
        &mut self,
        id: PendingId<'_>,
        runner: &Runner,
        action: OnRetry,
    ) -> Result<()> {
        self.held
            .grow((id.sink.len() + id.route.len() + 128) as u64)?;
        self.held.room(&mut self.tried, usize::MAX)?;
        let by = runner.identity();
        self.tried.push(Tried {
            id: id.owned(),
            by,
            action,
        });
        Ok(())
    }

    /// Whether another pass would find a delivery to make now, ticks just routed included: the
    /// selection a pass makes, changing nothing. A delivery this pass tried and left owed pauses
    /// its sink or is skipped. A new runner or a seek makes that decision stale. The sorted
    /// list lets each delivery look up only its own entries. `None` while another pass,
    /// a PURGE or a seek delivers; `false` from inside a sink's callback, whose pass checks again
    /// after it returns.
    pub(crate) fn has_more_deliveries(&self, open: &Open) -> Result<Option<bool>> {
        if open.deliveries.in_sink_call() {
            return Ok(Some(false));
        }
        let Some(_active) = try_locked(&open.deliveries.active) else {
            return Ok(None);
        };
        let unmoved = open.deliveries.passes_and_seeks() == self.began;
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
    /// A callback, handed every value its reader may see. A row too large for memory waits.
    Callback(Arc<ConnectedSink>),
    /// A SQL function, which reads as an administrator only the values it binds. A memory
    /// refusal is returned.
    Function {
        sink: Arc<Owned<Named>>,
        function: Arc<Owned<Function>>,
    },
}

/// A runner the pass holds. It may be the last hold on a callback, so it is let go as a sink
/// call is made (`Deliveries::release`): a destructor of what the callback captured that runs a
/// statement needing the delivery lock is refused `CallbackReentry` instead of waiting on itself.
struct HeldRunner<'o>(&'o Open, Option<Runner>);

impl Drop for HeldRunner<'_> {
    fn drop(&mut self) {
        self.0.deliveries.release(self.1.take());
    }
}

impl std::ops::Deref for HeldRunner<'_> {
    type Target = Runner;
    fn deref(&self) -> &Runner {
        self.1.as_ref().expect("held until dropped")
    }
}

impl Runner {
    /// The runner of sink `name`: `None` for a sink not declared, or a callback sink with no
    /// callback connected. A function sink whose function the store does not hold is damage.
    fn of<'o>(open: &'o Open, name: &str) -> Result<Option<HeldRunner<'o>>> {
        let (view, catalog) = open.newest()?;
        let Some((entry, sink)) = catalog.sink(name) else {
            return Ok(None);
        };
        let runner = match sink.sink_type.function() {
            None => locked(&open.deliveries.callbacks)
                .get(name)
                .cloned()
                .map(Self::Callback),
            Some(function) => {
                let missing = || view.damaged("invalid stored event dependency");
                let function = catalog.function_entry(function).ok_or_else(missing)?;
                Some(Self::Function {
                    sink: Arc::clone(entry),
                    function: Arc::clone(function),
                })
            }
        };
        Ok(runner.map(|runner| HeldRunner(open, Some(runner))))
    }

    /// Where this runner was read.
    fn identity(&self) -> Identity {
        match self {
            Self::Callback(callback) => Identity::Callback(callback.generation),
            Self::Function { sink, function } => {
                Identity::Function(Arc::downgrade(sink), Arc::downgrade(function))
            }
        }
    }
}

/// Where a runner was read, kept without keeping it alive: the connection's generation, or the
/// sink's declaration and its function's entry. A new connection or declaration is a new one.
enum Identity {
    Callback(u64),
    Function(Weak<Owned<Named>>, Weak<Owned<Function>>),
}

impl Identity {
    /// Whether `runner` was read from the same connection, or the same declaration and function.
    fn is(&self, runner: &Runner) -> bool {
        match (self, runner) {
            (Self::Callback(generation), Runner::Callback(callback)) => {
                *generation == callback.generation
            }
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

/// Makes at most `PASS_CALLS` host calls and SQL attempts in total, taking sinks in turn, from
/// where the last pass that made all its calls stopped. A disconnected callback contributes its
/// waiting count without reading events. Does nothing while another pass, a PURGE or a seek
/// runs. A refused SQL function is counted in `deferred` and saved on its sink as `function
/// failed`, when the delivery and its function are still the ones the call ran; if either
/// changed meanwhile, nothing is saved and the delivery is chosen again. A cleanup that then
/// fails is named in `report.failure`.
pub(crate) fn deliver(open: &Open, report: &mut MaintenanceReport) -> Result<PassReport> {
    report.delivered = Some(0);
    let Some(_pass) = try_locked(&open.deliveries.active) else {
        return PassReport::new(open, open.deliveries.passes_and_seeks());
    };
    let mut pass = PassState::begin(open)?;
    let called = calls(open, &mut pass);
    // The last outcome and the skipped deliveries are saved however the calls end, so a callback
    // that has answered is not called again for the same delivery.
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
    // Only a pass whose outcomes and skipped deliveries are saved keeps its scans for the next.
    let mut report = pass.end(open);
    report.tried.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(report)
}

/// Makes the pass's calls, one sink after another. A pass that makes all its calls notes it,
/// so that it keeps where it left each sink and the next pass goes on from there.
fn calls(open: &Open, pass: &mut PassState) -> Result<()> {
    let mut calls = 0;
    while calls < PASS_CALLS && pass.sinks.iter().any(|sink| !sink.done) {
        for at in 0..pass.sinks.len() {
            if calls == PASS_CALLS || pass.sinks[at].done {
                continue;
            }
            pass.at = at;
            // Looked up before every call: a callback connected or disconnected, or a sink
            // declared again, during the pass is what the next call uses.
            let Some(runner) = Runner::of(open, &pass.sinks[at].name)? else {
                pass.sinks[at].done = true;
                continue;
            };
            if let Runner::Function { .. } = *runner {
                // Host outcomes and skipped deliveries are saved before SQL takes the turn.
                pass.flush(open)?;
            }
            let state = &mut pass.sinks[at];
            let Some(next) = select_delivery(open, &runner, state, &mut pass.report)? else {
                state.done = true;
                continue;
            };
            // Made before anything commits, so counting the delivery afterwards cannot fail.
            open.deliveries
                .reserve_counters(&open.quota, &next.id.sink)?;
            match &*runner {
                Runner::Function { function, .. } => {
                    // Checked before the saved values are bound, and again under the turn.
                    admit_code(open, function)?;
                    calls += 1;
                    run_sql_delivery(open, (&runner, function), next, pass)?;
                }
                Runner::Callback(callback) => {
                    let from_log = next.source == Source::Log;
                    // The outcome stays in `last` until the commit that saves it succeeds.
                    let runs = (&*runner, &callback.reader);
                    let admitted = admit_delivery(open, runs, pass.last.as_ref(), next)?;
                    if let Some(last) = pass.last.take().filter(|_| admitted.last_saved) {
                        pass.count_saved_outcome(open, &last);
                    }
                    match admitted.admission {
                        // Chosen for a callback no longer connected: the sink goes back to its
                        // saved position and waits for the next pass, which runs the callback
                        // connected then.
                        Admission::Reconnected => {
                            pass.reselect(open)?;
                            pass.sinks[at].done = true;
                            continue;
                        }
                        // Skipped as the choice skips a row its reader may not see: one from
                        // the log is saved as pending when the pass next saves.
                        Admission::Hidden => {
                            pass.sinks[at].skipped |= from_log;
                            defer(open, &mut pass.report.deferred, 1)?;
                            continue;
                        }
                        Admission::Gone | Admission::Marked => {}
                    }
                    let Some(marked) = admitted.marked else {
                        continue;
                    };
                    calls += 1;
                    pass.report.progressed = true;
                    pass.last = Some(invoke_sink(open, callback, marked));
                    pass.note_call_outcome(open, &runner)?;
                }
            }
            pass.capped = calls == PASS_CALLS;
        }
    }
    Ok(())
}

/// Calls the sink's callback, once the mark is saved. Changes nothing in the store.
fn invoke_sink(open: &Open, sink: &ConnectedSink, marked: Marked) -> CallOutcome {
    let Marked(selected) = marked;
    let called = open
        .deliveries
        .during_sink_call(|| (sink.code)(&selected.event));
    let Selected {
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
    CallOutcome {
        id,
        record: source.record_or_fresh(),
        outcome,
        _identity: identity,
    }
}

/// Where this pass stands in each sink's pending records and in the log.
struct PassState {
    sinks: Vec<SinkState>,
    /// The sink being chosen for.
    at: usize,
    /// The outcome not saved yet.
    last: Option<CallOutcome>,
    report: PassReport,
    /// The failures of a refused SQL write and of cleaning up after it, when cleaning up failed.
    failure: Option<String>,
    /// The pass made all its calls: the sink at `at` made the last.
    capped: bool,
    /// Charges `sinks`.
    _held: Lease,
}

/// Where the pass stands for one sink.
struct SinkState {
    name: String,
    /// A callback sink, as the catalog was when the pass began. Only a callback sink is left
    /// partway through its pending deliveries: a SQL sink takes them in order.
    callback: bool,
    /// The last pending delivery looked at or called.
    pending_after: Option<(EventId, String)>,
    /// The pending ones are all looked at; the log is next.
    in_log: bool,
    /// The first event the scan has not looked at.
    scan: EventId,
    /// The deliveries the sink took from the log while resumed partway, since it last went back
    /// for the pending ones it left behind; kept from pass to pass.
    from_log: usize,
    /// Whether this pass began partway through this sink's pending deliveries, where the last
    /// pass that made all its calls left it, and so must go back for the ones before that point
    /// once the log is done.
    wrap: Wrap,
    /// The scan skipped a delivery it could not make now: the sink's reader may not see the
    /// row, or the row did not fit in memory. It is saved as pending when the pass next saves.
    skipped: bool,
    /// A row did not fit in memory.
    memory_refused: bool,
    /// Nothing more to choose in this pass.
    done: bool,
    /// Charges the name and the pending position.
    held: Lease,
}

/// A pass makes at most `PASS_CALLS` calls. When the last pass ran out of calls partway
/// through a callback sink's pending deliveries, this pass begins just after the one it called
/// or looked at last there; otherwise the pending deliveries at the front would always be tried
/// first and the ones after them could wait forever. This records how far the pass has wrapped
/// round to the pending deliveries it began after.
enum Wrap {
    /// The pass began at the first pending delivery: there is nothing to go back for.
    No,
    /// The pass began after this pending delivery. Once the log is done, or has given
    /// `LOG_SHARE` deliveries while pending ones wait up to this one, it goes back to the first
    /// pending delivery.
    AfterLog(EventId, String),
    /// The pass has gone back to the first pending delivery. It takes the pending deliveries up
    /// to and including this one, then stops.
    UpTo(EventId, String),
}

/// Puts each of `sinks`, in name order, where the last pass that made all its calls left it: a
/// callback sink left partway through its pending deliveries takes the ones after the delivery
/// it reached first, and the ones up to it once the log is done (`Wrap`). Then turns `sinks` to
/// begin at the sink after the one that made that pass's last call.
fn resume_where_left(sinks: &mut [SinkState], resume: &Resume) -> Result<()> {
    for stop in resume.stops() {
        let Some((event, route)) = &stop.after else {
            continue;
        };
        let Ok(at) = sinks.binary_search_by(|sink| sink.name.as_str().cmp(&stop.sink)) else {
            continue;
        };
        let sink = &mut sinks[at];
        if sink.callback {
            sink.set_pending_after(*event, route)?;
            sink.held.grow(route.len() as u64)?;
            sink.wrap = Wrap::AfterLog(*event, route.clone());
            sink.from_log = stop.from_log;
        }
    }
    if let Some(caller) = resume.caller() {
        let first = sinks.partition_point(|sink| sink.name.as_str() <= caller);
        sinks.rotate_left(first);
    }
    Ok(())
}

/// The sinks a pass can deliver to that are owed something, each at the later of its saved
/// position and the scan an earlier pass kept. A callback sink with no callback connected adds
/// its `waiting` to `deferred`.
fn owed_sinks(open: &Open, held: &mut Lease, deferred: &mut u64) -> Result<Vec<SinkState>> {
    let (view, catalog) = open.newest()?;
    let mut sinks = Vec::new();
    for (declared, _) in catalog.named_values() {
        let crate::sql::ast::NamedDeclaration::Sink(sink) = declared else {
            continue;
        };
        let Some(position) = view.sink_position(&sink.name, held)? else {
            continue;
        };
        let runnable = sink.sink_type.function().is_some() || open.deliveries.connected(&sink.name);
        if !runnable || position.waiting == 0 {
            defer(open, deferred, position.waiting)?;
            continue;
        }
        let scan = open.deliveries.kept_scan(&sink.name);
        held.room(&mut sinks, usize::MAX)?;
        let named = open
            .quota
            .lease((sink.name.len() + 128) as u64, "delivery pass")?;
        sinks.push(SinkState {
            name: sink.name.clone(),
            callback: sink.sink_type.function().is_none(),
            pending_after: None,
            in_log: false,
            scan: scan.map_or(position.next, |scan| scan.max(position.next)),
            from_log: 0,
            wrap: Wrap::No,
            skipped: false,
            memory_refused: false,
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
    fn set_pending_after(&mut self, event: EventId, route: &str) -> Result<()> {
        let before = self
            .pending_after
            .take()
            .map_or(0, |(_, route)| route.len());
        self.held.shrink(before as u64);
        self.held.grow(route.len() as u64)?;
        self.pending_after = Some((event, route.to_owned()));
        Ok(())
    }

    /// The sink's pending deliveries are looked at from the first again.
    fn clear_pending_after(&mut self) {
        let before = self
            .pending_after
            .take()
            .map_or(0, |(_, route)| route.len());
        self.held.shrink(before as u64);
    }
}

impl PassState {
    /// The sinks that are owed something and can run, for a pass that begins now, each where
    /// the last pass that made all its calls left it, from the sink after the one that made
    /// that pass's last call. Where they were left is kept for the next pass when the memory
    /// limit refuses this one.
    fn begin(open: &Open) -> Result<Self> {
        let began = open.deliveries.begin_pass();
        let mut report = PassReport::new(open, began)?;
        let mut held = open.quota.lease(0, "delivery pass")?;
        let mut sinks = owed_sinks(open, &mut held, &mut report.deferred)?;
        if let Some(resume) = open.deliveries.take_resume()
            && let Err(error) = resume_where_left(&mut sinks, &resume)
        {
            open.deliveries.keep_resume(Some(resume));
            return Err(error);
        }
        Ok(Self {
            sinks,
            at: 0,
            last: None,
            report,
            failure: None,
            capped: false,
            _held: held,
        })
    }

    /// Notes the outcome in `last` before it is saved: moving past the call in pending order.
    /// A retry or uncertain outcome defers the delivery and pauses this sink for the pass.
    fn note_call_outcome(&mut self, open: &Open, runner: &Runner) -> Result<()> {
        let Some(called) = &self.last else {
            return Ok(());
        };
        let state = &mut self.sinks[self.at];
        let id = called.id.borrowed();
        let after = state.pending_after.as_ref();
        if after.is_none_or(|after| (after.0, after.1.as_str()) < (id.event, id.route)) {
            state.set_pending_after(id.event, id.route)?;
        }
        if matches!(
            called.outcome,
            DeliveryOutcome::Retry | DeliveryOutcome::Uncertain
        ) {
            defer(open, &mut self.report.deferred, 1)?;
            self.report
                .note_tried_and_owed(id, runner, OnRetry::Pause)?;
            state.done = true;
        }
        Ok(())
    }

    /// Counts a host call's outcome, once the commit that saved it is saved, in the pass's and
    /// the sink's counters, which were made when the delivery was chosen. Allocates nothing.
    fn count_saved_outcome(&mut self, open: &Open, called: &CallOutcome) {
        let outcome = called.outcome;
        let delivered = outcome == DeliveryOutcome::Delivered;
        self.report.delivered += u64::from(delivered);
        let record = called.record;
        let uncertain =
            outcome == DeliveryOutcome::Uncertain || record.state == PendingState::InFlight;
        open.deliveries
            .update_counters(&called.id.sink, |counters| {
                let metrics = &mut counters.metrics;
                metrics.delivered += u64::from(delivered);
                metrics.window_refused &= !delivered;
                metrics.retried += u64::from(record.attempts > 0);
                metrics.uncertain += u64::from(uncertain);
                metrics.permanent_failures += u64::from(outcome == DeliveryOutcome::Permanent);
            });
    }

    /// Saves, in one bookkeeping commit, the last host call's outcome, each sink's skipped
    /// deliveries as pending with its `next` moved to the end of its scan, and `out of memory`
    /// for a sink whose row did not fit. Once saved, the outcome is counted if it was saved
    /// against its delivery, and the skips are cleared, so nothing is saved twice.
    fn flush(&mut self, open: &Open) -> Result<()> {
        let last = self.last.take();
        let moved = |sink: &&SinkState| sink.skipped || sink.memory_refused;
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
                    && sink.memory_refused
                {
                    position.last_failure = Some(DeliveryFailure::OutOfMemory);
                    changes.put_sink_position(&sink.name, &position)?;
                }
            }
            Ok(())
        })?;
        for sink in &mut self.sinks {
            (sink.skipped, sink.memory_refused) = (false, false);
        }
        if let Some(last) = last.filter(|_| saved.last_saved) {
            self.count_saved_outcome(open, &last);
        }
        Ok(())
    }

    /// Puts the current sink back at its saved position: its pending deliveries from the first,
    /// then the log from its `next`.
    fn reselect(&mut self, open: &Open) -> Result<()> {
        let state = &mut self.sinks[self.at];
        let mut held = open.quota.lease(0, "sink")?;
        let position = open.newest()?.0.sink_position(&state.name, &mut held)?;
        state.scan = position.map_or(state.scan, |position| position.next);
        state.clear_pending_after();
        (state.in_log, state.skipped, state.wrap) = (false, false, Wrap::No);
        Ok(())
    }

    /// Keeps each sink's scan for the next pass and, for a pass that made all its calls, where
    /// it left each sink, made of the pass's own names and charges, so keeping it cannot fail.
    /// Answers the pass's report.
    fn end(self, open: &Open) -> PassReport {
        for sink in &self.sinks {
            // A sink whose counters cannot be kept is scanned again from its `next`.
            let _ =
                open.deliveries
                    .with_or_create_sink_counters(&open.quota, &sink.name, |counters| {
                        counters.scan = Some(sink.scan);
                    });
        }
        let PassState {
            sinks,
            at,
            capped,
            report,
            _held: mut held,
            ..
        } = self;
        let resume = capped.then(|| {
            let stops = sinks.into_iter().map(|mut sink| {
                sink.held.give(&mut held, sink.held.bytes());
                let partway = sink.callback && !sink.done;
                let after = sink.pending_after.filter(|_| partway);
                let from_log = if partway { sink.from_log } else { 0 };
                Stop {
                    sink: sink.name,
                    after,
                    from_log,
                }
            });
            Resume::new(stops.collect(), at, held)
        });
        open.deliveries.keep_resume(resume);
        report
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
    Selected(Selected),
    /// A delivery that cannot be made now and stays owed: its row is gone or hidden from the
    /// sink's reader, or, with `memory_refused`, did not fit in memory for a callback.
    Skipped {
        memory_refused: Option<MemoryRefusal>,
    },
    /// No delivery is left, or a SQL sink reached one it may not skip.
    End,
}

/// A delivery whose row did not fit in memory, with the memory its route takes.
struct MemoryRefusal {
    event: EventId,
    route: String,
    _held: Lease,
}

/// Chooses the sink's next delivery for the pass. Counts each log entry it examines and each
/// delivery it skips as deferred. For a row that did not fit in memory it also moves the sink's
/// memory-refusal counters, marks `out of memory` to be saved as its last failure when the pass
/// next saves, and notes the delivery as tried and owed.
fn select_delivery(
    open: &Open,
    runner: &Runner,
    state: &mut SinkState,
    pass: &mut PassReport,
) -> Result<Option<Selected>> {
    // One view for the whole choice, let go before the writer's turn is taken.
    let (view, catalog) = open.newest()?;
    let looked = (open, &view, &*catalog);
    loop {
        let scanned = state.scan;
        let candidate = next_candidate(looked, runner, state, &|_| None)?;
        if !matches!(candidate, Candidate::End) && state.scan != scanned {
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |counters| {
                    counters.metrics.entries_examined += 1
                })?;
        }
        let memory_refused = match candidate {
            Candidate::End => return Ok(None),
            Candidate::Selected(selected) => return Ok(Some(selected)),
            Candidate::Skipped { memory_refused } => memory_refused,
        };
        if let Some(refusal) = memory_refused {
            state.memory_refused = true;
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |counters| {
                    counters.metrics.window_refusals += 1;
                    counters.metrics.window_refused = true;
                })?;
            let (sink, event, route) = (&state.name, refusal.event, &refusal.route);
            pass.note_tried_and_owed(PendingId { sink, event, route }, runner, OnRetry::Skip)?;
        }
        defer(open, &mut pass.deferred, 1)?;
    }
}

/// Adds `count` deliveries to the `total` a pass or a cycle defers. Each is a delivery the
/// store owes, so a total past a 64-bit count comes only from a damaged sink position.
pub(super) fn defer(open: &Open, total: &mut u64, count: u64) -> Result<()> {
    let Some(sum) = total.checked_add(count) else {
        return Err(open.newest()?.0.damaged("inconsistent sink position"));
    };
    *total = sum;
    Ok(())
}

/// Whether the sink has a delivery ready now. For the same runner, a failed call in
/// `tried` pauses the sink and a memory refusal skips only that delivery. Counts nothing.
fn has_ready_delivery(
    looked: (&Open, &View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    tried: &[Tried],
) -> Result<bool> {
    let skip = |id: PendingId<'_>| {
        let from = tried.partition_point(|tried| tried.id.borrowed() < id);
        let same = tried[from..]
            .iter()
            .take_while(|tried| tried.id.borrowed() == id);
        same.into_iter()
            .find(|tried| tried.by.is(runner))
            .map(|tried| tried.action)
    };
    loop {
        match next_candidate(looked, runner, state, &skip)? {
            Candidate::Selected(_) => return Ok(true),
            Candidate::End => return Ok(false),
            Candidate::Skipped { .. } => {}
        }
    }
}

/// The sink's next owed delivery: first what is pending, then the log from where its scan
/// stands; a pass that began after a pending delivery then takes the pending deliveries up to
/// it (`Wrap`). The sink's position moves past each delivery looked at. Of an event's routes to
/// the sink, the first by name is chosen; the others become pending with it and are chosen
/// next. For the same runner, skip memory refusals and stop at a failed call.
/// A SQL function's memory refusal is returned. Visibility is checked against the current
/// tables and grants, which may have changed since the event was saved. Counts nothing.
fn next_candidate(
    looked: (&Open, &View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    skip: &dyn Fn(PendingId<'_>) -> Option<OnRetry>,
) -> Result<Candidate> {
    let (open, view, _) = looked;
    // Charges the copy of the sink's name, and the route last read.
    let mut probe = open
        .quota
        .lease(state.name.len() as u64, "delivery choice")?;
    let name = state.name.clone();
    let named = probe.bytes();
    while !state.in_log {
        probe.shrink(probe.bytes() - named);
        let mut next = None;
        let after = state.pending_after.as_ref();
        let after = after.map(|(event, route)| PendingId {
            sink: &name,
            event: *event,
            route,
        });
        view.pending_deliveries(&name, after, &mut |id, delivery| {
            probe.grow(id.route.len() as u64)?;
            next = Some((id.event, id.route.to_owned(), delivery));
            Ok(false)
        })?;
        let Some((event, route, record)) = next else {
            state.in_log = true;
            break;
        };
        if let Wrap::UpTo(last, last_route) = &state.wrap
            && (event, route.as_str()) > (*last, last_route.as_str())
        {
            state.wrap = Wrap::No;
            return Ok(Candidate::End);
        }
        state.set_pending_after(event, &route)?;
        let id = PendingId {
            sink: &name,
            event,
            route: &route,
        };
        match skip(id) {
            Some(OnRetry::Pause) => return Ok(Candidate::End),
            Some(OnRetry::Skip) => continue,
            None => {}
        }
        let mut load = Load::Unavailable;
        view.with_event(event, |bytes| {
            load = load_event(looked, runner, id, view.read_event(bytes)?)?;
            Ok(())
        })?;
        if let Load::Ready { event, held } = load {
            let source = (Source::Pending(record), view.commit());
            return Selected::new(id, event, source, held).map(Candidate::Selected);
        }
        let memory_refused = MemoryRefusal::of(&load, event, route, &mut probe);
        return Ok(Candidate::Skipped { memory_refused });
    }
    loop {
        probe.shrink(probe.bytes() - named);
        let mut found = None;
        let mut paused = false;
        // Once the log has given its share, a sink resumed partway goes back for the pending
        // deliveries it left behind, if any wait; with none, the log goes on.
        let behind = match &state.wrap {
            Wrap::AfterLog(last, route) if state.from_log >= LOG_SHARE => {
                let mut behind = false;
                view.pending_deliveries(&name, None, &mut |id, _| {
                    behind = (id.event, id.route) <= (*last, route.as_str());
                    Ok(false)
                })?;
                Some(behind)
            }
            _ => None,
        };
        if behind == Some(false) {
            state.wrap = Wrap::No;
        }
        let spent = behind == Some(true);
        let range = (Included(state.scan), Unbounded);
        view.events_oldest_first(range, &mut |event, bytes| {
            if spent {
                return Ok(false);
            }
            state.scan = event.following();
            // The record is read here, once: its routes are looked at, and a delivery is built
            // from it while it is lent.
            let record = view.read_event(bytes)?;
            let route = record.routes_to(&name).map(|r| r.route).min();
            let Some(route) = route else {
                return Ok(true);
            };
            probe.grow(route.len() as u64)?;
            let id = PendingId {
                sink: &name,
                event,
                route,
            };
            let load = match skip(id) {
                Some(action) => {
                    paused = matches!(action, OnRetry::Pause);
                    None
                }
                None => Some(load_event(looked, runner, id, record)?),
            };
            found = Some((event, route.to_owned(), load));
            Ok(false)
        })?;
        let Some((event, route, load)) = found else {
            let Wrap::AfterLog(last, last_route) = std::mem::replace(&mut state.wrap, Wrap::No)
            else {
                return Ok(Candidate::End);
            };
            state.clear_pending_after();
            state.in_log = false;
            state.wrap = Wrap::UpTo(last, last_route);
            state.from_log = 0;
            return next_candidate(looked, runner, state, skip);
        };
        let Some(load) = load else {
            if paused {
                return Ok(Candidate::End);
            }
            state.skipped = true;
            continue;
        };
        let id = PendingId {
            sink: &name,
            event,
            route: &route,
        };
        if let Load::Ready { event, held } = load {
            // Its other routes, pending once it is marked, are looked at next.
            state.in_log = false;
            state.from_log += usize::from(matches!(state.wrap, Wrap::AfterLog(..)));
            let seen = view.commit();
            return Selected::new(id, event, (Source::Log, seen), held).map(Candidate::Selected);
        }
        state.skipped = true;
        let memory_refused = MemoryRefusal::of(&load, event, route, &mut probe);
        return Ok(Candidate::Skipped { memory_refused });
    }
}

impl MemoryRefusal {
    /// The delivery `(event, route)` when `load` is a memory refusal. The route's memory,
    /// counted against the memory limit in `probe`, moves with it.
    fn of(load: &Load, event: EventId, route: String, probe: &mut Lease) -> Option<Self> {
        if !matches!(load, Load::MemoryRefused) {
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

/// What `load_event` found for one delivery.
enum Load {
    /// The event to hand over, with the memory it holds.
    Ready { event: SinkEvent, held: Lease },
    /// The event is gone, erased, no longer routed to the sink, or hidden from its reader.
    Unavailable,
    /// The row does not fit in memory now, for a callback.
    MemoryRefused,
}

/// The event of delivery `id`, built from `record`, its stored record, while the store lends it.
fn load_event(
    (open, view, catalog): (&Open, &View, &Catalog),
    runner: &Runner,
    id: PendingId<'_>,
    record: StoredEvent<'_>,
) -> Result<Load> {
    let mut held = open.quota.lease(0, "delivery")?;
    match sink_event((view, catalog), runner, id, record, &mut held) {
        Err(Error::MemoryLimitExceeded { .. }) if matches!(runner, Runner::Callback(_)) => {
            Ok(Load::MemoryRefused)
        }
        event => Ok(event?.map_or(Load::Unavailable, |event| Load::Ready { event, held })),
    }
}

/// Builds the `SinkEvent` of delivery `id` and charges its memory to `held`. Returns `None`
/// unless the saved event is kept and lists this sink and route, and either it is a row whose
/// table still exists, or it is a tick. A callback is handed a row its reader can see, with every
/// value, and a tick only when an administrator connected it. A SQL function is handed only the
/// values it reads.
fn sink_event(
    (view, catalog): (&View, &Catalog),
    runner: &Runner,
    id: PendingId<'_>,
    record: StoredEvent<'_>,
    held: &mut Lease,
) -> Result<Option<SinkEvent>> {
    let StoredEvent::Kept(record) = record else {
        return Ok(None);
    };
    let Some(listened) = record.routes_to(id.sink).find(|r| r.route == id.route) else {
        return Ok(None);
    };
    let event = |payload| SinkEvent {
        event_id: id.event,
        route: id.route.to_owned(),
        event_type: listened.event_type.to_owned(),
        payload,
    };
    held.grow((id.route.len() + listened.event_type.len()) as u64)?;
    let Some(header) = record.row_header() else {
        let handed = match runner {
            Runner::Callback(callback) => callback.reader.is_admin(),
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
        Runner::Callback(callback) => {
            let values = record.row_values(view, held, |_| true)?;
            if !sees((view, catalog), table, &callback.reader, &values, held)? {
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

/// Whether `reader` may see the row of `table` whose values are `values`, as `view` and
/// `catalog` have the tables, grants and labels.
fn sees(
    (view, catalog): (&View, &Catalog),
    table: &Table,
    reader: &Reader,
    values: &BTreeMap<String, Value>,
    held: &mut Lease,
) -> Result<bool> {
    let mut seeing = held.split(0);
    match Visible::new(table, catalog, reader, &mut seeing) {
        Ok(mut visible) => visible.sees(view, |at| {
            let column = &table.meta.columns[at].name;
            values.get(column).or_else(|| table.missing.get(at))
        }),
        Err(Error::PrincipalRequired { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// In one commit, saves the last call's outcome and marks `next` in flight, so each delivery
/// costs one sync. Under the writer's turn it first looks again whether the same callback runs
/// the sink, whether `next` is still owed, and whether the reader still sees the row after
/// any intervening write. An outcome for a delivery deleted meanwhile changes neither
/// `waiting` nor a pending record. A delivery not marked is not called, and the pass chooses
/// again.
fn admit_delivery(
    open: &Open,
    (runner, reader): (&Runner, &Reader),
    last: Option<&CallOutcome>,
    next: Selected,
) -> Result<Admitted> {
    let saved = with_outcome_saved(open, last, |changes, held| {
        if !same_runner(open, runner, &next.id.sink)? {
            return Ok(Admission::Reconnected);
        }
        if !still_owed(changes, &next)? {
            return Ok(Admission::Gone);
        }
        if !still_seen(open, (changes.base(), reader), &next, held)? {
            return Ok(Admission::Hidden);
        }
        advance_sink_and_mark_in_flight(changes, held, &next)?;
        Ok(Admission::Marked)
    })?;
    let admission = saved.stage_result;
    Ok(Admitted {
        last_saved: saved.last_saved,
        marked: (admission == Admission::Marked).then_some(Marked(next)),
        admission,
    })
}

/// Whether the callback's `reader` still sees the row `selected` hands over, as `view` holds the
/// store under the writer's turn. Looked at again only when a write committed since the choice:
/// it may have taken away a grant or a label the choice relied on.
fn still_seen(
    open: &Open,
    (view, reader): (&View, &Reader),
    selected: &Selected,
    held: &mut Lease,
) -> Result<bool> {
    let SinkPayload::Row { table, values, .. } = &selected.event.payload else {
        return Ok(true);
    };
    if view.commit() == selected.seen {
        return Ok(true);
    }
    let catalog = open.newest()?.1;
    let Some(table) = catalog.table(table) else {
        return Ok(false);
    };
    sees((view, &catalog), table, reader, values, held)
}

/// What `admit_delivery` committed.
struct Admitted {
    /// The last call's outcome was saved against its delivery.
    last_saved: bool,
    admission: Admission,
    /// The next delivery, marked in flight.
    marked: Option<Marked>,
}

/// What admission found of the chosen delivery under the writer's turn.
#[derive(PartialEq, Eq)]
enum Admission {
    /// The sink's callback was disconnected or replaced after the choice.
    Reconnected,
    /// A write committed since the choice hides the row from the callback's reader. The
    /// delivery stays owed.
    Hidden,
    /// It is no longer owed.
    Gone,
    /// It is marked in flight.
    Marked,
}

/// What `with_outcome_saved` committed.
struct OutcomeSaved<T> {
    /// The last call's outcome was saved against its delivery.
    last_saved: bool,
    /// What the commit's own staging returned.
    stage_result: T,
}

/// Stages `stage` in one bookkeeping commit that first saves the outcome of the call `last`.
fn with_outcome_saved<T>(
    open: &Open,
    last: Option<&CallOutcome>,
    stage: impl FnOnce(&mut ChangeSet, &mut Lease) -> Result<T>,
) -> Result<OutcomeSaved<T>> {
    let mut held = open.quota.lease(0, "skipped deliveries")?;
    let mut staged = open.turn()?.begin()?;
    let changes = &mut *staged.work().changes;
    let now = crate::system::now_millis(&*open.clock);
    let saved = match last {
        Some(last) => stage_call_outcome(changes, last, now)?,
        None => false,
    };
    let staged_value = stage(changes, &mut held)?;
    staged.commit(Bookkeeping)?;
    Ok(OutcomeSaved {
        last_saved: saved,
        stage_result: staged_value,
    })
}

/// Stages the outcome of a call, only while its delivery is still marked in flight as the call
/// left it, and answers whether it staged it. A delivery erased or moved past by a seek
/// meanwhile is left as it is.
fn stage_call_outcome(changes: &mut ChangeSet, called: &CallOutcome, now: i64) -> Result<bool> {
    let id = called.id.borrowed();
    let marked = PendingDelivery {
        attempts: called.record.attempts,
        state: PendingState::InFlight,
    };
    if changes.staged_pending(id)? != Some(marked) {
        return Ok(false);
    }
    stage_outcome(changes, id, Some(called.record), called.outcome, now).map(|()| true)
}

/// Stages the end of delivery `id` with `outcome`: its sink's position, and its pending record.
/// `record` is the pending record as the delivery was chosen, `None` for one taken from the log
/// that has none. A position missing, or with nothing waiting for a finished delivery, is
/// damage.
fn stage_outcome(
    changes: &mut ChangeSet,
    id: PendingId<'_>,
    record: Option<PendingDelivery>,
    outcome: DeliveryOutcome,
    now: i64,
) -> Result<()> {
    let damaged = || changes.base().damaged("inconsistent sink position");
    let position = changes.staged_position(id.sink)?.ok_or_else(damaged)?;
    let update = after_outcome(position, record, outcome, now).ok_or_else(damaged)?;
    match (update.pending, record) {
        (Some(pending), _) => changes.put_pending(id, pending)?,
        (None, Some(_)) => changes.remove_pending(id)?,
        (None, None) => {}
    }
    changes.put_sink_position(id.sink, &update.position)
}

/// The sink's position after a delivery ended with `outcome`, and its pending record. `record` is
/// the record as the delivery was chosen, `None` for one taken from the log that has none. A
/// finished delivery takes one off `waiting`. If `waiting` is already zero, or the attempts
/// counter is at its maximum and cannot count one more, the store is damaged and `None` is
/// answered. A delivered one also sets the time of the last delivery. A failed SQL function
/// keeps the delivery owed and counts one more attempt only on a record it already has.
fn after_outcome(
    mut position: SinkPosition,
    record: Option<PendingDelivery>,
    outcome: DeliveryOutcome,
    now: i64,
) -> Option<OutcomeUpdate> {
    use DeliveryOutcome::*;
    let tried = record.unwrap_or(PendingDelivery::FRESH);
    let attempts = tried.attempts.checked_add(1)?;
    let again = |state| PendingDelivery { attempts, state };
    let retried = match tried.state {
        PendingState::Idle => PendingState::Idle,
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
            record.map(|record| again(record.state)),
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
) -> Result<()> {
    advance_past(changes, held, next)?;
    let id = next.id.borrowed();
    let marked = PendingDelivery {
        attempts: next.source.record_or_fresh().attempts,
        state: PendingState::InFlight,
    };
    changes.put_pending(id, marked)
}

/// Moves the sink's `next` past `selected` when it was chosen from the log. Every other delivery
/// the move passes, the event's other routes to the sink among them, is saved as pending.
fn advance_past(changes: &mut ChangeSet, held: &mut Lease, selected: &Selected) -> Result<()> {
    if selected.source != Source::Log {
        return Ok(());
    }
    let id = selected.id.borrowed();
    let to = (id.sink, id.event.following());
    advance_sink_and_save_pending(changes, held, to, Some(id))
}

/// Whether `selected` is still owed and its sink still run by `runner`, as the store is now.
fn still_bound(open: &Open, runner: &Runner, selected: &Selected) -> Result<bool> {
    if !same_runner(open, runner, &selected.id.sink)? {
        return Ok(false);
    }
    let changes = ChangeSet::new(open.newest()?.0, &open.quota)?;
    still_owed(&changes, selected)
}

/// Whether `sink` is still run by `runner`: the same connection, or the same declaration and
/// function. Asked under the writer's turn, so it takes no hold on any code: code another thread
/// disconnects meanwhile is let go there, never by a holder of the turn.
fn same_runner(open: &Open, runner: &Runner, sink: &str) -> Result<bool> {
    let (sink_entry, function) = match runner {
        Runner::Callback(callback) => {
            return Ok(open.deliveries.connected_as(sink, callback.generation));
        }
        Runner::Function { sink, function } => (sink, function),
    };
    let catalog = open.newest()?.1;
    let Some((entry, declared)) = catalog.sink(sink) else {
        return Ok(false);
    };
    let now = declared.sink_type.function();
    let now = now.and_then(|name| catalog.function_entry(name));
    Ok(Arc::ptr_eq(entry, sink_entry) && now.is_some_and(|now| Arc::ptr_eq(now, function)))
}

/// Whether `next` is still owed: its event is kept and still routed to the sink by its route,
/// the sink waits for something, and the sink has not looked past it or, for one chosen from
/// the pending ones, its pending record is as it was found and before the sink's `next`.
fn still_owed(changes: &ChangeSet, next: &Selected) -> Result<bool> {
    let id = next.id.borrowed();
    let base = changes.base();
    let mut routed = false;
    base.with_event(id.event, |bytes| {
        routed = base.count_routes_to(bytes, id.sink, Some(id.route))? > 0;
        Ok(())
    })?;
    let Some(position) = changes.staged_position(id.sink)? else {
        return Ok(false);
    };
    let owed = match next.source {
        Source::Log => id.event >= position.next,
        Source::Pending(record) => {
            id.event < position.next && changes.staged_pending(id)? == Some(record)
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
    for skipped in &skipped {
        let id = PendingId {
            sink,
            event: skipped.event,
            route: &skipped.route,
        };
        changes.put_pending(id, PendingDelivery::FRESH)?;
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
    fn saved_record(self) -> Option<PendingDelivery> {
        match self {
            Self::Log => None,
            Self::Pending(record) => Some(record),
        }
    }

    /// The delivery as it stood when it was chosen: its pending record, or a fresh one.
    fn record_or_fresh(self) -> PendingDelivery {
        self.saved_record().unwrap_or(PendingDelivery::FRESH)
    }
}

/// A chosen delivery: its id, its SinkEvent with the memory it holds, and where it came from.
struct Selected {
    id: OwnedPendingId,
    event: Box<SinkEvent>,
    source: Source,
    /// The commit of the view it was chosen from.
    seen: TxId,
    /// Charges the names in `id`, which outlive the event as a call's outcome.
    identity: Lease,
    _held: Lease,
}

impl Selected {
    /// The event is boxed, its box charged to `held`, so a Marked moves as a pointer. The sink's
    /// name and the route are charged before they are copied.
    fn new(
        id: PendingId<'_>,
        event: SinkEvent,
        (source, seen): (Source, TxId),
        mut held: Lease,
    ) -> Result<Self> {
        let names = (id.sink.len() + id.route.len()) as u64;
        held.grow(std::mem::size_of::<SinkEvent>() as u64 + names)?;
        let identity = held.split(names);
        Ok(Self {
            id: id.owned(),
            event: Box::new(event),
            source,
            seen,
            identity,
            _held: held,
        })
    }
}

/// A Selected whose mark is saved. Only `admit_delivery` makes one, so no call goes ahead of its
/// mark.
struct Marked(Selected);

/// A delivery whose call has returned: its id, its pending record as it was chosen, and its
/// outcome.
struct CallOutcome {
    id: OwnedPendingId,
    record: PendingDelivery,
    outcome: DeliveryOutcome,
    /// Charges the names in `id`.
    _identity: Lease,
}
