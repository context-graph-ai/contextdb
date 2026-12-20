//! Hands saved events to their sinks after their commit: to the callback connected to a callback
//! sink, and to the SQL function a function sink runs.
//!
//! A SQL function runs under the writer's turn, and its writes commit together with the sink's
//! position, so a delivery is done exactly when its effects are saved. A refused function leaves
//! `function failed` as the sink's last failure and leaves the delivery owed until its attempt
//! limit is reached.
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

use crate::commit::CommitKind::{Bookkeeping, Reaction};
use crate::commit::{Open, Refusal};
use crate::events::{self, ConnectedSink, Resume, Stop};
use crate::memory::{Lease, Owned};
use crate::query::{Reader, Visible};
use crate::schema::{Catalog, Function, Named, RowRead};
use crate::store::{
    Access, Cell, ChangeSet, DeliveryFailure, EventRecord, Key, OwnedPendingId, PendingDelivery,
    PendingId, PendingState, Read as _, RowHeader, SinkPosition, StoredEvent, View, event_bill,
};
use crate::system::{locked, try_locked};
use crate::types::event::{CommitCause, EventId, EventType};
use crate::types::{
    Error, MaintenanceReport, Result, RowOperation, SinkError, SinkEvent, SinkPayload, TxId, Value,
};
use sql::run_sql_delivery;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};

/// The most deliveries a pass tries or settles without a call.
const PASS_CALLS: usize = 256;

/// Bounds log work before a resumed sink returns to earlier pending deliveries.
/// A failed call pauses the sink immediately, whatever share remains.
const LOG_SHARE: usize = PASS_CALLS / 2;

/// Work confirmed by a delivery pass and work left for the next cycle.
pub(crate) struct PassReport {
    /// The pass attempted or settled at least one delivery.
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

    /// After commit, count the outcome in the pass and in the sink counters allocated
    /// when the delivery was chosen.
    fn count_saved_outcome(&mut self, open: &Open, called: &CallOutcome) {
        let outcome = called.outcome;
        let delivered = outcome == DeliveryOutcome::Delivered;
        self.delivered += u64::from(delivered);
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

    /// Notes that `id` was tried by `runner` and is left owed.
    fn note_tried_and_owed(
        &mut self,
        open: &Open,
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
        defer(open, &mut self.deferred, 1)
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
    Function(Arc<Owned<Named>>, Arc<Owned<Function>>),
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
                let function = catalog.function_entry(function, &view)?;
                Some(Self::Function(entry.clone(), function.clone()))
            }
        };
        Ok(runner.map(|runner| HeldRunner(open, Some(runner))))
    }

    /// Where this runner was read.
    fn identity(&self) -> Identity {
        match self {
            Self::Callback(callback) => Identity::Callback(callback.generation),
            Self::Function(sink, function) => {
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
            (Self::Function(sink, function), Runner::Function(s, f)) => {
                std::ptr::eq(sink.as_ptr(), Arc::as_ptr(s))
                    && std::ptr::eq(function.as_ptr(), Arc::as_ptr(f))
            }
            _ => false,
        }
    }
}

/// Tries or settles at most `PASS_CALLS` deliveries in total, taking sinks in turn, from
/// where the last pass that made all its calls stopped. A disconnected callback contributes its
/// waiting count without reading events. Does nothing while another pass, a PURGE or a seek
/// runs. A refused SQL function leaves `function failed` on its sink and counts in `deferred`
/// while attempts remain. If the delivery or its function changed meanwhile, nothing is
/// saved and the delivery is chosen again. A cleanup failure is named in `report.failure`.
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
            if let Runner::Function(..) = *runner {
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
                .with_or_create_sink_counters(&open.quota, &state.name, |_| ())?;
            match &*runner {
                Runner::Function(_, function) => {
                    run_sql_delivery(open, (&runner, function), next, pass)?;
                }
                Runner::Callback(callback) => {
                    // The outcome stays in `last` until the commit that saves it succeeds.
                    let runs = (&*runner, &callback.reader);
                    let admitted = admit_delivery(open, runs, pass, next)?.result;
                    pass.last = None;
                    match admitted {
                        // Start again from the saved position. A changed reader view needs a
                        // fresh payload now. A changed callback waits for the next pass.
                        Admission::Reconnected | Admission::Reselect => {
                            pass.reselect(open)?;
                            pass.sinks[at].done = matches!(admitted, Admission::Reconnected);
                            continue;
                        }
                        Admission::Gone => continue,
                        Admission::Settled => {}
                        Admission::Marked(mut delivery, event, cause) => {
                            let name = &mut delivery.id.sink;
                            let outcome = invoke_sink(open, callback, name, &event, cause)?;
                            drop(event);
                            pass.last = Some(delivery.outcome(outcome));
                            pass.save_retry_if_needed(open, &runner)?;
                        }
                    }
                    pass.report.progressed = true;
                }
            }
            calls += 1;
            pass.capped = calls == PASS_CALLS;
        }
    }
    Ok(())
}

/// Calls the sink's callback, once the mark is saved. Changes nothing in the store.
fn invoke_sink(
    open: &Open,
    sink: &ConnectedSink,
    name: &mut String,
    event: &SinkEvent,
    cause: CommitCause,
) -> Result<DeliveryOutcome> {
    *locked(&open.active_sink) = Some(std::mem::take(name));
    let called = open
        .deliveries
        .during_sink_call(Some(cause), || (sink.code)(event));
    *name = locked(&open.active_sink)
        .take()
        .ok_or_else(|| Error::MaintenanceFailed {
            reason: "lost the active sink name during a callback".into(),
        })?;
    Ok(match called {
        Ok(Ok(())) => DeliveryOutcome::Delivered,
        Ok(Err(SinkError::Transient(_))) => DeliveryOutcome::Retry,
        Ok(Err(SinkError::Permanent(_))) => DeliveryOutcome::Permanent,
        Ok(Err(SinkError::OutcomeUncertain(_))) | Err(_) => DeliveryOutcome::Uncertain,
    })
}

impl Delivery {
    fn details(&self) -> (PendingId<'_>, Option<PendingDelivery>, u64) {
        (self.id.borrowed(), self.pending, self.bill)
    }

    fn outcome(mut self, outcome: DeliveryOutcome) -> CallOutcome {
        let names = (self.id.sink.len() + self.id.route.len()) as u64;
        CallOutcome {
            id: self.id,
            record: self.pending.unwrap_or(PendingDelivery::FRESH),
            outcome,
            bill: self.bill,
            _identity: self.held.split(names),
        }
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
    held: Lease,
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
    /// The scan skipped a delivery it could not make now. It is saved as pending when the
    /// pass next saves.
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
        let runnable = sink.sink_type.function().is_some() || open.deliveries.connected(sink);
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
        self.clear_pending_after();
        self.held.grow(route.len() as u64)?;
        self.pending_after = Some((event, route.to_owned()));
        Ok(())
    }

    /// The sink's pending deliveries are looked at from the first again.
    fn clear_pending_after(&mut self) {
        if let Some((_, route)) = self.pending_after.take() {
            self.held.shrink(route.len() as u64);
        }
    }
}

impl PassState {
    /// The sinks that are owed something and can run, for a pass that begins now, each where
    /// the last pass that made all its calls left it, from the sink after the one that made
    /// that pass's last call. Where they were left is kept for the next pass when the memory
    /// limit refuses this one.
    fn begin(open: &Open) -> Result<Self> {
        let began = open.deliveries.bump_passes_and_seeks();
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
            held,
        })
    }

    /// Final answers wait for the next commit. Save a retry now so the attempt limit
    /// decides whether this sink must pause before the next choice.
    fn save_retry_if_needed(&mut self, open: &Open, runner: &Runner) -> Result<()> {
        if let Some(call) = &self.last
            && call.outcome.retry_state(call.record).is_some()
        {
            let saved = with_outcome_saved(open, &mut self.report, Some(call), |_, _, _| Ok(()))?;
            if let Some(owed) = self.last.take().filter(|_| saved.retry) {
                self.pause(open, owed.id.borrowed(), runner)?;
            }
        }
        Ok(())
    }

    fn pause(&mut self, open: &Open, id: PendingId<'_>, runner: &Runner) -> Result<()> {
        self.sinks[self.at].done = true;
        self.report
            .note_tried_and_owed(open, id, runner, OnRetry::Pause)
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
        with_outcome_saved(open, &mut self.report, last.as_ref(), |changes, _, _| {
            for sink in sinks.iter().filter(moved) {
                if sink.skipped {
                    advance_past(changes, (&sink.name, sink.scan), None)?;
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
    fn end(mut self, open: &Open) -> PassReport {
        for sink in &self.sinks {
            // A sink whose counters cannot be kept is scanned again from its `next`.
            let _ =
                open.deliveries
                    .with_or_create_sink_counters(&open.quota, &sink.name, |counters| {
                        counters.scan = Some(sink.scan);
                    });
        }
        let resume = self.capped.then(|| {
            let stops = self.sinks.into_iter().map(|mut sink| {
                sink.held.give(&mut self.held, sink.held.bytes());
                let partway = sink.callback && !sink.done;
                let after = sink.pending_after.filter(|_| partway);
                let from_log = if partway { sink.from_log } else { 0 };
                Stop {
                    sink: sink.name,
                    after,
                    from_log,
                }
            });
            Resume::new(stops.collect(), self.at, self.held)
        });
        open.deliveries.keep_resume(resume);
        self.report
    }
}

/// How a delivery ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeliveryOutcome {
    Delivered,
    /// The sink gave up on the event for good. It is finished.
    Permanent,
    /// It is tried again in a later pass while attempts remain.
    Retry,
    /// The sink said so, or it panicked: it may have acted. Retry while attempts remain.
    Uncertain,
    /// The sink's SQL function was refused. Retry in a later cycle while attempts remain.
    FunctionFailed,
    /// The sink's reader could see neither side of the change.
    Hidden,
    /// The operator skipped this failed delivery or its function needed a row that is gone.
    Missed,
    /// The event's chain reached the cascade limit before its function could run.
    CascadeLimit,
}

impl DeliveryOutcome {
    fn retry_state(self, record: PendingDelivery) -> Option<PendingState> {
        match self {
            Self::Retry if record.state == PendingState::Idle => Some(PendingState::Idle),
            Self::Retry | Self::Uncertain => Some(PendingState::Uncertain),
            Self::FunctionFailed => Some(record.state),
            _ => None,
        }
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

// Selection in pending and log order, and the event each sink reader may see.

fn delivery_id<'a>(sink: &'a str, event: EventId, route: &'a str) -> PendingId<'a> {
    PendingId { sink, event, route }
}

/// What `next_candidate` found at a sink's next owed delivery.
enum Candidate {
    /// Its event, ready to hand over.
    Selected(Selected),
    /// A delivery that cannot be made now and stays owed. A callback's memory refusal is recorded.
    Skipped(Option<MemoryRefusal>),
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
            Candidate::Skipped(memory_refused) => memory_refused,
        };
        if let Some(refusal) = memory_refused {
            state.memory_refused = true;
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |counters| {
                    counters.metrics.window_refusals += 1;
                    counters.metrics.window_refused = true;
                })?;
            let id = delivery_id(&state.name, refusal.event, &refusal.route);
            pass.note_tried_and_owed(open, id, runner, OnRetry::Skip)?;
        } else {
            defer(open, &mut pass.deferred, 1)?;
        }
    }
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
            Candidate::Skipped(_) => {}
        }
    }
}

/// The sink's next owed delivery: first what is pending, then the log from where its scan
/// stands; a pass that began after a pending delivery then takes the pending deliveries up to
/// it (`Wrap`). The sink's position moves past each delivery looked at. Of an event's routes to
/// the sink, the first by name is chosen; the others become pending with it and are chosen
/// next. For the same runner, skip memory refusals and stop at a failed call.
/// Visibility is checked against the current tables and grants, which may have changed since
/// the event was saved. Counts nothing.
fn next_candidate(
    looked: (&Open, &View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    skip: &dyn Fn(PendingId<'_>) -> Option<OnRetry>,
) -> Result<Candidate> {
    let (_, view, _) = looked;
    let name = state.name.as_str();
    let mut found = None;
    if !state.in_log {
        let after = state
            .pending_after
            .as_ref()
            .map(|(event, route)| delivery_id(name, *event, route));
        let mut next = None;
        view.pending_deliveries(name, after, &mut |id, pending| {
            if let Wrap::UpTo(last, route) = &state.wrap
                && (id.event, id.route) > (*last, route.as_str())
            {
                found = Some(Candidate::End);
                return Ok(false);
            }
            match skip(id) {
                Some(OnRetry::Pause) => found = Some(Candidate::End),
                Some(OnRetry::Skip) => return Ok(true),
                None => {
                    state.held.grow(id.route.len() as u64)?;
                    next = Some((id.event, id.route.to_owned()));
                    found = Some(Candidate::Skipped(None));
                    view.with_event(id.event, |bytes| {
                        let source = (Some(pending), event_bill(bytes));
                        let saved = view.read_event(bytes)?;
                        found = Some(prepare_delivery(looked, runner, id, saved, source)?);
                        Ok(())
                    })?;
                }
            }
            Ok(false)
        })?;
        if let Some(candidate) = found {
            if next.is_some() {
                state.clear_pending_after();
                state.pending_after = next;
            }
            return Ok(candidate);
        }
        state.in_log = true;
    }
    // Once the log has given its share, a sink resumed partway goes back for the pending
    // deliveries it left behind, if any wait; with none, the log goes on.
    let mut spent = false;
    if let Wrap::AfterLog(last, route) = &state.wrap
        && state.from_log >= LOG_SHARE
    {
        view.pending_deliveries(name, None, &mut |id, _| {
            spent = (id.event, id.route) <= (*last, route.as_str());
            Ok(false)
        })?;
        if !spent {
            state.wrap = Wrap::No;
        }
    }
    let range = (Included(state.scan), Unbounded);
    view.events_oldest_first(range, &mut |event, bytes| {
        if spent {
            return Ok(false);
        }
        state.scan = event.following();
        // The record is read here, once: its routes are looked at, and a delivery is built
        // from it while it is lent.
        let saved = view.read_event(bytes)?;
        let Some(route) = saved.routes_to(name).next() else {
            return Ok(true);
        };
        let id = delivery_id(name, event, route.route);
        found = Some(match skip(id) {
            Some(OnRetry::Pause) => Candidate::End,
            Some(OnRetry::Skip) => return Ok(true),
            None => {
                let source = (None, event_bill(bytes));
                prepare_delivery(looked, runner, id, saved, source)?
            }
        });
        Ok(false)
    })?;
    let Some(candidate) = found else {
        let Wrap::AfterLog(last, last_route) = std::mem::replace(&mut state.wrap, Wrap::No) else {
            return Ok(Candidate::End);
        };
        state.clear_pending_after();
        state.in_log = false;
        state.wrap = Wrap::UpTo(last, last_route);
        state.from_log = 0;
        return next_candidate(looked, runner, state, skip);
    };
    if matches!(candidate, Candidate::Selected(_)) {
        // Its other routes, pending once it is marked, are looked at next.
        state.in_log = false;
        state.from_log += usize::from(matches!(state.wrap, Wrap::AfterLog(..)));
    } else {
        state.skipped = true;
    }
    Ok(candidate)
}

/// Prepares the visible payload and reaction while the store lends the event. If a callback
/// cannot fit the event in memory, keep only its route for the refusal. A SQL function binds
/// under the writer's turn after checking its reaction depth.
fn prepare_delivery(
    (open, view, catalog): (&Open, &View, &Catalog),
    runner: &Runner,
    id: PendingId<'_>,
    saved: StoredEvent<'_>,
    (pending, bill): (Option<PendingDelivery>, u64),
) -> Result<Candidate> {
    let StoredEvent::Kept(record) = saved else {
        return Ok(Candidate::Skipped(None));
    };
    let Some(route) = record.routes_to(id.sink).find(|r| r.route == id.route) else {
        return Ok(Candidate::Skipped(None));
    };
    if record
        .row_header()
        .is_some_and(|header| catalog.by_id(header.table).is_none())
    {
        return Ok(Candidate::Skipped(None));
    }
    let mut held = open.quota.lease(0, "delivery")?;
    let choose = || {
        let saved = record.event_type();
        let mut kind = Some(saved);
        let mut event = None;
        if let Runner::Callback(callback) = runner {
            let reader = &callback.reader;
            if let Some(header) = record.row_header() {
                kind = sees((view, catalog), reader, header, saved, &mut held)?;
            } else if !reader.is_admin() {
                // A tick stays owed until an administrator connects.
                return Ok(Candidate::Skipped(None));
            }
            if let Some(kind) = kind {
                let payload = payload((view, catalog), record, kind, &mut held)?;
                held.grow(
                    (id.route.len() + route.event_type.len() + size_of::<SinkEvent>()) as u64,
                )?;
                event = Some(Box::new(SinkEvent {
                    event_id: id.event,
                    route: id.route.to_owned(),
                    event_type: route.event_type.to_owned(),
                    payload,
                }));
            }
        }
        // The box moves as a pointer. Charge the names before copying them. Their charge
        // moves with the id when the callback returns.
        let names = (id.sink.len() + id.route.len()) as u64;
        held.grow(names)?;
        Ok(Candidate::Selected(Selected {
            event,
            kind,
            reaction: if kind.is_some() {
                reaction(view, id.event, &mut held)?
            } else {
                Settle(DeliveryOutcome::Hidden)
            },
            seen: view.commit(),
            delivery: Delivery {
                id: id.owned(),
                pending,
                bill,
                held,
            },
        }))
    };
    match choose() {
        Err(Error::MemoryLimitExceeded { .. }) if matches!(runner, Runner::Callback(_)) => {
            let refusal = MemoryRefusal {
                event: id.event,
                _held: open
                    .quota
                    .lease(id.route.len() as u64, "delivery refusal")?,
                route: id.route.to_owned(),
            };
            Ok(Candidate::Skipped(Some(refusal)))
        }
        chosen => chosen,
    }
}

/// Builds only what the callback may see. When a row leaves the reader's view, the
/// delete carries only the declared primary key from the header.
fn payload(
    (view, catalog): (&View, &Catalog),
    record: EventRecord<'_>,
    kind: EventType,
    held: &mut Lease,
) -> Result<SinkPayload> {
    let invalid = || view.damaged("an invalid routed event");
    let name = record.subject().ok_or_else(invalid)?;
    held.grow(name.len() as u64)?;
    let table = name.to_owned();
    if kind == EventType::ScheduleDue {
        return Ok(SinkPayload::ScheduleDue { schedule: table });
    }
    if kind == EventType::RowPurge {
        let (key, _) = record.row_values(view, held, |_| true)?;
        return Ok(SinkPayload::Purge { table, key });
    }
    let operation = RowOperation::from_event_type(kind).ok_or_else(invalid)?;
    let (values, omitted_columns) =
        if kind == EventType::RowDelete && record.event_type() == EventType::RowUpdate {
            let header = record.row_header().ok_or_else(invalid)?;
            let source = catalog.by_id(header.table).ok_or_else(invalid)?;
            // Charge the copied key separately. Its bytes cover the decoded text after
            // the temporary key and column vectors are gone.
            held.grow(header.key.len() as u64)?;
            let key = Key::from_bytes(header.key);
            let mut scratch = held.split(0);
            let mut values = BTreeMap::new();
            for (name, value) in events::primary_key(view, source, &key, &mut scratch)? {
                held.grow(crate::memory::node::<(String, Value)>() + name.len() as u64)?;
                values.insert(name.to_owned(), value);
            }
            (values, Vec::new())
        } else {
            record.row_values(view, held, |_| true)?
        };
    Ok(SinkPayload::Row {
        table,
        operation,
        values,
        omitted_columns,
    })
}

/// Applies the reader's current access rules to the headers before reading the body.
/// An update visible only before the change becomes a delete. One visible only after becomes
/// an insert. A change hidden on both sides returns `None`.
fn sees(
    (view, catalog): (&View, &Catalog),
    reader: &Reader,
    header: RowHeader<'_>,
    saved: EventType,
    held: &mut Lease,
) -> Result<Option<EventType>> {
    let Some(table) = catalog.by_id(header.table) else {
        return Ok(None);
    };
    let mut seeing = held.split(0);
    let mut visible = match Visible::new(table, catalog, reader, &mut seeing) {
        Ok(visible) => visible,
        Err(Error::PrincipalRequired { .. }) => return Ok(None),
        Err(error) => return Err(error),
    };
    let rules = &table.rules;
    let places = [
        rules.context_column,
        rules.scope_labels.as_ref().map(|(at, _)| *at),
        rules.acl.as_ref().map(|(at, ..)| *at),
    ];
    let mut sees = |access: Access<'_>| {
        let mut name = held.split(0);
        name.grow(access.label.map_or(0, |label| label.len() as u64))?;
        let values = [
            access.context.map(|context| Value::Uuid(context.0)),
            access.label.map(|label| Value::Text(label.to_owned())),
            access.grant.map(Value::Uuid),
        ];
        visible.sees(view, |at| {
            places
                .iter()
                .position(|place| *place == Some(at))
                .and_then(|index| values[index].as_ref())
        })
    };
    let now = sees(header.access)?;
    let before = header.access_before.map_or(Ok(now), sees)?;
    Ok(match (before, now) {
        (true, true) => Some(saved),
        (false, true) => Some(EventType::RowInsert),
        (true, false) => Some(EventType::RowDelete),
        (false, false) => None,
    })
}

// Admission under the writer turn, and atomic settlement of deliveries.

/// In one commit, saves the last call's outcome and marks `next` in flight, so each delivery
/// costs one sync. Under the writer's turn it first looks again whether the same callback runs
/// the sink, whether `next` is still owed, and whether the reader still sees the row after
/// any intervening write. An outcome for a delivery deleted meanwhile changes neither
/// `waiting` nor a pending record. The pass settles a hidden row without calling code and
/// chooses again if a different operation is now visible.
fn admit_delivery(
    open: &Open,
    (runner, reader): (&Runner, &Reader),
    pass: &mut PassState,
    next: Selected,
) -> Result<Saved<Admission>> {
    let state = &mut pass.sinks[pass.at];
    let last = pass.last.as_ref();
    with_outcome_saved(open, &mut pass.report, last, |changes, held, now| {
        let delivery = &next.delivery;
        if let Some(reason) = unavailable(open, runner, delivery, Some(changes))? {
            return Ok(reason);
        }
        let current = still_seen(open, changes.base(), reader, &next, held)?;
        let id = delivery.id.borrowed();
        // A hidden row advances the scan too. Earlier skipped deliveries wait for the next
        // pass, while a sibling on this event can still be chosen in this one.
        if delivery.pending.is_none() {
            state.set_pending_after(id.event, id.route)?;
        }
        let outcome = match (current, next.reaction) {
            (None, _) => DeliveryOutcome::Hidden,
            _ if current != next.kind => return Ok(Admission::Reselect),
            (_, Settle(outcome)) => outcome,
            (_, Run(cause)) => {
                let event = next.event.ok_or_else(|| Error::MaintenanceFailed {
                    reason: "a visible callback delivery has no event".into(),
                })?;
                if delivery.pending.is_none() {
                    advance_past(changes, (id.sink, id.event.following()), Some(id))?;
                }
                let record = delivery.pending.unwrap_or(PendingDelivery::FRESH);
                changes.put_pending(id, in_flight(record))?;
                return Ok(Admission::Marked(next.delivery, event, cause));
            }
        };
        stage_outcome(changes, delivery.details(), outcome, now, None)?;
        Ok(Admission::Settled)
    })
}

/// Reads the header again under the writer's turn if a write may have changed the reader's
/// access since selection. A hidden change is settled. If the visible operation changed,
/// admission asks for a fresh selection so the callback gets the right payload.
fn still_seen(
    open: &Open,
    view: &View,
    reader: &Reader,
    selected: &Selected,
    held: &mut Lease,
) -> Result<Option<EventType>> {
    let mut seen = selected.kind;
    if view.commit() != selected.seen {
        view.with_event(selected.delivery.id.event, |bytes| {
            if let StoredEvent::Kept(record) = view.read_event(bytes)?
                && let Some(header) = record.row_header()
            {
                let catalog = open.newest()?.1;
                seen = sees((view, &catalog), reader, header, record.event_type(), held)?;
            }
            Ok(())
        })?;
    }
    Ok(seen)
}

/// What to run, or why the delivery ends without a call.
enum Dispatch<T> {
    Run(T),
    Settle(DeliveryOutcome),
}
use Dispatch::{Run, Settle};

/// The cause of a reaction, from the triggering event's commit summary. At the largest
/// representable depth there is no further reaction.
fn reaction(view: &View, event_id: EventId, held: &mut Lease) -> Result<Dispatch<CommitCause>> {
    let mut depth = None;
    let commit = event_id.commit();
    let below = Some(EventId::new(commit, u32::MAX));
    view.events_newest_first(below, &mut held.split(0), &mut |saved| {
        if saved.id.commit() == commit {
            depth = Some(saved.commit.cause().map_or(0, |cause| cause.depth));
        }
        Ok(false)
    })?;
    let depth = depth.ok_or_else(|| view.damaged("a delivery's commit summary is missing"))?;
    Ok(match depth.checked_add(1) {
        Some(depth) => Run(CommitCause { event_id, depth }),
        None => Settle(DeliveryOutcome::CascadeLimit),
    })
}

/// What admission found of the chosen delivery under the writer's turn.
enum Admission {
    /// The sink's callback was disconnected or replaced after the choice.
    Reconnected,
    /// The reader's view of the row changed. Choose it again.
    Reselect,
    /// The delivery was settled without handing it to the callback.
    Settled,
    /// It is no longer owed.
    Gone,
    /// It is marked in flight.
    Marked(Delivery, Box<SinkEvent>, CommitCause),
}

/// The result of staging and whether the previous callback was saved for retry.
struct Saved<T> {
    result: T,
    retry: bool,
}

/// Saves the previous callback and the new work together. Count the callback only after
/// commit, and only if it was still in flight.
fn with_outcome_saved<T>(
    open: &Open,
    report: &mut PassReport,
    last: Option<&CallOutcome>,
    stage: impl FnOnce(&mut ChangeSet, &mut Lease, i64) -> Result<T>,
) -> Result<Saved<T>> {
    let mut held = open.quota.lease(0, "delivery admission")?;
    let mut staged = open.turn()?.begin()?;
    let work = staged.work();
    let changes = work.changes;
    let now = crate::system::now_millis(&*open.clock);
    // Save only while the delivery is still marked in flight as the call left it.
    // A delivery erased or moved past by a seek meanwhile is left as it is.
    let mut saved = None;
    let mut retry = false;
    if let Some(called) = last
        && changes.staged_pending(called.id.borrowed())? == Some(in_flight(called.record))
    {
        let id = called.id.borrowed();
        let limit = work.catalog.require_sink(id.sink)?.max_attempts;
        let delivery = (id, Some(called.record), called.bill);
        retry = stage_outcome(changes, delivery, called.outcome, now, limit)?;
        saved = Some(called);
    }
    let result = stage(changes, &mut held, now)?;
    staged.commit(Bookkeeping)?;
    if let Some(called) = saved {
        report.count_saved_outcome(open, called);
    }
    Ok(Saved { result, retry })
}

/// Stages the end of delivery `id` with `outcome`: its sink's position, and its pending record.
/// `record` is the pending record as the delivery was chosen, `None` for one taken from the log
/// that has none. A position missing, or with nothing waiting for a finished delivery, is
/// damage. Returns whether the delivery remains owed.
fn stage_outcome(
    changes: &mut ChangeSet,
    (id, record, bill): (PendingId<'_>, Option<PendingDelivery>, u64),
    outcome: DeliveryOutcome,
    now: i64,
    max_attempts: Option<NonZeroU32>,
) -> Result<bool> {
    if record.is_none() {
        advance_past(changes, (id.sink, id.event.following()), Some(id))?;
    }
    let damaged = || changes.base().damaged("inconsistent sink position");
    let position = changes.staged_position(id.sink)?.ok_or_else(damaged)?;
    let update =
        after_outcome(position, record, outcome, now, bill, max_attempts).ok_or_else(damaged)?;
    match (update.pending, record) {
        (Some(pending), _) => changes.put_pending(id, pending)?,
        (None, Some(_)) => changes.remove_pending(id)?,
        (None, None) => {}
    }
    if update.pending.is_none() {
        changes.released.record(id.event)?;
    }
    changes.put_sink_position(id.sink, &update.position)?;
    Ok(update.pending.is_some())
}

/// Skips the failed, still-owed deliveries of this event through all routes or the named one.
pub(crate) fn skip_event(
    changes: &mut ChangeSet,
    sink: &str,
    event: EventId,
    route: Option<&str>,
    now: i64,
) -> Result<()> {
    let base = changes.base().clone();
    let mut skipped = false;
    // Every pending record precedes the sink's next event. Untouched sibling routes stay owed.
    base.with_event(event, |bytes| {
        for saved in base.routes_to_sink(bytes, sink)? {
            if route.is_some_and(|route| route != saved.route) {
                continue;
            }
            let id = delivery_id(sink, event, saved.route);
            if let Some(record) = changes.staged_pending(id)?.filter(|record| record.failed()) {
                let delivery = (id, Some(record), event_bill(bytes));
                stage_outcome(changes, delivery, DeliveryOutcome::Missed, now, None)?;
                skipped = true;
            }
        }
        Ok(())
    })?;
    skipped
        .then_some(())
        .ok_or_else(|| Error::SinkDeliveryNotOwed {
            sink: sink.to_owned(),
            event_id: event,
        })
}

/// A failed attempt leaves a pending record with one more attempt if another try is allowed.
/// Finishing a delivery removes it and its bill from the backlog. `None` means damage because
/// a count would go below zero or the number of attempts or missed deliveries would overflow.
fn after_outcome(
    mut position: SinkPosition,
    record: Option<PendingDelivery>,
    outcome: DeliveryOutcome,
    now: i64,
    bill: u64,
    max_attempts: Option<NonZeroU32>,
) -> Option<OutcomeUpdate> {
    use DeliveryOutcome::*;
    let tried = record.unwrap_or(PendingDelivery::FRESH);
    let retry = outcome.retry_state(tried);
    let failure = match outcome {
        Delivered | Hidden | Missed => None,
        Permanent => Some(DeliveryFailure::Permanent),
        CascadeLimit => Some(DeliveryFailure::CascadeLimit),
        Retry => Some(DeliveryFailure::Transient),
        Uncertain => Some(DeliveryFailure::Uncertain),
        FunctionFailed => Some(DeliveryFailure::Function),
    };
    let pending = if let Some(state) = retry
        && max_attempts.is_none_or(|n| tried.attempts < u64::from(n.get() - 1))
    {
        Some(PendingDelivery {
            attempts: tried.attempts.checked_add(1)?,
            state,
        })
    } else {
        position.settle(bill)?;
        if retry.is_some() || matches!(outcome, Missed | CascadeLimit) {
            position.missed_deliveries = position.missed_deliveries.checked_add(1)?;
        }
        None
    };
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

fn in_flight(record: PendingDelivery) -> PendingDelivery {
    PendingDelivery {
        state: PendingState::InFlight,
        ..record
    }
}

/// Why a chosen delivery can no longer run, under the turn.
fn unavailable(
    open: &Open,
    runner: &Runner,
    selected: &Delivery,
    changes: Option<&ChangeSet>,
) -> Result<Option<Admission>> {
    if !same_runner(open, runner, &selected.id.sink)? {
        return Ok(Some(Admission::Reconnected));
    }
    let owed = match changes {
        Some(changes) => still_owed(changes, selected)?,
        None => still_owed(&ChangeSet::new(open.newest()?.0, &open.quota)?, selected)?,
    };
    Ok((!owed).then_some(Admission::Gone))
}

/// Whether `sink` is still run by `runner`: the same connection, or the same declaration and
/// function. Asked under the writer's turn, so it takes no hold on any code: code another thread
/// disconnects meanwhile is let go there, never by a holder of the turn.
fn same_runner(open: &Open, runner: &Runner, sink: &str) -> Result<bool> {
    let (view, catalog) = open.newest()?;
    let Some((entry, declared)) = catalog.sink(sink) else {
        return Ok(false);
    };
    match runner {
        Runner::Callback(callback) => Ok(declared.sink_type.function().is_none()
            && open.deliveries.connected_as(sink, callback.generation)),
        Runner::Function(sink_entry, function) => {
            let now = declared
                .sink_type
                .function()
                .map(|name| catalog.function_entry(name, &view))
                .transpose()?;
            Ok(Arc::ptr_eq(entry, sink_entry) && now.is_some_and(|now| Arc::ptr_eq(now, function)))
        }
    }
}

/// Whether `next` is still owed: its event is kept and still routed to the sink by its route,
/// the sink waits for something, and the sink has not looked past it or, for one chosen from
/// the pending ones, its pending record is as it was found and before the sink's `next`.
fn still_owed(changes: &ChangeSet, next: &Delivery) -> Result<bool> {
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
    let owed = match next.pending {
        None => id.event >= position.next,
        Some(record) => id.event < position.next && changes.staged_pending(id)? == Some(record),
    };
    Ok(routed && position.waiting > 0 && owed)
}

/// Advances the sink's `next` to `to`, and saves each delivery it skips as pending, except
/// `taken`, which the caller marks in flight or settles. The event's other routes to the
/// sink are included. `waiting` does not change.
fn advance_past(
    changes: &mut ChangeSet,
    (sink, to): (&str, EventId),
    taken: Option<PendingId<'_>>,
) -> Result<()> {
    let Some(mut position) = changes.staged_position(sink)? else {
        return Ok(());
    };
    if to <= position.next {
        return Ok(());
    }
    // Walk the unchanged view and stage skipped routes directly, without copying their names.
    let base = changes.base().clone();
    let range = (Included(position.next), Excluded(to));
    base.events_oldest_first(range, &mut |event, bytes| {
        for saved in base.routes_to_sink(bytes, sink)? {
            let id = delivery_id(sink, event, saved.route);
            if Some(id) != taken {
                changes.put_pending(id, PendingDelivery::FRESH)?;
            }
        }
        Ok(true)
    })?;
    position.next = to;
    changes.put_sink_position(sink, &position)
}

/// A chosen delivery: its id, its callback payload when visible, and where it came from.
struct Selected {
    delivery: Delivery,
    event: Option<Box<SinkEvent>>,
    /// The event type visible to the reader, or None for a hidden row.
    kind: Option<EventType>,
    /// The triggering commit's depth is immutable, even if admission sees a newer view.
    reaction: Dispatch<CommitCause>,
    /// The commit of the view it was chosen from.
    seen: TxId,
}

/// A delivery and the memory held until its call returns.
struct Delivery {
    id: OwnedPendingId,
    bill: u64,
    /// None when chosen directly from the log.
    pending: Option<PendingDelivery>,
    /// Charges the event and the names in `id`, which outlive it as a call's outcome.
    held: Lease,
}

/// A delivery whose call has returned: its id, its pending record as it was chosen, and its
/// outcome.
struct CallOutcome {
    id: OwnedPendingId,
    record: PendingDelivery,
    outcome: DeliveryOutcome,
    bill: u64,
    /// Charges the names in `id`.
    _identity: Lease,
}
