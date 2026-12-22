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
//! table after it was chosen. The pass checks the connection again after saving the mark.
//! The call holds no view of the store, connection lock or writer's turn. If the program
//! is killed before the outcome is saved, the next open finds the delivery in flight, counts it
//! uncertain and makes the call again under the same id. An outcome is counted delivered only
//! once it is saved.

mod choose;
mod settle;
mod sql;

pub(crate) use settle::skip_event;
use settle::{Admission, admit_delivery, restore_delivery};

use crate::commit::CommitKind::{Bookkeeping, Reaction};
use crate::commit::{Open, Refusal, Work};
use crate::events::{self, ConnectedSink, Resume, Stop};
use crate::memory::{Lease, Owned};
use crate::query::{Reader, Visible};
use crate::schema::{Catalog, Function, Named, RowRead};
use crate::store::{
    Access, Cell, ChangeSet, DeliveryFailure, EventRecord, Key, OwnedPendingId, PendingDelivery,
    PendingId, PendingState, Read as _, RowHeader, StoredEvent, View, event_bill,
};
use crate::system::{locked, try_locked};
use crate::types::event::{CommitCause, EventId, EventType};
use crate::types::{
    Error, MaintenanceReport, Result, RowOperation, SinkError, SinkEvent, SinkPayload, TxId, Value,
};
use sql::run_sql_delivery;
use std::collections::{BTreeMap, HashMap};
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
    fn count_saved_outcome(&mut self, open: &Open, called: &CallOutcome, remains_owed: bool) {
        self.progressed = true;
        let outcome = called.outcome;
        let delivered = outcome == DeliveryOutcome::Delivered;
        self.delivered += u64::from(delivered);
        let record = called.record;
        let uncertain =
            outcome == DeliveryOutcome::Uncertain || record.state == PendingState::InFlight;
        let settled_uncertain = (!remains_owed
            && (uncertain || record.state == PendingState::Uncertain))
            .then(|| locked(&open.newest).commit);
        open.deliveries
            .update_counters(&called.id.sink, |counters| {
                let metrics = &mut counters.metrics;
                metrics.delivered += u64::from(delivered);
                metrics.window_refused &= !delivered;
                metrics.retried += u64::from(record.attempts > 0);
                metrics.uncertain += u64::from(uncertain);
                metrics.permanent_failures += u64::from(outcome == DeliveryOutcome::Permanent);
                if let Some(at) = settled_uncertain {
                    Self::count_settled_uncertain(&mut counters.settled_uncertain, at);
                }
            });
    }

    /// After commit, keep counting a delivery whose uncertain pending record was removed.
    fn count_settled_uncertain(settled: &mut Option<(TxId, u64)>, at: TxId) {
        let count = settled.map_or(0, |(_, count)| count);
        *settled = Some((at, count + 1));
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
                pass.sinks[at].finish();
                continue;
            };
            if let Runner::Function(..) = *runner {
                // Host outcomes and skipped deliveries are saved before SQL takes the turn.
                pass.flush(open)?;
            }
            let state = &mut pass.sinks[at];
            let Some(next) = choose::select(open, &runner, state, &mut pass.report)? else {
                state.finish();
                continue;
            };
            // Made before anything commits, so counting the delivery afterwards cannot fail.
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |_| ())?;
            match &*runner {
                Runner::Function(_, function) => {
                    if !run_sql_delivery(open, (&runner, function), next, pass)? {
                        continue;
                    }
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
                            if !open.deliveries.connected_as(name, callback.generation) {
                                drop(event);
                                restore_delivery(open, delivery)?;
                                pass.reselect(open)?;
                                pass.sinks[at].done = true;
                                continue;
                            }
                            let outcome = invoke_sink(open, callback, name, &event, cause);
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
) -> DeliveryOutcome {
    let call = || (sink.code)(event);
    match open.deliveries.during_sink_call(name, Some(cause), call) {
        Ok(Ok(())) => DeliveryOutcome::Delivered,
        Ok(Err(SinkError::Transient(_))) => DeliveryOutcome::Retry,
        Ok(Err(SinkError::Permanent(_))) => DeliveryOutcome::Permanent,
        Ok(Err(SinkError::OutcomeUncertain(_))) | Err(_) => DeliveryOutcome::Uncertain,
    }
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

    /// Releases the route retained to mark where a resumed pass started.
    fn clear_wrap(&mut self) {
        if let Wrap::AfterLog(_, route) | Wrap::UpTo(_, route) =
            std::mem::replace(&mut self.wrap, Wrap::No)
        {
            self.held.shrink(route.len() as u64);
        }
        self.from_log = 0;
    }

    /// Stops choosing for this sink and releases the positions it will not resume from.
    fn finish(&mut self) {
        self.done = true;
        self.clear_pending_after();
        self.clear_wrap();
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
        let mut sinks = choose::owed(open, &mut held, &mut report.deferred)?;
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

    /// Puts the current sink back at its saved position: its pending deliveries from the first,
    /// then the log from its `next`.
    fn reselect(&mut self, open: &Open) -> Result<()> {
        let state = &mut self.sinks[self.at];
        let mut held = open.quota.lease(0, "sink")?;
        let position = open.newest()?.0.sink_position(&state.name, &mut held)?;
        state.scan = position.map_or(state.scan, |position| position.next);
        state.clear_pending_after();
        state.clear_wrap();
        (state.in_log, state.skipped) = (false, false);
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
                let partway = sink.callback && !sink.done;
                let from_log = sink.from_log;
                sink.clear_wrap();
                if !partway {
                    sink.clear_pending_after();
                }
                sink.held.give(&mut self.held, sink.held.bytes());
                Stop {
                    sink: sink.name,
                    after: sink.pending_after,
                    from_log: if partway { from_log } else { 0 },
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

/// Adds `count` deliveries to the `total` a pass or a cycle defers. Each is a delivery the
/// store owes, so a total past a 64-bit count comes only from a damaged sink position.
pub(super) fn defer(open: &Open, total: &mut u64, count: u64) -> Result<()> {
    let Some(sum) = total.checked_add(count) else {
        return Err(open.newest()?.0.damaged("inconsistent sink position"));
    };
    *total = sum;
    Ok(())
}

/// What to run, or why the delivery ends without a call.
enum Dispatch<T> {
    Run(T),
    Settle(DeliveryOutcome),
}
use Dispatch::{Run, Settle};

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
