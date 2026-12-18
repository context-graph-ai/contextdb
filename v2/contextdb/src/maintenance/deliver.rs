//! Hands saved row events to the sinks that have code connected, after their commit.
//!
//! Each call takes three steps: choose the next delivery, call the sink, save its answer. Before
//! the call, a commit saves that the delivery is in flight. That commit looks again whether the
//! delivery is still owed, since a write may have removed the event or dropped its table after it
//! was chosen. The sink is called only once the mark is saved. During the call, no view of the
//! store, no lock on the connections and no writer's turn is held. If the program is killed before
//! the answer is saved, the next open finds the delivery in flight, counts it uncertain and makes
//! the call again under the same id.

use crate::commit::CommitKind::Bookkeeping;
use crate::commit::Open;
use crate::events::ConnectedSink;
use crate::memory::Lease;
use crate::query::Visible;
use crate::schema::Catalog;
use crate::sql::ast::NamedDeclaration;
use crate::store::{
    ChangeSet, DeliveryFailure, PendingDelivery, PendingId, PendingState, Read as _, SinkPosition,
    StoredEvent, View, read_event,
};
use crate::types::event::EventId;
use crate::types::{Error, Result, SinkError, SinkEvent, Value};
use std::ops::Bound::{Excluded, Included, Unbounded};

/// The most calls one pass makes.
const PASS_CALLS: usize = 256;

/// What one pass did. `deferred` counts the deliveries it looked at and left unfinished, and all
/// that wait for sinks with no code connected.
#[derive(Default)]
pub(crate) struct DeliveryPass {
    pub(crate) progressed: bool,
    pub(crate) call_limit_reached: bool,
    pub(crate) delivered: u64,
    pub(crate) deferred: u64,
}

/// Makes at most 256 calls, one for each connected sink in turn. For a sink with no code connected
/// it reads the one record that holds its `waiting`, and none of its events. Does nothing while
/// another pass, a PURGE or a seek runs.
pub(crate) fn deliver(open: &Open) -> Result<DeliveryPass> {
    let Some(_pass) = crate::system::try_locked(&open.deliveries.active) else {
        return Ok(DeliveryPass::default());
    };
    let mut pass = PassState::begin(open)?;
    let ran = calls(open, &mut pass);
    // The last answer is saved however the pass ends.
    let last = pass.last.take();
    let saved = finish_pass(open, &pass, last);
    ran?;
    saved?;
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
            // The sink's callback is looked up before every call: if the host connects new code
            // for the sink, or disconnects it, during the pass, the next call uses that.
            let connected = crate::system::locked(&open.deliveries.callbacks)
                .get(&pass.sinks[at].name)
                .cloned();
            let Some(sink) = connected else {
                pass.sinks[at].done = true;
                continue;
            };
            let Some(next) = select_delivery(open, &sink, pass)? else {
                pass.sinks[at].done = true;
                continue;
            };
            let last = pass.last.take();
            let Some(marked) = admit_delivery(open, last, next)? else {
                continue;
            };
            calls += 1;
            pass.report.progressed = true;
            let finished = invoke_sink(open, &sink, marked);
            pass.count_and_advance_pending(open, &finished)?;
            pass.last = Some(finished);
        }
    }
    pass.report.call_limit_reached = calls == PASS_CALLS;
    Ok(())
}

/// Calls the sink's code, once the mark is saved. Changes nothing in the store.
fn invoke_sink(open: &Open, sink: &ConnectedSink, marked: Marked) -> Finished {
    let Marked(selected) = marked;
    let called = open
        .deliveries
        .during_sink_call(|| (sink.code)(&selected.event));
    let panicked = |_| Err(SinkError::OutcomeUncertain("host callback panicked".into()));
    let outcome = match called.unwrap_or_else(panicked) {
        Ok(()) => DeliveryOutcome::Delivered,
        Err(SinkError::Transient(_)) => DeliveryOutcome::Retry,
        Err(SinkError::OutcomeUncertain(_)) => DeliveryOutcome::Uncertain,
        Err(SinkError::Permanent(_)) => DeliveryOutcome::Permanent,
    };
    Finished {
        sink: selected.sink,
        id: selected.id,
        found: selected.source.found(),
        outcome,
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
}

/// Where the pass stands for one connected sink.
struct SinkState {
    name: String,
    /// The last pending delivery looked at or called.
    pending_after: Option<(EventId, String)>,
    /// The pending ones are all looked at; the log is next.
    in_log: bool,
    /// The first event the scan has not looked at.
    scan: EventId,
    /// The scan skipped a delivery it could not make now: the sink's reader may not see the
    /// row, or the row did not fit in memory. The pass saves it as pending when it ends.
    skipped: bool,
    /// A row did not fit in memory.
    refused: bool,
    /// Nothing more to choose in this pass.
    done: bool,
}

impl PassState {
    /// The connected sinks that are owed something. A sink with no code connected adds its
    /// `waiting` to `deferred`.
    fn begin(open: &Open) -> Result<Self> {
        let (view, catalog) = open.newest()?;
        let mut pass = Self {
            sinks: Vec::new(),
            at: 0,
            last: None,
            report: DeliveryPass::default(),
        };
        let mut held = open.quota.lease(0, "delivery pass")?;
        for (declared, _) in catalog.named_values() {
            let NamedDeclaration::Sink(sink) = declared else {
                continue;
            };
            let Some(position) = view.sink_position(&sink.name, &mut held)? else {
                continue;
            };
            if !open.deliveries.connected(&sink.name) || position.waiting == 0 {
                pass.report.deferred += position.waiting;
                continue;
            }
            let scan = open.deliveries.with_or_create_sink_counters(
                &open.quota,
                &sink.name,
                |counters| counters.scan,
            )?;
            held.grow((sink.name.len() + 128) as u64)?;
            held.room(&mut pass.sinks, usize::MAX)?;
            pass.sinks.push(SinkState {
                name: sink.name.clone(),
                pending_after: None,
                in_log: false,
                scan: scan.map_or(position.next, |scan| scan.max(position.next)),
                skipped: false,
                refused: false,
                done: false,
            });
        }
        Ok(pass)
    }

    /// Updates the pass's and the sink's counters after a call returned, and moves the sink's
    /// place among its pending deliveries past it, so the pass does not choose it again.
    fn count_and_advance_pending(&mut self, open: &Open, finished: &Finished) -> Result<()> {
        let state = &mut self.sinks[self.at];
        if state
            .pending_after
            .as_ref()
            .is_none_or(|after| *after < finished.id)
        {
            state.pending_after = Some(finished.id.clone());
        }
        let outcome = finished.outcome;
        let delivered = outcome == DeliveryOutcome::Delivered;
        self.report.delivered += u64::from(delivered);
        let unfinished = matches!(outcome, DeliveryOutcome::Retry | DeliveryOutcome::Uncertain);
        self.report.deferred += u64::from(unfinished);
        let found = finished.found;
        let uncertain =
            outcome == DeliveryOutcome::Uncertain || found.state == PendingState::InFlight;
        open.deliveries
            .with_or_create_sink_counters(&open.quota, &finished.sink, |counters| {
                let metrics = &mut counters.metrics;
                metrics.delivered += u64::from(delivered);
                metrics.window_refused &= !delivered;
                metrics.retried += u64::from(found.attempts > 0);
                metrics.uncertain += u64::from(uncertain);
                metrics.permanent_failures += u64::from(outcome == DeliveryOutcome::Permanent);
            })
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

/// How a call ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeliveryOutcome {
    Delivered,
    /// The sink gave up on the event for good. It is finished.
    Permanent,
    /// It is tried again in a later pass.
    Retry,
    /// The sink said so, or it panicked: it may have acted. It is tried again.
    Uncertain,
}

/// The sink's next delivery: first what is pending, then the log from where its scan stands. One
/// that its reader may not see now, or whose row does not fit in memory, becomes pending, and the
/// choice goes on to the next. Whether the sink's reader may see a row is checked against the
/// tables and grants as they are now, not as they were when the event was saved.
fn select_delivery(
    open: &Open,
    sink: &ConnectedSink,
    pass: &mut PassState,
) -> Result<Option<Selected>> {
    let (view, catalog) = open.newest()?;
    let PassState {
        sinks, at, report, ..
    } = pass;
    let state = &mut sinks[*at];
    let name = state.name.clone();
    let looked = (open, &view, &*catalog);
    while !state.in_log {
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
            next = Some((id.event, id.route.to_owned(), delivery));
            Ok(false)
        })?;
        let Some((event, route, found)) = next else {
            state.in_log = true;
            break;
        };
        state.pending_after = Some((event, route.clone()));
        match choose(looked, sink, (&name, event, &route))? {
            Choice::Chosen { event, held } => {
                let source = Source::Pending(found);
                return Selected::new(&name, event, source, held).map(Some);
            }
            Choice::MemoryRefused => state.refuse(open)?,
            Choice::Unavailable => {}
        }
        report.deferred += 1;
    }
    loop {
        let mut candidate = None;
        view.events_oldest_first((Included(state.scan), Unbounded), &mut |id, bytes| {
            state.scan = id.following();
            // An event's other routes to the sink become pending with its mark.
            let route = view.routes_to_sink(bytes, &name)?.next();
            candidate = route.map(|route| (id, route.route.to_owned()));
            Ok(candidate.is_none())
        })?;
        let Some((event, route)) = candidate else {
            return Ok(None);
        };
        // The scan meets each delivery once in an open.
        open.deliveries
            .with_or_create_sink_counters(&open.quota, &name, |counters| {
                counters.metrics.examined += 1
            })?;
        match choose(looked, sink, (&name, event, &route))? {
            Choice::Chosen { event, held } => {
                // Its other routes, pending once it is marked, are looked at next.
                state.in_log = false;
                return Selected::new(&name, event, Source::Log, held).map(Some);
            }
            Choice::MemoryRefused => state.refuse(open)?,
            Choice::Unavailable => {}
        }
        state.skipped = true;
        report.deferred += 1;
    }
}

impl SinkState {
    /// A row of this sink did not fit in memory. Updates the sink's memory-refusal counters now;
    /// at the end of the pass, `OutOfMemory` is saved as its last failure.
    fn refuse(&mut self, open: &Open) -> Result<()> {
        self.refused = true;
        open.deliveries
            .with_or_create_sink_counters(&open.quota, &self.name, |counters| {
                counters.metrics.window_refusals += 1;
                counters.metrics.window_refused = true;
            })
    }
}

/// What `choose` found for one delivery.
enum Choice {
    /// The event to hand over, with the memory it holds.
    Chosen { event: SinkEvent, held: Lease },
    /// The event is gone, erased, no longer routed to the sink, or hidden from its reader.
    Unavailable,
    /// The row does not fit in memory now.
    MemoryRefused,
}

/// The event `id` for the sink by `route`, read while the store lends its record.
fn choose(
    (open, view, catalog): (&Open, &View, &Catalog),
    sink: &ConnectedSink,
    (name, id, route): (&str, EventId, &str),
) -> Result<Choice> {
    let mut held = open.quota.lease(0, "delivery")?;
    let mut event = None;
    let read = view.events_oldest_first((Included(id), Included(id)), &mut |_, bytes| {
        let record = read_event(bytes).ok_or_else(|| view.damaged("an invalid event record"))?;
        let looked = (view, catalog);
        event = sink_event(looked, sink, (name, id, route), record, &mut held)?;
        Ok(false)
    });
    match read {
        Err(Error::MemoryLimitExceeded { .. }) => Ok(Choice::MemoryRefused),
        read => {
            read?;
            Ok(event.map_or(Choice::Unavailable, |event| Choice::Chosen { event, held }))
        }
    }
}

/// Builds the `SinkEvent` for the sink by `route` and charges its memory to `held`. Returns
/// `None` unless the saved row event is kept, lists this sink and route, its table still exists,
/// and the sink's reader can see the row.
fn sink_event(
    (view, catalog): (&View, &Catalog),
    sink: &ConnectedSink,
    (name, id, route): (&str, EventId, &str),
    record: StoredEvent<'_>,
    held: &mut Lease,
) -> Result<Option<SinkEvent>> {
    let StoredEvent::Kept(record) = record else {
        return Ok(None);
    };
    let Some(header) = record.row_header() else {
        return Ok(None);
    };
    let Some(listened) = header.routes_to(name).find(|r| r.route == route) else {
        return Ok(None);
    };
    let Some(table) = catalog.by_id(header.table) else {
        return Ok(None);
    };
    let row_values = record.row_values(view, held)?;
    let mut seeing = held.split(0);
    let seen = match Visible::new(table, catalog, &sink.reader, &mut seeing) {
        Ok(mut visible) => visible.sees(view, |at| {
            let column = &table.meta.columns[at].name;
            row_values.get(column).or_else(|| table.missing.get(at))
        })?,
        Err(Error::PrincipalRequired { .. }) => false,
        Err(error) => return Err(error),
    };
    if !seen {
        return Ok(None);
    }
    let severity = match row_values.get("severity") {
        Some(Value::Text(text)) => text.clone(),
        _ => String::new(),
    };
    let texts = severity.len() + route.len() + listened.event_type.len() + header.table_name.len();
    held.grow(texts as u64)?;
    Ok(Some(SinkEvent {
        event_id: id,
        route: route.to_owned(),
        event_type: listened.event_type.to_owned(),
        table: header.table_name.to_owned(),
        row_values,
        severity,
        at_lsn: id.commit(),
    }))
}

/// In one commit, saves the last call's outcome and marks `next` in flight, so each delivery costs
/// one sync. Under the writer's turn it first looks again: the event of `next` must be kept and not
/// erased, and if it was chosen from the pending ones, its pending record must be unchanged. An
/// outcome for a delivery removed meanwhile changes neither `waiting` nor a pending record.
/// Answers `None` when `next` is no longer owed: the sink is not called and the pass chooses again.
fn admit_delivery(open: &Open, last: Option<Finished>, next: Selected) -> Result<Option<Marked>> {
    let marked = with_outcome_saved(open, last.as_ref(), |changes, held| {
        advance_sink_and_mark_in_flight(changes, held, &next)
    })?;
    Ok(marked.then_some(Marked(next)))
}

/// At the end of the pass, in one commit, saves the last call's outcome, saves each sink's skipped
/// deliveries as pending and moves its `next` to the end of its scan. A sink whose row did not
/// fit in memory gets `OutOfMemory` as its last failure.
fn finish_pass(open: &Open, pass: &PassState, last: Option<Finished>) -> Result<()> {
    let moved = pass
        .sinks
        .iter()
        .filter(|sink| sink.skipped || sink.refused);
    if last.is_none() && moved.clone().next().is_none() {
        return Ok(());
    }
    with_outcome_saved(open, last.as_ref(), |changes, held| {
        for sink in moved {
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
    })
}

/// Stages `stage` in one bookkeeping commit that first saves the outcome of the call `last`.
fn with_outcome_saved<T>(
    open: &Open,
    last: Option<&Finished>,
    stage: impl FnOnce(&mut ChangeSet, &mut Lease) -> Result<T>,
) -> Result<T> {
    let mut held = open.quota.lease(0, "skipped deliveries")?;
    let mut staged = open.turn()?.begin()?;
    let changes = &mut *staged.work().changes;
    if let Some(last) = last {
        finish(changes, last, crate::system::now_millis(&*open.clock))?;
    }
    let staged_value = stage(changes, &mut held)?;
    staged.commit(Bookkeeping)?;
    Ok(staged_value)
}

/// Saves the answer of a call whose delivery is still marked in flight.
fn finish(changes: &mut ChangeSet, last: &Finished, now: i64) -> Result<()> {
    let (event, route) = (last.id.0, last.id.1.as_str());
    let id = PendingId {
        sink: &last.sink,
        event,
        route,
    };
    let marked = PendingDelivery {
        attempts: last.found.attempts,
        state: PendingState::InFlight,
    };
    let Some(position) = changes.staged_position(&last.sink)? else {
        return Ok(());
    };
    if changes.staged_pending(id)? != Some(marked) {
        return Ok(());
    }
    let update = after_outcome(position, last, now);
    match update.pending {
        Some(pending) => changes.put_pending(id, pending)?,
        None => changes.remove_pending(id)?,
    }
    changes.put_sink_position(&last.sink, &update.position)
}

/// The sink's position after the call `last` and, for a call tried again, its pending record.
/// A finished delivery leaves `waiting`; one delivered sets the time of the last delivery.
fn after_outcome(mut position: SinkPosition, last: &Finished, now: i64) -> OutcomeUpdate {
    let was_uncertain = last.found.state != PendingState::Waiting;
    let again = |uncertain| PendingDelivery {
        attempts: last.found.attempts + 1,
        state: match uncertain {
            true => PendingState::Uncertain,
            false => PendingState::Waiting,
        },
    };
    let (record, failure) = match last.outcome {
        DeliveryOutcome::Delivered => (None, None),
        DeliveryOutcome::Permanent => (None, Some(DeliveryFailure::Permanent)),
        DeliveryOutcome::Retry => (Some(again(was_uncertain)), Some(DeliveryFailure::Transient)),
        DeliveryOutcome::Uncertain => (Some(again(true)), Some(DeliveryFailure::Uncertain)),
    };
    if record.is_none() {
        position.waiting = position.waiting.saturating_sub(1);
    }
    if last.outcome == DeliveryOutcome::Delivered {
        position.last_delivered_at_ms = Some(now);
    }
    position.last_failure = failure.or(position.last_failure);
    OutcomeUpdate {
        position,
        pending: record,
    }
}

/// A sink's position after a call, and the call's pending record: `None` removes it.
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
    let (event, route) = (next.id.0, next.id.1.as_str());
    let id = PendingId {
        sink: &next.sink,
        event,
        route,
    };
    if next.source == Source::Log {
        let to = (next.sink.as_str(), event.following());
        advance_sink_and_save_pending(changes, held, to, Some(id))?;
    }
    let marked = PendingDelivery {
        attempts: next.source.found().attempts,
        state: PendingState::InFlight,
    };
    changes.put_pending(id, marked)?;
    Ok(true)
}

/// Whether `next` is still owed: its event is kept, and the sink has not looked past it or, for
/// one chosen from the pending ones, its pending record is as it was found.
fn still_owed(changes: &ChangeSet, next: &Selected) -> Result<bool> {
    let event = next.id.0;
    let base = changes.base();
    let mut kept = false;
    base.events_oldest_first((Included(event), Included(event)), &mut |_, bytes| {
        let record = read_event(bytes).ok_or_else(|| base.damaged("an invalid event record"))?;
        kept = matches!(record, StoredEvent::Kept(_));
        Ok(false)
    })?;
    let Some(position) = changes.staged_position(&next.sink)? else {
        return Ok(false);
    };
    let id = PendingId {
        sink: &next.sink,
        event,
        route: &next.id.1,
    };
    let owed = match next.source {
        Source::Log => event >= position.next,
        Source::Pending(found) => changes.staged_pending(id)? == Some(found),
    };
    Ok(kept && owed)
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
    _held: Lease,
}

impl Selected {
    /// The event is boxed, its box charged to `held`, so a Marked moves as a pointer.
    fn new(sink: &str, event: SinkEvent, source: Source, mut held: Lease) -> Result<Self> {
        held.grow(std::mem::size_of::<SinkEvent>() as u64)?;
        Ok(Self {
            sink: sink.to_owned(),
            id: (event.event_id, event.route.clone()),
            event: Box::new(event),
            source,
            _held: held,
        })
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
}
