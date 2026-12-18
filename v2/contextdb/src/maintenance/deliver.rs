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
//! the call again under the same id.

use crate::commit::CommitKind::{Bookkeeping, Engine};
use crate::commit::Open;
use crate::events::ConnectedSink;
use crate::memory::Lease;
use crate::query::{Reader, Visible};
use crate::schema::Catalog;
use crate::schema::RowRead;
use crate::sql::ast::NamedDeclaration;
use crate::store::{
    ChangeSet, DeliveryFailure, PendingDelivery, PendingId, PendingState, Read as _, SinkPosition,
    StoredEvent, View, read_event,
};
use crate::types::MaintenanceReport;
use crate::types::event::EventId;
use crate::types::{Error, Result, RowOperation, SinkError, SinkEvent, SinkPayload, Value};
use std::collections::HashMap;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

/// The most host calls and SQL attempts one pass makes.
const PASS_CALLS: usize = 256;

/// Work confirmed by a delivery pass and work left for the next cycle.
#[derive(Default)]
pub(crate) struct DeliveryPass {
    /// At least one attempt made progress in this pass.
    pub(crate) progressed: bool,
    /// Host calls saved as Delivered and SQL deliveries committed successfully.
    /// Permanent host failures finish an obligation without adding to this count.
    pub(crate) delivered: u64,
    /// Attempts left unfinished and deliveries awaiting a disconnected callback.
    pub(crate) deferred: u64,
    /// The SQL sinks whose function was refused in this pass: none is tried again before the
    /// next cycle.
    refused_sql: Vec<String>,
}

impl DeliveryPass {
    /// Checks for work another pass can run, including newly routed ticks: a delivery that a
    /// sink's function or connected code can be handed now. Answers `None` while another pass, a
    /// PURGE or a seek holds delivery. Changes no position, counter or record.
    pub(crate) fn has_more_deliveries(&self, open: &Open) -> Result<Option<bool>> {
        let Some(_active) = crate::system::try_locked(&open.deliveries.active) else {
            return Ok(None);
        };
        let (view, catalog) = open.newest()?;
        let mut held = open.quota.lease(0, "delivery readiness")?;
        for (declared, _) in catalog.named_values() {
            let NamedDeclaration::Sink(sink) = declared else {
                continue;
            };
            let name = sink.name.as_str();
            let reader = match sink.sink_type.function() {
                Some(_) if self.refused_sql.iter().any(|refused| refused == name) => continue,
                Some(_) => Reader::admin(),
                None => match crate::system::locked(&open.deliveries.callbacks).get(name) {
                    Some(connected) => connected.reader.clone(),
                    None => continue,
                },
            };
            let Some(position) = view.sink_position(name, &mut held)? else {
                continue;
            };
            if position.waiting == 0 {
                continue;
            }
            let looked = (open, &view, &*catalog);
            let chosen = |event, route: &str| -> Result<bool> {
                let choice = choose(looked, &reader, (name, event, route))?;
                Ok(matches!(choice, Choice::Chosen { .. }))
            };
            // The pending deliveries first, one at a time, then the log from the sink's scan.
            let mut after: Option<(EventId, String)> = None;
            loop {
                let mut next = None;
                let from = after.as_ref().map(|(event, route)| PendingId {
                    sink: name,
                    event: *event,
                    route,
                });
                view.pending_deliveries(name, from, &mut |id, _| {
                    next = Some((id.event, id.route.to_owned()));
                    Ok(false)
                })?;
                let Some((event, route)) = next else {
                    break;
                };
                if chosen(event, &route)? {
                    return Ok(Some(true));
                }
                after = Some((event, route));
            }
            let scan = open
                .deliveries
                .with_or_create_sink_counters(&open.quota, name, |c| c.scan)?;
            let mut scan = scan.map_or(position.next, |scan| scan.max(position.next));
            loop {
                let mut candidate = None;
                view.events_oldest_first((Included(scan), Unbounded), &mut |id, bytes| {
                    scan = id.following();
                    let route = view.routes_to_sink(bytes, name)?.next();
                    candidate = route.map(|route| (id, route.route.to_owned()));
                    Ok(candidate.is_none())
                })?;
                let Some((event, route)) = candidate else {
                    break;
                };
                if chosen(event, &route)? {
                    return Ok(Some(true));
                }
            }
        }
        Ok(Some(false))
    }
}

/// Makes at most 256 host calls and SQL attempts in total, taking sinks in turn. A disconnected
/// callback contributes its waiting count without reading events. Does nothing while another
/// pass, a PURGE or a seek runs.
pub(crate) fn deliver(open: &Open, report: &mut MaintenanceReport) -> Result<DeliveryPass> {
    report.delivered = Some(0);
    let Some(_pass) = crate::system::try_locked(&open.deliveries.active) else {
        return Ok(DeliveryPass::default());
    };
    let mut pass = PassState::begin(open)?;
    let ran = calls(open, &mut pass);
    // Confirmed deliveries are reported however the pass ends.
    report.delivered = Some(pass.report.delivered);
    ran?;
    // The last answer and the skipped deliveries are saved once the calls end without error.
    let last = pass.last.take();
    finish_pass(open, &pass, last)?;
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
            let catalog = open.newest()?.1;
            let function = catalog.require_sink(&pass.sinks[at].name).ok();
            if let Some(function) = function.and_then(|sink| sink.sink_type.function()) {
                // A saved-up host answer is saved before SQL takes the writer's turn.
                if let Some(last) = pass.last.take() {
                    with_outcome_saved(open, Some(&last), |_, _| Ok(()))?;
                }
                let Some(next) = select_delivery(open, &Reader::admin(), pass)? else {
                    pass.sinks[at].done = true;
                    continue;
                };
                calls += 1;
                run_sql_delivery(open, function, next, pass)?;
                continue;
            }
            // The sink's callback is looked up before every call: if the host connects new code
            // for the sink, or disconnects it, during the pass, the next call uses that.
            let connected = crate::system::locked(&open.deliveries.callbacks)
                .get(&pass.sinks[at].name)
                .cloned();
            let Some(sink) = connected else {
                pass.sinks[at].done = true;
                continue;
            };
            let Some(next) = select_delivery(open, &sink.reader, pass)? else {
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
    Ok(())
}

/// Runs the sink's SQL function for `selected` under the writer's turn and commits its writes with
/// the sink's bookmark. Under the turn it looks again: a delivery no longer owed, or a sink that
/// now runs another function, is left for the next choice. A refused function rolls back, saves
/// `function failed` in its own commit and stops the sink for this pass; an engine error, missing
/// Rust code or a memory refusal is returned unchanged with nothing saved.
fn run_sql_delivery(
    open: &Open,
    function: &str,
    selected: Selected,
    pass: &mut PassState,
) -> Result<()> {
    let generation = open.cancelled.load(std::sync::atomic::Ordering::Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut stage = open.turn()?.stage(true, &Reader::admin())?;
    let work = stage.work();
    let catalog = Arc::clone(work.catalog);
    let runs = catalog
        .require_sink(&selected.sink)
        .ok()
        .and_then(|s| s.sink_type.function());
    let (Some(found), true) = (catalog.function(function), runs == Some(function)) else {
        return Ok(());
    };
    if !still_owed(work.changes, &selected)? {
        return Ok(());
    }
    pass.report.progressed = true;
    let text = found.declared.text.as_str();
    let ran = bind(&found.reads, &selected.event.payload).and_then(|params| {
        let parsing = crate::sql::charge(text, &stage.quota)?;
        open.observed(text, || {
            stage.run(&found.plan, (text, parsing, None), &params, generation)
        })
    });
    let committed = match ran {
        Err(error) if stage.changes.missing_pages.is_some() => {
            return Err(stage.release_and_delete_old_events(error)?);
        }
        Err(error) => {
            drop(stage);
            Err(error)
        }
        Ok(_) => {
            let mut held = open.quota.lease(0, "SQL delivery")?;
            complete(stage.work().changes, &mut held, &selected, now)?;
            stage.commit(Engine)
        }
    };
    match committed {
        Ok(()) => {
            pass.report.delivered += 1;
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &selected.sink, |c| {
                    c.metrics.delivered += 1;
                    c.metrics.retried += u64::from(selected.source.found().attempts > 0);
                })
        }
        Err(error) if !ordinary(&error) => Err(error),
        Err(_) => {
            with_outcome_saved(open, None, |changes, _| refused(changes, &selected))?;
            // The sink stops here; its scan goes back to its saved place, so the refused
            // delivery is chosen again in a later pass and nothing after it is passed over.
            let state = &mut pass.sinks[pass.at];
            let position = open
                .newest()?
                .0
                .sink_position(&state.name, &mut open.quota.lease(0, "sink")?)?;
            state.scan = position.map_or(state.scan, |position| position.next);
            (state.skipped, state.done) = (false, true);
            pass.report.deferred += 1;
            pass.report.refused_sql.push(state.name.clone());
            Ok(())
        }
    }
}

/// Whether `error` is the function's own refusal: a statement error, a broken rule, a veto. An
/// engine error, missing Rust code or a memory refusal is not, even inside a trigger's failure.
fn ordinary(error: &Error) -> bool {
    match error {
        Error::CallbackMissing { .. } => false,
        Error::TriggerFunctionFailed { error, .. } => ordinary(error),
        error => !error.is_engine_error(),
    }
}

/// The parameters of a SQL sink's function: the saved values of the columns it reads, by
/// `table.column`. A function that reads no row takes none.
fn bind(reads: &RowRead, payload: &SinkPayload) -> Result<HashMap<String, Value>> {
    let RowRead::Columns { table, columns } = reads else {
        return Ok(HashMap::new());
    };
    let values = match payload {
        SinkPayload::Row {
            table: saved,
            values,
            ..
        } if saved == table => values,
        _ => {
            let detail = format!("saved event does not supply table '{table}'");
            return Err(Error::PlanError(detail));
        }
    };
    let mut params = HashMap::with_capacity(columns.len());
    for column in columns {
        let Some(value) = values.get(column) else {
            let detail = format!("saved event does not contain column '{table}.{column}'");
            return Err(Error::PlanError(detail));
        };
        params.insert(format!("{table}.{column}"), value.clone());
    }
    Ok(params)
}

/// Finishes `selected` in the commit of its function's writes: the sink's `next` moves past a log
/// event, saving the deliveries it passes as pending, or the pending record goes; `waiting` drops
/// by one and the time of the last delivery is set.
fn complete(
    changes: &mut ChangeSet,
    held: &mut Lease,
    selected: &Selected,
    now: i64,
) -> Result<()> {
    let id = PendingId {
        sink: &selected.sink,
        event: selected.id.0,
        route: &selected.id.1,
    };
    match selected.source {
        Source::Log => {
            let to = (selected.sink.as_str(), selected.id.0.following());
            advance_sink_and_save_pending(changes, held, to, Some(id))?;
        }
        Source::Pending(_) => changes.remove_pending(id)?,
    }
    let inconsistent = || changes.base().damaged("inconsistent SQL sink position");
    let mut position = changes
        .staged_position(&selected.sink)?
        .ok_or_else(inconsistent)?;
    position.waiting = position.waiting.checked_sub(1).ok_or_else(inconsistent)?;
    position.last_delivered_at_ms = Some(now);
    changes.put_sink_position(&selected.sink, &position)
}

/// Saves `function failed` as the sink's last failure, and one more attempt on a delivery that is
/// already pending. A delivery no longer owed changes nothing.
fn refused(changes: &mut ChangeSet, selected: &Selected) -> Result<()> {
    if !still_owed(changes, selected)? {
        return Ok(());
    }
    let Some(mut position) = changes.staged_position(&selected.sink)? else {
        return Ok(());
    };
    if let Source::Pending(found) = selected.source {
        let id = PendingId {
            sink: &selected.sink,
            event: selected.id.0,
            route: &selected.id.1,
        };
        let again = PendingDelivery {
            attempts: found.attempts + 1,
            state: PendingState::Waiting,
        };
        changes.put_pending(id, again)?;
    }
    position.last_failure = Some(DeliveryFailure::Function);
    changes.put_sink_position(&selected.sink, &position)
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
            let runnable =
                sink.sink_type.function().is_some() || open.deliveries.connected(&sink.name);
            if !runnable || position.waiting == 0 {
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
fn select_delivery(open: &Open, reader: &Reader, pass: &mut PassState) -> Result<Option<Selected>> {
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
        match choose(looked, reader, (&name, event, &route))? {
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
                counters.metrics.entries_examined += 1
            })?;
        match choose(looked, reader, (&name, event, &route))? {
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
    reader: &Reader,
    (name, id, route): (&str, EventId, &str),
) -> Result<Choice> {
    let mut held = open.quota.lease(0, "delivery")?;
    let mut event = None;
    let read = view.events_oldest_first((Included(id), Included(id)), &mut |_, bytes| {
        let record = read_event(bytes).ok_or_else(|| view.damaged("an invalid event record"))?;
        let looked = (view, catalog);
        event = sink_event(looked, reader, (name, id, route), record, &mut held)?;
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
/// `None` unless the saved event is kept and lists this sink and route, and either it is a row
/// whose table still exists and the sink's reader can see, or it is a tick and the sink was
/// connected by an administrator.
fn sink_event(
    (view, catalog): (&View, &Catalog),
    reader: &Reader,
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
        // A tick names no row: only a sink an administrator connected is handed it.
        let (Some(schedule), true) = (record.subject(), reader.is_admin()) else {
            return Ok(None);
        };
        held.grow(schedule.len() as u64)?;
        let schedule = schedule.to_owned();
        return Ok(Some(event(SinkPayload::ScheduleDue { schedule })));
    };
    let Some(table) = catalog.by_id(header.table) else {
        return Ok(None);
    };
    let row_values = record.row_values(view, held)?;
    let mut seeing = held.split(0);
    let seen = match Visible::new(table, catalog, reader, &mut seeing) {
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
    let Some(operation) = RowOperation::from_event_type(record.event_type()) else {
        return Ok(None);
    };
    held.grow(header.table_name.len() as u64)?;
    Ok(Some(event(SinkPayload::Row {
        table: header.table_name.to_owned(),
        operation,
        values: row_values.into_iter().collect(),
    })))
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
