//! Admits calls under the writer's turn and saves their outcomes and retry state.
use super::*;

impl PassState {
    /// Final answers wait for the next commit. Save a retry now so the attempt limit
    /// decides whether this sink must pause before the next choice.
    pub(super) fn save_retry_if_needed(&mut self, open: &Open, runner: &Runner) -> Result<()> {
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

    pub(super) fn pause(&mut self, open: &Open, id: PendingId<'_>, runner: &Runner) -> Result<()> {
        self.sinks[self.at].finish();
        self.report
            .note_tried_and_owed(open, id, runner, OnRetry::Pause)
    }

    /// Saves, in one bookkeeping commit, the last host call's outcome, each sink's skipped
    /// deliveries as pending with its `next` moved to the end of its scan, and `out of memory`
    /// for a sink whose row did not fit. Once saved, the outcome is counted if it was saved
    /// against its delivery, and the skips are cleared, so nothing is saved twice.
    pub(super) fn flush(&mut self, open: &Open) -> Result<()> {
        let moved = |sink: &&SinkState| sink.skipped || sink.memory_refused;
        if self.last.is_none() && !self.sinks.iter().any(|sink| moved(&sink)) {
            return Ok(());
        }
        let sinks = &self.sinks;
        with_outcome_saved(open, &mut self.report, self.last.as_ref(), |work, _, _| {
            let changes = work.changes;
            for sink in sinks.iter().filter(moved) {
                if sink.skipped {
                    advance_past(changes, (&sink.name, sink.scan), None)?;
                }
                sink.stage_memory_refusal(changes)?;
            }
            Ok(())
        })?;
        self.last = None;
        for sink in &mut self.sinks {
            (sink.skipped, sink.memory_refused) = (false, false);
        }
        Ok(())
    }
}

impl SinkState {
    fn stage_memory_refusal(&self, changes: &mut ChangeSet) -> Result<()> {
        if self.memory_refused
            && let Some(mut position) = changes.staged_position(&self.name)?
        {
            position.last_failure = Some(DeliveryFailure::OutOfMemory);
            changes.put_sink_position(&self.name, &position)?;
        }
        Ok(())
    }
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

/// In one commit, saves the last call's outcome and marks `next` in flight, so each delivery
/// costs one sync. Under the writer's turn it first looks again whether the same callback runs
/// the sink, whether `next` is still owed, and whether the reader still sees the row after
/// any intervening write. An outcome for a delivery deleted meanwhile changes neither
/// `waiting` nor a pending record. The pass settles a hidden row without calling code and
/// chooses again if a different operation is now visible.
pub(super) fn admit_delivery(
    open: &Open,
    (runner, reader): (&Runner, &Reader),
    pass: &mut PassState,
    next: Selected,
) -> Result<Saved<Admission>> {
    let state = &mut pass.sinks[pass.at];
    let last = pass.last.as_ref();
    let mut settled_uncertain = false;
    let saved = with_outcome_saved(open, &mut pass.report, last, |work, held, now| {
        let changes = work.changes;
        // Refusals seen since the previous callback follow its saved outcome and precede
        // this admission. A failure from the next callback can therefore supersede them.
        state.stage_memory_refusal(changes)?;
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
        let details = delivery.details();
        let remains_owed = stage_outcome(changes, details, outcome, now, Some(work.catalog))?;
        settled_uncertain = !remains_owed
            && delivery
                .pending
                .is_some_and(|record| record.state != PendingState::Idle);
        Ok(Admission::Settled)
    })?;
    if settled_uncertain {
        let at = locked(&open.newest).commit;
        open.deliveries.update_counters(&state.name, |counters| {
            PassReport::count_settled_uncertain(&mut counters.settled_uncertain, at);
        });
    }
    state.memory_refused = false;
    Ok(saved)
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
                seen = choose::sees((view, &catalog), reader, header, record.event_type(), held)?;
            }
            Ok(())
        })?;
    }
    Ok(seen)
}

/// What admission found of the chosen delivery under the writer's turn.
pub(super) enum Admission {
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
pub(super) struct Saved<T> {
    pub(super) result: T,
    retry: bool,
}

/// Saves the previous callback and the new work together. Count the callback only after
/// commit, and only if it was still in flight.
pub(super) fn with_outcome_saved<T>(
    open: &Open,
    report: &mut PassReport,
    last: Option<&CallOutcome>,
    stage: impl FnOnce(Work<'_>, &mut Lease, i64) -> Result<T>,
) -> Result<Saved<T>> {
    let mut held = open.quota.lease(0, "delivery admission")?;
    let now = crate::system::now_millis(&*open.clock);
    let mut staged = open.turn()?.begin()?;
    let work = staged.work();
    // Save only while the delivery is still marked in flight as the call left it.
    // A delivery erased or moved past by a seek meanwhile is left as it is.
    let mut saved = None;
    let mut retry = false;
    if let Some(called) = last
        && work.changes.staged_pending(called.id.borrowed())? == Some(in_flight(called.record))
    {
        let delivery = (called.id.borrowed(), Some(called.record), called.bill);
        let outcome = called.outcome;
        retry = stage_outcome(work.changes, delivery, outcome, now, Some(work.catalog))?;
        saved = Some(called);
    }
    let result = stage(work, &mut held, now)?;
    staged.commit(Bookkeeping)?;
    if let Some(called) = saved {
        report.count_saved_outcome(open, called, retry);
    }
    Ok(Saved { result, retry })
}

/// Stages the end of delivery `id` with `outcome`: its sink's position, and its pending record.
/// `record` is the pending record as the delivery was chosen, `None` for one taken from the log
/// that has none. A position missing, or with nothing waiting for a finished delivery, is
/// damage. Returns whether the delivery remains owed.
pub(super) fn stage_outcome(
    changes: &mut ChangeSet,
    (id, record, bill): (PendingId<'_>, Option<PendingDelivery>, u64),
    outcome: DeliveryOutcome,
    now: i64,
    catalog: Option<&Catalog>,
) -> Result<bool> {
    let sink = catalog
        .map(|catalog| catalog.require_sink(id.sink))
        .transpose()?;
    if record.is_none() {
        advance_past(changes, (id.sink, id.event.following()), Some(id))?;
    }
    let damaged = || changes.base().damaged("inconsistent sink position");
    let mut position = changes.staged_position(id.sink)?.ok_or_else(damaged)?;
    use DeliveryOutcome::*;
    let tried = record.unwrap_or(PendingDelivery::FRESH);
    let retry = outcome.retry_state(tried);
    let max_attempts = sink.and_then(|sink| sink.max_attempts);
    let remains_owed = if let Some(state) = retry
        && max_attempts.is_none_or(|n| tried.attempts < u64::from(n.get() - 1))
    {
        let pending = PendingDelivery {
            attempts: tried.attempts.checked_add(1).ok_or_else(damaged)?,
            state,
        };
        changes.put_pending(id, pending)?;
        true
    } else {
        if retry.is_some() || matches!(outcome, Missed | CascadeLimit) {
            position.settle_missed(bill).map_err(|_| damaged())?;
        } else {
            position.settle(bill).ok_or_else(damaged)?;
        }
        if record.is_some() {
            changes.remove_pending(id)?;
        }
        if sink.is_some_and(|sink| sink.holds_events_past_retention()) {
            changes.released.record(id.event)?;
        }
        false
    };
    if outcome == Delivered {
        position.last_delivered_at_ms = Some(now);
    }
    position.last_failure = match outcome {
        Delivered | Hidden | Missed => position.last_failure,
        Permanent => Some(DeliveryFailure::Permanent),
        CascadeLimit => Some(DeliveryFailure::CascadeLimit),
        Retry => Some(DeliveryFailure::Transient),
        Uncertain => Some(DeliveryFailure::Uncertain),
        FunctionFailed => Some(DeliveryFailure::Function),
    };
    changes.put_sink_position(id.sink, &position)?;
    Ok(remains_owed)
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
            let route = saved.route;
            let id = PendingId { sink, event, route };
            if let Some(record) = changes.staged_pending(id)?.filter(|record| record.failed()) {
                let delivery = (id, Some(record), event_bill(bytes));
                stage_outcome(changes, delivery, DeliveryOutcome::Missed, now, None)?;
                skipped = true;
            }
        }
        Ok(())
    })?;
    if !skipped {
        return Err(Error::SinkDeliveryNotOwed {
            sink: sink.to_owned(),
            event_id: event,
        });
    }
    changes.retention_changed = true;
    Ok(())
}

/// The connection changed during admission. Undo only our own in-flight mark,
/// preserving the attempt count and any uncertainty from an earlier call.
pub(super) fn restore_delivery(open: &Open, mut delivery: Delivery) -> Result<()> {
    let record = delivery.pending.unwrap_or(PendingDelivery::FRESH);
    delivery.pending = Some(in_flight(record));
    let mut staged = open.turn()?.begin()?;
    let changes = staged.work().changes;
    if still_owed(changes, &delivery)? {
        changes.put_pending(delivery.id.borrowed(), record)?;
        staged.commit(Bookkeeping)?;
    }
    Ok(())
}

fn in_flight(mut record: PendingDelivery) -> PendingDelivery {
    record.state = PendingState::InFlight;
    record
}

/// Why a chosen delivery can no longer run, under the turn.
pub(super) fn unavailable(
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
            let route = saved.route;
            let id = PendingId { sink, event, route };
            if Some(id) != taken {
                changes.put_pending(id, PendingDelivery::FRESH)?;
            }
        }
        Ok(true)
    })?;
    position.next = to;
    changes.put_sink_position(sink, &position)
}
