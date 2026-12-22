//! Selects deliveries and checks readiness in pending and log order.
use super::*;

impl PassReport {
    /// Whether a connected callback or SQL sink is owed a delivery eligible by its header,
    /// including a newly routed tick. An untried delivery still counts as owed. The actual
    /// delivery checks whether its payload fits, what the runner may see, and the reaction depth.
    /// A delivery this pass tried and left owed is skipped or pauses its sink for the same
    /// runner until a seek or another pass. Returns `None` while another pass, a PURGE or a seek
    /// holds the delivery lock, and `Some(false)` inside a sink's callback, whose pass checks
    /// again after it returns.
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
        for mut sink in owed(open, &mut held, &mut 0)? {
            let Some(runner) = Runner::of(open, &sink.name)? else {
                continue;
            };
            if has_ready_delivery((&view, &catalog), &runner, &mut sink, tried)? {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }
}

/// The sinks a pass can deliver to that are owed something, each at the later of its saved
/// position and the scan an earlier pass kept. A callback sink with no callback connected adds
/// its `waiting` to `deferred`.
pub(super) fn owed(open: &Open, held: &mut Lease, deferred: &mut u64) -> Result<Vec<SinkState>> {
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

/// What `next_candidate` found at a sink's next owed delivery.
enum Candidate<T> {
    /// A delivery ready to run or settle.
    Selected(T),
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
pub(super) fn select(
    open: &Open,
    runner: &Runner,
    state: &mut SinkState,
    pass: &mut PassReport,
) -> Result<Option<Selected>> {
    // One view for the whole choice, let go before the writer's turn is taken.
    let (view, catalog) = open.newest()?;
    let looked = (&view, &*catalog);
    loop {
        let mut examined = 0;
        let candidate = next_candidate(
            looked,
            runner,
            state,
            &mut examined,
            &|_| None,
            &|id, record, event_type, pending, bytes| {
                prepare_delivery(
                    (open, &view, &catalog),
                    runner,
                    id,
                    record,
                    event_type,
                    (pending, event_bill(bytes)),
                )
            },
        )?;
        if examined != 0 {
            open.deliveries
                .with_or_create_sink_counters(&open.quota, &state.name, |counters| {
                    counters.metrics.entries_examined += examined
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
            let id = PendingId {
                sink: &state.name,
                event: refusal.event,
                route: &refusal.route,
            };
            pass.note_tried_and_owed(open, id, runner, OnRetry::Skip)?;
        } else {
            defer(open, &mut pass.deferred, 1)?;
        }
    }
}

/// Whether the sink has a delivery to run or settle, without opening the event body.
/// For the same runner, a failed call in `tried` pauses the sink and a memory refusal
/// skips only that delivery. Counts nothing.
fn has_ready_delivery(
    looked: (&View, &Catalog),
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
        match next_candidate(looked, runner, state, &mut 0, &skip, &|_, _, _, _, _| {
            Ok(Candidate::Selected(()))
        })? {
            Candidate::Selected(()) => return Ok(true),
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
/// Hands each eligible delivery to `choose` while its event is lent. Counts matching log entries.
fn next_candidate<T>(
    (view, catalog): (&View, &Catalog),
    runner: &Runner,
    state: &mut SinkState,
    examined: &mut u64,
    skip: &dyn Fn(PendingId<'_>) -> Option<OnRetry>,
    choose: &impl Fn(
        PendingId<'_>,
        EventRecord<'_>,
        &str,
        Option<PendingDelivery>,
        &[u8],
    ) -> Result<Candidate<T>>,
) -> Result<Candidate<T>> {
    let consider = |id: PendingId<'_>, saved: StoredEvent<'_>, pending, bytes: &[u8]| {
        let StoredEvent::Kept(record) = saved else {
            return Ok(Candidate::Skipped(None));
        };
        let Some(route) = record.routes_to(id.sink).find(|r| r.route == id.route) else {
            return Ok(Candidate::Skipped(None));
        };
        let eligible = match record.row_header() {
            Some(header) => catalog.by_id(header.table).is_some(),
            // A tick stays owed until an administrator connects.
            None => !matches!(runner, Runner::Callback(callback) if !callback.reader.is_admin()),
        };
        if eligible {
            choose(id, record, route.event_type, pending, bytes)
        } else {
            Ok(Candidate::Skipped(None))
        }
    };
    let mut found = None;
    if !state.in_log {
        let sink = state.name.as_str();
        let after = state
            .pending_after
            .as_ref()
            .map(|&(event, ref route)| PendingId { sink, event, route });
        let mut next = None;
        view.pending_deliveries(sink, after, &mut |id, pending| {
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
                        let saved = view.read_event(bytes)?;
                        found = Some(consider(id, saved, Some(pending), bytes)?);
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
            if matches!(candidate, Candidate::End) {
                state.clear_wrap();
            }
            return Ok(candidate);
        }
        if matches!(state.wrap, Wrap::UpTo(..)) {
            state.clear_wrap();
            return Ok(Candidate::End);
        }
        state.in_log = true;
    }
    // Once the log has given its share, a sink resumed partway goes back for the pending
    // deliveries it left behind, if any wait; with none, the log goes on.
    let mut spent = false;
    if let Wrap::AfterLog(last, route) = &state.wrap
        && state.from_log >= LOG_SHARE
    {
        view.pending_deliveries(&state.name, None, &mut |id, _| {
            spent = (id.event, id.route) <= (*last, route.as_str());
            Ok(false)
        })?;
        if !spent {
            state.clear_wrap();
        }
    }
    let sink = state.name.as_str();
    let range = (Included(state.scan), Unbounded);
    view.events_oldest_first(range, &mut |event, bytes| {
        if spent {
            return Ok(false);
        }
        state.scan = event.following();
        // Read the event once and look at its first route to this sink.
        let saved = view.read_event(bytes)?;
        let Some(route) = saved.routes_to(sink).next() else {
            return Ok(true);
        };
        *examined += 1;
        let route = route.route;
        let id = PendingId { sink, event, route };
        found = Some(match skip(id) {
            Some(OnRetry::Pause) => Candidate::End,
            Some(OnRetry::Skip) => return Ok(true),
            None => consider(id, saved, None, bytes)?,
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
        return next_candidate((view, catalog), runner, state, examined, skip, choose);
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
    record: EventRecord<'_>,
    event_type: &str,
    (pending, bill): (Option<PendingDelivery>, u64),
) -> Result<Candidate<Selected>> {
    let mut held = open.quota.lease(0, "delivery")?;
    let choose = || {
        let saved = record.event_type();
        let mut kind = Some(saved);
        let mut prepared = None;
        if let Runner::Callback(callback) = runner {
            let reader = &callback.reader;
            if let Some(header) = record.row_header() {
                kind = sees((view, catalog), reader, header, saved, &mut held)?;
            }
            if let Some(kind) = kind {
                let payload = payload((view, catalog), record, kind, &mut held)?;
                held.grow((id.route.len() + event_type.len() + size_of::<SinkEvent>()) as u64)?;
                prepared = Some(payload);
            }
        }
        // The box moves as a pointer. Charge the names before copying them. Their charge
        // moves with the id when the callback returns.
        let names = (id.sink.len() + id.route.len()) as u64;
        held.grow(names)?;
        let (event, reaction) = if kind.is_some() {
            let (committed_at_ms, cause) = commit_header(view, id.event, &mut held)?;
            let event = prepared.map(|payload| {
                Box::new(SinkEvent {
                    event_id: id.event,
                    committed_at_ms,
                    cause,
                    route: id.route.to_owned(),
                    event_type: event_type.to_owned(),
                    payload,
                })
            });
            // At the largest representable depth there is no further reaction.
            let depth = cause.map_or(0, CommitCause::depth);
            let reaction = match depth.checked_add(1) {
                Some(depth) => Run(CommitCause::new(id.event, depth)),
                None => Settle(DeliveryOutcome::CascadeLimit),
            };
            (event, reaction)
        } else {
            (None, Settle(DeliveryOutcome::Hidden))
        };
        Ok(Candidate::Selected(Selected {
            event,
            kind,
            reaction,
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
pub(super) fn sees(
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

/// The triggering event's time and cause, from its commit summary.
fn commit_header(
    view: &View,
    event_id: EventId,
    held: &mut Lease,
) -> Result<(i64, Option<CommitCause>)> {
    let mut header = None;
    let commit = event_id.commit();
    let below = Some(EventId::new(commit, u32::MAX));
    view.events_newest_first(below, &mut held.split(0), &mut |saved| {
        if saved.id.commit() == commit {
            header = Some((saved.commit.at(), saved.commit.cause()));
        }
        Ok(false)
    })?;
    header.ok_or_else(|| view.damaged("a delivery's commit summary is missing"))
}
