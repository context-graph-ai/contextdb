//! Read the first route due and just the values its code can see.
use super::*;

pub(super) fn head(
    changes: &ChangeSet,
    sink: &str,
    position: &SinkPosition,
) -> Result<Option<Delivery>> {
    if position.waiting == 0 {
        return Ok(None);
    }
    let view = changes.base();
    let mut found = None;
    view.events_oldest_first(
        (Included(position.next()), Unbounded),
        &mut |event, bytes| {
            let record = view.read_event(bytes)?;
            let mut routes = record
                .routes()
                .enumerate()
                .skip(position.route(event) as usize)
                .peekable();
            while let Some((at, saved)) = routes.next() {
                if saved.sink != sink {
                    continue;
                }
                let id = PendingId {
                    sink,
                    event,
                    route: saved.route,
                };
                let pending = changes.staged_pending(id)?;
                if pending.is_some_and(|p| p.state == PendingState::Skipped) {
                    continue;
                }
                let next = if routes.peek().is_some() {
                    at as u32 + 1
                } else {
                    0
                };
                found = Some(Delivery {
                    id: id.owned(),
                    next,
                    bill: event_bill(bytes),
                    pending,
                    kind: saved.event_type.to_owned(),
                });
                return Ok(false);
            }
            Ok(true)
        },
    )?;
    found
        .map(Some)
        .ok_or_else(|| view.damaged("a sink is owed a missing event"))
}

pub(super) fn prepare(
    view: &View,
    catalog: &Catalog,
    reader: &Reader,
    delivery: &Delivery,
    held: &mut Lease,
) -> Result<Option<SinkEvent>> {
    let id = delivery.id.borrowed();
    let mut event = None;
    view.with_event(id.event, |bytes| {
        let StoredEvent::Kept(record) = view.read_event(bytes)? else {
            return Ok(());
        };
        let saved = record.event_type();
        let kind = match record.row_header() {
            Some(header) => sees((view, catalog), reader, header, saved, held)?,
            None => reader.is_admin().then_some(saved),
        };
        if let Some(kind) = kind {
            let payload = payload((view, catalog), record, kind, held)?;
            held.grow((id.route.len() + delivery.kind.len() + size_of::<SinkEvent>()) as u64)?;
            let (committed_at_ms, cause) = commit_header(view, id.event, held)?;
            event = Some(SinkEvent {
                event_id: id.event,
                committed_at_ms,
                cause,
                route: id.route.to_owned(),
                event_type: delivery.kind.clone(),
                payload,
            });
        }
        Ok(())
    })?;
    Ok(event)
}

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
    if let Some(count) = record.job_count() {
        return Ok(match kind {
            EventType::ScheduleDue => SinkPayload::ScheduleDue { schedule: table },
            EventType::SinkSuspended => SinkPayload::SinkSuspended {
                sink: table,
                failures: count as u32,
            },
            EventType::ScheduleSuspended => SinkPayload::ScheduleSuspended {
                schedule: table,
                failures: count as u32,
            },
            EventType::ScheduleMissed => SinkPayload::ScheduleMissed {
                schedule: table,
                missed_runs: count,
            },
            _ => return Err(invalid()),
        });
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
pub(super) fn commit_header(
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
