//! A SQL sink's function uses values saved in the event or read from the row by key.
//! Its writes commit with the sink's position. A full downstream sink pauses delivery.

use super::settle::{stage_outcome, unavailable, with_outcome_saved};
use super::*;
use crate::settings::{Declared, Setting};

/// Runs the sink's SQL function for `selected` and commits its writes with the sink's position.
///
/// Under the writer's turn it checks that the delivery is still owed by the same sink and
/// function, checks its reaction depth, checks that the Rust code the function needs is here,
/// and binds its values. Only then does it delete old events for room without waiting. It
/// rechecks the delivery if cleanup changed the commit.
/// A vanished delivery selects again from the saved position. A replaced runner waits for
/// the next pass. Neither case spends a call.
pub(super) fn run_sql_delivery(
    open: &Open,
    (runner, function): (&Runner, &Function),
    selected: Selected,
    pass: &mut PassState,
) -> Result<bool> {
    let reaction = selected.reaction;
    let selected = selected.delivery;
    let generation = open.cancelled.load(Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut held = open.quota.lease(0, "SQL delivery")?;
    let turn = open.turn()?;
    if let Some(reason) = unavailable(open, runner, &selected, None)? {
        drop(turn);
        return select_again(open, pass, reason);
    }
    let (view, catalog) = open.newest()?;
    let commit = view.commit();
    let reader = Reader::admin();
    let delivery = selected.details();
    let limit = view
        .effective(Setting::CascadeDepthLimit)?
        .map_or(Declared::Unlimited, Declared::Value);
    let prepared = match reaction {
        Settle(outcome) => Settle(outcome),
        Run(cause) if Setting::cascade_limit_exceeded(limit, cause.depth()) => {
            Settle(DeliveryOutcome::CascadeLimit)
        }
        Run(cause) => {
            open.admit_statement(&function.plan, &reader, None)?;
            let event = cause.event_id();
            match bind((&view, &catalog), &function.reads, event, &mut held) {
                Ok(Some(params)) => Run((cause, params)),
                Ok(None) => Settle(DeliveryOutcome::Missed),
                Err(error) => {
                    drop((turn, view, catalog, held));
                    return save_refused_delivery(open, runner, selected, pass, error.into());
                }
            }
        }
    };
    drop((view, catalog));
    let (cause, params) = match prepared {
        Run(call) => call,
        Settle(outcome) => {
            let mut stage = turn.begin()?;
            let work = stage.work();
            stage_outcome(work.changes, delivery, outcome, now, Some(work.catalog))?;
            stage.commit(Bookkeeping)?;
            pass.report
                .count_saved_outcome(open, &selected.outcome(outcome), false);
            return Ok(true);
        }
    };
    let turn = turn.delete_old_events_without_waiting()?;
    // Deleting events always commits, so an unchanged commit means none were deleted.
    if open.newest()?.0.commit() != commit
        && let Some(reason) = unavailable(open, runner, &selected, None)?
    {
        drop(turn);
        return select_again(open, pass, reason);
    }
    let mut stage = turn.stage_plan(&function.plan, &reader)?;
    let text = function.declared.text.as_str();
    let ran = crate::sql::charge(text, &stage.quota).and_then(|parsing| {
        open.observed(text, || {
            stage.run(&function.plan, (text, parsing, None), &params, generation)
        })
    });
    drop((params, held));
    let delivered = DeliveryOutcome::Delivered;
    let staged = ran.and_then(|_| {
        let work = stage.work();
        stage_outcome(work.changes, delivery, delivered, now, Some(work.catalog))
    });
    let committed = stage
        .finish_staging(staged)
        .and_then(|(stage, _)| stage.commit_delivery(Reaction { cause }));
    let Err(refusal) = committed else {
        pass.report
            .count_saved_outcome(open, &selected.outcome(delivered), false);
        return Ok(true);
    };
    save_refused_delivery(open, runner, selected, pass, refusal)
}

fn select_again(open: &Open, pass: &mut PassState, reason: Admission) -> Result<bool> {
    pass.reselect(open)?;
    pass.sinks[pass.at].done = matches!(reason, Admission::Reconnected);
    Ok(false)
}

/// Records a SQL function's refusal while the same sink and function still owe the delivery.
/// The first refusal saves a pending record. Later events wait until the delivery succeeds,
/// runs out of attempts or an operator skips it.
///
/// Missing Rust code and out-of-memory errors come back unchanged. A cleanup failure takes
/// precedence over other errors. The pass report names the failed step without copying the
/// function's error, which can quote a row.
fn save_refused_delivery(
    open: &Open,
    runner: &Runner,
    selected: Delivery,
    pass: &mut PassState,
    refusal: Refusal,
) -> Result<bool> {
    let cause = refusal.error.cause();
    let cleanup_failed = refusal.deleting_old_events.is_some();
    if cleanup_failed {
        let sink = &selected.id.sink;
        pass.failure = Some(format!(
            "sink '{sink}': the function's write was refused, and then deleting old events failed"
        ));
    }
    if matches!(
        cause,
        Error::MemoryLimitExceeded { .. } | Error::CallbackMissing { .. }
    ) {
        return Err(refusal.error);
    }
    if cleanup_failed || cause.is_engine_error() {
        return Err(refusal.into_error());
    }
    if matches!(cause, Error::SinkBacklogFull { .. }) {
        let turn = open.turn()?;
        let reason = unavailable(open, runner, &selected, None)?;
        drop(turn);
        if let Some(reason) = reason {
            return select_again(open, pass, reason);
        }
        // The selected delivery is still owed at the same saved position.
        pass.reselect(open)?;
        pass.pause(open, selected.id.borrowed(), runner)?;
        return Ok(true);
    }
    let outcome = DeliveryOutcome::FunctionFailed;
    let save = with_outcome_saved(open, &mut pass.report, None, |work, _, now| {
        if let Some(reason) = unavailable(open, runner, &selected, Some(work.changes))? {
            return Ok(Err(reason));
        }
        let delivery = selected.details();
        stage_outcome(work.changes, delivery, outcome, now, Some(work.catalog)).map(Ok)
    })?;
    let retry = match save.result {
        Ok(retry) => retry,
        Err(reason) => return select_again(open, pass, reason),
    };
    let called = selected.outcome(outcome);
    pass.report.count_saved_outcome(open, &called, retry);
    if retry {
        pass.pause(open, called.id.borrowed(), runner)?;
    }
    Ok(true)
}

/// Binds the columns the function names. Omitted values come from the live row, and a missing
/// row ends the delivery. Columns added after the event use their defaults for non-purge rows.
/// `RowRead::bind` charges the map and parameter names to `held` before moving the values.
/// A function that reads no row takes no parameters.
fn bind(
    (view, catalog): (&View, &Catalog),
    reads: &RowRead,
    event: EventId,
    held: &mut Lease,
) -> Result<Option<HashMap<String, Value>>> {
    let RowRead::Columns { table, columns } = reads else {
        return Ok(Some(HashMap::new()));
    };
    let table = catalog
        .table(table)
        .ok_or_else(|| view.damaged("a SQL sink function reads a missing table"))?;
    let mut params = None;
    let found = view.with_event(event, |bytes| {
        let StoredEvent::Kept(record) = view.read_event(bytes)? else {
            return Err(view.damaged("a SQL sink's owed event is erased"));
        };
        let source = &table.name;
        let header = record
            .row_header()
            .filter(|header| header.table == table.id)
            .ok_or_else(|| {
                Error::PlanError(format!("saved event does not supply table '{source}'"))
            })?;
        let wanted = |name: &str| columns.iter().any(|column| column == name);
        let (mut values, mut omitted_columns) = record.row_values(view, held, wanted)?;
        let complete = values.len() == columns.len();
        if !complete {
            omitted_columns.sort_unstable();
        }
        let needs_live_value = |name: &str| {
            omitted_columns
                .binary_search_by(|column| column.as_str().cmp(name))
                .is_ok()
        };
        let kind = record.event_type();
        let mut need_row = false;
        if !complete {
            for name in columns.iter().filter(|name| !values.contains_key(*name)) {
                if kind == EventType::RowPurge {
                    return Err(Error::PlanError(format!(
                        "saved event does not supply column '{source}.{name}'"
                    )));
                }
                need_row |= needs_live_value(name);
            }
        }
        let mut cover = held.peak_lease();
        let mut row = None;
        if need_row {
            // A new row at a reused key cannot supply a value of the erased row.
            if kind == EventType::RowDelete {
                return Ok(());
            }
            let mut key_held = held.split(0);
            key_held.grow(header.key.len() as u64)?;
            let key = Key::from_bytes(header.key);
            row = view.row(table.id, &key, &mut cover)?;
            if row.is_none() {
                return Ok(());
            }
        }
        params = Some(reads.bind(table, held, |at, name, held| {
            if let Some(value) = values.remove(name) {
                return Ok(Some(value));
            }
            let cell = row
                .as_mut()
                .filter(|_| needs_live_value(name))
                .and_then(|row| row.cells.get_mut(at));
            match cell {
                Some(Cell::Here(value)) => {
                    held.grow(crate::types::heap_bytes(value))?;
                    Ok(Some(std::mem::replace(value, Value::Null)))
                }
                Some(Cell::Beside(beside)) => view.load(beside, held).map(Some),
                None => Ok(None),
            }
        })?);
        Ok(())
    })?;
    if !found {
        return Err(view.damaged("a SQL sink's owed event is missing"));
    }
    Ok(params)
}
