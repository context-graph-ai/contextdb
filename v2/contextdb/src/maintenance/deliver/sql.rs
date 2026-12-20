//! A SQL sink's delivery: its function run with the saved and claimed values it reads, its
//! writes committed with the sink's position, and a refusal saved as the sink's last failure.

use super::*;
use crate::settings::CascadeDepthLimit;
use crate::types::ColumnType;

/// Runs the sink's SQL function for `selected` and commits its writes with the sink's position.
///
/// Under the writer's turn it checks that the delivery is still owed by the same sink and
/// function, checks its reaction depth, checks that the Rust code the function needs is here,
/// and binds its values. Only then are old events deleted for room, without waiting, and the
/// check of the delivery is made again, since that can delete the event. A delivery no longer
/// owed is chosen afresh from the sink's saved position.
pub(super) fn run_sql_delivery(
    open: &Open,
    (runner, function): (&Runner, &Function),
    selected: Selected,
    pass: &mut PassState,
) -> Result<()> {
    let generation = open.cancelled.load(Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut held = open.quota.lease(0, "SQL delivery")?;
    let turn = open.turn()?;
    if unavailable(open, runner, &selected, None)?.is_some() {
        drop(turn);
        return pass.reselect(open);
    }
    let (view, catalog) = open.newest()?;
    let max_attempts = catalog.require_sink(&selected.id.sink)?.max_attempts;
    let delivery = (selected.id.borrowed(), selected.pending, selected.bill);
    let limit = view
        .setting(CascadeDepthLimit as usize)?
        .number()
        .unwrap_or(CascadeDepthLimit.default());
    let event = selected.id.event;
    let cause = selected
        .cause
        .filter(|cause| u64::from(cause.depth) <= limit);
    let params = if cause.is_some() {
        open.admit_statement(&function.plan, &Reader::admin(), None)?;
        match bind((&view, &catalog), &function.reads, event, &mut held) {
            Ok(params) => params,
            Err(error) => {
                drop((turn, view, catalog, held));
                let refused = error.into();
                return save_refused_delivery(open, runner, &selected, pass, refused, max_attempts);
            }
        }
    } else {
        None
    };
    drop((view, catalog));
    pass.report.progressed = true;
    let Some((cause, params)) = cause.zip(params) else {
        let outcome = if cause.is_some() {
            DeliveryOutcome::Missed
        } else {
            DeliveryOutcome::CascadeLimit
        };
        let mut stage = turn.begin()?;
        stage_outcome(stage.work().changes, delivery, outcome, now, max_attempts)?;
        return stage.commit(Bookkeeping);
    };
    let turn = turn.delete_old_events_without_waiting()?;
    if unavailable(open, runner, &selected, None)?.is_some() {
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
    drop((params, held));
    let delivered = DeliveryOutcome::Delivered;
    let staged = ran.and_then(|_| {
        let changes = stage.work().changes;
        stage_outcome(changes, delivery, delivered, now, max_attempts)
    });
    let committed = stage
        .finish_staging(staged)
        .and_then(|(stage, _)| stage.commit_delivery(Reaction { cause }));
    let Err(refusal) = committed else {
        pass.count_saved_outcome(open, &selected.outcome(delivered));
        return Ok(());
    };
    save_refused_delivery(open, runner, &selected, pass, refusal, max_attempts)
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
    selected: &Selected,
    pass: &mut PassState,
    refusal: Refusal,
    max_attempts: Option<NonZeroU32>,
) -> Result<()> {
    let mut cause = &refusal.error;
    while let Error::TriggerFunctionFailed { error, .. } = cause {
        cause = error;
    }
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
    // A clock callback can replace the function. Read it before taking the turn again.
    let now = crate::system::now_millis(&*open.clock);
    let mut stage = open.turn()?.begin()?;
    let changes = stage.work().changes;
    if unavailable(open, runner, selected, Some(changes))?.is_some() {
        drop(stage);
        return pass.reselect(open);
    }
    let failed = DeliveryOutcome::FunctionFailed;
    let delivery = (selected.id.borrowed(), selected.pending, selected.bill);
    let retry = stage_outcome(changes, delivery, failed, now, max_attempts)?;
    stage.commit(Bookkeeping)?;
    pass.report.progressed = true;
    if retry {
        pass.sinks[pass.at].done = true;
        let id = selected.id.borrowed();
        pass.report
            .note_tried_and_owed(open, id, runner, OnRetry::Pause)?;
    }
    Ok(())
}

/// Binds the columns the function names. A vector or an excluded column missing from the
/// event is claimed by the saved key. A missing row ends the delivery without a function call.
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
        let header = record
            .row_header()
            .filter(|header| header.table == table.id)
            .ok_or_else(|| {
                Error::PlanError(format!(
                    "saved event does not supply table '{}'",
                    table.name
                ))
            })?;
        let wanted = |name: &str| columns.iter().any(|column| column == name);
        let (mut values, _) = record.row_values(view, held, wanted)?;
        let mut claim = false;
        for name in columns.iter().filter(|name| !values.contains_key(*name)) {
            let at = table.column(name)?;
            if matches!(table.meta.columns[at].column_type, ColumnType::Vector(_))
                || table.rules.event_excluded_columns.contains(&at)
            {
                claim = true;
            } else {
                return Err(Error::PlanError(format!(
                    "saved event does not supply column '{}.{name}'",
                    table.name
                )));
            }
        }
        let mut cover = held.peak_lease();
        let mut row = if claim {
            // A new row at a reused key cannot supply a value of the erased row.
            if matches!(
                record.event_type(),
                EventType::RowDelete | EventType::RowPurge
            ) {
                return Ok(());
            }
            let mut key_held = held.split(0);
            key_held.grow(header.key.len() as u64)?;
            let key = Key::from_bytes(header.key);
            let Some(row) = view.row(table.id, &key, &mut cover)? else {
                return Ok(());
            };
            Some(row)
        } else {
            None
        };
        params = Some(reads.bind(table, held, |at, name, held| {
            if let Some(value) = values.remove(name) {
                return Ok(Some(value));
            }
            let cell = row.as_mut().and_then(|row| row.cells.get_mut(at));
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
