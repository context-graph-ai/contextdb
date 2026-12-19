//! A SQL sink's delivery: its function run with the saved values it reads, its writes
//! committed with the sink's position, and a refusal of the function saved as the sink's last
//! failure.

use super::*;

/// Runs the sink's SQL function for `selected` and commits its writes with the sink's position.
///
/// The saved values are bound before the writer's turn is taken, since that reads only the
/// chosen event. Under the turn it checks that the Rust code the function's write needs is
/// here, and that the delivery is still owed by the same sink and function. Only then are old
/// events deleted for room, without waiting, and the check of the delivery is made again, since
/// that can delete the event. A delivery no longer owed is chosen afresh from the sink's saved
/// position.
pub(super) fn run_sql_delivery(
    open: &Open,
    (runner, function): (&Runner, &Function),
    mut selected: Selected,
    pass: &mut PassState,
) -> Result<()> {
    let generation = open.cancelled.load(Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut held = open.quota.lease(0, "SQL delivery")?;
    let params = match bind(&function.reads, &mut selected.event.payload, &mut held) {
        Ok(params) => params,
        Err(error) => return save_refused_delivery(open, runner, &selected, pass, error.into()),
    };
    let turn = open.turn()?;
    admit_code(open, function)?;
    if !still_bound(open, runner, &selected)? {
        drop(turn);
        return pass.reselect(open);
    }
    pass.report.progressed = true;
    let turn = turn.delete_old_events_without_waiting()?;
    if !still_bound(open, runner, &selected)? {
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
    let committed = match ran {
        Err(error) if stage.changes.missing_pages.is_some() => {
            Err(stage.release_and_delete_old_events(error))
        }
        Err(error) => {
            drop(stage);
            Err(Refusal::from(error))
        }
        Ok(_) => {
            let changes = stage.work().changes;
            match stage_sql_delivered(changes, &mut held, &selected, now) {
                Ok(()) => stage.commit_delivery(Engine),
                Err(error) => {
                    drop(stage);
                    Err(Refusal::from(error))
                }
            }
        }
    };
    let Err(refusal) = committed else {
        pass.report.delivered += 1;
        open.deliveries.update_counters(&selected.id.sink, |c| {
            c.metrics.delivered += 1;
            c.metrics.retried += u64::from(selected.source.record_or_fresh().attempts > 0);
        });
        return Ok(());
    };
    save_refused_delivery(open, runner, &selected, pass, refusal)
}

/// Refuses with `CallbackMissing`, changing nothing, a SQL delivery whose function writes a
/// table with a trigger that runs Rust code this open was not given. The delivery stays owed.
pub(super) fn admit_code(open: &Open, function: &Function) -> Result<()> {
    if !open.triggers.without_code {
        return Ok(());
    }
    match function.plan.written_table() {
        Some(table) => open.triggers.admit(&open.newest()?.1, table),
        None => Ok(()),
    }
}

/// Handles a SQL sink delivery that failed.
///
/// If the SQL function itself refused (for example, it broke a rule) and nothing went wrong
/// while cleaning up, `function failed` is recorded on the sink in a separate commit. Delivery
/// to this sink stops for the rest of the pass and the sink is rewound, so the same delivery is
/// tried again in a later cycle and no later delivery goes ahead of it.
///
/// Any other error is returned and nothing is saved. Missing Rust code and out-of-memory errors
/// come back unchanged. If cleanup failed, the cleanup error is returned instead of the
/// function's error. The report names the cleanup steps that failed, never the function's error
/// text, which can quote a row.
fn save_refused_delivery(
    open: &Open,
    runner: &Runner,
    selected: &Selected,
    pass: &mut PassState,
    refusal: Refusal,
) -> Result<()> {
    let Refusal {
        error,
        deleting_old_events,
        rollback,
    } = refusal;
    if deleting_old_events.is_some() || rollback.is_some() {
        let steps = [
            (&deleting_old_events, "deleting old events"),
            (&rollback, "saving the rolled-back firings"),
        ];
        let failed: Vec<_> = steps
            .iter()
            .filter(|(error, _)| error.is_some())
            .map(|(_, step)| *step)
            .collect();
        let sink = &selected.id.sink;
        pass.failure = Some(format!(
            "sink '{sink}': the function's write was refused, and then {} failed",
            failed.join(" and ")
        ));
    }
    if is_memory_or_missing_code(&error) {
        return Err(error);
    }
    if let Some(cleanup) = rollback.or(deleting_old_events) {
        return Err(*cleanup);
    }
    if !is_function_refusal(&error) {
        return Err(error);
    }
    let now = crate::system::now_millis(&*open.clock);
    // Saved only while the same sink and function still owe the same delivery.
    let saved = with_outcome_saved(open, None, |changes, _| {
        if !same_runner(open, runner, &selected.id.sink)? || !still_owed(changes, selected)? {
            return Ok(false);
        }
        stage_sql_function_failed(changes, selected, now).map(|()| true)
    })?
    .stage_result;
    pass.reselect(open)?;
    if saved {
        pass.sinks[pass.at].done = true;
        pass.report.deferred += 1;
        pass.report
            .note_tried_and_owed(selected.id.borrowed(), runner)?;
    }
    Ok(())
}

/// Whether `error` is the function's own refusal: a statement error, a broken rule, a veto. An
/// engine error, missing Rust code or a memory refusal is not, even inside a trigger's failure.
fn is_function_refusal(error: &Error) -> bool {
    match error {
        Error::CallbackMissing { .. } => false,
        Error::TriggerFunctionFailed { error, .. } => is_function_refusal(error),
        error => !error.is_engine_error(),
    }
}

/// Whether `error` is returned as it is, ahead of any failure to clean up after it: a memory
/// refusal or missing Rust code, even inside a trigger's failure.
fn is_memory_or_missing_code(error: &Error) -> bool {
    match error {
        Error::MemoryLimitExceeded { .. } | Error::CallbackMissing { .. } => true,
        Error::TriggerFunctionFailed { error, .. } => is_memory_or_missing_code(error),
        _ => false,
    }
}

/// The parameters of a SQL sink's function: the saved values of the columns it reads, moved
/// out of `payload` under their parameter names. The map and the names are charged to `held`
/// before any name is made or any value moves. A function that reads no row takes none.
fn bind(
    reads: &RowRead,
    payload: &mut SinkPayload,
    held: &mut Lease,
) -> Result<HashMap<String, Value>> {
    let RowRead::Columns { table, columns } = reads else {
        return Ok(HashMap::new());
    };
    let values = match payload {
        SinkPayload::Row {
            table: saved,
            values,
            ..
        } if *saved == *table => values,
        _ => {
            let detail = format!("saved event does not supply table '{table}'");
            return Err(Error::PlanError(detail));
        }
    };
    let names: usize = columns
        .iter()
        .map(|column| table.len() + 1 + column.len())
        .sum();
    let entries = columns.len() as u64 * crate::memory::node::<(String, Value)>();
    held.grow(entries + names as u64)?;
    let mut params = HashMap::with_capacity(columns.len());
    for column in columns {
        let name = crate::schema::param_name(table, column);
        let Some(value) = values.remove(column) else {
            let detail = format!("saved event does not contain column '{name}'");
            return Err(Error::PlanError(detail));
        };
        params.insert(name, value);
    }
    Ok(params)
}

/// Marks a SQL delivery done, in the same commit as the function's writes. A delivery taken
/// from the log moves the sink's position past it first, and any other deliveries the position
/// passes are saved as pending.
fn stage_sql_delivered(
    changes: &mut ChangeSet,
    held: &mut Lease,
    selected: &Selected,
    now: i64,
) -> Result<()> {
    let id = selected.id.borrowed();
    if selected.source == Source::Log {
        let to = (id.sink, id.event.following());
        advance_sink_and_save_pending(changes, held, to, Some(id))?;
    }
    let record = selected.source.saved_record();
    stage_outcome(changes, id, record, DeliveryOutcome::Delivered, now)
}

/// Saves `function failed` as the sink's last failure, in a commit of its own. The delivery
/// stays owed and the sink's position stays where it was.
fn stage_sql_function_failed(changes: &mut ChangeSet, selected: &Selected, now: i64) -> Result<()> {
    let id = selected.id.borrowed();
    let record = selected.source.saved_record();
    stage_outcome(changes, id, record, DeliveryOutcome::FunctionFailed, now)
}
