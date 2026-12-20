//! A SQL sink's delivery: its function run with the saved values it reads, its writes
//! committed with the sink's position, and a refusal of the function saved as the sink's last
//! failure.

use super::*;

/// Runs the sink's SQL function for `selected` and commits its writes with the sink's position.
///
/// Under the writer's turn it checks that the Rust code the function's write needs is here,
/// that the delivery is still owed by the same sink and function, and then binds the saved values
/// and column defaults. Only then are old events deleted for room, without waiting, and the check
/// of the delivery is made again, since that can delete the event. A delivery no longer owed is
/// chosen afresh from the sink's saved position.
pub(super) fn run_sql_delivery(
    open: &Open,
    (runner, function): (&Runner, &Function),
    mut selected: Selected,
    pass: &mut PassState,
) -> Result<()> {
    let generation = open.cancelled.load(Relaxed);
    let now = crate::system::now_millis(&*open.clock);
    let mut held = open.quota.lease(0, "SQL delivery")?;
    let turn = open.turn()?;
    open.admit_statement(&function.plan, &Reader::admin(), None)?;
    if unavailable(open, runner, &selected, None)?.is_some() {
        drop(turn);
        return pass.reselect(open);
    }
    let payload = &mut selected.event.payload;
    let params = match bind(open, &function.reads, payload, &mut held) {
        Ok(params) => params,
        Err(error) => {
            drop(turn);
            return save_refused_delivery(open, runner, &selected, pass, error.into());
        }
    };
    pass.report.progressed = true;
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
    let staged = ran.and_then(|_| {
        let changes = stage.work().changes;
        advance_past(changes, &mut held, &selected)?;
        stage_outcome(
            changes,
            selected.id.borrowed(),
            selected.pending,
            DeliveryOutcome::Delivered,
            now,
        )
    });
    let committed = stage
        .finish_staging(staged)
        .and_then(|(stage, ())| stage.commit_delivery(Engine));
    let Err(refusal) = committed else {
        pass.count_saved_outcome(open, &selected.outcome(DeliveryOutcome::Delivered));
        return Ok(());
    };
    save_refused_delivery(open, runner, &selected, pass, refusal)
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
    let mut cause = &refusal.error;
    while let Error::TriggerFunctionFailed { error, .. } = cause {
        cause = error;
    }
    let steps = match (
        refusal.deleting_old_events.is_some(),
        refusal.rollback.is_some(),
    ) {
        (true, true) => Some("deleting old events and saving the rolled-back firings"),
        (true, false) => Some("deleting old events"),
        (false, true) => Some("saving the rolled-back firings"),
        (false, false) => None,
    };
    if let Some(steps) = steps {
        let sink = &selected.id.sink;
        pass.failure = Some(format!(
            "sink '{sink}': the function's write was refused, and then {steps} failed"
        ));
    }
    if matches!(
        cause,
        Error::MemoryLimitExceeded { .. } | Error::CallbackMissing { .. }
    ) {
        return Err(refusal.error);
    }
    if steps.is_some() || cause.is_engine_error() {
        return Err(refusal.into_error());
    }
    let now = crate::system::now_millis(&*open.clock);
    // Saved only while the same sink and function still owe the same delivery.
    let saved = with_outcome_saved(open, None, |changes, _| {
        if unavailable(open, runner, selected, Some(changes))?.is_some() {
            return Ok(false);
        }
        stage_outcome(
            changes,
            selected.id.borrowed(),
            selected.pending,
            DeliveryOutcome::FunctionFailed,
            now,
        )
        .map(|()| true)
    })?
    .stage_result;
    pass.reselect(open)?;
    if saved {
        pass.sinks[pass.at].done = true;
        defer(open, &mut pass.report.deferred, 1)?;
        pass.report
            .note_tried_and_owed(selected.id.borrowed(), runner, OnRetry::Pause)?;
    }
    Ok(())
}

/// The parameters of a SQL sink's function: the saved values of the columns it reads, moved
/// out of `payload` under their parameter names. The map and the names are charged to `held`
/// before any name is made or any value moves. A function that reads no row takes none.
fn bind(
    open: &Open,
    reads: &RowRead,
    payload: &mut SinkPayload,
    held: &mut Lease,
) -> Result<HashMap<String, Value>> {
    let RowRead::Columns { table, .. } = reads else {
        return Ok(HashMap::new());
    };
    if let SinkPayload::Row {
        table: saved,
        values,
        ..
    } = payload
        && saved == table
    {
        let (from, catalog) = open.newest()?;
        let table = catalog
            .table(table)
            .ok_or_else(|| from.damaged("a SQL sink function reads a missing table"))?;
        return reads.bind(table, held, |_, name, _| Ok(values.remove(name)));
    }
    Err(Error::PlanError(format!(
        "saved event does not supply table '{table}'"
    )))
}
