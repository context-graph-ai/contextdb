//! Run one SQL sink function. Its rows and the sink's place commit together.
use super::*;
use crate::types::{Damage, excerpt};
use std::time::Duration;
impl EngineJob for SqlSink {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let name = &self.name;
        let purges = open.maintenance_signal.purges.load(SeqCst);
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let Some((_, decl)) = catalog.sink(name) else {
            return Ok(JobState::Done);
        };
        let Some(function_name) = decl.sink_type.function() else {
            return Ok(JobState::Done);
        };
        let function = catalog.function_entry(function_name, &view)?;
        let snapshot = ChangeSet::new(view.clone(), &open.quota)?;
        let Some(place) = snapshot.staged_position(name)? else {
            return Ok(JobState::Done);
        };
        if place.suspended {
            return Ok(JobState::Waits(vec![WaitsFor::Resume]));
        }
        let Some(first) = choose::head(&snapshot, name, &place)? else {
            return Ok(JobState::Done);
        };
        let event = first.id.event;
        let now = system::now_millis(&*open.clock);
        let (committed_at_ms, previous) = choose::commit_header(&view, event, step.memory)?;
        let cause = cause(event, previous);
        let generation = open.cancels_so_far();
        let mut reads_live = false;
        let mut params = bind(
            (&view, &catalog),
            &function.reads,
            event,
            step.memory,
            &mut reads_live,
        );
        let seen = Seen {
            commit: view.commit(),
            schema: view.schema_commit()?,
            purges,
        };
        drop((snapshot, view));
        let guard = open.acquire_commit_lock_for_job(step.priority)?;
        let mut staged = begin_statement(guard, &function.plan, &Reader::admin())?;
        let changes = staged.work().changes;
        let Some(mut position) = current(open, changes, &seen, name, place)? else {
            return Ok(step.go_on(Saved::Overtaken, 0));
        };
        if reads_live && changes.commit() != seen.commit {
            params = bind(
                (changes.base(), &catalog),
                &function.reads,
                event,
                step.memory,
                &mut reads_live,
            );
        }
        examined(open, &first)?;
        let mut delivered = false;
        let attempt = params.and_then(|params| {
            let Some(mut params) = params else {
                return first.done(
                    staged.work().changes,
                    &mut position,
                    DoneBy::RowGone,
                    now,
                    decl.max_waiting_bytes.is_some(),
                );
            };
            let event = (event, committed_at_ms, first.id.route.as_str());
            function.bind_event_values(Some(event), &mut params, step.memory)?;
            let text = function.declared.text.as_str();
            let parsing = crate::sql::charge(text, &staged.quota)?;
            open.run_with_query_hooks(text, || {
                let text = (text, parsing, Some(function.form.clone()));
                staged.run_without_undo(&function.plan, text, &params, generation)
            })?;
            delivered = true;
            first.done(
                staged.work().changes,
                &mut position,
                DoneBy::Function,
                now,
                decl.max_waiting_bytes.is_some(),
            )
        });
        let kind = if delivered {
            Reaction { cause }
        } else {
            Bookkeeping
        };
        let committed = staged.commit_or_roll_back(attempt, kind);
        let retried = || {
            if first.pending.is_some_and(PendingDelivery::failed) {
                open.deliveries
                    .update_counters(name, |c| *c.metrics.retried.get_or_insert(0) += 1);
            }
        };
        let Err(refusal) = committed else {
            retried();
            let state = step.go_on(Saved::Yes, 1);
            return Ok(saved(step, name, delivered, state, false));
        };
        let failure = ReportedFailure::by_refusal(refusal)?;
        retried();
        // Time the retry from the refusal, even when saving it waits for another writer.
        let interval = open.interval.load(std::sync::atomic::Ordering::Relaxed);
        let retry = (open.clock.monotonic()).saturating_add(Duration::from_millis(interval));
        let mut staged = open.acquire_commit_lock_for_job(step.priority)?.begin()?;
        let work = staged.work();
        if let Some(mut at) = current(open, work.changes, &seen, name, place)? {
            let state = first.fail(work.changes, &mut at, decl.suspend_after_failures, failure)?;
            staged.commit(failure_commit(name, &at))?;
            step.counts.retry_at = Some(retry);
            Ok(saved(step, name, false, state, at.suspended))
        } else {
            Ok(step.go_on(Saved::Overtaken, 0))
        }
    }
}
fn bind(
    (view, catalog): (&View, &Catalog),
    reads: &RowRead,
    event: EventId,
    held: &mut Lease,
    reads_live: &mut bool,
) -> Result<Option<HashMap<String, Value>>> {
    let RowRead::Columns { table, columns } = reads else {
        return Ok(Some(HashMap::new()));
    };
    let table = catalog
        .table(table)
        .ok_or_else(|| view.damaged(Damage::StoredLink))?;
    let mut params = None;
    let found = view.with_event(event, |bytes| {
        let StoredEvent::Kept(record) = view.read_event(bytes)? else {
            return Err(view.damaged(Damage::WaitingEventErased));
        };
        let source = &table.name;
        let header = record
            .row_header()
            .filter(|header| header.table == table.id)
            .ok_or_else(|| Error::EventWithoutTable {
                table: excerpt(source),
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
                    return Err(Error::EventWithoutColumn {
                        table: excerpt(source),
                        column: excerpt(name),
                    });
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
            *reads_live = true;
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
        return Err(view.damaged(Damage::EventMissing));
    }
    Ok(params)
}
