//! Hand one event at a time to each sink without waiting for code.
use super::{
    jobs::*,
    user_code::{self, ReportedFailure},
};
use crate::{
    commit::{
        CommitKind::{Bookkeeping, Reaction},
        CommittedState, OpenStore, begin_statement,
    },
    events::{self, CallOut, SinkAnswer, SinkResponse},
    memory::Lease,
    query::{self, Gateway, Reader, Visible},
    schema::{Catalog, RowRead},
    store::{
        Access, Cell, ChangeSet, DeliveryFailure, DoneBy, EventRecord, Key, OwnedPendingId,
        PendingDelivery, PendingId, PendingState, Read as _, RowHeader, SinkPosition, StoredEvent,
        View, event_bill,
    },
    system::{self, ordered},
    types::{
        Damage, Error, Result, RowOperation, SinkEvent, SinkPayload, Value,
        event::{CommitCause, EventId, EventType},
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Bound::{Included, Unbounded},
    sync::atomic::Ordering::SeqCst,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SqlSink {
    pub(crate) name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramSink {
    pub(crate) name: String,
}

mod choose;
mod progress;
mod sql;
pub(crate) use progress::skip_event;

struct Delivery {
    id: OwnedPendingId,
    next: u32,
    bill: u64,
    pending: Option<PendingDelivery>,
    kind: String,
}

fn cause(event: EventId, previous: Option<CommitCause>) -> CommitCause {
    CommitCause::new(
        event,
        previous.map_or(0, CommitCause::depth).saturating_add(1),
    )
}

fn failure_commit<'a>(name: &'a str, position: &SinkPosition) -> crate::commit::CommitKind<'a> {
    if position.suspended {
        crate::commit::CommitKind::Job(
            EventType::SinkSuspended,
            name,
            position.failures_in_a_row.into(),
        )
    } else {
        Bookkeeping
    }
}

fn saved(
    step: &mut StepContext<'_>,
    sink: &str,
    delivered: bool,
    state: JobState,
    suspended: bool,
) -> JobState {
    if let JobState::Failed(f) = &state {
        step.counts.failure = Some(f.text());
        step.state.count(|counts| counts.defer(1));
        if suspended {
            return JobState::Waits(vec![WaitsFor::Resume]);
        }
    }
    if delivered {
        step.store.deliveries.update_counters(sink, |c| {
            *c.metrics.delivered.get_or_insert(0) += 1;
            c.metrics.memory_refused = Some(false);
        });
        step.state
            .count(|counts| *counts.delivered.get_or_insert(0) += 1);
    }
    state
}

/// The store as a step read it, asked again under the commit lock. The view itself is let go
/// before the wait for that lock: who has it may need room, and takes a view for a reader.
struct Seen {
    commit: crate::types::TxId,
    schema: crate::types::TxId,
    /// The purges counted before the view was opened.
    purges: usize,
}

// The place and declaration must still be the ones read. The caller reads again what a
// commit that left the log alone can have changed: a grant, or a value of a live row.
// Model: models/event_delivery/event_delivery.qnt
fn current(
    open: &OpenStore,
    changes: &ChangeSet,
    seen: &Seen,
    name: &str,
    position: SinkPosition,
) -> Result<Option<SinkPosition>> {
    if changes.commit() == seen.commit {
        return Ok(Some(position));
    }
    if changes.base().schema_commit()? != seen.schema {
        return Ok(None);
    }
    if open.maintenance_signal.purges.load(SeqCst) != seen.purges {
        return Err(Error::AuthoritativeErasure);
    }
    Ok(changes
        .staged_position(name)?
        .filter(|p| p.still_at(position)))
}

fn examined(open: &OpenStore, delivery: &Delivery) -> Result<()> {
    let id = delivery.id.borrowed();
    open.deliveries
        .with_or_create_sink_counters(&open.quota, id.sink, |c| {
            if c.scan != Some(id.event) {
                c.scan = Some(id.event);
                *c.metrics.entries_examined.get_or_insert(0) += 1;
            }
        })
}

/// What the code said: why the sink is done with the event, or the failure it reported.
fn outcome(answer: &SinkAnswer) -> std::result::Result<DoneBy, ReportedFailure> {
    match answer {
        SinkAnswer::Success => Ok(DoneBy::Success),
        SinkAnswer::Skip(reason) => Ok(DoneBy::Skip(reason.clone())),
        SinkAnswer::Failure(error) => Err(ReportedFailure::by_sink(error.clone())),
        SinkAnswer::Panicked(text) => Err(ReportedFailure::by_panic(text.clone())),
    }
}

impl CallbackJob for ProgramSink {
    type Answer = SinkAnswer;
    fn start_call(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        self.advance(step, None)
    }
    fn answered(&self, store: &OpenStore) -> Option<(CallOut, Self::Answer)> {
        store.sink_calls.take_answer(&self.name)
    }
    fn finish_call(
        &self,
        call: CallOut,
        answer: Self::Answer,
        step: &mut StepContext<'_>,
    ) -> Result<JobState> {
        let result = self.advance(step, Some((&call, &answer)));
        // A failed or overtaken admission can leave this answer to be saved again.
        if matches!(result, Err(_) | Ok(JobState::MoreToDo)) {
            step.store.sink_calls.put_answer(&self.name, call, answer);
        }
        result
    }
}
struct Reply<'a> {
    delivery: Delivery,
    call: &'a CallOut,
    result: std::result::Result<DoneBy, ReportedFailure>,
}

struct NextDelivery {
    delivery: Delivery,
    body: Result<Option<SinkEvent>>,
    generation: u64,
    reader: Reader,
    held: Lease,
}

struct Launch {
    event: EventId,
    start: std::sync::mpsc::Sender<CallOut>,
    /// The state of its delivery before the call.
    before: PendingState,
    /// The end of the program cut off the call before this one.
    cut_off: bool,
}

impl ProgramSink {
    /// Settle the answer and mark the next delivery in flight in the same write.
    fn advance(
        &self,
        step: &mut StepContext<'_>,
        answer: Option<(&CallOut, &SinkAnswer)>,
    ) -> Result<JobState> {
        let open = step.store;
        let name = &self.name;
        let calls = &open.sink_calls;
        let purges = open.maintenance_signal.purges.load(SeqCst);
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let Some((_, decl)) = catalog.sink(name) else {
            return Ok(JobState::Done);
        };
        if decl.sink_type.function().is_some() {
            return Ok(JobState::Done);
        }
        let Some(position) = view.sink_position(name, step.memory)? else {
            return Ok(if open.deliveries.connected(decl) {
                JobState::Done
            } else {
                JobState::Waits(vec![WaitsFor::Code])
            });
        };
        if position.suspended {
            return Ok(JobState::Waits(vec![WaitsFor::Resume]));
        }
        let code = ordered(&open.deliveries.callbacks)
            .get(name)
            .map(|c| (c.reader.clone(), c.generation));
        let snapshot = ChangeSet::new(view, &open.quota)?;
        let mut after = position;
        let reply = if let Some((call, answer)) = answer {
            // Nothing waited for the sink before the event that went out, so look from there on.
            let mut place = position;
            if let Some(event) = call.event.filter(|event| *event > place.next()) {
                place.seek(event);
            }
            let first = choose::head(&snapshot, name, &place)?.filter(Delivery::in_flight);
            let Some(delivery) = first else {
                // Overflow or retention took the delivery. Its code still had to finish.
                drop(snapshot);
                let guard = open.acquire_commit_lock_for_delivery(step.priority)?;
                guard.wait_for_disk()?;
                if calls.is_out(name, call) {
                    calls.make_void(name);
                }
                return Ok(step.go_on(Saved::Overtaken, 0));
            };
            let result = outcome(answer);
            if result.is_ok() {
                after
                    .done(
                        DoneBy::Success,
                        delivery.id.event,
                        delivery.next,
                        delivery.bill,
                        0,
                    )
                    .ok_or_else(|| snapshot.damaged(Damage::SinkPosition))?;
            }
            Some(Reply {
                delivery,
                call,
                result,
            })
        } else {
            None
        };
        // Scan the log and load the next body without holding up other writers.
        let next = if let Some((reader, generation)) = code
            && reply.as_ref().is_none_or(|r| r.result.is_ok())
            && let Some(delivery) = choose::head(&snapshot, name, &after)?
        {
            examined(open, &delivery)?;
            let mut held = open.quota.lease(0, "delivery")?;
            let work = query::Work::unlimited(&reader, open.closing());
            let gateway = work.gateway(&catalog);
            let body = choose::prepare(snapshot.base(), gateway, &delivery, &mut held);
            Some(NextDelivery {
                delivery,
                body,
                generation,
                reader,
                held,
            })
        } else {
            None
        };
        let seen = Seen {
            commit: snapshot.commit(),
            schema: snapshot.base().schema_commit()?,
            purges,
        };
        drop(snapshot);
        self.save(step, decl, seen, position, reply, next)
    }

    /// Recheck the position and the connection under the commit lock before saving either change.
    // Model: models/event_delivery/event_delivery.qnt
    fn save(
        &self,
        step: &mut StepContext<'_>,
        decl: &crate::types::SinkDecl,
        seen: Seen,
        position: SinkPosition,
        reply: Option<Reply<'_>>,
        mut next: Option<NextDelivery>,
    ) -> Result<JobState> {
        let open = step.store;
        let name = &self.name;
        let calls = &open.sink_calls;
        // The next event is called for or passed over on the word of this connection.
        let kind = next.as_ref().map_or(Bookkeeping, |next| {
            crate::commit::CommitKind::Admission(name, next.generation)
        });
        let guard = open.acquire_commit_lock_for_delivery(step.priority)?;
        let mut stage = guard.begin()?;
        let work = stage.work();
        let changes = work.changes;
        if reply.as_ref().is_some_and(|r| !calls.is_out(name, r.call))
            || next
                .as_ref()
                .is_some_and(|next| !open.deliveries.connected_as(name, next.generation))
        {
            drop(next);
            stage.wait_for_disk()?;
            return Ok(step.go_on(Saved::Overtaken, 0));
        }
        let Some(mut position) = current(open, changes, &seen, name, position)? else {
            drop(next);
            stage.wait_for_disk()?;
            return Ok(step.go_on(Saved::Overtaken, 0));
        };
        if let Some(next) = &mut next
            && !next.reader.is_admin()
            && changes.commit() != seen.commit
        {
            next.body = Ok(None);
            next.held = open.quota.lease(0, "delivery")?;
            let read = query::Work::unlimited(&next.reader, open.closing());
            next.body = choose::prepare(
                changes.base(),
                read.gateway(work.catalog),
                &next.delivery,
                &mut next.held,
            );
        }
        let now = system::now_millis(&*open.clock);
        let mut delivered = false;
        let mut finished = 0;
        let answered = reply.is_some();
        if let Some(Reply {
            delivery: first,
            call,
            result,
        }) = reply
        {
            let by = match result {
                Ok(DoneBy::Skip(_)) if calls.purged(call) => DoneBy::Skip(String::new()),
                Ok(by) => by,
                Err(mut failure) => {
                    if calls.purged(call) {
                        failure.clear_text();
                    }
                    let state =
                        first.fail(changes, &mut position, decl.suspend_after_failures, failure)?;
                    stage.commit_call(failure_commit(name, &position), || calls.make_void(name))?;
                    if position.last_failure == Some(DeliveryFailure::Uncertain) {
                        open.deliveries
                            .update_counters(name, |c| c.metrics.uncertain += 1);
                    }
                    return Ok(saved(step, name, false, state, position.suspended));
                }
            };
            delivered = matches!(by, DoneBy::Success);
            first.done(
                changes,
                &mut position,
                by,
                now,
                decl.max_waiting_bytes.is_some(),
            )?;
            finished += 1;
        }
        let mut settled_uncertain = false;
        let mut launch = None;
        let state = if let Some(NextDelivery {
            delivery: mut next,
            body,
            generation,
            held,
            ..
        }) = next
        {
            if let (Some(pending), Some(before)) = (&mut next.pending, calls.never_began(name))
                && pending.state == PendingState::InFlight
            {
                pending.state = before;
            }
            match body {
                Ok(Some(event)) => {
                    let id = event.event_id;
                    let mut mark = next.pending.unwrap_or(PendingDelivery::FRESH);
                    // A call that the end of the program cut off counts as an attempt now.
                    let cut_off = mark.state == PendingState::InFlight;
                    if cut_off {
                        mark.attempts += 1;
                        mark.state = PendingState::Uncertain;
                    }
                    let (retry, before) = (mark.failed(), mark.state);
                    mark.state = PendingState::InFlight;
                    let cause = cause(id, event.cause);
                    let deliveries = open.deliveries.clone();
                    let calls = std::sync::Arc::downgrade(calls);
                    let sink = name.clone();
                    let start = user_code::prepare(self, step, move |ticket| {
                        let Some(calls) = calls.upgrade() else { return };
                        let code = {
                            let callbacks = ordered(&deliveries.callbacks);
                            let Some(code) =
                                callbacks.get(&sink).filter(|c| c.generation == generation)
                            else {
                                calls.withdraw(&sink, &ticket);
                                return;
                            };
                            if !calls.begin(&sink, &ticket) {
                                return;
                            }
                            deliveries.update_counters(&sink, |c| {
                                *c.metrics.retried.get_or_insert(0) += u64::from(retry);
                                c.retrying_uncertain = before == PendingState::Uncertain;
                            });
                            code.clone()
                        };
                        let number = ticket.number;
                        let response = SinkResponse::new(sink.clone(), ticket, &calls);
                        let _held = held;
                        #[allow(clippy::disallowed_methods, reason = "the program sink's call")]
                        let result =
                            deliveries.during_sink_call(cause, move || code.call(event, response));
                        calls.end_call(
                            &sink,
                            number,
                            result.err().map(|p| system::panic_text(&*p).into()),
                        );
                    })?;
                    changes.put_pending(next.id.borrowed(), mark)?;
                    launch = Some(Launch {
                        event: id,
                        start,
                        before,
                        cut_off,
                    });
                    JobState::Waits(vec![WaitsFor::Response { event_id: id }])
                }
                Ok(None) => {
                    settled_uncertain = next.pending.is_some_and(|p| {
                        matches!(p.state, PendingState::InFlight | PendingState::Uncertain)
                    });
                    next.done(
                        changes,
                        &mut position,
                        DoneBy::NotVisible,
                        now,
                        decl.max_waiting_bytes.is_some(),
                    )?;
                    finished += 1;
                    JobState::MoreToDo
                }
                Err(error @ Error::MemoryLimitExceeded { .. }) => {
                    open.deliveries.update_counters(name, |c| {
                        c.metrics.memory_refused = Some(true);
                        *c.metrics.memory_refusals.get_or_insert(0) += 1;
                    });
                    step.state.count(|counts| counts.defer(1));
                    step.stopped_by(error)
                }
                // The store is closing: the answer in hand is saved, and the next event waits.
                Err(Error::StoreClosed { .. }) => JobState::MoreToDo,
                Err(e) => return Err(e),
            }
        } else if open.deliveries.connected(decl) {
            if position.waiting == 0 {
                JobState::Done
            } else {
                JobState::MoreToDo
            }
        } else {
            step.state.count(|counts| counts.defer(position.waiting));
            JobState::Waits(vec![WaitsFor::Code])
        };
        if !changes.is_empty() {
            let at = changes.commit_number();
            let start = stage.commit_call(kind, || {
                open.deliveries.update_counters(name, |c| {
                    // Counted as it is found, whether or not the code is called again.
                    c.metrics.uncertain += u64::from(launch.as_ref().is_some_and(|l| l.cut_off));
                    let count =
                        u64::from(settled_uncertain) + u64::from(answered && c.retrying_uncertain);
                    if count > 0 {
                        c.settled_uncertain =
                            Some((at, c.settled_uncertain.map_or(0, |(_, n)| n) + count));
                    }
                });
                if let Some(Launch {
                    start,
                    event,
                    before,
                    ..
                }) = launch
                {
                    Some((start, calls.hand_out(name, Some(event), before)))
                } else {
                    calls.make_void(name);
                    None
                }
            })?;
            let Some(start) = start else {
                return Ok(step.go_on(Saved::Overtaken, 0));
            };
            step.counts.start = start;
            step.counts.finished += finished;
            return Ok(saved(step, name, delivered, state, false));
        }
        stage.wait_for_disk()?;
        Ok(state)
    }
}
