//! Run schedules or save their ticks, without holding the commit lock across a callback.
use super::{
    jobs::*,
    user_code::{self, ReportedFailure},
};
use crate::{
    commit::{
        CommitKind::{Bookkeeping, Job},
        OpenStore, ScheduleAnswer, begin_transaction,
    },
    events::CallOut,
    query::Reader,
    schema::{Catalog, NextDue},
    sql::ast::NamedDeclaration,
    store::{PendingState, Read},
    system,
    types::{
        CatchUpRange::*, Error, Kind, MissedTickPolicy::*, Result, ScheduleDecl, ScheduleKind,
        event::EventType, excerpt,
    },
};
use std::{num::NonZeroU32, sync::Arc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScheduleTick {
    pub(crate) name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScheduleCallback {
    pub(crate) name: String,
}

pub(super) fn schedule<'a>(
    catalog: &'a Catalog,
    name: &str,
) -> Option<(&'a ScheduleDecl, NextDue)> {
    let (NamedDeclaration::Schedule(decl), _) =
        catalog.named_entry(&(Kind::Schedule, name.into()))?
    else {
        return None;
    };
    Some((decl, catalog.schedules[name]))
}

fn waiting(
    mut stage: crate::commit::StagedUnderLock<'_>,
    name: &str,
    due: NextDue,
) -> Result<JobState> {
    if stage.catalog.schedules[name] != due {
        stage.work().save_due(name, due)?;
        stage.commit(Bookkeeping)?;
    }
    Ok(JobState::Waits(vec![WaitsFor::Time {
        at_ms: due.at_ms.min(i64::MAX as u64) as i64,
    }]))
}

impl EngineJob for ScheduleTick {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let mut stage = open.acquire_commit_lock_for_job(step.priority)?.begin()?;
        let catalog = stage.catalog.clone();
        let Some((decl, due)) = schedule(&catalog, &self.name) else {
            return Ok(JobState::Done);
        };
        if decl.kind != ScheduleKind::SaveTick {
            return Ok(JobState::Done);
        }
        let now = system::now_millis(&*open.clock).max(0) as u64;
        let due = due.by_clock(decl.every_ms, now);
        if now < due.at_ms {
            return waiting(stage, &self.name, due);
        }
        let next = due.after(decl, (now - due.at_ms) / decl.every_ms + 1)?;
        stage.work().save_due(&self.name, next)?;
        stage.commit(Job(EventType::ScheduleDue, &self.name, 0))?;
        Ok(step.go_on(Saved::Yes, 1))
    }
}

impl CallbackJob for ScheduleCallback {
    type Answer = ScheduleAnswer;
    fn start_call(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let name = &self.name;
        let guard = open.acquire_commit_lock_for_job(step.priority)?;
        let catalog = open.last_committed_state()?.catalog;
        let Some((decl, due)) = schedule(&catalog, name) else {
            return Ok(JobState::Done);
        };
        let ScheduleKind::Callback {
            name: code,
            missed_tick_policy: policy,
        } = &decl.kind
        else {
            return Ok(JobState::Done);
        };
        if due.suspended {
            return Ok(JobState::Waits(vec![WaitsFor::Resume]));
        }
        if !decl.kind.can_run(!open.triggers.without_code) {
            return Ok(JobState::Waits(vec![WaitsFor::Code]));
        }
        let now = system::now_millis(&*open.clock).max(0) as u64;
        let due = due.by_clock(decl.every_ms, now);
        if now < due.at_ms {
            return waiting(guard.begin()?, name, due);
        }
        let ticks = (now - due.at_ms) / decl.every_ms + 1;
        let last = |runs: NonZeroU32| ticks.saturating_sub(runs.get().into());
        let within = |seconds: NonZeroU32| {
            let cutoff = now.saturating_sub(u64::from(seconds.get()) * 1000);
            cutoff
                .saturating_sub(due.at_ms)
                .div_ceil(decl.every_ms)
                .min(ticks)
        };
        // With the clock behind there is nothing missed: only the newest run is made.
        let behind = due.at_ms < due.before_clock_went_back_ms;
        // Of the runs that are due, the one made now, counted from the oldest.
        let first = match *policy {
            Skip | FailAndAudit => ticks - 1,
            CatchUp(_) if behind => ticks - 1,
            CatchUp(All) => 0,
            CatchUp(Last { runs }) => last(runs),
            CatchUp(Within { seconds }) => within(seconds),
            CatchUp(LastWithin { runs, seconds }) => last(runs).max(within(seconds)),
        };
        let mut next = due.after(decl, (first + 1).min(ticks))?;
        let missed = *policy == FailAndAudit && ticks > 1;
        if missed || first == ticks {
            let mut stage = guard.begin()?;
            if missed {
                next.last_failure = Some("runs missed");
                step.counts.failure = Some(
                    Error::ScheduleMissedRuns {
                        schedule: excerpt(name),
                        missed_runs: ticks,
                    }
                    .to_string(),
                );
            }
            stage.work().save_due(name, next)?;
            stage.commit(if missed {
                Job(EventType::ScheduleMissed, name, ticks)
            } else {
                Bookkeeping
            })?;
            return Ok(step.go_on(Saved::Yes, 0));
        }
        next.failures_in_a_row = 0;
        #[allow(clippy::disallowed_methods, reason = "the schedule's call")]
        let code = open.triggers.schedule_callback(name, code)?;
        let draft = begin_transaction(open, &Reader::admin(), false)?;
        let gate = open.gate.clone();
        let calls = Arc::downgrade(&open.schedule_calls);
        let job = name.clone();
        let start = user_code::prepare(self, step, move |call| {
            if calls.upgrade().is_some_and(|c| c.begin(&job, &call)) {
                let answer = draft.schedule(gate, next, &*code);
                if let Some(calls) = calls.upgrade() {
                    calls.put_answer(&job, call, answer);
                }
            }
        })?;
        step.counts.start = Some((
            start,
            open.schedule_calls.hand_out(name, None, PendingState::Idle),
        ));
        Ok(JobState::Waits(vec![WaitsFor::EndOfCode]))
    }
    fn answered(&self, store: &OpenStore) -> Option<(CallOut, Self::Answer)> {
        store.schedule_calls.take_answer(&self.name)
    }
    fn finish_call(
        &self,
        call: CallOut,
        answer: Self::Answer,
        step: &mut StepContext<'_>,
    ) -> Result<JobState> {
        // Only a refused save needs this verdict. A trigger may yet supply a parent.
        let own = match &answer {
            ScheduleAnswer::Wrote(draft) => draft.check_rows(None).err().map(|e| e.to_string()),
            _ => None,
        };
        let open = step.store;
        let name = &self.name;
        let guard = open.acquire_commit_lock_for_job(step.priority)?;
        let calls = &open.schedule_calls;
        if !calls.is_out(name, &call) {
            return Ok(step.go_on(Saved::Overtaken, 0));
        }
        let (mut failure, guard) = match answer {
            ScheduleAnswer::Failed(Error::AuthoritativeErasure) => {
                calls.make_void(name);
                return Ok(step.go_on(Saved::Overtaken, 0));
            }
            ScheduleAnswer::Failed(e) => (ReportedFailure::by_refusal(e)?, guard),
            ScheduleAnswer::Panicked(text) => (ReportedFailure::by_panic(text), guard),
            ScheduleAnswer::Wrote(draft) => {
                let later = open.last_committed_state()?.view.commit() != draft.changes.commit();
                match guard.save_schedule(name, *draft) {
                    Ok(()) => {
                        calls.make_void(name);
                        return Ok(step.go_on(Saved::Yes, 1));
                    }
                    Err(Error::ConditionalUpdateConflict { .. } | Error::AuthoritativeErasure) => {
                        return Ok(step.go_on(Saved::Overtaken, 0));
                    }
                    Err(
                        ref e @ (Error::UniqueViolation { .. }
                        | Error::SchemaChanged
                        | Error::TableExists { .. }
                        | Error::ColumnExists { .. }
                        | Error::DeclarationExists { .. }
                        | Error::DeclarationNotFound { .. }
                        | Error::DeclarationNotFoundOnTable { .. }
                        | Error::DeclarationStillUsed { .. }
                        | Error::TableStillReferenced { .. }
                        | Error::CycleDetected { .. }
                        | Error::ParentRowMissing { .. }
                        | Error::RowStillReferenced { .. }),
                    ) if later && own.as_ref() != Some(&e.to_string()) => {
                        return Ok(step.go_on(Saved::Overtaken, 0));
                    }
                    Err(e) => (
                        ReportedFailure::by_refusal(e)?,
                        open.acquire_commit_lock_for_job(step.priority)?,
                    ),
                }
            }
        };
        if !calls.is_out(name, &call) {
            return Ok(step.go_on(Saved::Overtaken, 0));
        }
        if calls.purged(&call) {
            failure.clear_text();
        }
        let mut stage = guard.begin()?;
        let Some((decl, due)) = schedule(&stage.catalog, name) else {
            return Ok(JobState::Done);
        };
        let now = system::now_millis(&*open.clock).max(0) as u64;
        let mut due = due.by_clock(decl.every_ms, now);
        due.suspended = failure.count(&mut due.failures_in_a_row, decl.suspend_after_failures);
        due.last_failure = Some(failure.word());
        let next = due.after(decl, now.saturating_sub(due.at_ms) / decl.every_ms + 1)?;
        stage.work().save_due(name, due)?;
        stage.commit(if due.suspended {
            Job(
                EventType::ScheduleSuspended,
                name,
                due.failures_in_a_row.into(),
            )
        } else {
            Bookkeeping
        })?;
        calls.make_void(name);
        Ok(if due.suspended {
            step.counts.failure = Some(failure.to_string());
            JobState::Waits(vec![WaitsFor::Resume])
        } else {
            step.counts.due_at = i64::try_from(next.at_ms).ok();
            JobState::Failed(Failure::Reported(failure))
        })
    }
}
