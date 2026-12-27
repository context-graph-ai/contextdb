//! The life of a transaction, in order.
//!
//! A transaction comes in by one of two ways, and the program chooses by how it calls: `BEGIN ..
//! COMMIT`, or one statement in a transaction of its own. Both go on in the common part.
//!
//! One write commits at a time: the one that holds the commit lock. A transaction stages its work
//! before it takes the lock, a statement in its own transaction takes the lock first.

use super::save::StoreCommit;
use super::staged::{Detached, roll_back};
use super::statement::{Params, Text};
use super::*;
use crate::policy::RUNS_AGAIN;
use crate::store::DiskMeasurement;
use crate::types::Principal;
use crate::types::event::{CommitCause, PrincipalRef};

// ==== BEGIN .. COMMIT

/// `BEGIN`: a transaction on the last committed state, held in memory until it commits.
pub(crate) fn begin_transaction(
    open: &OpenStore,
    reader: &query::Reader,
    count: bool,
) -> Result<OpenTransaction> {
    OpenTransaction::begin(open, reader, count)
}

impl OpenTransaction {
    /// Runs one statement on what is staged so far. Refused, only this statement is undone.
    pub(super) fn run_or_undo(
        &mut self,
        open: &OpenStore,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        by: (&query::Reader, u64),
    ) -> Result<QueryResult> {
        open.run_or_undo(plan, text, params, &mut self.staged, by)
    }

    /// `COMMIT`: takes the commit lock, then checks and saves the work, or rolls it back.
    pub(crate) fn commit(self, open: &OpenStore) -> Result<()> {
        let OpenTransaction {
            staged, _counted, ..
        } = self;
        let guard = open
            .acquire_commit_lock_for_staged(&staged)
            .inspect_err(|error| open.tell_plug_in_commit_failed(&staged, error))?;
        StagedUnderLock { staged, guard }.commit(CommitKind::User)
    }
}

impl Guard<'_> {
    /// Commits the transaction a schedule's code ran, with the time of the next run.
    pub(crate) fn save_schedule(self, schedule: &str, transaction: OpenTransaction) -> Result<()> {
        let next = transaction.next.unwrap();
        StagedUnderLock {
            staged: transaction.staged,
            guard: self,
        }
        .commit(CommitKind::Run { schedule, next })
    }
}

// ==== One statement, in its own transaction

/// Checks the statement, takes the commit lock before the statement reads anything, so that no
/// other commit gets in between, and commits what `stage` staged, or rolls it back. `stage` is
/// called again when the statement found no room on the disk, see [`Guard::run_until_it_fits`]. The
/// code of a sink that the statement disconnected goes to `disconnected_code`.
pub(super) fn run_in_own_transaction(
    open: &OpenStore,
    plan: &Plan,
    sql: &str,
    (reader, generation): (&query::Reader, u64),
    mut stage: impl FnMut(&mut StagedUnderLock<'_>) -> Result<QueryResult>,
    after_purge: impl FnOnce() -> Result<()>,
    disconnected_code: &mut Detached,
) -> Result<QueryResult> {
    // An unauthorized statement never waits for the lock, deletes old events, or reaches the
    // plug-in.
    let work = query::Work::unlimited(reader, open.stop(generation));
    open.check_may_run_on_its_own(plan, &work)?;
    if plan.effect() == Effect::Declares {
        open.ask_plug_in_about_declaration(sql)?;
    }
    if let Some(statement) = plan.runs_alone() {
        open.deliveries.check_not_in_sink_call(statement)?;
    }
    let guard =
        open.acquire_commit_lock_with_room(&|| open.check_may_run_on_its_own(plan, &work))?;
    let (quota, (result, mut saved)) = guard.run_until_it_fits(|guard| {
        let mut staged = begin_statement(guard, plan, reader)?;
        let staging_result = stage(&mut staged);
        let quota = staged.quota.clone();
        let to_store = OpenStore::commit_to_store;
        let saved = staged.save_or_roll_back(staging_result, CommitKind::User, to_store)?;
        Ok((quota, saved))
    })?;
    *disconnected_code = saved.staged.disconnected_code().next();
    let finished = saved.finish_commit();
    if matches!(plan, Plan::Purge(_)) {
        // The rows are erased, whatever fails from here on.
        let finished = finished.and_then(|_| after_purge());
        finished.map_err(|error| Error::RowsErasedPurgeUnfinished {
            error: Box::new(error),
        })?;
    } else {
        finished?;
    }
    Ok(result.measured(&quota, reader))
}

/// Begins a statement in its own transaction. The statement decides whether its changes are
/// held in memory or written in parts. The statement of a SQL sink begins here too.
pub(crate) fn begin_statement<'a>(
    guard: Guard<'a>,
    plan: &Plan,
    reader: &query::Reader,
) -> Result<StagedUnderLock<'a>> {
    match plan {
        // An upsert and a trigger read its rows again.
        Plan::Insert(_) => guard.begin_staging_in_memory(reader),
        // Its changes may not fit in memory.
        _ => guard.begin_writing_in_parts(reader),
    }
}

// ==== The common part: every way in goes on here, holding the commit lock

impl<'a> Guard<'a> {
    /// Runs `work`, which stages and saves, under this hold of the lock. Refused for want of disk,
    /// it runs again from its beginning when something gave way for it and it may run again: at
    /// most once for each thing that can give way. No other write comes between.
    pub(super) fn run_until_it_fits<T>(
        mut self,
        mut work: impl FnMut(Self) -> std::result::Result<T, Refused<'a>>,
    ) -> Result<T> {
        for _ in 0..RUNS_AGAIN {
            match work(self) {
                Err(Refused {
                    again: Some(guard), ..
                }) => self = *guard,
                done => return done.map_err(|refused| refused.error),
            }
        }
        work(self).map_err(|refused| refused.error)
    }
}

impl<'a> StagedUnderLock<'a> {
    pub(crate) fn commit(self, kind: CommitKind<'_>) -> Result<()> {
        self.commit_or_roll_back(Ok(()), kind)
    }

    /// Commits what the caller's code staged, or rolls it back when that code or the commit
    /// refused.
    pub(crate) fn commit_or_roll_back<T>(
        self,
        staging_result: Result<T>,
        kind: CommitKind<'_>,
    ) -> Result<T> {
        let saved = self.save_or_roll_back(staging_result, kind, OpenStore::commit_to_store);
        let (value, saved) = saved.map_err(|refused| refused.error)?;
        saved.finish_commit()?;
        Ok(value)
    }

    /// Publishes the call for the saved delivery before a seek or a replacement can come between.
    pub(crate) fn commit_call<T>(
        self,
        kind: CommitKind<'_>,
        publish: impl FnOnce() -> T,
    ) -> Result<Option<T>> {
        let saved = self.save_or_roll_back(Ok(()), kind, OpenStore::commit_to_store);
        let ((), saved) = saved.map_err(|refused| refused.error)?;
        if saved.written.is_none() {
            return Ok(None);
        }
        let answer = publish();
        saved.finish_commit()?;
        Ok(Some(answer))
    }

    /// Saves the work. If anything refuses it, all of it is rolled back, and the plug-in is told
    /// when it was the commit that was refused. Only then is room made for work that the disk
    /// refused.
    pub(super) fn save_or_roll_back<T>(
        mut self,
        staging_result: Result<T>,
        kind: CommitKind<'_>,
        to_store: ToStore,
    ) -> std::result::Result<(T, SavedUnderLock<'a>), Refused<'a>> {
        let (guard, open, staged) = (&self.guard, self.guard.open, &mut self.staged);
        let mut overtaken = None;
        let saved = staging_result.map(|value| {
            let written = settle_rows(open, staged, &mut overtaken).and_then(|()| {
                let written = save(guard, staged, overtaken.take(), kind, to_store);
                open.count_rows_read(staged);
                written
            });
            (value, written)
        });
        // The answer of a refused commit keeps its memory until the clean-up is over.
        let (value, error) = match saved {
            Ok((value, Ok(written))) => {
                let StagedUnderLock { staged, guard } = self;
                let saved = SavedUnderLock {
                    staged,
                    guard,
                    written,
                };
                return Ok((value, saved));
            }
            Ok((value, Err(error))) => (Some(value), error),
            Err(error) => (None, error),
        };
        let StagedUnderLock { staged, guard } = self;
        // The plug-in's refusal is told as it gave it, whatever it is short of.
        let vetoed = staged.plug_in_approved == Some(false);
        let deleted = guard.events_deleted.get() && !vetoed;
        let mut error = disk_control::telling_deleted_events(error, deleted);
        // The plug-in hears of every commit.
        let code_ran = staged.program_code_ran || value.is_some() && open.plugin.is_some();
        if value.is_some() {
            open.tell_plug_in_commit_failed(&staged, &error);
        }
        // Nothing may stay of it: its storage transaction and its views hold the pages that reads
        // and old events would free.
        let missing_pages =
            roll_back(staged).filter(|_| matches!(error, Error::DiskLimitExceeded { .. }));
        drop(overtaken);
        let made_room = !vetoed && guard.make_room_after_refusal(&mut error, missing_pages)?;
        Err(Refused {
            error,
            again: (made_room && !code_ran).then(|| Box::new(guard)),
        })
    }
}

/// Brings the rows up to the last committed state and runs the triggers. `overtaken` gets the
/// state the transaction began on when another commit got in since.
fn settle_rows(open: &OpenStore, staged: &mut Staged, overtaken: &mut Option<View>) -> Result<()> {
    *overtaken = open.move_onto_last_committed_state(staged)?;
    // Ended twice, so that the triggers see every row, and the checks see what the triggers wrote.
    let end_part = |staged: &mut Staged| {
        let (changes, passes) = (&mut staged.changes, &mut staged.passes);
        open.end_part(changes, &staged.catalog, &staged.quota, passes)
    };
    end_part(staged)?;
    fire(open, staged)?;
    end_part(staged)
}

/// Checks the work, stages what follows from it, and saves it all at once. Answers nothing when
/// there was nothing to save.
fn save(
    guard: &Guard<'_>,
    staged: &mut Staged,
    overtaken: Option<View>,
    kind: CommitKind<'_>,
    to_store: ToStore,
) -> Result<Option<Written>> {
    let (open, purge) = (guard.open, staged.erasing == Erasure::Purge);
    if let CommitKind::Run { schedule, next } = kind {
        // The catalog may have been replaced while the schedule's code ran.
        staged.work().save_due(schedule, next)?;
    }
    if purge {
        staged.clear_failures_of_sinks()?;
    }
    // A PURGE that matches no row still removes the dropped records that are left.
    if staged.changes.is_empty()
        && !(purge && open.last_committed_state()?.view.has_dropped_records()?)
    {
        return Ok(None);
    }
    if !staged.declared.is_empty() {
        let (declared, before) = (&staged.declared, open.last_committed_catalog());
        open.check_declarations(declared, &staged.catalog, staged.changes.base(), &before)?;
    }
    if staged.plug_in_approved.is_none() {
        let asked = open.ask_plug_in_about_commit(staged);
        staged.plug_in_approved = Some(asked.is_ok());
        asked?;
    }
    staged.check_rows(overtaken.as_ref())?;
    drop(overtaken);
    let kind = match kind {
        CommitKind::Admission(sink, generation) => {
            if !open.deliveries.connected_as(sink, generation) {
                return Ok(None);
            }
            CommitKind::Bookkeeping
        }
        kind => kind,
    };
    if staged.kind == Staging::Schema {
        open.stage_retain_start(staged)?;
    }
    let vectors = open.stage_records_for_changed_rows(staged)?;
    if purge {
        open.stage_end_of_purge(staged)?;
    }
    let cause = match kind {
        CommitKind::Reaction { cause } => Some(cause),
        CommitKind::User => open.deliveries.cause_here(),
        _ => None,
    };
    let mut events = open.stage_events_of_commit(staged, kind, cause)?;
    if events.summary_saved {
        open.stage_deletion_of_old_events_past_retention(staged, &mut events.scan)?;
    }
    let StoreCommit { commit, disk } = save::to_disk(guard, staged, to_store)?;
    // It is on the disk. A call that is out for a sink that moved counts no more.
    for (sink, erased) in std::mem::take(&mut staged.changes.void_sinks) {
        match erased {
            Some(delivery) => open.sink_calls.void_erased(delivery),
            None => open.sink_calls.make_void(&sink),
        }
    }
    let before = open.set_last_committed_state(commit, staged.catalog.clone(), vectors.totals);
    if let Some(last) = staged.changes.purged {
        open.store.cut_off_views(last);
    }
    *locked(&open.old_event_scan) = events.scan;
    open.void_calls_of_changed_declarations(staged, &before);
    events.event.commit = commit;
    let wake = open.jobs_to_wake(staged, vectors.wake, events.wakes_delivery);
    Ok(Some(Written {
        event: events.event,
        wake,
        disk,
    }))
}

impl SavedUnderLock<'_> {
    /// Finishes a `PURGE`, wakes the jobs, lets go of the commit lock, and only then tells the
    /// plug-in and the subscribers and deletes the old events that are left.
    pub(super) fn finish_commit(self) -> Result<Option<DiskMeasurement>> {
        // Whatever ends this early, the work is let go before the commit lock.
        let SavedUnderLock {
            guard,
            mut staged,
            written,
        } = self;
        let open = guard.open;
        // Let go when this returns, with the commit lock let go before.
        let _disconnected_code: Vec<_> = staged.disconnected_code().collect();
        let purge = staged.erasing == Erasure::Purge;
        if purge {
            open.sink_calls.void_not_begun();
            (open.maintenance_signal.purges).fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let Some(Written { event, wake, disk }) = written else {
            // First its memory: the next writer must find it given back.
            drop(staged);
            return Ok(None);
        };
        let purged = match purge {
            true => open.finish_purge(&guard),
            false => Ok(()),
        };
        if wake != 0 {
            open.maintenance_signal.name(wake);
        }
        let (commit, left) = (event.commit, staged.changes.more_retention.unwrap_or(0));
        // With the commit lock let go, only the plug-in reads the write's snapshot, and counts as
        // a reader.
        let read = open.plugin.is_some().then_some(staged);
        drop(guard);
        open.announce_commit(read.as_ref(), event);
        drop(read);
        // The write is saved, so a failure here is not its own. The job deletes what is left.
        let _ = open.delete_for_write(commit, left);
        purged.map(|()| disk)
    }
}

/// Saved work, or work with nothing to save, still holding the commit lock.
pub(super) struct SavedUnderLock<'a> {
    staged: Staged,
    guard: Guard<'a>,
    written: Option<Written>,
}

/// What a saved commit hands on.
struct Written {
    /// For the plug-in and the subscribers.
    event: CommitEvent,
    /// The jobs that have work now.
    wake: u32,
    /// The disk measured around it, when that was asked for.
    disk: Option<DiskMeasurement>,
}

/// Whose work is being committed and which events it must save.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitKind<'a> {
    /// A handle's work, stamped with its principal or Host.
    User,
    /// Successful callback, saved together with the time of its next run.
    Run {
        schedule: &'a str,
        next: schema::NextDue,
    },
    /// A SQL sink's commit answering a saved event, stamped System.
    Reaction { cause: CommitCause },
    /// Access refusals saved in the name of the caller whose writes were refused.
    Refusals { principal: PrincipalRef<'a> },
    /// A delivery made or passed over for code still connected after the plug-in checks the commit.
    Admission(&'a str, u64),
    /// Internal progress. Routed rows still require a summary.
    Bookkeeping,
    /// Routed job event, saved even without a listener.
    Job(crate::types::event::EventType, &'a str, u64),
}

impl<'a> CommitKind<'a> {
    /// Who the commit's events say made it: the handle's principal, borrowed, for a user's
    /// commit (the host for a handle that names no one), and the engine for its own.
    pub(crate) fn principal(self, reader: &'a query::Reader) -> PrincipalRef<'a> {
        let principal = reader.principal.as_deref();
        match self {
            Self::User => principal.map_or(PrincipalRef::HOST, Principal::as_deref),
            Self::Refusals { principal } => principal,
            _ => PrincipalRef::SYSTEM,
        }
    }
}

/// A refused write, all of it rolled back.
pub(super) struct Refused<'a> {
    error: Error,
    /// The commit lock, still held, when something gave way for the write and it can run again.
    again: Option<Box<Guard<'a>>>,
}

impl From<Error> for Refused<'_> {
    fn from(error: Error) -> Self {
        Refused { error, again: None }
    }
}
