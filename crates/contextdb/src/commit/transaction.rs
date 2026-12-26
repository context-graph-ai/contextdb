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
use crate::policy::{READS_GIVE, RUNS_AGAIN};
use crate::store::DiskMeasurement;
use crate::types::event::{CommitCause, PrincipalRef};
use crate::types::{Kind, Principal};
use crate::user_texts::DiskHelp;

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
        let guard = open.acquire_commit_lock_for_staged(&staged)?;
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
/// other commit gets in between, and commits what `stage` staged, or rolls it back. A statement that
/// found no room on the disk runs again once something gave way for it. The code of a sink that a
/// `DROP SINK` disconnected goes to `dropped_sink_code`.
pub(super) fn run_in_own_transaction(
    open: &OpenStore,
    plan: &Plan,
    sql: &str,
    (reader, generation): (&query::Reader, u64),
    mut stage: impl FnMut(&mut StagedUnderLock<'_>) -> Result<QueryResult>,
    after_purge: impl FnOnce() -> Result<()>,
    dropped_sink_code: &mut Detached,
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
    let mut runs_again = 0..RUNS_AGAIN;
    let since = open.deleted_for_room.load(Relaxed);
    let (quota, (result, mut saved)) = loop {
        let guard = open
            .acquire_commit_lock_with_room(since, &|| open.check_may_run_on_its_own(plan, &work))?;
        let mut staged = begin_statement(guard, plan, reader)?;
        let staging_result = stage(&mut staged);
        // The program's own code runs in the commit. What it did once is not done twice.
        let no_code_ran =
            staging_result.is_err() || open.plugin.is_none() && !open.triggers.have_code();
        let quota = staged.quota.clone();
        let to_store = OpenStore::commit_to_store;
        match staged.save_or_roll_back(staging_result, CommitKind::User, to_store) {
            Err(refusal) if refusal.made_room && no_code_ran && runs_again.next().is_some() => {}
            saved => break (quota, saved.map_err(Refusal::into_error)?),
        }
    };
    if let Plan::DropNamed {
        kind: Kind::Sink, ..
    } = plan
    {
        *dropped_sink_code = (saved.staged.declared.iter_mut()).find_map(|d| d.detached.take());
    }
    saved.finish_commit()?;
    if matches!(plan, Plan::Purge(_)) {
        after_purge()?;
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

impl<'a> StagedUnderLock<'a> {
    pub(crate) fn commit(self, kind: CommitKind<'_>) -> Result<()> {
        self.commit_or_roll_back(Ok(()), kind)
            .map_err(Refusal::into_error)
    }

    /// Commits what the caller's code staged, or rolls it back when that code or the commit
    /// refused.
    pub(crate) fn commit_or_roll_back<T>(
        self,
        staging_result: Result<T>,
        kind: CommitKind<'_>,
    ) -> std::result::Result<T, Refusal> {
        let (value, saved) =
            self.save_or_roll_back(staging_result, kind, OpenStore::commit_to_store)?;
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
        let ((), saved) = saved.map_err(Refusal::into_error)?;
        if saved.written.is_none() {
            return Ok(None);
        }
        let answer = publish();
        saved.finish_commit()?;
        Ok(Some(answer))
    }

    /// Commits the work and answers the bytes the folder uses and the bytes free on its disk as
    /// the commit left them. Both are measured while no reader can start.
    pub(super) fn commit_measured(self) -> Result<Option<DiskMeasurement>> {
        let to_store = OpenStore::commit_measuring_disk;
        let saved = self.save_or_roll_back(Ok(()), CommitKind::User, to_store);
        saved.map_err(Refusal::into_error)?.1.finish_commit()
    }

    /// Saves the work. If anything refuses it, all of it is rolled back, and the plug-in is told
    /// when it was the commit that was refused.
    fn save_or_roll_back<T>(
        mut self,
        staging_result: Result<T>,
        kind: CommitKind<'_>,
        to_store: ToStore,
    ) -> std::result::Result<(T, SavedUnderLock<'a>), Refusal> {
        let (open, staged) = (self.guard.open, &mut self.staged);
        let mut overtaken = None;
        let saved = staging_result.map(|value| {
            let written = settle_rows(open, staged, &mut overtaken).and_then(|()| {
                let written = save(open, staged, overtaken.take(), kind, to_store);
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
        let error = guard.telling_deleted_events(error);
        if value.is_some() {
            open.tell_plug_in_commit_failed(&staged, &error);
        }
        // What was written in parts is staged again; the rest was tried again as it was saved.
        let in_parts = staged.changes.streaming();
        // First the rollback: its storage transaction holds the pages that reads and old events
        // would free.
        let missing_pages =
            roll_back(staged).filter(|_| matches!(error, Error::DiskLimitExceeded { .. }));
        let mut reads = READS_GIVE.into_iter().filter(|_| in_parts);
        let read_ended = open.store.reads_gave_way(&error, &mut reads);
        let deleted = match (read_ended, missing_pages) {
            (false, Some(pages)) => Some(open.delete_old_events_for_room(&guard, pages)),
            _ => None,
        };
        // After the rollback, and before the commit lock: the next writer must find its memory free.
        drop(overtaken);
        Err(Refusal::new(error, read_ended, deleted))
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
    open: &OpenStore,
    staged: &mut Staged,
    overtaken: Option<View>,
    kind: CommitKind<'_>,
    to_store: ToStore,
) -> Result<Option<Written>> {
    let purge = staged.erasing == Erasure::Purge;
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
    if !staged.plug_in_approved {
        open.ask_plug_in_about_commit(staged)?;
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
    let StoreCommit { commit, disk } = save::to_disk(open, staged, to_store)?;
    // It is on the disk. A call that is out for a sink that moved counts no more.
    for sink in &staged.changes.void_sinks {
        open.sink_calls.make_void(sink);
    }
    let before = open.set_last_committed_state(commit, staged.catalog.clone(), vectors.totals);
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
    fn finish_commit(self) -> Result<Option<DiskMeasurement>> {
        // Whatever ends this early, the work is let go before the commit lock.
        let SavedUnderLock {
            guard,
            staged,
            written,
        } = self;
        let open = guard.open;
        let purge = staged.erasing == Erasure::Purge;
        if purge {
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
struct SavedUnderLock<'a> {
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

/// A refused write's own error, and the errors of cleaning up after it, each kept apart.
pub(crate) struct Refusal {
    /// What refused the write.
    pub(crate) error: Error,
    /// A read was ended or old events were deleted for the room it missed: a second try can work.
    made_room: bool,
    /// Deleting old events for the room the write missed failed with this.
    pub(crate) deleting_old_events: Option<Box<Error>>,
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Self {
            error,
            made_room: false,
            deleting_old_events: None,
        }
    }
}

impl Refusal {
    /// `read_ended` and `deleted` say whether a read was ended or old events were deleted for
    /// room.
    fn new(mut error: Error, read_ended: bool, deleted: Option<Result<bool>>) -> Self {
        let made_room = read_ended || matches!(deleted, Some(Ok(true)));
        if let Error::DiskLimitExceeded { help, .. } = &mut error
            && made_room
        {
            *help = match read_ended {
                true => DiskHelp::ReadEnded,
                false => DiskHelp::RunAgain,
            };
        }
        Refusal {
            error,
            made_room,
            deleting_old_events: deleted.and_then(Result::err).map(Box::new),
        }
    }

    /// The error returned to the caller. If cleaning up after the refused write failed, that
    /// failure is returned, because the store may now be in a worse state than the write's own
    /// error suggests. Otherwise the write's own error is returned.
    pub(crate) fn into_error(self) -> Error {
        self.deleting_old_events
            .map_or(self.error, |cleanup| *cleanup)
    }
}
