//! The writer's turn. A store commits one write at a time, and this file is where it does.
//!
//! A write first takes the turn. Only one write holds it at a time, and the work it staged can
//! be committed only by the turn that holds it. A transaction's work waits outside the turn,
//! as a `Draft`, until it commits.
//!
//! Committing then runs in five steps, in this order:
//!
//! 1. Settle the rows. If another commit got in first, the write is laid over the newest
//!    moment and its declarations run again. Then its triggers fire.
//! 2. Check the rows against the table rules and the plug-in.
//! 3. Stage what the rows imply: retention stamps, vector bookkeeping, and the erasure of a
//!    `PURGE` or a `DROP TABLE`.
//! 4. Stage the commit's summary and events, then the deletion of one batch of the oldest saved
//!    events past the log's retention limits.
//! 5. Write it all to `data` in one storage commit and publish the new moment. Then let go of
//!    the turn, and only after that tell the plug-in and subscribers and delete the rest of the
//!    old events the write gives way to.
//!
//! When any step is refused, the write's storage transaction is ended first, since it holds the
//! pages that deleting the oldest saved events would free; then those events are deleted when
//! that gives the write room to run again (see `disk_control.rs`).
//!
//! Who the commit is for decides whether it saves events and whose name they carry. The file
//! ends with the pieces a commit uses: ending a part of a long write, the derived passes, and a
//! disk limit raised for the commit that saves it.

use super::disk_control::retention_size_ceiling;
use super::*;
use crate::events;
use crate::settings::{DiskLimit, EventInlineLimit, EventRetentionAge, EventRetentionSize};
use crate::sql::ast::NamedDeclaration::Sink;
use crate::store::{DELETE_BATCH_KEYS, DiskMeasurement, Retention};
use crate::types::event::{Commit, CommitCause, PrincipalRef};
use crate::types::{Principal, SinkDecl};

/// Writers and at most one job queue in arrival order. Each departing job lets one more join.
#[derive(Default)]
pub(crate) struct Turn(pub(crate) Mutex<Line>, pub(crate) std::sync::Condvar);
#[derive(Default)]
pub(crate) struct Line {
    next: u64,
    saves: std::collections::VecDeque<u64>,
    jobs: std::collections::VecDeque<(u64, Arc<std::sync::Condvar>)>,
    job: Option<u64>,
}
impl Line {
    fn leave(&mut self, n: u64) {
        if self.saves.front() == Some(&n) {
            self.saves.pop_front();
        } else {
            self.saves.retain(|id| *id != n);
        }
        if self.job == Some(n) {
            self.job = self.jobs.pop_front().map(|(next, wake)| {
                self.saves.push_back(next);
                wake.notify_one();
                next
            });
        }
    }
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

/// The turn of one open store, held. Work is committed only as a [`Stage`] made from the turn,
/// which carries it, so a turn of one store never commits the work of another.
pub(crate) struct Held<'a>(pub(super) &'a OpenStore, u64, crate::memory::Place<1>);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        locked(&self.0.committing.0).leave(self.1);
        self.0.committing.1.notify_all();
    }
}

/// Work staged under the turn it holds, to be committed by that turn alone. It lends out its
/// parts, never the work as a whole. The work comes first: its snapshot is let go before the turn.
pub(crate) struct Stage<'a>(pub(super) Staged, pub(super) Held<'a>);

/// The work of a transaction. A program's own handle counts it until commit or drop.
pub(crate) struct Draft {
    pub(crate) staged: Staged,
    pub(super) transaction: Option<Arc<()>>,
    pub(super) next: Option<schema::NextDue>,
}

impl Staged {
    pub(crate) fn check_rows(&self, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog, quota) = (&self.changes, &self.catalog, &self.quota);
        stage::check_at_commit(changes, catalog, overtaken, quota, |each| {
            if changes.streaming() {
                stage::written(changes, catalog, quota, each)
            } else {
                changes.rows_changed().try_for_each(each)
            }
        })
    }
}

impl Draft {
    pub(crate) fn commit(self, open: &OpenStore) -> Result<()> {
        let Draft {
            staged,
            transaction: _count,
            ..
        } = self;
        // An empty transaction still checks its row guards under the turn, without deleting old
        // events as a writing turn would. A writing turn checks the schema and the cascade
        // depth against the newest commit before deleting old events.
        // A declaration that staged nothing can change the catalog when run again.
        let held = if staged.changes.is_empty()
            && staged.declared.is_empty()
            && staged.erasing != Erasure::Purge
        {
            open.turn()?
        } else {
            open.writing_turn_after_deleting_old_events(&|| open.schema_still_valid(&staged))?
        };
        Stage(staged, held).commit(CommitKind::User)
    }

    /// The parts a statement changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.staged.work()
    }

    /// Runs one planned statement in the transaction, through the store that began it.
    pub(crate) fn run(
        &mut self,
        open: &OpenStore,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.staged.reader.clone();
        open.run(plan, text, params, &mut self.staged, &reader, generation)
    }
}

/// A statement's text, the memory its parsing holds, and its normal form.
type Text<'t> = (&'t str, Lease, Option<Arc<str>>);
type Params = HashMap<String, Value>;

impl<'a> Held<'a> {
    pub(crate) fn save_schedule(self, schedule: &str, draft: Draft) -> Result<()> {
        let next = draft.next.unwrap();
        Stage(draft.staged, self).commit(CommitKind::Run { schedule, next })
    }
    /// Work begun under the turn, numbered at its commit.
    pub(crate) fn begin(self) -> Result<Stage<'a>> {
        let staged = self.0.begin()?;
        Ok(Stage(staged, self))
    }

    /// Begins a planned statement, keeping INSERT's row changes in memory for upserts
    /// and for dispatching triggers on the resulting operations.
    pub(crate) fn stage_plan(self, plan: &Plan, reader: &query::Reader) -> Result<Stage<'a>> {
        self.stage(!matches!(plan, Plan::Insert(_)), reader)
    }

    /// A statement's transaction begun under the turn for `reader`, numbered before it runs,
    /// and written through when `through` says so.
    pub(crate) fn stage(self, through: bool, reader: &query::Reader) -> Result<Stage<'a>> {
        let mut stage = self.begin()?;
        let (open, staged) = (stage.1.0, &mut stage.0);
        staged.number = open.execution_number(staged.changes.base())?;
        staged.reader = reader.clone();
        staged.changes.set_number(staged.number);
        if through {
            open.store.through(&mut staged.changes);
        }
        Ok(stage)
    }
}

impl Stage<'_> {
    /// Marks the work as a statement run alone with delivery held.
    pub(crate) fn alone(&mut self, alone: bool) {
        self.0.alone = alone;
    }

    /// The parts a statement or a maintenance step changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.0.work()
    }

    /// Runs one planned statement through the store whose turn this is.
    pub(crate) fn run(
        &mut self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.0.reader.clone();
        let open = self.1.0;
        open.run(plan, text, params, &mut self.0, &reader, generation)
    }

    /// Commits the work through the one commit function of the store whose turn it holds.
    /// Saves the work and its events in one transaction under the held turn.
    pub(crate) fn commit(self, kind: CommitKind<'_>) -> Result<()> {
        self.commit_delivery(kind).map_err(Refusal::into_error)
    }

    /// Commits the work as [`Self::commit`] does, answering a refusal with the write's own error
    /// kept apart from any error of cleaning up after it.
    pub(crate) fn commit_delivery(self, kind: CommitKind<'_>) -> std::result::Result<(), Refusal> {
        let Stage(staged, held) = self;
        let open = held.0;
        open.commit_as(held, staged, OpenStore::commit_to_store, kind)
            .map(drop)
    }

    /// Publish the call for the saved delivery before any seek or replacement can intervene.
    pub(crate) fn commit_call<T>(
        self,
        kind: CommitKind<'_>,
        publish: impl FnOnce() -> T,
    ) -> Result<Option<T>> {
        let Stage(staged, held) = self;
        let open = held.0;
        let (staged, written) = open
            .write_settled(&held, staged, OpenStore::commit_to_store, kind)
            .map_err(Refusal::into_error)?;
        if written.is_none() {
            return Ok(None);
        }
        let answer = publish();
        open.after_commit(held, staged, written)?;
        Ok(Some(answer))
    }

    /// Commits a user's DROP SINK of `dropping` as [`Self::commit`] does. Once the drop is
    /// written, still under the turn, the sink's code connected to the dropped declaration and
    /// its counters are taken away, so a sink declared again under the name starts disconnected
    /// and counts from nothing. The code comes back beside the result, for the statement to let
    /// go once it holds no lock.
    pub(crate) fn commit_dropping_sink(self, dropping: &str) -> (Result<()>, Detached) {
        let Stage(staged, held) = self;
        let open = held.0;
        let kind = CommitKind::User;
        let (staged, written) =
            match open.write_settled(&held, staged, OpenStore::commit_to_store, kind) {
                Ok(settled) => settled,
                Err(refusal) => return (Err(refusal.into_error()), None),
            };
        let detached = written.as_ref().and_then(|_| {
            open.sink_calls.make_void(dropping);
            open.deliveries.forget(dropping)
        });
        (open.after_commit(held, staged, written).map(drop), detached)
    }

    /// Commits the work and answers the bytes the folder uses and the bytes free on its disk as
    /// the commit left them. Both are measured while no reader can start.
    pub(crate) fn commit_measured(self) -> Result<Option<DiskMeasurement>> {
        let Stage(staged, held) = self;
        held.0
            .commit_as(
                held,
                staged,
                OpenStore::commit_measuring_disk,
                CommitKind::User,
            )
            .map_err(Refusal::into_error)
    }

    /// Keeps successful work for commit. On a write-through shortfall, releases the
    /// staged work and, still holding the writer's turn, deletes the
    /// oldest saved events to make the room it missed, before another writer can commit or
    /// change the disk limit.
    pub(crate) fn finish_staging<T>(
        self,
        result: Result<T>,
    ) -> std::result::Result<(Self, T), Refusal> {
        let error = match result {
            Ok(value) => return Ok((self, value)),
            Err(error) if self.changes.missing_pages.is_none() => return Err(error.into()),
            Err(error) => error,
        };
        let Stage(staged, held) = self;
        Err(held
            .0
            .delete_old_events_after_refusal(&held, staged.release(), error))
    }
}

impl Held<'_> {
    /// Deletes the oldest saved events under this turn while the disk is short of room or the
    /// log is past its retention limits. Refuses a remaining shortage at once, without waiting for
    /// maintenance, and otherwise answers this same turn.
    pub(crate) fn delete_old_events_without_waiting(self) -> Result<Self> {
        let open = self.0;
        match open.delete_old_events_before_write(&self)? {
            None => Ok(self),
            Some(usage) => Err(open.no_room_now(usage)?),
        }
    }
}

/// A refused write's own error, and the errors of cleaning up after it, each kept apart.
pub(crate) struct Refusal {
    /// What refused the write.
    pub(crate) error: Error,
    /// Deleting old events for the room the write missed failed with this.
    pub(crate) deleting_old_events: Option<Box<Error>>,
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Self {
            error,
            deleting_old_events: None,
        }
    }
}

impl Refusal {
    /// The error returned to the caller. If cleaning up after the refused write failed, that
    /// failure is returned, because the store may now be in a worse state than the write's own
    /// error suggests. Otherwise the write's own error is returned.
    pub(crate) fn into_error(self) -> Error {
        self.deleting_old_events
            .map_or(self.error, |cleanup| *cleanup)
    }
}

impl std::ops::Deref for Stage<'_> {
    type Target = Staged;
    fn deref(&self) -> &Staged {
        &self.0
    }
}

impl std::ops::Deref for Draft {
    type Target = Staged;
    fn deref(&self) -> &Staged {
        &self.staged
    }
}

impl Turn {
    fn take(open: &OpenStore, job: bool) -> Result<Held<'_>> {
        let place = crate::memory::Place::take();
        let this = &open.committing;
        let mut taken = locked(&this.0);
        taken.next += 1;
        let mine = taken.next;
        if job && taken.job.is_some() {
            let wake = Arc::new(std::sync::Condvar::new());
            taken.jobs.push_back((mine, wake.clone()));
            while taken.job != Some(mine) {
                taken = wake.wait(taken).unwrap_or_else(PoisonError::into_inner);
            }
        } else {
            taken.saves.push_back(mine);
            if job {
                taken.job = Some(mine)
            }
        }
        let mut first = None;
        let mut sampled = None;
        while taken.saves.front() != Some(&mine) {
            let Some(callback) = open.triggers.firing_elsewhere() else {
                sampled = None;
                first = None;
                taken = this.1.wait(taken).unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let Some(now) = sampled.take() else {
                // Sample the host clock unlocked, then recheck who holds the turn.
                drop(taken);
                let time = system::sample(&*open.clock, |clock| clock.monotonic());
                taken = locked(&this.0);
                match time {
                    Ok(now) => sampled = Some(now),
                    Err(panic) => {
                        taken.leave(mine);
                        this.1.notify_all();
                        drop(taken);
                        std::panic::resume_unwind(panic);
                    }
                }
                continue;
            };
            let waited = now.saturating_sub(*first.get_or_insert(now));
            let Some(left) = open.callback_wait.checked_sub(waited) else {
                let waited = waited.as_millis();
                let operation = format!("a write behind callback {callback} for {waited} ms");
                taken.leave(mine);
                this.1.notify_all();
                return Err(Error::CallbackActive { operation });
            };
            taken = system::wait_at_most(&this.1, taken, left);
        }
        Ok(Held(open, mine, place))
    }
}

impl OpenStore {
    /// Makes a commit the newest, returning the previous catalog. A commit with a catalog of
    /// its own also drops the totals of the columns it dropped.
    pub(crate) fn adopt(
        &self,
        commit: TxId,
        catalog: Arc<Catalog>,
        totals: vector::Totals,
    ) -> Arc<Catalog> {
        let mut last = ordered(&self.numbered);
        *last = (*last).max(commit.0);
        drop(last);
        let declared = !Arc::ptr_eq(&ordered(&self.newest).catalog, &catalog);
        ordered(&self.live).merge(totals, declared.then_some(&*catalog));
        let next = Core {
            commit,
            catalog,
            view: None,
        };
        std::mem::replace(&mut *ordered(&self.newest), next).catalog
    }

    /// Finishes a `PURGE` that is not finished yet. A `PURGE` commit leaves a mark that readers
    /// of older states must still be cut off. This cuts off every reader still on a state from
    /// before the purge, so none can read the rows it erased, then writes an empty commit that
    /// clears the mark. Does nothing when no mark is set.
    fn publish(&self, _held: &Held<'_>) -> Result<TxId> {
        let (cutoff, catalog) = self.newest()?;
        if !cutoff.publication_owed()? {
            return Ok(cutoff.commit());
        }
        self.store.cut_off(Some(&cutoff))?;
        let mut empty = ChangeSet::new(cutoff, &self.quota)?;
        empty.mark_publication(false)?;
        let after = self.store.commit(&mut empty)?;
        self.adopt(after, catalog, vector::Totals::default());
        Ok(after)
    }

    /// Takes the writer's turn, first finishing a `PURGE` that is not finished yet.
    pub(crate) fn turn(&self) -> Result<Held<'_>> {
        let held = Turn::take(self, false)?;
        self.publish(&held)?;
        Ok(held)
    }

    pub(crate) fn turn_for_job(&self) -> Result<Held<'_>> {
        let held = Turn::take(self, true)?;
        self.publish(&held)?;
        Ok(held)
    }

    /// Commits a write under the turn it holds, in the five steps the module doc lists, writing
    /// it to the store with `to_store`. Answers the disk `to_store` measured, if it does.
    fn commit_as(
        &self,
        held: Held<'_>,
        staged: Staged,
        to_store: ToStore,
        kind: CommitKind<'_>,
    ) -> std::result::Result<Option<DiskMeasurement>, Refusal> {
        let (staged, written) = self.write_settled(&held, staged, to_store, kind)?;
        self.after_commit(held, staged, written)
            .map_err(Refusal::from)
    }

    /// The first three steps of a commit: settles the write's rows and writes it under `held`.
    /// A refusal is answered here, with old events deleted when that gives a retry room.
    fn write_settled(
        &self,
        held: &Held<'_>,
        staged: Staged,
        to_store: ToStore,
        kind: CommitKind<'_>,
    ) -> std::result::Result<(Staged, Option<Written>), Refusal> {
        let cause = match kind {
            CommitKind::Reaction { cause } => Some(cause),
            CommitKind::User => self.deliveries.cause_here(),
            _ => None,
        };
        let (mut staged, overtaken) = self.settle_rows(held, staged)?;
        let written = self.write(&mut staged, overtaken, to_store, kind, cause);
        if written.is_ok() && staged.erasing == Erasure::Purge {
            self.signal
                .purges
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        ordered(&self.work).rows_read += staged.changes.rows_read.get() - staged.counted;
        match written {
            Ok(written) => Ok((staged, written)),
            Err(error) => Err(self.refuse_write_and_delete_old_events(held, staged, error)),
        }
    }

    /// Brings the write's rows up to the newest commit and fires its triggers.
    ///
    /// 1. If another commit overtook the write, the write is laid over the newest moment and
    ///    its declarations run again (`rebase`).
    /// 2. A long write, written through in parts, ends its current part, so its triggers read
    ///    every note it made.
    /// 3. The triggers fire.
    /// 4. The part is ended again, so the rows the callbacks wrote are in place before the
    ///    rules are checked.
    ///
    /// Returns the staged write and, if it was rebased, its original snapshot.
    fn settle_rows(
        &self,
        held: &Held<'_>,
        mut staged: Staged,
    ) -> std::result::Result<(Staged, Option<View>), Refusal> {
        let part = |staged: &mut Staged| {
            let (changes, passes) = (&mut staged.changes, &mut staged.passes);
            self.part(changes, &staged.catalog, &staged.quota, passes)
        };
        let rebased = self.rebase(&mut staged);
        let overtaken = match rebased.and_then(|overtaken| part(&mut staged).map(|()| overtaken)) {
            Ok(overtaken) => overtaken,
            Err(error) => return Err(self.refuse_write_and_delete_old_events(held, staged, error)),
        };
        let mut fired = fire(self, staged);
        match fired.result.and_then(|()| part(&mut fired.write)) {
            Ok(()) => Ok((fired.write, overtaken)),
            Err(error) => Err(self.refuse_write_and_delete_old_events(held, fired.write, error)),
        }
    }

    /// Steps 2 to 5: checks the write, stages what it implies and its events, and writes it all
    /// to `data` in one commit. Answers what the commit hands on, or nothing when there was
    /// nothing to write.
    fn write(
        &self,
        staged: &mut Staged,
        overtaken: Option<View>,
        to_store: ToStore,
        kind: CommitKind<'_>,
        cause: Option<CommitCause>,
    ) -> Result<Option<Written>> {
        // A rebase may have refreshed the catalog while the callback ran.
        if let CommitKind::Run { schedule, next } = kind {
            staged.work().save_due(schedule, next)?;
        }
        // A PURGE that matches no row still takes what is owed.
        let purge = staged.erasing == Erasure::Purge;
        if purge {
            for (decl, _) in staged.catalog.named_values() {
                if let crate::sql::ast::NamedDeclaration::Sink(sink) = decl
                    && let Some(mut position) = staged.changes.staged_position(&sink.name)?
                    && position.reason().is_some()
                {
                    position.clear_reason();
                    staged.changes.put_sink_position(&sink.name, &position)?;
                }
            }
        }
        if staged.changes.is_empty() && !(purge && self.newest()?.0.any_owed()?) {
            return Ok(None);
        }
        self.check(staged, overtaken.as_ref())?;
        let kind = if let CommitKind::Admission(name, generation) = kind {
            if !self.deliveries.connected_as(name, generation) {
                return Ok(None);
            }
            CommitKind::Bookkeeping
        } else {
            kind
        };
        drop(overtaken);
        self.stamp_declared_retention(staged)?;
        let vectors = self.run_vector_passes(staged)?;
        self.stage_erasure(staged)?;
        let mut saved = self.stage_events(staged, kind, cause)?;
        if saved.summary_saved {
            self.stage_old_events_deletion(staged, &mut saved.retention)?;
        }
        let StoreCommit { commit, disk } = self.write_to_store(staged, to_store)?;
        for name in &staged.changes.void_sinks {
            self.sink_calls.make_void(name);
        }
        let stored = self.adopt(commit, staged.catalog.clone(), vectors.totals);
        *locked(&self.retention) = saved.retention;
        // Registration checks the published catalog while holding the callback lock. Any
        // callback registered against the old one is now ours to release after the turn.
        for declaration in &mut staged.declared {
            if declaration.effect != CatalogEffect::Unchanged {
                match &declaration.plan {
                    Plan::DropNamed {
                        kind: crate::types::Kind::Schedule,
                        name,
                        ..
                    } => self.schedule_calls.make_void(name),
                    Plan::DeclareNamed(crate::sql::ast::NamedDeclaration::Schedule(d), _) => {
                        self.schedule_calls.make_void(&d.name)
                    }
                    Plan::DeclareNamed(Sink(d), _) => {
                        locked(&self.routed).changed.insert(d.name.clone());
                    }
                    Plan::DeclareNamed(crate::sql::ast::NamedDeclaration::Function(f), _) => {
                        let mut routed = locked(&self.routed);
                        for (decl, _) in staged.catalog.named_values() {
                            if let Sink(d) = decl
                                && d.sink_type.function() == Some(&f.name)
                            {
                                routed.changed.insert(d.name.clone());
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Some(sink) = changed_sink(&stored, &declaration.plan, Some(&staged.catalog)) {
                self.sink_calls.make_void(&sink.name);
                if sink.sink_type.function().is_some() {
                    declaration.detached = self.deliveries.forget(&sink.name);
                }
            }
        }
        let mut event = saved.event;
        event.commit = commit;
        let wake = self.jobs_to_wake(staged, vectors.wake, saved.wakes_delivery);
        Ok(Some(Written { event, wake, disk }))
    }

    /// Name the jobs this commit can unblock and record the sinks and tables involved.
    fn jobs_to_wake(&self, staged: &mut Staged, vectors: bool, delivery: bool) -> u32 {
        let mut wake = 0;
        if !staged.declared.is_empty() || staged.kind == Staging::Schema {
            wake = u32::MAX;
        }
        let changes = &mut staged.changes;
        if changes.versions_owed {
            wake |= OWED;
        }
        if staged.erasing == Erasure::Purge
            || changes.reclaim.is_some()
            || changes
                .changed_tables()
                .any(|t| t.ops.may_include(crate::types::RowOperation::Delete))
        {
            wake |= FREED;
        }
        if !changes.expiry.is_empty() {
            let mut due = locked(&self.expiry);
            for (id, at) in std::mem::take(&mut changes.expiry) {
                let earliest = due.entry(id).or_insert(at);
                *earliest = (*earliest).min(at);
            }
            wake |= EXPIRY;
        }
        if vectors {
            wake |= VECTORS;
        }
        if delivery {
            locked(&self.routed).events.append(&mut changes.routed);
            wake |= ROUTED;
        }
        if !changes.released.events.is_empty() || changes.retention_changed {
            wake |= ROOM | RETIRE;
        }
        if changes.more_retention.is_some() {
            wake |= RETIRE;
        }
        wake
    }

    /// After the plug-in approves the write, checks the table rules for each changed row. If
    /// the write was rebased, its original snapshot is used to detect concurrent changes.
    fn check(&self, staged: &Staged, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog) = (&staged.changes, &staged.catalog);
        if !staged.declared.is_empty() {
            let stored = Arc::clone(&ordered(&self.newest).catalog);
            self.check_declarations(&staged.declared, catalog, changes.base(), &stored)?;
        }
        if !staged.definitions_approved {
            self.host(|plugin| plugin.before_commit(changes, staged.source))?;
        }
        staged.check_rows(overtaken)
    }

    /// Judge a write's declarations together against the catalog they make, but check what
    /// each sink is owed against the latest committed view, even if the schema didn't change.
    pub(super) fn check_declarations(
        &self,
        declared: &[Declaration],
        catalog: &Catalog,
        view: &View,
        stored: &Catalog,
    ) -> Result<()> {
        for declaration in declared {
            schema::check_declared(&declaration.plan, catalog)?;
        }
        for declaration in declared {
            self.check_sink_kind(view, stored, &declaration.plan, Some(catalog))?;
        }
        Ok(())
    }

    /// Refuses a sink switched between a callback and a SQL function while deliveries wait for
    /// it: waiting work keeps the kind it was routed to.
    pub(super) fn check_sink_kind(
        &self,
        view: &View,
        stored: &Catalog,
        plan: &Plan,
        catalog: Option<&Catalog>,
    ) -> Result<()> {
        if let Some(sink) = changed_sink(stored, plan, catalog)
            && view
                .sink_position(&sink.name, &mut self.quota.lease(0, "sink position")?)?
                .is_some_and(|position| position.waiting > 0)
        {
            return Err(Error::SchemaInvalid {
                reason: format!(
                    "sink '{}' has waiting deliveries and cannot change delivery kind",
                    sink.name
                ),
            });
        }
        Ok(())
    }

    /// Lends the cached set of tables that may have saved row events while the writer
    /// holds its turn.
    pub(crate) fn row_events<T>(&self, run: impl FnOnce(&mut Option<u128>) -> T) -> T {
        run(&mut locked(&self.retention).row_events)
    }

    /// Stamps the retention of what a declaring write declared, in a catalog of its own.
    fn stamp_declared_retention(&self, staged: &mut Staged) -> Result<()> {
        if staged.kind != Staging::Schema {
            return Ok(());
        }
        let (changes, quota) = (&mut staged.changes, &staged.quota);
        let catalog = &mut staged.catalog;
        if Arc::get_mut(catalog).is_none() {
            *catalog = Arc::new(catalog.next(quota)?);
        }
        let own = Arc::get_mut(catalog).expect("the transaction's own catalog");
        let plans = staged.declared.iter().map(|declaration| &declaration.plan);
        own.stamp_retention(plans, changes, self.now_seconds(), quota)
    }

    /// Gives the commit its number and runs the vector passes over its rows. Returns the
    /// passes' totals.
    fn run_vector_passes(&self, staged: &mut Staged) -> Result<vector::Committed> {
        let (changes, catalog, quota) = (&mut staged.changes, &staged.catalog, &staged.quota);
        changes.set_number(staged.number);
        self.passes(changes, catalog, quota, &mut staged.passes)?;
        let mut vectors = staged.passes.take().expect("the passes just run");
        if staged.kind == Staging::Schema {
            let stored = Arc::clone(&ordered(&self.newest).catalog);
            vectors.include_new_columns(changes, &stored, catalog)?;
        }
        Ok(vectors)
    }

    /// Stages what the commit erases. A `DROP TABLE` erases the table's saved row events. A
    /// `PURGE`, which already erased its events as it selected keys, cuts off older readers,
    /// erases the vectors of its rows and marks the commit to publish.
    fn stage_erasure(&self, staged: &mut Staged) -> Result<()> {
        let changes = &mut staged.changes;
        if staged.kind == Staging::Schema {
            self.row_events(|saved| events::erase_table(changes, saved))?;
        }
        if staged.erasing != Erasure::Purge {
            return Ok(());
        }
        changes.purging = true;
        self.store.cut_off(None)?;
        vector::erase(changes, &staged.catalog, &staged.quota)?;
        changes.mark_publication(true)
    }

    /// Stages the commit's statements, selected row or purge events, schedule tick and summary.
    /// The summary is the subscriber notice, and selected routes wake delivery. Bookkeeping
    /// saves a summary only when a route selects its rows.
    fn stage_events(
        &self,
        staged: &mut Staged,
        kind: CommitKind<'_>,
        cause: Option<CommitCause>,
    ) -> Result<StagedEvents> {
        let (changes, catalog, quota) = (&mut staged.changes, &staged.catalog, &staged.quota);
        let event = events::summary(changes, catalog, staged.source)?;
        let at = system::now_millis(&*self.clock);
        let principal = kind.principal(&staged.reader);
        let commit = Commit::new(changes.commit_number(), at, principal, cause);
        if !matches!(kind, CommitKind::Bookkeeping | CommitKind::Refusals { .. }) {
            let declared = staged
                .declared
                .iter()
                .filter(|declaration| declaration.effect != CatalogEffect::Unchanged)
                .map(|declaration| events::RanDeclaration {
                    plan: &declaration.plan,
                    statement: &declaration.text,
                    replaced: declaration.effect == CatalogEffect::Replaced,
                });
            events::save_statements(changes, commit, declared)?;
        }
        let mut routed = if staged.erasing == Erasure::Purge {
            events::save_purges(changes, commit, catalog, quota)?
        } else if event.row_count != 0 {
            let inline = changes
                .effective(EventInlineLimit)?
                .map_or(Ceiling::Unlimited, Ceiling::Bytes);
            events::save_rows(changes, commit, catalog, quota, inline)?
        } else {
            false
        };
        let mut retention = std::mem::take(&mut *locked(&self.retention));
        let mut tables = retention.row_events;
        if routed && let Some(saved) = &mut tables {
            for table in changes.changed_tables() {
                *saved |= table.id.event_bit();
            }
        }
        if let CommitKind::Job(kind, name, count) = kind {
            routed |= events::save_job_event(changes, commit, catalog, kind, name, count, quota)?;
        }
        // A settlement, seek or DROP can release a pin even in a bookkeeping commit.
        // A replaced declaration can also change which outstanding deliveries pin events.
        let size = changes.changed_setting(EventRetentionSize as usize);
        let age = changes.changed_setting(EventRetentionAge as usize);
        let settings_changed = size.is_some() || age.is_some();
        let replaced = staged.declared.iter().any(|decl| {
            decl.effect == CatalogEffect::Replaced
                && matches!(decl.plan, Plan::DeclareNamed(Sink(_), _))
        });
        if changes.retention_changed || settings_changed || replaced {
            retention = Retention::default();
        } else {
            for &id in &changes.released.events {
                retention.release(id);
            }
        }
        retention.row_events = tables;
        let summary_saved = kind != CommitKind::Bookkeeping || routed;
        if summary_saved {
            events::save_summary(changes, commit, &event)?;
            retention.include_time(at);
        }
        Ok(StagedEvents {
            event,
            wakes_delivery: routed,
            retention,
            summary_saved,
        })
    }

    /// The first batch of events over the size limit goes with the write. A change of
    /// retention or disk limits leaves all the work to the job.
    fn stage_old_events_deletion(
        &self,
        staged: &mut Staged,
        retention: &mut Retention,
    ) -> Result<()> {
        let (changes, catalog) = (&mut staged.changes, &staged.catalog);
        let size = changes.changed_setting(EventRetentionSize as usize);
        let age = changes.changed_setting(EventRetentionAge as usize);
        if size.is_some() || age.is_some() || changes.changed_setting(DiskLimit as usize).is_some()
        {
            changes.more_retention = Some(0);
            return Ok(());
        }
        let keep = retention_size_ceiling(changes)?;
        let holds = |name: &str| {
            let sink = catalog.sink(name);
            sink.is_some_and(|(_, sink)| sink.holds_events_past_retention())
        };
        let keys = DELETE_BATCH_KEYS;
        retention.cache(&self.quota);
        changes.stage_old_events_deletion(keep, keys, retention, None, None, &holds)?;
        Ok(())
    }

    /// Writes the commit to `data` with `to_store`, with the limits it changes in force around
    /// it, and puts them in force for good once it is written.
    ///
    /// A raised disk limit is in force for this writer during its own commit, so a store that is
    /// full at the saved limit can still save the raise. Other programs see it only once it is
    /// saved. If even the raised limit leaves no room, the refusal says so and clears the
    /// write's missing pages, so no saved event is deleted just to raise the limit. A lower
    /// memory limit holds the memory in use while it commits.
    fn write_to_store(&self, staged: &mut Staged, to_store: ToStore) -> Result<StoreCommit> {
        let changes = &mut staged.changes;
        let disk_limit = changes
            .changed_setting(DiskLimit as usize)
            .map(crate::settings::disk_ceiling);
        let statistics_limit = changes.changed_setting(StatementStatisticsLimit as usize);
        let raised = staged.raise.map(|next| Raised::new(&self.store, next));
        let _lowering = staged
            .memory_limit
            .map(|next| self.quota.lowering(next))
            .transpose()?;
        let written = to_store(self, changes).map_err(|mut error| {
            if let (Some(_), Error::DiskLimitExceeded { hint, .. }) = (&raised, &mut error) {
                *hint = RAISE_REFUSED;
                changes.missing_pages = None;
            }
            error
        })?;
        if let Some(next) = staged.memory_limit {
            self.memory_limit_after_commit(next);
        }
        if let Some(next) = disk_limit {
            self.disk_limit_after_commit(next);
        }
        if let Some(limit) = statistics_limit {
            self.statements
                .set_limit(StatementStatisticsLimit.effective(limit).unwrap_or(0));
        }
        Ok(written)
    }

    /// Writes the commit's changes to the store.
    fn commit_to_store(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let commit = self.store.commit(changes)?;
        Ok(StoreCommit { commit, disk: None })
    }

    /// Writes the commit's changes to the store and measures the folder's bytes and the disk's
    /// free bytes around it, while no reader can start.
    fn commit_measuring_disk(&self, changes: &mut ChangeSet) -> Result<StoreCommit> {
        let base = changes.base();
        let (before, gate) = match self.store.reconcile_room()? {
            Some((used, gate)) => (used, Some(gate)),
            None => (base.folder_bytes()?, None),
        };
        let free = base.free_bytes()?;
        let mut written = self.commit_to_store(changes)?;
        let used_bytes = self.store.room_atomic().unwrap_or(before);
        drop(gate);
        let free_bytes = free.saturating_sub(used_bytes.saturating_sub(before));
        written.disk = Some(DiskMeasurement {
            used_bytes,
            free_bytes,
        });
        Ok(written)
    }

    /// Finishes a commit once it is written to `data`:
    ///
    /// 1. A `PURGE` publishes the moment it erased to.
    /// 2. Maintenance or delivery is woken when there is work for it.
    /// 3. The commit's own memory and snapshot are given back, or after step 4 with a plug-in.
    /// 4. The turn is let go, and the plug-in and subscribers hear of the commit.
    /// 5. Old events the first batch left are deleted, each batch under a turn of its own.
    fn after_commit(
        &self,
        held: Held<'_>,
        staged: Staged,
        written: Option<Written>,
    ) -> Result<Option<DiskMeasurement>> {
        let Some(Written { event, wake, disk }) = written else {
            return Ok(None);
        };
        let published = match staged.erasing {
            Erasure::Purge => self.publish(&held).map(drop),
            _ => Ok(()),
        };
        if wake != 0 {
            self.signal.name(wake);
        }
        let (commit, left) = (event.commit, staged.changes.more_retention.unwrap_or(0));
        // Past the turn only the plug-in reads the write's snapshot, and counts as a reader.
        let read = self.plugin.is_some().then_some(staged);
        drop(held);
        self.confirmed(read.as_ref(), event);
        drop(read);
        // The write is saved, so a failure here is not its own. The job deletes what is left.
        let _ = self.delete_for_write(commit, left);
        published.map(|()| disk)
    }

    /// Tells the plug-in of a refused write, then releases its transaction and deletes the
    /// oldest saved events when that makes the room the write missed.
    fn refuse_write_and_delete_old_events(
        &self,
        held: &Held<'_>,
        staged: Staged,
        error: Error,
    ) -> Refusal {
        self.failed(&staged.changes, staged.source, &error);
        self.delete_old_events_after_refusal(held, staged.release(), error)
    }

    /// Deletes the oldest saved events when that makes the room a refused write missed, keeping
    /// any error of doing so apart from the write's own.
    fn delete_old_events_after_refusal(
        &self,
        held: &Held<'_>,
        missing_pages: Option<std::num::NonZeroU64>,
        mut error: Error,
    ) -> Refusal {
        let deleted = self.delete_old_events_for_missing_room(held, missing_pages, &mut error);
        Refusal {
            error,
            deleting_old_events: deleted.err().map(Box::new),
        }
    }

    /// Ends a part of a long write that is written through in parts. The derived passes run over
    /// the rows the part staged, and then the rows are written, each leaving its note. A write
    /// with no row staged ends no part.
    pub(crate) fn part(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        quota: &Quota,
        passes: &mut Option<vector::Committed>,
    ) -> Result<()> {
        if !changes.streaming() || changes.rows_changed().next().is_none() {
            return Ok(());
        }
        self.passes(changes, catalog, quota, passes)?;
        changes.put_part(true)
    }

    /// Runs the derived passes, retention and vector bookkeeping, over the rows staged. They run
    /// at the end of each part and once more when the write commits.
    pub(crate) fn passes(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        quota: &Quota,
        state: &mut Option<vector::Committed>,
    ) -> Result<()> {
        stage::stage_retention(changes, catalog, self.now_seconds(), quota)?;
        let live = ordered(&self.live);
        // A later part of the transaction counts on from the totals of its earlier parts.
        let (earlier, wake) = state.take().map_or((None, false), |v| {
            let mut totals = live.clone();
            totals.merge(v.totals, None);
            (Some(totals), v.wake)
        });
        let mut vectors =
            vector::track_unindexed(changes, catalog, quota, earlier.as_ref().unwrap_or(&live))?;
        if let Some(mut earlier) = earlier {
            earlier.merge(std::mem::take(&mut vectors.totals), None);
            vectors.totals = earlier;
        }
        vectors.wake |= wake;
        *state = Some(vectors);
        Ok(())
    }

    /// The clock's time in whole seconds, as retention stamps keep it.
    fn now_seconds(&self) -> u32 {
        (system::now_millis(&*self.clock) / 1000).clamp(0, i64::from(u32::MAX)) as u32
    }
}

/// What a written commit hands on: its event, for the plug-in and subscribers; whether
/// maintenance or delivery has work to wake for; and the disk measured around it, when that
/// was asked for.
struct Written {
    event: CommitEvent,
    wake: u32,
    disk: Option<DiskMeasurement>,
}

/// What staging a commit's events hands on to the rest of the commit.
struct StagedEvents {
    /// The commit's summary, for the plug-in and subscribers.
    event: CommitEvent,
    /// Whether a route selected an event the commit saved, so delivery has work to wake for.
    wakes_delivery: bool,
    /// The cache of what the saved log holds, as the commit leaves it.
    retention: Retention,
    /// Whether the commit saved its summary, as every commit but an unrouted bookkeeping one
    /// does. Only such a commit deletes a batch of old events past retention.
    summary_saved: bool,
}

/// The new sink when this write changes its delivery kind. Use the final declaration of
/// the whole write, or the replacement itself when admitting a single statement.
fn changed_sink<'a>(
    stored: &Catalog,
    plan: &'a Plan,
    catalog: Option<&'a Catalog>,
) -> Option<&'a SinkDecl> {
    let Plan::DeclareNamed(Sink(sink), action) = plan else {
        return None;
    };
    let (_, before) = stored.sink(&sink.name)?;
    let after = match catalog {
        Some(catalog) => catalog.sink(&sink.name)?.1,
        None if *action == sql::ast::IfDeclared::Replace => sink,
        None => return None,
    };
    let function = |sink: &SinkDecl| sink.sink_type.function().is_some();
    (function(before) != function(after)).then_some(after)
}

/// How a commit's changes go to the store: `OpenStore::commit_to_store`, or
/// `OpenStore::commit_measuring_disk` when the disk it leaves is asked for.
type ToStore = fn(&OpenStore, &mut ChangeSet) -> Result<StoreCommit>;

/// A commit written to the store, and the disk measured around it when that was asked for.
struct StoreCommit {
    commit: TxId,
    disk: Option<DiskMeasurement>,
}

/// The hint of a raised disk limit refused for room. The commit that saves the raise does not
/// fit even under the higher limit, and no saved event is deleted to make it fit.
pub(crate) const RAISE_REFUSED: &str =
    "saving the higher disk limit needs more room than it gives; raise it further or remove data";

/// A disk limit raised for this writer alone, under its turn, while the commit that saves the
/// raise runs. When it is dropped, the raise is taken away, whether the commit went in or not.
struct Raised<'s>(&'s Store);

impl<'s> Raised<'s> {
    fn new(store: &'s Store, next: Ceiling) -> Self {
        store.raise_disk_ceiling_for_commit(Some(next));
        Raised(store)
    }
}

impl Drop for Raised<'_> {
    fn drop(&mut self) {
        self.0.raise_disk_ceiling_for_commit(None);
    }
}
