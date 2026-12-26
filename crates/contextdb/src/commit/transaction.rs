//! The life of a transaction. A store commits one write at a time, and this file is where it does.
//!
//! A write first takes the commit lock. Only one write holds it at a time, and the work it staged
//! can be committed only under that lock. A transaction's work waits outside the commit lock, as
//! a `Draft`, until it commits.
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
//! 5. Write it all to `data` in one storage commit and publish the new moment. Then let go of the
//!    commit lock, and only after that tell the plug-in and subscribers and delete the rest of
//!    the old events the write gives way to.
//!
//! When any step is refused, the write's storage transaction is ended first, since it holds the
//! pages that deleting the oldest saved events would free; then those events are deleted when
//! that gives the write room to run again (see `disk_control.rs`).
//!
//! Who the commit is for decides whether it saves events and whose name they carry. The file
//! ends with the pieces a commit uses: ending a part of a long write, the derived passes, and a
//! disk limit raised for the commit that saves it.

use super::save::StoreCommit;
use super::staged::Detached;
use super::*;
use crate::sql::ast::NamedDeclaration::Sink;
use crate::store::DiskMeasurement;
use crate::types::Principal;
use crate::types::event::{CommitCause, PrincipalRef};

/// `BEGIN`: a transaction on the last committed state, held in memory until it commits.
pub(crate) fn begin_transaction(
    open: &OpenStore,
    reader: &query::Reader,
    count: bool,
) -> Result<OpenTransaction> {
    OpenTransaction::begin(open, reader, count)
}

impl OpenTransaction {
    pub(crate) fn commit(self, open: &OpenStore) -> Result<()> {
        let OpenTransaction {
            staged, _counted, ..
        } = self;
        // An empty transaction still checks its row guards under the commit lock, without
        // deleting old events as a writing commit would. A writing commit checks the schema and
        // the cascade depth against the newest commit before deleting old events. A declaration
        // that staged nothing can change the catalog when run again.
        let guard = if staged.changes.is_empty()
            && staged.declared.is_empty()
            && staged.erasing != Erasure::Purge
        {
            open.acquire_commit_lock()?
        } else {
            open.acquire_commit_lock_with_room(&|| open.schema_still_valid(&staged))?
        };
        StagedUnderLock { staged, guard }.commit(CommitKind::User)
    }
}

/// Begins a statement that commits on its own. The statement decides whether its changes are
/// held in memory or written in parts. The statement of a SQL sink begins here too.
pub(crate) fn begin_statement<'a>(
    guard: Guard<'a>,
    plan: &Plan,
    reader: &query::Reader,
) -> Result<StagedUnderLock<'a>> {
    match plan {
        Plan::Insert(_) => guard.begin_staging_in_memory(reader),
        _ => guard.begin_writing_in_parts(reader),
    }
}

impl<'a> Guard<'a> {
    pub(crate) fn save_schedule(self, schedule: &str, transaction: OpenTransaction) -> Result<()> {
        let next = transaction.next.unwrap();
        StagedUnderLock {
            staged: transaction.staged,
            guard: self,
        }
        .commit(CommitKind::Run { schedule, next })
    }
}

impl StagedUnderLock<'_> {
    /// Commits the work through the one commit function of the store whose commit lock it holds.
    /// Saves the work and its events in one transaction under the commit lock.
    pub(crate) fn commit(self, kind: CommitKind<'_>) -> Result<()> {
        self.commit_delivery(kind).map_err(Refusal::into_error)
    }

    /// Commits the work as [`Self::commit`] does, answering a refusal with the write's own error
    /// kept apart from any error of cleaning up after it.
    pub(crate) fn commit_delivery(self, kind: CommitKind<'_>) -> std::result::Result<(), Refusal> {
        let StagedUnderLock { staged, guard } = self;
        let open = guard.open;
        open.commit_as(guard, staged, OpenStore::commit_to_store, kind)
            .map(drop)
    }

    /// Publish the call for the saved delivery before any seek or replacement can intervene.
    pub(crate) fn commit_call<T>(
        self,
        kind: CommitKind<'_>,
        publish: impl FnOnce() -> T,
    ) -> Result<Option<T>> {
        let StagedUnderLock { staged, guard } = self;
        let open = guard.open;
        let (staged, written) = open
            .write_settled(&guard, staged, OpenStore::commit_to_store, kind)
            .map_err(Refusal::into_error)?;
        if written.is_none() {
            return Ok(None);
        }
        let answer = publish();
        open.after_commit(guard, staged, written)?;
        Ok(Some(answer))
    }

    /// Commits a user's DROP SINK of `dropping` as [`Self::commit`] does. Once the drop is
    /// written, still under the commit lock, the sink's code connected to the dropped declaration
    /// and its counters are taken away, so a sink declared again under the name starts
    /// disconnected and counts from nothing. The code comes back beside the result, for the
    /// statement to let go once it holds no lock.
    pub(crate) fn commit_dropping_sink(self, dropping: &str) -> (Result<()>, Detached) {
        let StagedUnderLock { staged, guard } = self;
        let open = guard.open;
        let kind = CommitKind::User;
        let (staged, written) =
            match open.write_settled(&guard, staged, OpenStore::commit_to_store, kind) {
                Ok(settled) => settled,
                Err(refusal) => return (Err(refusal.into_error()), None),
            };
        let detached = written.as_ref().and_then(|_| {
            open.sink_calls.make_void(dropping);
            open.deliveries.forget(dropping)
        });
        (
            open.after_commit(guard, staged, written).map(drop),
            detached,
        )
    }

    /// Commits the work and answers the bytes the folder uses and the bytes free on its disk as
    /// the commit left them. Both are measured while no reader can start.
    pub(crate) fn commit_measured(self) -> Result<Option<DiskMeasurement>> {
        let StagedUnderLock { staged, guard } = self;
        guard
            .open
            .commit_as(
                guard,
                staged,
                OpenStore::commit_measuring_disk,
                CommitKind::User,
            )
            .map_err(Refusal::into_error)
    }

    /// Keeps successful work for commit. On a write-through shortfall, releases the
    /// staged work and, still holding the commit lock, deletes the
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
        let StagedUnderLock { staged, guard } = self;
        Err(guard
            .open
            .delete_old_events_after_refusal(&guard, staged.release(), error))
    }
}

impl OpenStore {
    /// Commits a write under the commit lock, in the five steps the module doc lists, writing
    /// it to the store with `to_store`. Answers the disk `to_store` measured, if it does.
    fn commit_as(
        &self,
        guard: Guard<'_>,
        staged: Staged,
        to_store: ToStore,
        kind: CommitKind<'_>,
    ) -> std::result::Result<Option<DiskMeasurement>, Refusal> {
        let (staged, written) = self.write_settled(&guard, staged, to_store, kind)?;
        self.after_commit(guard, staged, written)
            .map_err(Refusal::from)
    }

    /// The first three steps of a commit: settles the write's rows and writes it under `held`.
    /// A refusal is answered here, with old events deleted when that gives a retry room.
    fn write_settled(
        &self,
        guard: &Guard<'_>,
        staged: Staged,
        to_store: ToStore,
        kind: CommitKind<'_>,
    ) -> std::result::Result<(Staged, Option<Written>), Refusal> {
        let cause = match kind {
            CommitKind::Reaction { cause } => Some(cause),
            CommitKind::User => self.deliveries.cause_here(),
            _ => None,
        };
        let (mut staged, overtaken) = self.settle_rows(guard, staged)?;
        let written = self.write(&mut staged, overtaken, to_store, kind, cause);
        if written.is_ok() && staged.erasing == Erasure::Purge {
            self.maintenance_signal
                .purges
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        ordered(&self.work_done).rows_read += staged.changes.rows_read.get() - staged.counted;
        match written {
            Ok(written) => Ok((staged, written)),
            Err(error) => Err(self.refuse_write_and_delete_old_events(guard, staged, error)),
        }
    }

    /// Brings the write's rows up to the newest commit and fires its triggers.
    ///
    /// 1. If another commit overtook the write, the write is laid over the newest moment and
    ///    its declarations run again (`move_onto_last_committed_state`).
    /// 2. A long write, written through in parts, ends its current part, so its triggers read
    ///    every note it made.
    /// 3. The triggers fire.
    /// 4. The part is ended again, so the rows the callbacks wrote are in place before the
    ///    rules are checked.
    ///
    /// Returns the staged write and, if it was rebased, its original snapshot.
    fn settle_rows(
        &self,
        guard: &Guard<'_>,
        mut staged: Staged,
    ) -> std::result::Result<(Staged, Option<View>), Refusal> {
        let part = |staged: &mut Staged| {
            let (changes, passes) = (&mut staged.changes, &mut staged.passes);
            self.end_part(changes, &staged.catalog, &staged.quota, passes)
        };
        let rebased = self.move_onto_last_committed_state(&mut staged);
        let overtaken = match rebased.and_then(|overtaken| part(&mut staged).map(|()| overtaken)) {
            Ok(overtaken) => overtaken,
            Err(error) => return Err(self.refuse_write_and_delete_old_events(guard, staged, error)),
        };
        match fire(self, &mut staged).and_then(|()| part(&mut staged)) {
            Ok(()) => Ok((staged, overtaken)),
            Err(error) => Err(self.refuse_write_and_delete_old_events(guard, staged, error)),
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
        // A PURGE that matches no row still removes the dropped records that are left.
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
        if staged.changes.is_empty()
            && !(purge && self.last_committed_state()?.view.has_dropped_records()?)
        {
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
        let vectors = self.stage_records_for_changed_rows(staged)?;
        self.stage_erasure(staged)?;
        let mut saved = self.stage_events_of_commit(staged, kind, cause)?;
        if saved.summary_saved {
            self.stage_deletion_of_old_events_past_retention(staged, &mut saved.retention)?;
        }
        let StoreCommit { commit, disk } = self.write_to_store(staged, to_store)?;
        for name in &staged.changes.void_sinks {
            self.sink_calls.make_void(name);
        }
        let stored = self.set_last_committed_state(commit, staged.catalog.clone(), vectors.totals);
        *locked(&self.old_event_scan) = saved.retention;
        // Registration checks the published catalog while holding the callback lock. Any callback
        // registered against the old one is now ours to release after the commit lock is let go.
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

    /// After the plug-in approves the write, checks the table rules for each changed row. If
    /// the write was rebased, its original snapshot is used to detect concurrent changes.
    pub(super) fn check(&self, staged: &Staged, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog) = (&staged.changes, &staged.catalog);
        if !staged.declared.is_empty() {
            let stored = Arc::clone(&ordered(&self.last_committed_state).catalog);
            self.check_declarations(&staged.declared, catalog, changes.base(), &stored)?;
        }
        if !staged.plug_in_approved {
            self.call_plug_in(|plugin| plugin.before_commit(changes, staged.source))?;
        }
        staged.check_rows(overtaken)
    }
}

impl Staged {
    pub(crate) fn check_rows(&self, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog, quota) = (&self.changes, &self.catalog, &self.quota);
        // A write that has come this far is saved or refused, never cancelled.
        let work = query::Work::engine(query::Stop::Never);
        let gateway = work.gateway(catalog);
        stage::check_rows_against_others(changes, gateway, overtaken, quota, |each| {
            if changes.streaming() {
                stage::written(changes, catalog, quota, each)
            } else {
                changes.rows_changed().try_for_each(each)
            }
        })
    }
}

impl OpenStore {
    /// Name the jobs this commit can unblock and record the sinks and tables involved.
    fn jobs_to_wake(&self, staged: &mut Staged, vectors: bool, delivery: bool) -> u32 {
        let mut wake = 0;
        if !staged.declared.is_empty() || staged.kind == Staging::Schema {
            wake = u32::MAX;
        }
        let changes = &mut staged.changes;
        if changes.versions_dropped {
            wake |= DROPPED;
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

    /// Finishes a commit once it is written to `data`:
    ///
    /// 1. A `PURGE` publishes the moment it erased to.
    /// 2. Maintenance or delivery is woken when there is work for it.
    /// 3. The commit's own memory and snapshot are given back, or after step 4 with a plug-in.
    /// 4. The commit lock is let go, and the plug-in and subscribers hear of the commit.
    /// 5. Old events the first batch left are deleted, each batch under the lock taken anew.
    fn after_commit(
        &self,
        guard: Guard<'_>,
        staged: Staged,
        written: Option<Written>,
    ) -> Result<Option<DiskMeasurement>> {
        let Some(Written { event, wake, disk }) = written else {
            return Ok(None);
        };
        let published = match staged.erasing {
            Erasure::Purge => self.finish_purge(&guard).map(drop),
            _ => Ok(()),
        };
        if wake != 0 {
            self.maintenance_signal.name(wake);
        }
        let (commit, left) = (event.commit, staged.changes.more_retention.unwrap_or(0));
        // With the commit lock let go, only the plug-in reads the write's snapshot, and counts as
        // a reader.
        let read = self.plugin.is_some().then_some(staged);
        drop(guard);
        self.announce_commit(read.as_ref(), event);
        drop(read);
        // The write is saved, so a failure here is not its own. The job deletes what is left.
        let _ = self.delete_for_write(commit, left);
        published.map(|()| disk)
    }

    /// Tells the plug-in of a refused write, then releases its transaction and deletes the
    /// oldest saved events when that makes the room the write missed.
    fn refuse_write_and_delete_old_events(
        &self,
        guard: &Guard<'_>,
        staged: Staged,
        error: Error,
    ) -> Refusal {
        self.tell_plug_in_commit_failed(&staged.changes, staged.source, &error);
        self.delete_old_events_after_refusal(guard, staged.release(), error)
    }

    /// Deletes the oldest saved events when that makes the room a refused write missed, keeping
    /// any error of doing so apart from the write's own.
    fn delete_old_events_after_refusal(
        &self,
        guard: &Guard<'_>,
        missing_pages: Option<std::num::NonZeroU64>,
        mut error: Error,
    ) -> Refusal {
        let deleted = self.delete_old_events_for_room(guard, missing_pages, &mut error);
        Refusal {
            error,
            deleting_old_events: deleted.err().map(Box::new),
        }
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
