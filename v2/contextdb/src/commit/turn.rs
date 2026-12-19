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
//! 3. Stage what the rows imply: retention stamps, vector bookkeeping, deliveries, and, for a
//!    `PURGE`, the erasure.
//! 4. Stage the commit's events: its summary, its audit records and its saved events, deleting
//!    the oldest saved events first when the disk limit needs room.
//! 5. Write it all to `data` in one storage commit and publish the new moment. Then let go of
//!    the turn, and only after that tell the plug-in and subscribers.
//!
//! When any step is refused, the write's storage transaction is ended first, since it holds the
//! pages that deleting the oldest saved events would free; then those events are deleted when
//! that gives the write room to run again (see `disk_control.rs`). Firings it had already made
//! are stored as rolled back.
//!
//! Who the commit is for decides whether it saves events and whose name they carry. The file
//! ends with the pieces a commit uses: ending a part of a long write, the derived passes, and a
//! disk limit raised for the commit that saves it.

use super::*;
use crate::events::AuditQueue;
use crate::settings::DiskLimit;
use crate::store::{DELETE_BATCH_KEYS, DeleteCap, DiskMeasurement, EVENT_LOG_MAX};
use crate::types::Principal;
use crate::types::event::{Commit, PrincipalRef};

/// The writer's turn of one store: whether a write holds it, and the signal a waiting write
/// wakes on.
pub(crate) struct Turn(pub(crate) Mutex<bool>, pub(crate) std::sync::Condvar);

/// Whose work is being committed and which events it must save.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitKind<'a> {
    /// A handle's work, stamped with its principal or Host.
    User,
    /// Engine work such as a SQL delivery or TX callback, stamped System.
    Engine,
    /// Internal progress. Routed rows still require a summary.
    Bookkeeping,
    /// A System commit that must include a tick even with no listeners.
    ScheduleDue {
        /// The schedule whose next due time this write staged.
        schedule: &'a str,
    },
}

/// What `stage_events` staged: the commit's summary, which becomes its notice to subscribers,
/// and the row events its routes saved, which wake delivery.
struct StagedEvents {
    summary: CommitEvent,
    saved_rows: crate::events::SavedRows,
    /// The deliveries a saved tick owes.
    tick_routes: usize,
}

impl CommitKind<'_> {
    /// Who the commit's events say made it: the handle's principal, borrowed, for a user's
    /// commit (the host for a handle that names no one), and the engine for its own.
    fn principal(self, reader: &query::Reader) -> PrincipalRef<'_> {
        match self {
            Self::User => {
                (reader.principal.as_deref()).map_or(PrincipalRef::HOST, Principal::as_deref)
            }
            Self::Engine | Self::Bookkeeping | Self::ScheduleDue { .. } => PrincipalRef::SYSTEM,
        }
    }
}

/// The turn of one open store, held. Work is committed only as a [`Stage`] made from the turn,
/// which carries it, so a turn of one store never commits the work of another.
pub(crate) struct Held<'a>(&'a Open);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        *locked(&self.0.committing.0) = false;
        self.0.committing.1.notify_one();
    }
}

/// Work staged under the turn it holds, to be committed by that turn alone. It lends out its
/// parts, never the work as a whole.
pub(crate) struct Stage<'a>(pub(super) Held<'a>, pub(super) Staged);

/// An open transaction's work. It holds the store that began it, which alone commits it, and a
/// share of the count of open transactions until it is dropped. It holds no turn until it
/// commits, and it lends out its parts, never the work as a whole. Its calls are made through a
/// living handle, which holds the store, so the store is always there to upgrade to.
pub(crate) struct Draft(pub(super) Weak<Open>, pub(super) Staged, pub(super) Arc<()>);

impl Draft {
    /// Commits the work under the turn of the store that began it.
    pub(crate) fn commit(self) -> Result<()> {
        // The transaction is counted open until its commit has returned.
        let Draft(open, staged, _open) = self;
        let open = open
            .upgrade()
            .expect("a transaction's handle holds its store");
        // An empty transaction still checks its row guards under the turn, without deleting old
        // events as a writing turn would. A writing turn first judges the transaction's
        // declarations against the newest ones, so one its commit would refuse deletes nothing.
        let held = if staged.changes.is_empty() && staged.erasing != Erasure::Purge {
            open.turn()?
        } else {
            open.writing_turn_with_room(&|| match staged.declared.is_empty() {
                true => Ok(()),
                false => open.declarations_still_valid(&staged),
            })?
        };
        let (committed, _none) = open.commit(held, staged, Open::commit_to_store, None);
        committed.map_err(Refusal::into_error).map(|_| ())
    }

    /// The parts a statement changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.1.work()
    }

    /// Runs one planned statement in the transaction, through the store that began it.
    pub(crate) fn run(
        &mut self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let open = self
            .0
            .upgrade()
            .expect("a transaction's handle holds its store");
        let reader = self.1.reader.clone();
        open.run(plan, text, params, &mut self.1, &reader, generation)
    }
}

/// A statement's text, the memory its parsing holds, and its normal form.
type Text<'t> = (&'t str, Lease, Option<Arc<str>>);
type Params = HashMap<String, Value>;

impl<'a> Held<'a> {
    /// Work begun under the turn, numbered at its commit.
    pub(crate) fn begin(self) -> Result<Stage<'a>> {
        let staged = self.0.begin()?;
        Ok(Stage(self, staged))
    }

    /// A statement's transaction begun under the turn for `reader`, numbered before it runs,
    /// and written through when `through` says so.
    pub(crate) fn stage(self, through: bool, reader: &query::Reader) -> Result<Stage<'a>> {
        let mut stage = self.begin()?;
        let (open, staged) = (stage.0.0, &mut stage.1);
        (staged.number, staged.reader) = (open.number(), reader.clone());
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
        self.1.alone = alone;
    }

    /// The work let go and begun again, under the same turn.
    pub(crate) fn again(&mut self) -> Result<()> {
        self.1 = self.0.0.begin()?;
        Ok(())
    }

    /// The parts a statement or a maintenance step changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.1.work()
    }

    /// Runs one planned statement through the store whose turn this is.
    pub(crate) fn run(
        &mut self,
        plan: &Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.1.reader.clone();
        self.0
            .0
            .run(plan, text, params, &mut self.1, &reader, generation)
    }

    /// Runs `run`, host code of its store, on the work while the writer's turn is held. The work
    /// comes back with `run`'s result, whether or not it failed, so the caller can still undo it.
    pub(crate) fn bound(self, run: impl FnOnce(&InSave<'_>) -> Result<()>) -> HostRun<Self> {
        let run = super::with_bound(self.0.0, self.1, run);
        HostRun {
            write: Stage(self.0, run.write),
            result: run.result,
        }
    }

    /// Commits the work through the one commit function of the store whose turn it holds.
    /// Saves the work and its events in one transaction under the held turn.
    pub(crate) fn commit(self, kind: CommitKind<'_>) -> Result<()> {
        self.commit_delivery(kind).map_err(Refusal::into_error)
    }

    /// Commits the work as [`Self::commit`] does, answering a refusal with the write's own error
    /// kept apart from any error of cleaning up after it.
    pub(crate) fn commit_delivery(self, kind: CommitKind<'_>) -> std::result::Result<(), Refusal> {
        let Stage(held, staged) = self;
        let open = held.0;
        let (committed, _none) = open.commit_as(held, staged, Open::commit_to_store, kind, None);
        committed.map(|_| ())
    }

    /// Commits a user's statement as [`Self::commit`] does. For the DROP SINK of `dropping`, the
    /// sink's code connected to the dropped declaration and its counters are taken away under
    /// the turn once the drop is saved, so a sink declared again under the name starts
    /// disconnected and counts from nothing; the code comes back beside the result, for the
    /// statement to let go once it holds no lock.
    pub(crate) fn commit_statement(
        self,
        dropping: Option<DroppingSink<'_>>,
    ) -> (Result<()>, Detached) {
        let Stage(held, staged) = self;
        let open = held.0;
        let (committed, detached) = open.commit_as(
            held,
            staged,
            Open::commit_to_store,
            CommitKind::User,
            dropping,
        );
        (committed.map(|_| ()).map_err(Refusal::into_error), detached)
    }

    /// Commits the work and answers the bytes the folder uses and the bytes free on its disk as
    /// the commit left them. Both are measured while no reader can start.
    pub(crate) fn commit_measured(self) -> Result<Option<DiskMeasurement>> {
        let Stage(held, staged) = self;
        let open = held.0;
        let (committed, _none) = open.commit(held, staged, Open::commit_measuring_disk, None);
        committed.map_err(Refusal::into_error)
    }

    /// Lets the refused write's staged work go and, still holding the writer's turn, deletes the
    /// oldest saved events to make the room it missed, before another writer can commit or
    /// change the disk limit.
    pub(crate) fn release_and_delete_old_events(self, error: Error) -> Refusal {
        let Stage(held, staged) = self;
        let (missing_pages, _) = staged.release();
        held.0
            .delete_old_events_after_refusal(&held, missing_pages, error)
    }
}

impl Held<'_> {
    /// Deletes the oldest saved events under this turn while the disk is short of room or the
    /// log is past `EVENT_LOG_MAX`. Refuses a remaining shortage at once, without waiting for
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
    /// Storing the write's firings as rolled back failed with this.
    pub(crate) rollback: Option<Box<Error>>,
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Self {
            error,
            deleting_old_events: None,
            rollback: None,
        }
    }
}

impl Refusal {
    /// The error returned to the caller. If cleaning up after the refused write failed, that
    /// failure is returned, because the store may now be in a worse state than the write's own
    /// error suggests. Otherwise the write's own error is returned.
    pub(crate) fn into_error(self) -> Error {
        self.rollback
            .or(self.deleting_old_events)
            .map_or(self.error, |cleanup| *cleanup)
    }
}

impl std::ops::Deref for Stage<'_> {
    type Target = Staged;
    fn deref(&self) -> &Staged {
        &self.1
    }
}

impl std::ops::Deref for Draft {
    type Target = Staged;
    fn deref(&self) -> &Staged {
        &self.1
    }
}

impl Turn {
    /// Waits for the turn of `open`'s store, without the publication `Open::turn` adds.
    pub(crate) fn take(open: &Open) -> Result<Held<'_>> {
        let this = &open.committing;
        let (mut taken, mut first) = (locked(&this.0), None);
        while *taken {
            let Some((callback, schedule)) = open.triggers.firing_elsewhere() else {
                first = None;
                taken = this.1.wait(taken).unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            if schedule {
                let operation = format!("a write behind schedule {callback}");
                return Err(Error::CallbackReentry { operation });
            }
            let now = system::now_millis(&*open.clock);
            let waited = Duration::from_millis((now - *first.get_or_insert(now)).max(0) as u64);
            let Some(left) = open.callback_wait.checked_sub(waited) else {
                let waited = waited.as_millis();
                let operation = format!("a write behind callback {callback} for {waited} ms");
                return Err(Error::CallbackActive { operation });
            };
            taken = system::wait_at_most(&this.1, taken, left);
        }
        *taken = true;
        Ok(Held(open))
    }
}

impl Open {
    /// Makes a commit the newest. A commit with a catalog of its own also drops the totals of
    /// the columns it dropped.
    pub(crate) fn adopt(&self, commit: TxId, catalog: Arc<Catalog>, totals: vector::Totals) {
        let mut last = locked(&self.numbered);
        *last = (*last).max(commit.0);
        drop(last);
        let declared = !Arc::ptr_eq(&locked(&self.newest).catalog, &catalog);
        locked(&self.live).merge(totals, declared.then_some(&*catalog));
        *locked(&self.newest) = Core {
            commit,
            catalog,
            view: None,
        };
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
        let held = Turn::take(self)?;
        self.publish(&held)?;
        Ok(held)
    }

    /// Commits a user's write as [`Self::commit_as`] does.
    fn commit(
        &self,
        held: Held<'_>,
        staged: Staged,
        to_store: ToStore,
        dropping: Option<DroppingSink<'_>>,
    ) -> (
        std::result::Result<Option<DiskMeasurement>, Refusal>,
        Detached,
    ) {
        self.commit_as(held, staged, to_store, CommitKind::User, dropping)
    }

    /// Commits a write under the turn it holds, in the five steps the module doc lists, writing
    /// it to the store with `to_store`. Answers the disk `to_store` measured, if it does, and
    /// beside it the code the DROP SINK of `dropping` took away: none when `dropping` is none.
    fn commit_as(
        &self,
        held: Held<'_>,
        staged: Staged,
        to_store: ToStore,
        kind: CommitKind<'_>,
        dropping: Option<DroppingSink<'_>>,
    ) -> (
        std::result::Result<Option<DiskMeasurement>, Refusal>,
        Detached,
    ) {
        let (mut staged, overtaken) = match self.settle_rows(&held, staged) {
            Ok(settled) => settled,
            Err(refusal) => return (Err(refusal), None),
        };
        let written = self.write(&mut staged, overtaken, to_store, kind);
        locked(&self.work).rows_read += staged.changes.rows_read.get() - staged.counted;
        match written {
            Ok(written) => {
                let (finished, detached) = self.after_commit(held, staged, written, dropping);
                (finished.map_err(Refusal::from), detached)
            }
            Err(error) => (
                Err(self.delete_old_events_and_record_rollback(&held, staged, error)),
                None,
            ),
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
            Err(error) => {
                // Nothing has fired yet, so there is nothing to store as rolled back.
                self.failed(&staged.changes, staged.source, &error);
                // The write's storage transaction would hold the pages that deleting old events
                // frees, so the write is let go before any event is deleted.
                let (missing_pages, _nothing_fired) = staged.release();
                return Err(self.delete_old_events_after_refusal(held, missing_pages, error));
            }
        };
        let super::HostRun {
            write: mut staged,
            result,
        } = super::fire(self, staged);
        match result.and_then(|()| part(&mut staged)) {
            Ok(()) => Ok((staged, overtaken)),
            Err(error) => Err(self.delete_old_events_and_record_rollback(held, staged, error)),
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
    ) -> Result<Option<Written>> {
        // A PURGE that matches no row still takes what is owed.
        let purge = staged.erasing == Erasure::Purge;
        if staged.changes.is_empty() && !(purge && self.newest()?.0.any_owed()?) {
            return Ok(None);
        }
        self.check(staged, overtaken.as_ref())?;
        drop(overtaken);
        let vectors = self.stage_retention_vectors_and_erasure(staged)?;
        let StagedEvents {
            mut summary,
            saved_rows,
            tick_routes,
        } = self.stage_events(staged, kind)?;
        let StoreCommit { commit, disk } = self.write_to_store(staged, to_store)?;
        self.adopt(commit, staged.catalog.clone(), vectors.totals);
        summary.commit = commit;
        let wake = vectors.wake || saved_rows.count > 0 || tick_routes > 0;
        let event = summary;
        Ok(Some(Written { event, wake, disk }))
    }

    /// After the plug-in approves the write, checks the table rules for each changed row. If
    /// the write was rebased, its original snapshot is used to detect concurrent changes.
    fn check(&self, staged: &Staged, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog, quota) = (&staged.changes, &staged.catalog, &staged.quota);
        check_declarations(&staged.declared, catalog)?;
        self.host(|plugin| plugin.before_commit(changes, staged.source))?;
        stage::check_at_commit(changes, catalog, overtaken, quota, |each| {
            if changes.streaming() {
                stage::written(changes, catalog, quota, each)
            } else {
                changes.rows_changed().try_for_each(each)
            }
        })
    }

    /// Stages what the rows imply. A write that declared something stamps the retention
    /// of what it declared, in a catalog of its own. Then the commit takes its number and the
    /// vector passes run. A `DROP TABLE` erases the table's saved row events. A `PURGE` also
    /// cuts off older readers, erases the vectors and the saved row events of the keys it took,
    /// and marks the commit to publish. Returns the vector passes' totals.
    fn stage_retention_vectors_and_erasure(
        &self,
        staged: &mut Staged,
    ) -> Result<vector::Committed> {
        let (changes, quota) = (&mut staged.changes, &staged.quota);
        let catalog = &mut staged.catalog;
        if staged.kind == Staging::Schema {
            if Arc::get_mut(catalog).is_none() {
                *catalog = Arc::new(catalog.next(quota)?);
            }
            let own = Arc::get_mut(catalog).expect("the transaction's own catalog");
            let plans = staged.declared.iter().map(|declaration| &declaration.plan);
            own.stamp_retention(plans, changes, self.now_seconds(), quota)?;
        }
        changes.set_number(staged.number);
        self.passes(changes, catalog, quota, &mut staged.passes)?;
        let vectors = staged.passes.take().expect("the passes just run");
        for table in changes.dropped_tables() {
            crate::events::erase_table(changes, table, quota)?;
        }
        if staged.erasing != Erasure::Purge {
            return Ok(vectors);
        }
        changes.purging = true;
        self.store.cut_off(None)?;
        vector::erase(changes, catalog, quota)?;
        crate::events::erase_taken(changes, quota)?;
        changes.mark_publication(true)?;
        Ok(vectors)
    }

    /// Stages the commit's events. One summary of what the commit changed serves its
    /// own event and its notice to subscribers. The audit records of its firings go in too.
    /// The commit saves its statements, then the rows its routes select, unless it is a
    /// `PURGE`, then a schedule's tick, then its summary, and the oldest saved events past
    /// `EVENT_LOG_MAX` are deleted. A bookkeeping commit saves nothing unless a route selects its
    /// rows; then it saves them and a summary in the name of `system`. A setting's commit is
    /// held to the memory of one setting, so it deletes one batch of old events at most.
    fn stage_events(&self, staged: &mut Staged, kind: CommitKind<'_>) -> Result<StagedEvents> {
        let changes = &mut staged.changes;
        let event = crate::events::summary(changes, &staged.catalog, staged.source)?;
        let at = crate::system::now_millis(&*self.clock);
        crate::events::write_audit(changes, &staged.audit, at)?;
        let commit = Commit::new(changes.commit_number(), at, kind.principal(&staged.reader));
        let policy = EventPolicy::of(kind, staged.erasing);
        if policy.statements {
            let declared = staged
                .declared
                .iter()
                .filter(|declaration| declaration.effect != CatalogEffect::Unchanged);
            let declared = declared.map(|declaration| crate::events::RanDeclaration {
                plan: &declaration.plan,
                statement: &declaration.text,
                replaced: declaration.effect == CatalogEffect::Replaced,
            });
            crate::events::save_statements(changes, commit, declared)?;
        }
        let saved_rows = match policy.rows {
            false => crate::events::SavedRows { count: 0 },
            true => crate::events::save_rows(changes, commit, &staged.catalog, &staged.quota)?,
        };
        let tick_routes = match kind {
            CommitKind::ScheduleDue { schedule } => {
                let (catalog, quota) = (&staged.catalog, &staged.quota);
                crate::events::save_schedule_due(changes, commit, catalog, schedule, quota)?
            }
            _ => 0,
        };
        if !policy.saves_summary(saved_rows.count) {
            return Ok(StagedEvents {
                summary: event,
                saved_rows,
                tick_routes,
            });
        }
        crate::events::save_summary(changes, commit, &event)?;
        let setting =
            (0..crate::settings::SETTINGS.len()).any(|at| changes.changed_setting(at).is_some());
        let cap = match setting {
            true => DeleteCap::Events(DELETE_BATCH_KEYS),
            false => DeleteCap::Unlimited,
        };
        changes.stage_old_events_deletion(EVENT_LOG_MAX, cap, None)?;
        Ok(StagedEvents {
            summary: event,
            saved_rows,
            tick_routes,
        })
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
        let commit = self.store.commit(changes)?;
        let used_bytes = self.store.room_atomic().unwrap_or(before);
        drop(gate);
        let free_bytes = free.saturating_sub(used_bytes.saturating_sub(before));
        let disk = DiskMeasurement {
            used_bytes,
            free_bytes,
        };
        Ok(StoreCommit {
            commit,
            disk: Some(disk),
        })
    }

    /// Finishes a commit once it is written to `data`:
    ///
    /// 1. A `PURGE` publishes the moment it erased to.
    /// 2. A DROP SINK takes away the sink's code and counters, so a sink declared again under
    ///    its name starts disconnected and counts from nothing. The code is handed back.
    /// 3. The turn is let go.
    /// 4. The plug-in and subscribers hear of the commit, and maintenance or delivery is woken
    ///    when there is work for it.
    /// 5. The commit's own memory is given back.
    /// 6. If the commit raised the disk limit, the saved events past their size limit are
    ///    deleted, the oldest first. Only events saved before the raise are deleted.
    ///
    /// By the time those events are deleted, the raised disk limit is committed. It stays
    /// committed if the deletion fails. The failure is returned to the caller. The next write
    /// deletes those events before it goes in, as it does after a crash
    /// (`writing_turn_with_room` and `set`).
    fn after_commit(
        &self,
        held: Held<'_>,
        staged: Staged,
        written: Option<Written>,
        dropping: Option<DroppingSink<'_>>,
    ) -> (Result<Option<DiskMeasurement>>, Detached) {
        let purged = written.is_some() && staged.erasing == Erasure::Purge;
        let published = if purged {
            self.publish(&held).map(drop)
        } else {
            Ok(())
        };
        let detached = match (&written, dropping) {
            (Some(_), Some((name, dropped))) => self.deliveries.forget(name, dropped),
            _ => None,
        };
        drop(held);
        let raised = written.is_some() && staged.raise.is_some();
        let drain = raised.then(|| staged.changes.first().commit());
        let reply = written.as_ref().and_then(|written| written.disk);
        if let Some(Written { event, wake, .. }) = written {
            self.confirmed(&staged.changes, staged.source, event);
            if wake {
                self.signal.wake();
            }
        }
        drop(staged);
        let drained = match drain {
            Some(last) => {
                (self.turn()).and_then(|held| self.delete_old_events_over_cap(&held, Some(last)))
            }
            None => Ok(()),
        };
        (published.and(drained).map(|()| reply), detached)
    }

    /// Answers a refused write. The plug-in hears of the failure. Then the write is let go,
    /// its storage transaction and its memory with it, the oldest saved events are deleted when
    /// that makes room for it to run again, and the firings it made are stored as rolled back
    /// in a commit of their own.
    fn delete_old_events_and_record_rollback(
        &self,
        held: &Held<'_>,
        staged: Staged,
        error: Error,
    ) -> Refusal {
        self.failed(&staged.changes, staged.source, &error);
        // The write's storage transaction would hold the pages that deleting old events frees,
        // so the write is let go before any event is deleted.
        let (missing_pages, audit) = staged.release();
        let mut refusal = self.delete_old_events_after_refusal(held, missing_pages, error);
        // The firings are stored as rolled back before any refusal returns, with the error the
        // caller would otherwise see.
        let reason = refusal
            .deleting_old_events
            .as_deref()
            .unwrap_or(&refusal.error);
        refusal.rollback = self.rolled_back(held, audit, reason).err().map(Box::new);
        refusal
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
            rollback: None,
        }
    }

    /// Stores a refused write's firings as rolled back, in a commit of their own, under the turn
    /// the write still holds and before its refusal is returned. If that commit is refused in
    /// turn, the caller gets that refusal.
    fn rolled_back(&self, _held: &Held<'_>, mut audit: AuditQueue, error: &Error) -> Result<()> {
        if !audit.0.0.is_empty() {
            crate::events::rolled_back(&mut audit, error)?;
            let (view, catalog) = self.newest()?;
            let mut changes = ChangeSet::new(view, &self.quota)?;
            // Written through, a long write's firings leave in parts as the set fills.
            self.store.through(&mut changes);
            changes.set_number(self.number());
            crate::events::write_audit(
                &mut changes,
                &audit,
                crate::system::now_millis(&*self.clock),
            )?;
            let after = self.store.commit(&mut changes)?;
            self.adopt(after, catalog, vector::Totals::default());
        }
        Ok(())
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
        let live = locked(&self.live);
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
    wake: bool,
    disk: Option<DiskMeasurement>,
}

/// Refuses `declared`, a write's declarations, when `catalog`, the catalog they make together,
/// refuses one: a write that replaced two things that depend on each other is judged as a
/// whole.
pub(super) fn check_declarations(declared: &[Declaration], catalog: &Catalog) -> Result<()> {
    for declaration in declared {
        schema::check_declared(&declaration.plan, catalog)?;
    }
    Ok(())
}

/// How a commit's changes go to the store: `Open::commit_to_store`, or
/// `Open::commit_measuring_disk` when the disk it leaves is asked for.
type ToStore = fn(&Open, &mut ChangeSet) -> Result<StoreCommit>;

/// A commit written to the store, and the disk measured around it when that was asked for.
struct StoreCommit {
    commit: TxId,
    disk: Option<DiskMeasurement>,
}

/// Which events a commit saves. A bookkeeping commit saves no statements, and a summary only
/// when a route selected its rows; a `PURGE` saves no row events.
struct EventPolicy {
    statements: bool,
    rows: bool,
    summary_without_rows: bool,
}

impl EventPolicy {
    fn of(kind: CommitKind<'_>, erasing: Erasure) -> Self {
        let bookkeeping = kind == CommitKind::Bookkeeping;
        Self {
            statements: !bookkeeping,
            rows: erasing != Erasure::Purge,
            summary_without_rows: !bookkeeping,
        }
    }

    fn saves_summary(&self, saved_rows: u64) -> bool {
        self.summary_without_rows || saved_rows > 0
    }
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
