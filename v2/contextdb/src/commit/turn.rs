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
//! 4. Stage the commit's events: its summary, its audit records, its saved events, and the
//!    retirement of older events that make way for them.
//! 5. Write it all to `data` in one storage commit and publish the new moment. Then let go of
//!    the turn, and only after that tell the plug-in and subscribers.
//!
//! When any step is refused, the write is let go first, and the oldest saved events may make
//! room for it to run again (see `disk_control.rs`). Firings it had already made are stored as
//! rolled back.
//!
//! Who the commit is for decides whether it saves events and whose name they carry. The file
//! ends with the pieces a commit uses: ending a part of a long write, the derived passes, and a
//! disk limit raised for the commit that saves it.

use super::*;
use crate::events::AuditQueue;
use crate::settings::DiskLimit;
use crate::store::{EVENT_LOG_MAX, RETIRE_BATCH_KEYS};
use crate::types::Principal;
use crate::types::event::{Commit, PrincipalRef};

/// The writer's turn of one store: whether a write holds it, and the signal a waiting write
/// wakes on.
pub(crate) struct Turn(pub(crate) Mutex<bool>, pub(crate) std::sync::Condvar);

/// Who a commit is for, which decides whether it saves events and whose name they carry.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitKind {
    /// A handle's statement, transaction or callback. Its events carry the handle's
    /// principal, or `Host` when the handle names no one.
    User,
    /// Rows the engine wrote on its own, such as a schedule's callback. Its events carry the
    /// `system` principal.
    Engine,
    /// The engine's own bookkeeping, such as moving a schedule's due time. It saves no events.
    Bookkeeping,
}

impl CommitKind {
    /// Who the commit's events say made it: the handle's principal, borrowed, for a user's
    /// commit (the host for a handle that names no one), and the engine for its own.
    fn principal(self, reader: &query::Reader) -> PrincipalRef<'_> {
        match self {
            Self::User => {
                (reader.principal.as_deref()).map_or(PrincipalRef::HOST, Principal::as_deref)
            }
            Self::Engine | Self::Bookkeeping => PrincipalRef::SYSTEM,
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
        // An empty transaction still checks its row guards under the turn, without triggering
        // event retirement as a writing turn would.
        let held = if staged.changes.is_empty() && staged.erasing != Erasure::Purge {
            open.turn()?
        } else {
            open.writing_turn()?
        };
        open.commit(held, staged, false, CommitKind::User)
            .map(|_| ())
    }

    /// The parts a statement changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.1.work()
    }

    /// Runs one planned statement in the transaction, through the store that began it.
    pub(crate) fn run(
        &mut self,
        plan: Plan,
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
        plan: Plan,
        text: Text<'_>,
        params: &Params,
        generation: u64,
    ) -> Result<QueryResult> {
        let reader = self.1.reader.clone();
        self.0
            .0
            .run(plan, text, params, &mut self.1, &reader, generation)
    }

    /// Hands the work to `run`, host code of its store, and takes it back under the turn.
    pub(crate) fn bound(self, run: impl FnOnce(&InSave<'_>) -> Result<()>) -> (Self, Result<()>) {
        let (staged, result) = super::with_bound(self.0.0, self.1, run);
        (Stage(self.0, staged), result)
    }

    /// Commits the work through the one commit function of the store whose turn it holds.
    pub(crate) fn commit(self, kind: CommitKind) -> Result<()> {
        let Stage(held, staged) = self;
        held.0.commit(held, staged, false, kind).map(|_| ())
    }

    /// Commits the work and answers the bytes the folder uses and the bytes free on its disk as
    /// the commit left them. Both are measured while no reader can start.
    pub(crate) fn commit_measured(self) -> Result<Option<(u64, u64)>> {
        let Stage(held, staged) = self;
        held.0.commit(held, staged, true, CommitKind::User)
    }

    /// Releases the failed staged work while keeping the writer turn so event reclamation runs
    /// before another writer can commit or change the disk limit.
    pub(crate) fn reclaim_refusal(self, error: Error) -> Result<Error> {
        let Stage(held, staged) = self;
        let (missing_pages, _) = staged.release();
        held.0.reclaim_after_refusal(&held, missing_pages, error)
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
            let Some((callback, schedule)) = open.triggers.running_elsewhere() else {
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

    /// Commits nothing but the publication of the newest moment, when one is owed: a `PURGE`
    /// owes one, so that no reader is left on a moment it erased.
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

    /// Takes the writer's turn and publishes the newest moment if that is owed.
    pub(crate) fn turn(&self) -> Result<Held<'_>> {
        let held = Turn::take(self)?;
        self.publish(&held)?;
        Ok(held)
    }

    /// Commits a write under the turn it holds, in the five steps the module doc lists. Answers
    /// the disk measured around the commit when `measure_disk` asks for it.
    fn commit(
        &self,
        held: Held<'_>,
        staged: Staged,
        measure_disk: bool,
        kind: CommitKind,
    ) -> Result<Option<(u64, u64)>> {
        let (mut staged, overtaken) = self.settle_rows(&held, staged)?;
        let written = self.write(&mut staged, overtaken, measure_disk, kind);
        locked(&self.work).rows_read += staged.changes.rows_read.get() - staged.counted;
        match written {
            Ok(written) => self.after_commit(held, staged, written),
            Err(error) => Err(self.refused(&held, staged, error)?),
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
    /// Answers the write and the moment that overtook it, if any.
    fn settle_rows(&self, held: &Held<'_>, mut staged: Staged) -> Result<(Staged, Option<View>)> {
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
                // The write's storage transaction would hold the pages that retired events
                // free, so the write is let go before any event retires.
                let (missing_pages, _nothing_fired) = staged.release();
                return Err(self.reclaim_after_refusal(held, missing_pages, error)?);
            }
        };
        let (mut staged, fired) = super::fire(self, staged);
        match fired.and_then(|()| part(&mut staged)) {
            Ok(()) => Ok((staged, overtaken)),
            Err(error) => Err(self.refused(held, staged, error)?),
        }
    }

    /// Steps 2 to 5: checks the write, stages what it implies and its events, and writes it all
    /// to `data` in one commit. Answers what the commit hands on, or nothing when there was
    /// nothing to write.
    fn write(
        &self,
        staged: &mut Staged,
        overtaken: Option<View>,
        measure_disk: bool,
        kind: CommitKind,
    ) -> Result<Option<Written>> {
        // A PURGE that matches no row still takes what is owed.
        let purge = staged.erasing == Erasure::Purge;
        if staged.changes.is_empty() && !(purge && self.newest()?.0.any_owed()?) {
            return Ok(None);
        }
        self.check(staged, overtaken.as_ref())?;
        drop(overtaken);
        let (vectors, deliveries) = self.stage_implied(staged)?;
        let mut event = self.stage_events(staged, kind)?;
        let (commit, reply) = self.write_to_store(staged, measure_disk)?;
        self.adopt(commit, staged.catalog.clone(), vectors.totals);
        event.lsn = commit;
        let wake = vectors.wake || deliveries;
        Ok(Some(Written { event, wake, reply }))
    }

    /// Checks the write: the plug-in's check, then the table rules over every row it changed,
    /// against the moment that overtook it if one did.
    fn check(&self, staged: &Staged, overtaken: Option<&View>) -> Result<()> {
        let (changes, catalog, quota) = (&staged.changes, &staged.catalog, &staged.quota);
        self.host(|plugin| plugin.pre_commit(changes, staged.source))?;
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
    /// vector passes run. A `PURGE` erases what it purges and owes a publication; any other
    /// write prepares the deliveries of its routes. Answers the passes' totals and whether a
    /// delivery waits.
    fn stage_implied(&self, staged: &mut Staged) -> Result<(vector::Committed, bool)> {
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
        if staged.erasing != Erasure::Purge {
            let deliveries = crate::events::prepare(changes, catalog, quota)?;
            return Ok((vectors, deliveries));
        }
        changes.purging = true;
        self.store.cut_off(None)?;
        vector::erase(changes, catalog, quota)?;
        crate::events::erase(changes, quota)?;
        changes.mark_publication(true)?;
        Ok((vectors, false))
    }

    /// Stages the commit's events. One summary of what the commit changed serves its
    /// own event and its notice to subscribers. The audit records of its firings go in too.
    /// Unless the commit is bookkeeping, it saves its events, and older events make way for
    /// them. A setting's commit is held to the memory of one setting, so it retires one batch
    /// at most.
    fn stage_events(&self, staged: &mut Staged, kind: CommitKind) -> Result<CommitEvent> {
        let changes = &mut staged.changes;
        let event = crate::events::summary(changes, &staged.catalog, staged.source)?;
        let at = crate::system::now_millis(&*self.clock);
        crate::events::write_audit(changes, &staged.audit, at)?;
        if kind == CommitKind::Bookkeeping {
            return Ok(event);
        }
        let commit = Commit::new(changes.commit_number(), at, kind.principal(&staged.reader));
        let declared = staged
            .declared
            .iter()
            .filter(|declaration| declaration.changed);
        let declared = declared.map(|declaration| (&declaration.plan, &*declaration.text));
        crate::events::save(changes, commit, &event, declared)?;
        let setting =
            (0..crate::settings::SETTINGS.len()).any(|at| changes.changed_setting(at).is_some());
        let keys = if setting { RETIRE_BATCH_KEYS } else { u64::MAX };
        changes.stage_event_retirement(EVENT_LOG_MAX, keys, None)?;
        Ok(event)
    }

    /// Writes the commit to `data`, with the limits it changes in force around it, and
    /// puts them in force for good once it is written.
    ///
    /// A raised disk limit is in force for this writer during its own commit, so a store that is
    /// full at the saved limit can still save the raise. Other programs see it only once it is
    /// saved. If even the raised limit leaves no room, the refusal says so, and no saved event
    /// is retired just to raise the limit. A lower memory limit holds the memory in use while
    /// it commits. When `measure_disk` asks, the folder's bytes and the disk's free bytes are
    /// measured around the commit, while no reader can start. Answers the commit and that
    /// measure.
    fn write_to_store(
        &self,
        staged: &mut Staged,
        measure_disk: bool,
    ) -> Result<(TxId, Option<(u64, u64)>)> {
        let changes = &mut staged.changes;
        let disk_limit = changes
            .changed_setting(DiskLimit as usize)
            .map(crate::settings::disk_ceiling);
        let raised = staged.raise.map(|next| Raised::new(&self.store, next));
        let _lowering = staged
            .memory_limit
            .map(|next| self.quota.lowering(next))
            .transpose()?;
        let base = changes.base();
        let measured = match measure_disk {
            true => {
                let (used, gate) = match self.store.reconcile_room()? {
                    Some((used, gate)) => (used, Some(gate)),
                    None => (base.folder_bytes()?, None),
                };
                Some((used, base.free_bytes()?, gate))
            }
            false => None,
        };
        let commit = self.store.commit(changes).map_err(|mut error| {
            if let (Some(_), Error::DiskLimitExceeded { hint, .. }) = (&raised, &mut error) {
                *hint = RAISE_REFUSED;
            }
            error
        })?;
        let reply = measured.map(|(before, free, gate)| {
            let used = self.store.room_atomic().unwrap_or(before);
            drop(gate);
            (used, free.saturating_sub(used.saturating_sub(before)))
        });
        if let Some(next) = staged.memory_limit {
            self.memory_limit_after_commit(next);
        }
        if let Some(next) = disk_limit {
            self.disk_limit_after_commit(next);
        }
        Ok((commit, reply))
    }

    /// Finishes a commit once it is written to `data`:
    ///
    /// 1. A `PURGE` publishes the moment it erased to.
    /// 2. The turn is let go.
    /// 3. The plug-in and subscribers hear of the commit, and maintenance or delivery is woken
    ///    when there is work for it.
    /// 4. The commit's own memory is given back.
    /// 5. If the commit raised the disk limit, the saved events past their size limit are
    ///    retired, the oldest first. Only events saved before the raise are retired.
    ///
    /// By the time the events retire, the raised disk limit is committed. It stays committed if
    /// the retirement fails. The failure is returned to the caller. The next write retires
    /// those events before it goes in, as it does after a crash (`writing_turn` and `set`).
    fn after_commit(
        &self,
        held: Held<'_>,
        staged: Staged,
        written: Option<Written>,
    ) -> Result<Option<(u64, u64)>> {
        let purged = written.is_some() && staged.erasing == Erasure::Purge;
        let published = if purged {
            self.publish(&held).map(drop)
        } else {
            Ok(())
        };
        drop(held);
        let raised = written.is_some() && staged.raise.is_some();
        let drain = raised.then(|| staged.changes.first().commit());
        let reply = written.as_ref().and_then(|written| written.reply);
        if let Some(Written { event, wake, .. }) = written {
            self.confirmed(&staged.changes, staged.source, event);
            if wake {
                self.signal.wake();
            }
        }
        drop(staged);
        let drained = match drain {
            Some(last) => self.drain_events_to_cap(&self.turn()?, Some(last)),
            None => Ok(()),
        };
        published.and(drained).map(|()| reply)
    }

    /// Answers a refused write. The plug-in hears of the failure. Then the write is let go,
    /// its storage transaction and its memory with it, so that the oldest saved events can
    /// make room for it to run again, and the firings it made are stored as rolled back.
    fn refused(&self, held: &Held<'_>, staged: Staged, error: Error) -> Result<Error> {
        self.failed(&staged.changes, staged.source, &error);
        // The write's storage transaction would hold the pages that retired events free, so
        // the write is let go before any event retires.
        let (missing_pages, audit) = staged.release();
        match self.reclaim_after_refusal(held, missing_pages, error) {
            Ok(error) => {
                self.rolled_back(held, audit, &error)?;
                Ok(error)
            }
            Err(reclaim_error) => {
                // Storage has already failed; the reclaim's error is the one the user needs, so
                // a failure to record the rolled-back firings is dropped.
                let _ = self.rolled_back(held, audit, &reclaim_error);
                Err(reclaim_error)
            }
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
    reply: Option<(u64, u64)>,
}

/// The hint of a raised disk limit refused for room. The commit that saves the raise does not
/// fit even under the higher limit, and no saved event is retired to make it fit.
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
