//! The one writer turn, commit and publication.
use super::*;
use crate::events::AuditQueue;
use crate::settings::{DiskLimit, MemoryLimit};

pub(crate) struct Turn(pub(crate) Mutex<bool>, pub(crate) std::sync::Condvar);
/// The turn of one open store. Work is committed only as a [`Stage`] made from the turn, which
/// carries it: a turn of one store never commits the work of another.
pub(crate) struct Held<'a>(&'a Open);
impl Drop for Held<'_> {
    fn drop(&mut self) {
        *locked(&self.0.committing.0) = false;
        self.0.committing.1.notify_one();
    }
}
/// Work staged under the turn it holds, to be committed by that turn alone. It lends its parts,
/// never the work whole.
pub(crate) struct Stage<'a>(pub(super) Held<'a>, pub(super) Staged);
/// An open transaction's work, numbered when it began, the store that began it, which alone
/// commits it, and the count of open transactions it holds until it is dropped; held by no
/// turn until then. It lends its parts, never the work whole. Its calls are made through a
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
        let held = open.writing_turn()?;
        open.commit(held, staged)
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
type Text<'t> = (&'t str, Reservation, Option<Arc<str>>);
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

    /// The work handed to host code of its store, `run`, and taken back under the turn.
    pub(crate) fn bound(self, run: impl FnOnce(&InSave<'_>) -> Result<()>) -> (Self, Result<()>) {
        let (staged, result) = super::with_bound(self.0.0, self.1, run);
        (Stage(self.0, staged), result)
    }

    /// Commits the work through the one commit function of the store whose turn it holds.
    pub(crate) fn commit(self) -> Result<()> {
        let Stage(held, staged) = self;
        held.0.commit(held, staged)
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
    /// Makes a commit the newest; one with a catalog of its own drops its dropped columns' totals.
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

    fn publish(&self, _held: &Held<'_>) -> Result<TxId> {
        let (cutoff, catalog) = self.newest()?;
        if !cutoff.publication_owed()? {
            return Ok(cutoff.commit());
        }
        self.store.cut_off(Some(&cutoff))?;
        let mut empty = ChangeSet::new(cutoff, &self.budget)?;
        empty.mark_publication(false)?;
        let after = self.store.commit(&mut empty)?;
        self.adopt(after, catalog, vector::Totals::default());
        Ok(after)
    }

    pub(crate) fn turn(&self) -> Result<Held<'_>> {
        let held = Turn::take(self)?;
        self.publish(&held)?;
        Ok(held)
    }

    fn commit(&self, held: Held<'_>, mut staged: Staged) -> Result<()> {
        let source = staged.source;
        // A set written through ends its part before its triggers read its notes, and again
        // after, so that the rows the callbacks wrote leave theirs before the rules are checked.
        let part = |staged: &mut Staged| {
            let (changes, passes) = (&mut staged.changes, &mut staged.passes);
            self.part(changes, &staged.catalog, &staged.budget, passes)
        };
        let overtaken = self
            .rebase(&mut staged)
            .and_then(|overtaken| part(&mut staged).map(|()| overtaken))
            .inspect_err(|error| self.failed(&staged.changes, source, error))?;
        let (mut staged, fired) = super::fire(self, staged);
        if let Err(error) = fired.and_then(|()| part(&mut staged)) {
            self.failed(&staged.changes, source, &error);
            // The rest of the write goes first, its storage transaction and memory with it.
            let audit = { staged }.audit;
            return Err(self.rolled_back(&held, audit, error)?);
        }
        let Staged {
            audit,
            budget,
            mut changes,
            mut catalog,
            declared,
            kind,
            number,
            erasing,
            mut passes,
            counted,
            ..
        } = staged;
        let before = (self.budget.limit(), *locked(&self.disk));
        let result = (|| {
            // A PURGE that matches no row still takes what is owed.
            let purge = erasing == Erasure::Purge;
            if changes.is_empty() && !(purge && self.newest()?.0.any_owed()?) {
                return Ok(None);
            }
            self.host(|plugin| plugin.pre_commit(&changes, source))?;
            stage::check_at_commit(&changes, &catalog, overtaken.as_ref(), &budget, |each| {
                if changes.streaming() {
                    stage::written(&changes, &catalog, &budget, each)
                } else {
                    changes.rows_changed().try_for_each(each)
                }
            })?;
            let now =
                (system::now_millis(&*self.clock) / 1000).clamp(0, i64::from(u32::MAX)) as u32;
            if kind == Staging::Schema {
                if Arc::get_mut(&mut catalog).is_none() {
                    catalog = Arc::new(catalog.next(&budget)?);
                }
                let own = Arc::get_mut(&mut catalog).expect("the transaction's own catalog");
                let plans = declared.iter().map(|(plan, ..)| plan);
                own.stamp_retention(plans, &mut changes, now, &budget)?;
            }
            changes.set_number(number);
            self.passes(&mut changes, &catalog, &budget, &mut passes)?;
            let vectors = passes.take().unwrap();
            let deliveries = erasing != Erasure::Purge
                && crate::events::prepare(&mut changes, &catalog, &budget)?;
            if erasing == Erasure::Purge {
                changes.purging = true;
                self.store.cut_off(None)?;
                vector::erase(&mut changes, &catalog, &budget)?;
                crate::events::erase(&mut changes, &budget)?;
                changes.mark_publication(true)?;
            }
            let mut event = self.summary(&mut changes, &catalog, source);
            let limits = Limits(self, before);
            if let Some(n) = changes.changed_setting(MemoryLimit as usize) {
                self.budget
                    .set_limit(crate::settings::applied(MemoryLimit, n, memory_floor()))?;
            }
            // A lower disk limit holds for the commit that records it: setting it never grows the
            // file past it
            let lower = changes
                .changed_setting(DiskLimit as usize)
                .and_then(|n| crate::settings::applied(DiskLimit, n, 0));
            if let Some(n) = lower.filter(|n| before.1.is_none_or(|b| *n < b)) {
                self.store.disk_limit(Some(n));
            }
            crate::events::write_audit(
                &mut changes,
                &audit,
                crate::system::now_millis(&*self.clock),
            )?;
            let commit = self.store.commit(&mut changes)?;
            std::mem::forget(limits);
            if let Some(n) = changes.changed_setting(DiskLimit as usize) {
                self.store
                    .disk_limit(crate::settings::applied(DiskLimit, n, 0));
                *locked(&self.disk) = crate::settings::applied(DiskLimit, n, 0);
            }
            self.adopt(commit, catalog, vectors.totals);
            if let Some(event) = &mut event {
                event.lsn = commit;
            }
            Ok(Some((event, vectors.wake || deliveries)))
        })();
        locked(&self.work).rows_read += changes.rows_read.get() - counted;
        let event = match result {
            Ok(event) => event,
            Err(error) => {
                self.failed(&changes, source, &error);
                drop((changes, passes, declared));
                return Err(self.rolled_back(&held, audit, error)?);
            }
        };
        let tail = if event.is_some() && erasing == Erasure::Purge {
            self.publish(&held).map(|_| ())
        } else {
            Ok(())
        };
        drop(held);
        if let Some((event, wake)) = event {
            self.confirmed(&changes, source, event);
            if wake {
                self.signal.wake();
            }
        }
        tail
    }

    /// Stores a refused write's firings, rolled back, in a commit of their own under the turn
    /// it still holds, before its refusal returns; a refusal of that commit is the caller's.
    fn rolled_back(&self, _held: &Held<'_>, mut audit: AuditQueue, error: Error) -> Result<Error> {
        if !audit.0.0.is_empty() {
            crate::events::rolled_back(&mut audit, &error)?;
            let (view, catalog) = self.newest()?;
            let mut changes = ChangeSet::new(view, &self.budget)?;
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
        Ok(error)
    }

    /// Ends a part of a change set written through: the passes run over the rows it staged,
    /// then the rows are written, each leaving its note. A set with no row staged ends none.
    pub(crate) fn part(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        budget: &Budget,
        passes: &mut Option<vector::Committed>,
    ) -> Result<()> {
        if !changes.streaming() || changes.rows_changed().next().is_none() {
            return Ok(());
        }
        self.passes(changes, catalog, budget, passes)?;
        changes.put_part(true)
    }

    /// The same derived passes run at the end of each part and once at finish.
    pub(crate) fn passes(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        budget: &Budget,
        state: &mut Option<vector::Committed>,
    ) -> Result<()> {
        let now = (system::now_millis(&*self.clock) / 1000).clamp(0, i64::from(u32::MAX)) as u32;
        stage::stage_retention(changes, catalog, now, budget)?;
        let live = locked(&self.live);
        // A later part of the transaction counts on from the totals of its earlier parts.
        let (earlier, wake) = state.take().map_or((None, false), |v| {
            let mut totals = live.clone();
            totals.merge(v.totals, None);
            (Some(totals), v.wake)
        });
        let mut vectors =
            vector::track_unindexed(changes, catalog, budget, earlier.as_ref().unwrap_or(&live))?;
        if let Some(mut earlier) = earlier {
            earlier.merge(std::mem::take(&mut vectors.totals), None);
            vectors.totals = earlier;
        }
        vectors.wake |= wake;
        *state = Some(vectors);
        Ok(())
    }
}

/// The memory and disk limits a commit began with, put back when it ends, by a panic too,
/// before its storage commit has stored the ones it records.
struct Limits<'a>(&'a Open, (Option<u64>, Option<u64>));

impl Drop for Limits<'_> {
    fn drop(&mut self) {
        let (open, (memory, disk)) = (self.0, self.1);
        open.budget.restore_limit(memory);
        open.store.disk_limit(disk);
        *locked(&open.disk) = disk;
    }
}
