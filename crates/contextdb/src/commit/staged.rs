//! What a transaction has staged, and the ways to begin one.

use super::*;

/// What one transaction has staged.
pub(crate) struct Staged {
    pub(crate) kind: Staging,
    pub(crate) erasing: Erasure,
    pub(crate) passes: Option<vector::Committed>,
    pub(crate) quota: Quota,
    pub(crate) reader: query::Reader,
    pub(crate) changes: ChangeSet,
    /// The tables as the transaction sees them: those of the moment it began at and those it
    /// has declared since.
    pub(crate) catalog: Arc<Catalog>,
    /// The declarations it ran, in order, for a commit that has to run them again.
    pub(crate) declared: Vec<Declaration>,
    /// The vector partitions its statements have made and emptied, for the limit a statement
    /// is refused by. The commit function does not read it: it counts again.
    pub(crate) partitions: Tally,
    /// The transaction's number; zero for one that runs no statement of a host.
    pub(crate) number: TxId,
    pub(crate) source: CommitSource,
    /// The plug-in already approved these definitions before any saved event was deleted.
    pub(super) plug_in_approved: bool,
    /// How much of `changes.rows_read` the handle's total work already has.
    pub(crate) counted: u64,
    /// The memory limit a `SET MEMORY_LIMIT` resolved and checked, put in force once committed.
    pub(crate) memory_limit: Option<Ceiling>,
    /// The higher disk limit a `SET DISK_LIMIT` raises to, in force for its own commit.
    pub(crate) raised_disk_limit: Option<Ceiling>,
    /// Set only for a statement run alone with delivery held, the one place a statement that
    /// [`crate::sql::Plan::runs_alone`] names may run.
    pub(crate) alone: bool,
}

/// What a transaction's statements have staged so far: nothing yet, declarations (even ones
/// that changed no record), or rows. A row statement that changed nothing leaves it as it was.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Staging {
    Empty,
    Schema,
    Rows,
}

/// The removal a transaction stages: none, a DELETE, or a PURGE, which removes the dropped
/// records that are left even when it matches no row.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Erasure {
    Normal,
    Delete,
    Purge,
}

/// One declaration a transaction ran. It is kept so that a commit another commit overtook can
/// run it again over the newest catalog, and so that the commit can save its event.
pub(crate) struct Declaration {
    pub(crate) plan: Plan,
    /// The statement's text, which its saved event keeps.
    pub(crate) text: Box<str>,
    /// The memory parsing the statement took, held while the declaration is kept.
    pub(crate) _parsing: Lease,
    /// The time the declaration read, read again when it runs again.
    pub(crate) now: i64,
    /// What its last run did to the catalog. One that changed nothing, such as `CREATE TABLE
    /// IF NOT EXISTS` on a table that exists, saves no event.
    pub(crate) effect: CatalogEffect,
    /// A replaced callback, kept here until the commit lock has been released.
    pub(crate) detached: Detached,
}

/// What one run of a declaration did to the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CatalogEffect {
    /// Nothing: it stages no schema record and saves no event.
    Unchanged,
    /// It changed the catalog without taking the place of a declaration of its kind and name.
    Changed,
    /// It took the place of a declaration of its kind and name.
    Replaced,
}

/// Code disconnected by a drop or a change of sink kind. Release it outside the locks,
/// since a destructor of something it holds may run another statement.
pub(crate) type Detached = Option<Arc<crate::events::ConnectedSink>>;

/// The work of a transaction. A program's own handle counts it until commit or drop.
pub(crate) struct OpenTransaction {
    pub(crate) staged: Staged,
    pub(super) _counted: Option<Arc<()>>,
    pub(super) next: Option<schema::NextDue>,
}

impl std::ops::Deref for OpenTransaction {
    type Target = Staged;

    fn deref(&self) -> &Staged {
        &self.staged
    }
}

impl OpenTransaction {
    /// The parts a statement changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.staged.work()
    }
}

/// Work staged under the commit lock, to be committed under that lock alone. It lends out its
/// parts, never the work as a whole. The work comes first: its snapshot is let go before the lock.
pub(crate) struct StagedUnderLock<'a> {
    pub(super) staged: Staged,
    pub(super) guard: Guard<'a>,
}

impl std::ops::Deref for StagedUnderLock<'_> {
    type Target = Staged;

    fn deref(&self) -> &Staged {
        &self.staged
    }
}

impl StagedUnderLock<'_> {
    /// Marks the work as a statement run alone with delivery held.
    pub(crate) fn alone(&mut self, alone: bool) {
        self.staged.alone = alone;
    }

    /// The parts a statement or a maintenance step changes.
    pub(crate) fn work(&mut self) -> Work<'_> {
        self.staged.work()
    }
}

impl OpenStore {
    pub(crate) fn transaction_stage(
        &self,
        reader: &query::Reader,
        count: bool,
    ) -> Result<OpenTransaction> {
        let mut staged = self.begin()?;
        staged.number = self.next_transaction_number(staged.changes.base())?;
        staged.source = CommitSource::User;
        staged.reader = reader.clone();
        Ok(OpenTransaction {
            staged,
            _counted: count.then(|| self.transactions.clone()),
            next: None,
        })
    }
}

impl<'a> Guard<'a> {
    /// Work begun under the commit lock, numbered at its commit.
    pub(crate) fn begin(self) -> Result<StagedUnderLock<'a>> {
        let staged = self.open.begin()?;
        Ok(StagedUnderLock {
            staged,
            guard: self,
        })
    }

    /// Begins a planned statement, keeping INSERT's row changes in memory for upserts
    /// and for dispatching triggers on the resulting operations.
    pub(crate) fn stage_plan(
        self,
        plan: &Plan,
        reader: &query::Reader,
    ) -> Result<StagedUnderLock<'a>> {
        self.stage(!matches!(plan, Plan::Insert(_)), reader)
    }

    /// A statement's transaction begun under the commit lock for `reader`, numbered before it runs,
    /// and written through when `through` says so.
    pub(crate) fn stage(
        self,
        through: bool,
        reader: &query::Reader,
    ) -> Result<StagedUnderLock<'a>> {
        let mut stage = self.begin()?;
        let (open, staged) = (stage.guard.open, &mut stage.staged);
        staged.number = open.next_transaction_number(staged.changes.base())?;
        staged.reader = reader.clone();
        staged.changes.set_number(staged.number);
        if through {
            open.store.through(&mut staged.changes);
        }
        Ok(stage)
    }
}

impl OpenStore {
    /// An empty transaction over the newest commit.
    pub(crate) fn begin(&self) -> Result<Staged> {
        let CommittedState { view, catalog } = self.last_committed_state()?;
        let quota = self.quota.for_statement();
        Ok(Staged {
            kind: Staging::Empty,
            erasing: Erasure::Normal,
            passes: None,
            changes: ChangeSet::new(view, &quota)?,
            catalog,
            declared: Vec::new(),
            partitions: Tally::new(&quota)?,
            quota,
            number: TxId(0),
            source: CommitSource::AutoCommit,
            plug_in_approved: false,
            counted: 0,
            reader: query::Reader::admin(),
            memory_limit: None,
            raised_disk_limit: None,
            alone: false,
        })
    }
}

impl Staged {
    pub(super) fn work(&mut self) -> Work<'_> {
        Work {
            changes: &mut self.changes,
            catalog: &mut self.catalog,
            passes: &mut self.passes,
            partitions: &mut self.partitions,
            erasing: &mut self.erasing,
            counted: &mut self.counted,
            quota: &self.quota,
            number: self.number,
        }
    }

    /// Keeps a declaration, with `catalog` the tables after it, once its answer, the indexes it
    /// `dropped`, is made: a refusal of the answer leaves the kind, the tables and the
    /// declarations to run again as they were.
    pub(crate) fn keep_declaration(
        &mut self,
        catalog: Catalog,
        dropped: Vec<String>,
        kept: Declaration,
    ) -> Result<Option<(Vec<Vec<Value>>, Lease)>> {
        let mut held = self.quota.lease(0, "dropped indexes answer")?;
        let mut rows = Vec::new();
        for index in dropped {
            let row = vec![Value::Text(index)];
            query::result_row(&row, Some(&mut held), None)?;
            held.room(&mut rows, usize::MAX)?;
            rows.push(row);
        }
        (self.kind, self.catalog) = (Staging::Schema, Arc::new(catalog));
        self.declared.push(kept);
        Ok((!rows.is_empty()).then_some((rows, held)))
    }

    /// Lets the refused write's storage transaction and memory go, returning the pages it missed.
    pub(super) fn release(self) -> Option<std::num::NonZeroU64> {
        self.changes.missing_pages
    }
}

/// The parts of staged work that a statement, an erasure or a maintenance step changes, lent by a
/// [`StagedUnderLock`] or a [`OpenTransaction`] that keeps the work itself, so no work is put in
/// another's place.
pub(crate) struct Work<'a> {
    pub(crate) changes: &'a mut ChangeSet,
    pub(crate) catalog: &'a mut Arc<Catalog>,
    pub(crate) passes: &'a mut Option<vector::Committed>,
    pub(crate) partitions: &'a mut Tally,
    pub(crate) erasing: &'a mut Erasure,
    pub(crate) counted: &'a mut u64,
    pub(crate) quota: &'a Quota,
    pub(crate) number: TxId,
}

impl Work<'_> {
    pub(crate) fn save_due(&mut self, name: &str, next: schema::NextDue) -> Result<()> {
        let mut catalog = self.catalog.next(self.quota)?;
        catalog.advance_schedule(name, next, self.changes)?;
        *self.catalog = Arc::new(catalog);
        Ok(())
    }
}
