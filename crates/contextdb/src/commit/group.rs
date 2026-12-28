//! Who is saved together with whom. Every write is a commit of its own; the small ones that stand
//! in the line together share one wait for the disk.
//!
//! A small write with another behind it leaves the wait to that one, and has its answer when the
//! last of the group has waited. The storage library alone knows which commits still wait.

use super::observers::Announcement;
use super::statement::Params;
use super::*;
use crate::policy::RUNS_AGAIN;
use crate::schema::Table;
use crate::sql::{Expr, any_inside, holds_select, inside};
use crate::store::{RowOps, SavedCommit};
use crate::types::{ColumnType, IndexType, Kind, RowOperation, heap_bytes};

/// The most rows that a small write changes.
const FEW_ROWS: u64 = 100;
/// The most bytes in what it writes. Writing them takes about as long as one wait for the disk.
const FEW_BYTES: u64 = 512 * 1024;

/// The other saves in the line that a write is saved with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SaveWith {
    /// It may take long or run the program's code: those before it are saved first.
    NobodyElse,
    /// It is on the disk itself when its lock goes: a sink's code is called then, or a new limit
    /// holds.
    ThoseBefore,
    ThoseBeforeAndBehind,
}

impl SaveWith {
    /// Answered from the statement and the declarations, before it runs.
    pub(super) fn of_statement(
        guard: &Guard<'_>,
        plan: &Plan,
        params: &Params,
        breaker: &query::Breaker<'_>,
    ) -> Result<SaveWith> {
        let catalog = guard.open.last_committed_catalog();
        let Some(table) = plan.written_table().and_then(|name| catalog.table(name)) else {
            return Ok(SaveWith::NobodyElse);
        };
        let kept = query::Kept::new(guard.open.quota.peak_lease("expression evaluation")?);
        let ctx = query::EvalContext::new(params, 0, &kept, breaker);
        let rows = most_rows_changed(plan, table, &ctx)?;
        let Some(rows) = rows.filter(|&rows| rows <= FEW_ROWS) else {
            return Ok(SaveWith::NobodyElse);
        };
        let given = plan.written().map_or(Vec::new(), |(_, given)| given);
        if given.iter().any(|expr| holds_select(expr))
            || given.iter().map(|expr| bytes_in(expr, params)).sum::<u64>() > FEW_BYTES
            || (plan.assignments().iter()).any(|(_, value)| reads_large_column(value, table))
            || has_trigger(table, &catalog)
            || !plan.assignments().is_empty() && propagates_state(table, &catalog)
        {
            return Ok(SaveWith::NobodyElse);
        }
        for at in 0..table.meta.indexes.len() {
            if index_takes_long(guard, table, at, || operations_on(plan, table, at), rows)? {
                return Ok(SaveWith::NobodyElse);
            }
        }
        Ok(SaveWith::ThoseBeforeAndBehind)
    }

    /// Answered from what the transaction has staged, before that is moved onto the newest commit.
    pub(super) fn of_transaction(guard: &Guard<'_>, staged: &Staged) -> Result<SaveWith> {
        let (changes, catalog) = (&staged.changes, guard.open.last_committed_catalog());
        let rows: u64 = changes.changed_tables().map(|table| table.rows).sum();
        if !staged.declared.is_empty() || rows > FEW_ROWS || changes.bytes_staged() > FEW_BYTES {
            return Ok(SaveWith::NobodyElse);
        }
        for changed in changes.changed_tables() {
            let table = staged.catalog.by_id(changed.id);
            let table = table.expect("a table that the transaction changed");
            if has_trigger(table, &catalog) {
                return Ok(SaveWith::NobodyElse);
            }
            for (at, &id) in table.index_ids.iter().enumerate() {
                if changes.staged_entries(id).next().is_some()
                    && index_takes_long(guard, table, at, || Ok(changed.ops), changed.rows)?
                {
                    return Ok(SaveWith::NobodyElse);
                }
            }
        }
        Ok(SaveWith::ThoseBeforeAndBehind)
    }
}

/// The most rows that the statement changes: an `INSERT` has a list, and an `UPDATE` or `DELETE` may
/// give the whole key of one row. `None` when only a search can tell.
fn most_rows_changed(
    plan: &Plan,
    table: &Table,
    ctx: &query::EvalContext<'_>,
) -> Result<Option<u64>> {
    let filter = match plan {
        Plan::Insert(insert) => return Ok(Some(insert.values.len() as u64)),
        Plan::Update(update) => &update.where_clause,
        Plan::Delete(delete) => &delete.where_clause,
        _ => return Ok(None),
    };
    Ok(query::names_one_row(filter.as_ref(), table, ctx)?.then_some(1))
}

/// The bytes of the values that stand in the expression. One that stands in it twice counts twice.
fn bytes_in(expr: &Expr, params: &Params) -> u64 {
    let mut bytes = match expr {
        Expr::Literal(value) => heap_bytes(value),
        Expr::Parameter(name) => params.get(name).map_or(0, heap_bytes),
        _ => 0,
    };
    inside(expr, |inner| bytes += bytes_in(inner, params));
    bytes
}

/// Whether the expression reads a column whose values have no bound. What it makes of one may be as
/// large, and only the row tells how large that is. A `WHERE` is not asked: `status = 'open'` beside
/// the key is how work is claimed. A long text there keeps others waiting about 5 ms for each MiB.
fn reads_large_column(expr: &Expr, table: &Table) -> bool {
    use ColumnType::{Json, Text, Vector};
    let is_large = |at: usize| {
        let column = &table.meta.columns[at];
        matches!(column.column_type, Text | Json | Vector(_))
    };
    match expr {
        Expr::Column(column) => table.column(&column.column).is_ok_and(is_large),
        _ => any_inside(expr, |inner| reads_large_column(inner, table)),
    }
}

/// A trigger may write anywhere, or run the program's code.
fn has_trigger(table: &Table, catalog: &Catalog) -> bool {
    catalog.on(table.id, Kind::Trigger).next().is_some()
}

/// What the statement may do to the entries that its rows have in the index at this place of the
/// table's.
fn operations_on(plan: &Plan, table: &Table, at: usize) -> Result<RowOps> {
    let operations = match plan {
        Plan::Insert(_) => RowOps::default().with(RowOperation::Insert),
        Plan::Delete(_) => RowOps::default().with(RowOperation::Delete),
        _ => RowOps::default(),
    };
    let columns = table.entry_columns(&table.meta.indexes[at])?;
    let in_entry = |name: &String| table.column(name).is_ok_and(|at| columns.contains(&at));
    Ok(
        match plan.assignments().iter().any(|(name, _)| in_entry(name)) {
            true => operations.with(RowOperation::Update),
            false => operations,
        },
    )
}

/// Whether these operations on the entries of `rows` rows take long, few as they are. A block of a
/// word index is built, or gives rows back. An edge is followed through its table, for it may close
/// a cycle.
fn index_takes_long(
    guard: &Guard<'_>,
    table: &Table,
    at: usize,
    operations: impl FnOnce() -> Result<RowOps>,
    rows: u64,
) -> Result<bool> {
    use RowOperation::{Delete, Insert, Update};
    let (index, id) = (&table.meta.indexes[at], table.index_ids[at]);
    if let IndexType::Words(_) = index.index_type {
        let operations = operations()?;
        return Ok(operations.may_include(Update)
            || operations.may_include(Delete)
            || operations.may_include(Insert)
                && words::will_build_block(&guard.state_with_unsaved_commits()?.view, id, rows)?);
    }
    let edges = !table.meta.dag.is_empty() && index.is_graph_edge();
    Ok(edges && operations().map(|on| on.may_include(Insert) || on.may_include(Update))?)
}

/// Whether a change of state in the table may move any number of other rows.
fn propagates_state(table: &Table, catalog: &Catalog) -> bool {
    let follows = |child: &Table| {
        let mut references = child.rules.references.iter();
        references.any(|r| r.parent == table.name && r.on_state.is_some())
    };
    !table.rules.propagate_edges.is_empty() || catalog.children(table).any(follows)
}

impl Guard<'_> {
    /// From here on the work under this lock is saved with these. Before work that is saved with
    /// nobody else, the writes that wait are saved.
    pub(super) fn share_wait_with(&mut self, save_with: SaveWith) -> Result<()> {
        self.save_with = save_with;
        match save_with {
            SaveWith::NobodyElse => self.save_group(),
            SaveWith::ThoseBefore | SaveWith::ThoseBeforeAndBehind => Ok(()),
        }
    }

    /// Whether the commit made now is in the group and may leave its wait for the disk to the next.
    /// The first that has somebody behind it begins the group.
    // Model: models/group_commit/group_commit.qnt
    pub(super) fn try_join_group(&self) -> Result<bool> {
        let (Some(number), SaveWith::ThoseBeforeAndBehind) = (self.number, self.save_with) else {
            return Ok(false);
        };
        let begins = !self.open.store.has_unsaved_commits()?;
        let mut line = locked(&self.open.commit_lock.0);
        if !line.somebody_behind() {
            return Ok(false);
        }
        if begins {
            line.begin_group();
        }
        Ok(line.may_join_group(number))
    }

    /// The state that work under this lock is checked against and laid over: that of the newest
    /// commit, though it may still wait for the disk. Everybody else begins from the last committed
    /// state. The commits that wait declare nothing, so the tables are the same.
    pub(super) fn state_with_unsaved_commits(&self) -> Result<CommittedState> {
        let open = self.open;
        if !open.store.has_unsaved_commits()? {
            return open.last_committed_state();
        }
        Ok(CommittedState {
            view: open
                .store
                .view_with_unsaved_commits(open.quota.standing())?,
            catalog: open.last_committed_catalog(),
        })
    }

    /// Writes nothing: this commit is already on the disk, with all that waited for it. From now on
    /// reads begin from it. Then what the group has to tell is told, in the order of the commits, and
    /// then those who wait for their answer go on. The lock is still held, so that no later commit is
    /// told before an earlier one.
    // Model: models/group_commit/group_commit.qnt
    pub(super) fn make_visible(
        &self,
        saved: SavedCommit,
        catalog: Arc<Catalog>,
        totals: vector::Totals,
    ) {
        let open = self.open;
        open.set_last_committed_state(saved.number(), catalog, totals);
        for Announcement { event, wake } in std::mem::take(&mut *locked(&open.unannounced)) {
            open.wake_jobs(wake);
            open.announce_commit(event);
        }
        locked(&open.commit_lock.0).disk_waits_ended += 1;
        open.commit_lock.2.notify_all();
    }

    /// Puts the commits that wait on the disk, if any. Where that finds no room, reads end for it, as
    /// often as for a write: new ones can take the room again. Refused all the same, they still wait,
    /// and the next commit that finds room saves them.
    // Model: models/group_commit/group_commit.qnt
    pub(super) fn save_group(&self) -> Result<()> {
        let (open, mut runs_again) = (self.open, 1..RUNS_AGAIN);
        while open.store.has_unsaved_commits()? {
            match open.store.save_unsaved_commits() {
                Ok(saved) => {
                    self.make_visible(saved, open.last_committed_catalog(), Default::default());
                }
                // What the reads held is given back by a commit, which may have saved them.
                Err(refused)
                    if runs_again.next().is_some() && self.end_reads_after(&refused)? => {}
                Err(refused) => return Err(refused),
            }
        }
        Ok(())
    }
}
