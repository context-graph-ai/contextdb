//! What another commit that got in first changes for a transaction.

use super::*;

impl OpenStore {
    /// Lays a transaction over the last committed state, and lets go of the state it was laid over
    /// before, which keeps its pages from being used again. Where another commit overtook the
    /// transaction, that is when that older state is of an earlier commit:
    ///
    /// - Its rows and row guards stay staged. If a table or an index was declared since it
    ///   began, they were staged against the old declarations, so the commit is refused.
    /// - Its declarations run again over the newest tables, because a table's and an index's
    ///   number come from the newest catalog, and a new index is filled from the newest rows.
    ///   A refusal of that second run refuses the commit.
    /// - Every row it changed must be as it was in that older state, and every row it guarded
    ///   must still hold the values it was guarded by. Otherwise the commit is refused as a
    ///   conflict.
    /// - A key or a unique value that a commit since took, and a cycle its edges close, refuse
    ///   the commit.
    pub(super) fn move_onto_last_committed_state(&self, staged: &mut Staged) -> Result<()> {
        // Work written in parts began under the commit lock, so it is on the last commit, and only
        // the view it has shows the rows it wrote.
        if staged.changes.streaming() {
            return Ok(());
        }
        let CommittedState {
            view,
            catalog: tables,
        } = self.last_committed_state()?;
        staged.check_row_schema(&view)?;
        let (changes, quota) = (&mut staged.changes, &staged.quota);
        let before = changes.rebase(view);
        if before.commit() == changes.commit() {
            // Compaction may have moved pages since, which is no commit of its own.
            return Ok(());
        }
        if staged.kind == Staging::Schema {
            // Refused after a `PURGE`: a declaration may tell what an erased row held.
            before.valid()?;
            // What the declarations staged is taken back, to be staged again below. A rewind
            // leaves the row guards.
            changes.rewind(0);
        }
        staged.catalog = Self::declare_again(&mut staged.declared, tables, changes, quota)?;
        stage::check_rows_unchanged_since(changes, &before, quota)?;
        let work = query::Work::engine(query::Stop::Never);
        stage::check_rules_again(changes, work.gateway(&staged.catalog), quota)
    }
}

impl Staged {
    /// Rows use the index entries of the tables as they were declared when staged, and a
    /// guard holds the cells as they lay then. A later declaration could invalidate either.
    fn check_row_schema(&self, newest: &View) -> Result<()> {
        let rows = self.kind != Staging::Schema && !self.changes.is_empty();
        if (rows || !self.changes.guards().is_empty())
            && self.changes.commit() != newest.commit()
            && self.changes.base().schema_commit()? != newest.schema_commit()?
        {
            return Err(Error::SchemaChanged);
        }
        Ok(())
    }
}
