//! What another commit that got in first changes for a transaction.

use super::*;

impl OpenStore {
    /// Lays a transaction over the last committed state when another commit overtook it, that is
    /// when it began before the last commit. Answers the state it began on, or `None` when
    /// nothing overtook it.
    ///
    /// - Its rows and row guards stay staged. If a table or an index was declared since it
    ///   began, they were staged against the old declarations, so the commit is refused.
    /// - Its declarations run again over the newest tables, because a table's and an index's
    ///   number come from the newest catalog, and a new index is filled from the newest rows.
    ///   A refusal of that second run refuses the commit.
    /// - Every row it changed or guarded must be as it was when the transaction began. If a
    ///   commit since changed one, the commit is refused as a conflict.
    pub(super) fn move_onto_last_committed_state(
        &self,
        staged: &mut Staged,
    ) -> Result<Option<View>> {
        let CommittedState {
            view,
            catalog: tables,
        } = self.last_committed_state()?;
        staged.check_row_schema(&view)?;
        let (changes, catalog, declared, quota) = (
            &mut staged.changes,
            &mut staged.catalog,
            &mut staged.declared,
            &staged.quota,
        );
        let mut overtaken = None;
        if changes.commit() != view.commit() {
            // What the declarations staged is taken back, to be staged again below. A rewind
            // leaves the row guards.
            if staged.kind == Staging::Schema {
                changes.rewind(0);
            }
            let before = changes.rebase(view);
            let again = declared
                .iter_mut()
                .map(|d| (&d.plan, d.now, Some(&mut d.effect)));
            *catalog = Self::declare_again(again, tables, changes, quota)?;
            stage::check_rows_unchanged_since(changes, &before, quota)?;
            overtaken = Some(before);
        }
        Ok(overtaken)
    }

    /// Checks the schema the rows used and the transaction's own declarations against the
    /// newest declarations with the transaction's own run again over them in order, so a
    /// refusal comes before any old event is deleted for room. When no declaration has been
    /// committed since the transaction began, its own catalog is that catalog already.
    pub(super) fn schema_still_valid(&self, staged: &Staged) -> Result<()> {
        let CommittedState {
            view,
            catalog: newest,
        } = self.last_committed_state()?;
        staged.check_row_schema(&view)?;
        if staged.declared.is_empty() {
            return Ok(());
        }
        let catalog = match view.schema_commit()? == staged.changes.base().schema_commit()? {
            true => staged.catalog.clone(),
            false => {
                let mut changes = ChangeSet::new(view.clone(), &staged.quota)?;
                let again = staged.declared.iter().map(|d| (&d.plan, d.now, None));
                Self::declare_again(again, newest.clone(), &mut changes, &staged.quota)?
            }
        };
        self.check_declarations(&staged.declared, &catalog, &view, &newest)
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
