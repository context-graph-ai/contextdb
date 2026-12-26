//! The end of a `PURGE`: no older state of the store is readable any more.

use super::*;
use crate::sql::ast::NamedDeclaration::Sink;

impl OpenStore {
    /// Erases the vectors of the rows of the `PURGE`, and marks it as unfinished. It erased its
    /// events as it selected keys.
    pub(super) fn stage_end_of_purge(&self, staged: &mut Staged) -> Result<()> {
        let changes = &mut staged.changes;
        changes.purging = true;
        vector::erase(changes, &staged.catalog, &staged.quota)?;
        changes.set_purge_unfinished(true)
    }

    /// Finishes a `PURGE` that is not finished yet. A `PURGE` commit leaves a mark that readers
    /// of older states must still be cut off. This cuts off every reader still on a state from
    /// before the purge, so none can read the rows it erased, then writes an empty commit that
    /// clears the mark. Does nothing when no mark is set. `saved` is the `PURGE` when it was saved
    /// just now.
    pub(super) fn finish_purge(
        &self,
        _guard: &Guard<'_>,
        saved: Option<&mut ChangeSet>,
    ) -> Result<()> {
        let CommittedState {
            view: cutoff,
            catalog,
        } = self.last_committed_state()?;
        if !cutoff.purge_unfinished()? {
            return Ok(());
        }
        self.store.cut_off(&cutoff, saved)?;
        let mut empty = ChangeSet::new(cutoff, &self.quota)?;
        empty.set_purge_unfinished(false)?;
        let after = self.store.commit(&mut empty)?;
        self.set_last_committed_state(after, catalog, vector::Totals::default());
        Ok(())
    }
}

impl Staged {
    /// A `PURGE` also erases why a sink failed: the text may name an erased row.
    pub(super) fn clear_failures_of_sinks(&mut self) -> Result<()> {
        for (decl, _) in self.catalog.named_values() {
            if let Sink(sink) = decl
                && let Some(mut position) = self.changes.staged_position(&sink.name)?
                && position.reason().is_some()
            {
                position.clear_reason();
                self.changes.put_sink_position(&sink.name, &position)?;
            }
        }
        Ok(())
    }
}
