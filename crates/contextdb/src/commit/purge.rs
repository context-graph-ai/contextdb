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

    /// Finishes a `PURGE` that is not finished yet. Every reader of an older state is cut off by
    /// now. A `PURGE` commit leaves a mark that the rows it erased may still be in temporary files.
    /// This empties those, then writes an empty commit that clears the mark. Does nothing when no
    /// mark is set.
    pub(super) fn finish_purge(&self, _guard: &Guard<'_>) -> Result<()> {
        let CommittedState {
            view: cutoff,
            catalog,
        } = self.last_committed_state()?;
        if !cutoff.purge_unfinished()? {
            return Ok(());
        }
        self.store.cut_temporary_files(&cutoff)?;
        // After a crash every page counts as taken until it is found free, and at the DISK_LIMIT
        // `data` cannot grow instead.
        while self.store.recovery_state()?.finding.is_some() {
            self.store.recovery_step(4096)?;
        }
        let mut empty = ChangeSet::new(cutoff, &self.quota)?;
        empty.set_purge_unfinished(false)?;
        let after = self.store.commit(&mut empty)?;
        self.set_last_committed_state(after, catalog, vector::Totals::default());
        Ok(())
    }
}

impl Staged {
    /// A `PURGE` also erases why a sink failed: the text may name an erased row. It voids a call
    /// for an event deleted since, for nothing is left that says whether it was of an erased row.
    pub(super) fn clear_sinks(&mut self, open: &OpenStore) -> Result<()> {
        for (decl, _) in self.catalog.named_values() {
            if let Sink(sink) = decl
                && let Some(mut position) = self.changes.staged_position(&sink.name)?
            {
                let out = open.sink_calls.event_out(&sink.name);
                if out.is_some_and(|event| position.missed_before > Some(event)) {
                    self.changes.void_sinks.insert(sink.name.clone());
                }
                if position.reason().is_some() {
                    position.clear_reason();
                    self.changes.put_sink_position(&sink.name, &position)?;
                }
            }
        }
        Ok(())
    }
}
