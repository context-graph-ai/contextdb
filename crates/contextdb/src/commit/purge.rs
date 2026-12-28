//! The end of a `PURGE`: no older state of the store is readable any more.

use super::*;
use crate::sql::ast::NamedDeclaration::Sink;
use crate::store::Key;

impl OpenStore {
    /// Erases the vectors and words of the rows of the `PURGE`, and marks it as unfinished. It
    /// erased its events as it selected keys.
    pub(super) fn stage_end_of_purge(&self, staged: &mut Staged) -> Result<()> {
        let (changes, quota) = (&mut staged.changes, &staged.quota);
        changes.purging = true;
        let changed = changes.changed_tables();
        let changed = changed.filter_map(|changed| staged.catalog.by_id(changed.id));
        for table in changed.collect::<Vec<_>>() {
            let first = Key::from_bytes(&[]);
            if changes.erased_from(table.id, &first, quota)?.is_some() {
                vector::erase(changes, table, quota)?;
                words::erase(changes, table, quota)?;
            }
        }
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
