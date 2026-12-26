//! The end of a `PURGE`: no older state of the store is readable any more.

use super::*;
use crate::events;

impl OpenStore {
    /// Stages what the commit erases. A `DROP TABLE` erases the table's saved row events. A
    /// `PURGE`, which already erased its events as it selected keys, cuts off older readers,
    /// erases the vectors of its rows and marks the commit to publish.
    pub(super) fn stage_erasure(&self, staged: &mut Staged) -> Result<()> {
        let changes = &mut staged.changes;
        if staged.kind == Staging::Schema {
            self.row_events(|saved| events::erase_table(changes, saved))?;
        }
        if staged.erasing != Erasure::Purge {
            return Ok(());
        }
        changes.purging = true;
        self.store.cut_off(None)?;
        vector::erase(changes, &staged.catalog, &staged.quota)?;
        changes.set_purge_unfinished(true)
    }

    /// Finishes a `PURGE` that is not finished yet. A `PURGE` commit leaves a mark that readers
    /// of older states must still be cut off. This cuts off every reader still on a state from
    /// before the purge, so none can read the rows it erased, then writes an empty commit that
    /// clears the mark. Does nothing when no mark is set.
    pub(super) fn finish_purge(&self, _guard: &Guard<'_>) -> Result<TxId> {
        let CommittedState {
            view: cutoff,
            catalog,
        } = self.last_committed_state()?;
        if !cutoff.purge_unfinished()? {
            return Ok(cutoff.commit());
        }
        self.store.cut_off(Some(&cutoff))?;
        let mut empty = ChangeSet::new(cutoff, &self.quota)?;
        empty.set_purge_unfinished(false)?;
        let after = self.store.commit(&mut empty)?;
        self.set_last_committed_state(after, catalog, vector::Totals::default());
        Ok(after)
    }
}
