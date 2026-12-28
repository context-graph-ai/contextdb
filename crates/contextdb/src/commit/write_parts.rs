//! A long write goes into the data file in parts. Here a part ends, and the records that
//! changed rows need are staged: expiry, words and vectors.

use super::*;

impl OpenStore {
    /// Ends a part of a long write that is written through in parts. The derived passes run over
    /// the rows the part staged, and then the rows are written, each leaving its note. A write
    /// with no row staged ends no part.
    pub(crate) fn end_part(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        quota: &Quota,
        passes: &mut Option<vector::StagedTotals>,
    ) -> Result<()> {
        if !changes.streaming() || changes.rows_changed().next().is_none() {
            return Ok(());
        }
        self.passes(changes, catalog, quota, passes)?;
        changes.put_part(true)
    }

    /// Gives the commit its number and runs the vector passes over its rows, whose totals `staged`
    /// keeps for the commit. Says whether an index build became due.
    pub(super) fn stage_records_for_changed_rows(&self, staged: &mut Staged) -> Result<bool> {
        let (changes, catalog, quota) = (&mut staged.changes, &staged.catalog, &staged.quota);
        changes.set_number(staged.number);
        self.passes(changes, catalog, quota, &mut staged.passes)?;
        let vectors = staged.passes.as_mut().expect("the passes just run");
        if staged.kind == Staging::Schema {
            let stored = Arc::clone(&ordered(&self.last_committed_state).catalog);
            vectors.include_new_columns(changes, &stored, catalog)?;
        }
        Ok(vectors.wake)
    }

    /// Runs the derived passes, retention, word indexes and vector bookkeeping, over the rows
    /// staged. They run at the end of each part and once more when the write commits.
    pub(crate) fn passes(
        &self,
        changes: &mut ChangeSet,
        catalog: &Catalog,
        quota: &Quota,
        state: &mut Option<vector::StagedTotals>,
    ) -> Result<()> {
        stage::put_expiry_entries(changes, catalog, self.now_seconds(), quota)?;
        // The vector pass may write the part away, and with it which rows changed.
        words::stage_records(changes, catalog, quota)?;
        let live = ordered(&self.vector_totals);
        // A later part of the transaction counts on from the totals of its earlier parts.
        let (earlier, wake) = state.take().map_or((None, false), |v| {
            let mut totals = live.clone();
            totals.merge(v.totals, None);
            (Some(totals), v.wake)
        });
        let mut vectors =
            vector::stage_records(changes, catalog, quota, earlier.as_ref().unwrap_or(&live))?;
        if let Some(mut earlier) = earlier {
            earlier.merge(std::mem::take(&mut vectors.totals), None);
            vectors.totals = earlier;
        }
        vectors.wake |= wake;
        *state = Some(vectors);
        Ok(())
    }

    /// The clock's time in whole seconds, as retention stamps keep it.
    pub(super) fn now_seconds(&self) -> u32 {
        (system::now_millis(&*self.clock) / 1000).clamp(0, i64::from(u32::MAX)) as u32
    }
}
