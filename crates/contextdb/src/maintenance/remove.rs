//! Reclaim one batch of inaccessible records. Never remove a visible row.
use super::jobs::*;
use crate::{commit::CommitKind, store::Reclaim, system::locked, types::Result};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DroppedRecords;
impl EngineJob for DroppedRecords {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let guard = open.acquire_commit_lock_for_job(step.priority)?;
        // Looked at under the lock: a view kept while others commit holds the pages they free.
        if !open.last_committed_state()?.view.has_dropped_records()? {
            return Ok(JobState::Done);
        }
        let mut staged = guard.begin()?;
        let asked = Arc::new(Mutex::new(Reclaim::default()));
        staged.work().changes.reclaim = Some(asked.clone());
        staged.commit(CommitKind::Bookkeeping)?;
        let batch = locked(&asked);
        step.state.count(|counts| {
            *counts.removed_records.get_or_insert(0) += batch.removed;
            *counts.versions_removed.get_or_insert(0) += batch.versions;
        });
        Ok(step.go_on(Saved::Yes, batch.removed))
    }
}
