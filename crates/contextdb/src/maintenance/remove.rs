//! Reclaim one batch of inaccessible records. Never remove a visible row.
use super::jobs::*;
use crate::{commit::CommitKind, store::Reclaim, system::locked, types::Result};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DroppedRecords;
impl EngineJob for DroppedRecords {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        // Under the lock no write looks for readers while this view is open.
        let mut staged = open.acquire_commit_lock_for_job(step.priority)?.begin()?;
        if !staged.changes.base().has_dropped_records()? {
            return Ok(JobState::Done);
        }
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
