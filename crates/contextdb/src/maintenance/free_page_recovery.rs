//! Find free pages left by an interrupted writer without moving any.
use super::jobs::*;
use crate::types::{Error, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FreePageRecovery;

impl EngineJob for FreePageRecovery {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let mut recover = || -> Result<JobState> {
            let Some(before) = open.store.recovery_state()?.finding else {
                return Ok(JobState::Done);
            };
            let _held = open.acquire_commit_lock_for_job(step.priority)?;
            let left = open.store.recovery_step(4096)?;
            Ok(step.go_on(Saved::Yes, before.saturating_sub(left)))
        };
        recover().or_else(|e| match e {
            Error::StoreCorrupted { .. } => Ok(JobState::Failed(Failure::NeedsReopen(
                std::sync::Arc::new(e),
            ))),
            e => Err(e),
        })
    }
}
