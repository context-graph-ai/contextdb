//! Plan and build each partition independently, computing outside the turn to save.
use super::jobs::*;
use crate::{
    commit::{self, CommitKind::Bookkeeping, OpenStore},
    store::Read,
    system::{self, locked, ordered},
    types::{Error, Result},
    vector,
};
use std::sync::atomic::Ordering::SeqCst;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DueIndexes {
    pub(crate) column: crate::store::VectorId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WaitingVectors {
    pub(crate) column: crate::store::VectorId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexBuild {
    pub(crate) work: crate::vector::Work,
}

impl EngineJob for DueIndexes {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let (view, catalog) = open.newest()?;
        if let Some((_, column)) = catalog.vector(self.column) {
            let vectors = ordered(&open.live).live(self.column);
            let mut held = step.memory.split(0);
            let mut due = vector::unindexed_work(&view, column, &mut held, vectors)?;
            let mut i = 0;
            while i < due.len() {
                if vector::progress(&due[i], &view, &catalog, &mut held, vectors)?.1 > 0 {
                    i += 1
                } else {
                    due.swap_remove(i);
                }
            }
            if !due.is_empty() {
                locked(&step.state.due).push((due, held));
            }
        }
        Ok(JobState::Done)
    }
}

impl EngineJob for WaitingVectors {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let (view, catalog) = open.newest()?;
        let Some((_, column)) = catalog.vector(self.column) else {
            return Ok(JobState::Done);
        };
        let Some(work) = vector::waiting_partition(&view, column)? else {
            return Ok(JobState::Done);
        };
        let base = view.commit();
        drop(view);
        let mut staged = open.turn_for_job()?.begin()?;
        let s = staged.work();
        let n = vector::write_waiting(s.changes, s.catalog, s.quota, &work)?;
        if n == 0 {
            return Ok(step.go_on(Saved::Overtaken, 0));
        }
        if let Err(e) = staged.commit(Bookkeeping) {
            if matches!(e, Error::DiskLimitExceeded { .. } | Error::DiskFull { .. }) {
                record_disk_wait(open, &work, base, step.memory, &e)?;
            }
            return Err(e);
        }
        open.signal.name(commit::VECTORS);
        Ok(step.go_on(Saved::Yes, n))
    }
}
fn save_step(mut step: vector::Step, store: &OpenStore) -> Result<(Saved, u64)> {
    ordered(&store.work).vectors_compared += step.compared;
    let mut waited = 0;
    // What waited goes into blocks, one in each commit, and the build begins in that of the last.
    let mut staged = loop {
        let mut staged = store.turn_for_job()?.begin()?;
        if staged.catalog.vector(step.work.vector).is_none() {
            return Ok((Saved::Overtaken, 0));
        }
        let vectors = ordered(&store.live).live(step.work.vector);
        let (n, more) = vector::write_waited(&mut step, staged.work().changes, vectors)?;
        waited += n;
        if !more {
            break staged;
        }
        staged.commit(Bookkeeping)?;
        if store.signal.stopped() {
            return Ok((Saved::Yes, waited));
        }
    };
    let vectors = ordered(&store.live).live(step.work.vector);
    let done = waited + vector::stage_step(step, staged.work().changes, vectors)?;
    if staged.changes.is_empty() {
        return Ok((Saved::Overtaken, 0));
    }
    staged.commit(Bookkeeping)?;
    Ok((Saved::Yes, done))
}

impl EngineJob for IndexBuild {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let work = &self.work;
        let (view, catalog) = open.newest()?;
        let view = view.until(&open.signal);
        let vectors = ordered(&open.live).live(work.vector);
        let base = view.commit();
        let prepare = || vector::prepare_step(work, &view, &catalog, &open.quota, vectors);
        let scoped = || {
            let _stack = open.quota.lease(STACK, "background work")?;
            system::prepare_index(STACK as usize, || {
                open.signal.notice.enter(true);
                prepare()
            })
        };
        // A step too large for the half leaves the program the second stack.
        let whole = open.signal.notice.whole.load(SeqCst);
        // Give back the second stack before trying the same step on the run's own stack.
        let prepared = match (!whole).then(scoped) {
            None
            | Some(Err(Error::MemoryLimitExceeded { .. } | Error::MaintenanceFailed { .. })) => {
                prepare()
            }
            Some(prepared) => prepared,
        };
        drop((view, catalog));
        let save = match prepared {
            Ok(Some(step)) => save_step(step, open),
            Ok(None) => {
                // What waited beside the build may be due for blocks now.
                open.signal.name(commit::VECTORS);
                return Ok(JobState::Done);
            }
            Err(error) => Err(error),
        };
        match save {
            Ok((saved, n)) => {
                open.store.remember(|space| {
                    space
                        .full
                        .retain(|&(id, part, ..)| (id, part) != (work.vector, work.number))
                });
                Ok(step.go_on(saved, n))
            }
            Err(
                e @ Error::MemoryLimitExceeded {
                    requested_bytes, ..
                },
            ) => {
                let mut staged = open.turn_for_job()?.begin()?;
                let s = staged.work();
                vector::stage_memory_refusal(work, requested_bytes, s.changes, s.catalog)?;
                staged.commit(Bookkeeping)?;
                Err(e)
            }
            Err(e @ (Error::DiskLimitExceeded { .. } | Error::DiskFull { .. })) => {
                record_disk_wait(open, work, base, step.memory, &e)?;
                Err(e)
            }
            Err(e) => Err(e),
        }
    }
}

fn record_disk_wait(
    open: &OpenStore,
    work: &vector::Work,
    base: crate::TxId,
    held: &mut crate::memory::Lease,
    e: &Error,
) -> Result<()> {
    let (view, catalog) = open.newest()?;
    if view.commit() == base
        && let Some(at) = vector::partition_state_hash(
            &view,
            &catalog,
            (work.vector, work.number, Some(&work.tuple)),
            held,
        )?
    {
        open.store.remember(|space| {
            space
                .full
                .retain(|&(id, n, ..)| (id, n) != (work.vector, work.number));
            space.full.push((
                work.vector,
                work.number,
                at,
                matches!(e, Error::DiskFull { .. }),
            ));
        });
    }
    Ok(())
}
