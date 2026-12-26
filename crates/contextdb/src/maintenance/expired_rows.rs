//! Expire a batch from one table, leaving referenced rows in place.
use super::jobs::*;
use crate::{
    query, stage,
    store::{BATCH, Read},
    system::{self, locked},
    types::{Result, Value},
};
use std::ops::Bound::Unbounded;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExpiredRows {
    pub(crate) table: crate::store::TableId,
}

/// Resume at the next key even if the last batch removed every row it saw.
#[derive(Default)]
pub(super) struct Scan {
    at: usize,
    after: Option<(crate::store::Key, crate::memory::Lease)>,
    blocked: Option<crate::TxId>,
    next: Option<i64>,
}

impl EngineJob for ExpiredRows {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let mut scan = locked(&step.state.expiry)
            .remove(&self.table)
            .unwrap_or_default();
        let held = step.memory.bytes();
        let mut limit = BATCH;
        loop {
            match self.batch(step, &mut scan, limit) {
                Err(crate::Error::MemoryLimitExceeded { .. }) if limit > 1 => {
                    step.memory.shrink(step.memory.bytes() - held);
                    limit /= 2;
                }
                answer => return answer,
            }
        }
    }
}
impl ExpiredRows {
    fn batch(&self, step: &mut StepContext<'_>, scan: &mut Scan, limit: u64) -> Result<JobState> {
        let open = step.store;
        let now = system::now_millis(&*open.clock);
        let mut staged = open.acquire_commit_lock_for_job(step.priority)?.begin()?;
        let catalog = staged.catalog.clone();
        let Some(table) = catalog
            .tables()
            .into_iter()
            .find(|t| t.id == self.table && t.meta.retain.is_some())
        else {
            return Ok(JobState::Done);
        };
        let cost = 1 + table.index_ids.len() as u64 + table.vectors.len() as u64;
        for (at, &id) in table.index_ids.iter().enumerate().skip(scan.at) {
            let stamp = at == table.meta.indexes.len();
            if !stamp && !table.meta.indexes[at].name.starts_with("__retain_") {
                continue;
            }
            let after = scan.after.as_ref().filter(|_| at == scan.at);
            let mut keys = Vec::new();
            let mut place = None;
            let (start, to) = query::resumed((Unbounded, Unbounded), after.map(|p| &p.0), false);
            for entry in staged.changes.index(id, start, to, false)? {
                let (entry, key, _) = entry?;
                let due = match entry.values().as_deref() {
                    Some([Value::Int64(s), ..]) if stamp => table.expires(*s as u32),
                    Some([Value::Timestamp(t), ..]) if !stamp => *t,
                    _ => continue,
                };
                if due > now {
                    scan.next = Some(scan.next.map_or(due, |n: i64| n.min(due)));
                    break;
                }
                if keys.len() as u64 * cost >= limit {
                    break;
                }
                step.memory.grow(key.as_bytes().len() as u64 + 64)?;
                place = Some(query::index_place(&entry, &key, step.memory)?);
                step.memory.reserve_at_most(&mut keys, 1024)?;
                keys.push(key);
            }
            if keys.is_empty() {
                continue;
            }
            keys.sort();
            let work = query::Work::engine(open.closing());
            let s = staged.work();
            let (done, deferred) = stage::delete_expired_rows(
                &table.name,
                &keys,
                work.gateway(s.catalog),
                s.quota,
                s.changes,
                s.partitions,
            )?;
            if deferred > 0 {
                scan.blocked.get_or_insert(staged.changes.base().commit());
            }
            if done > 0 {
                staged.commit(crate::commit::CommitKind::Bookkeeping)?;
            }
            scan.at = at;
            scan.after = place;
            locked(&step.state.expiry).insert(self.table, std::mem::take(scan));
            step.state.count(|counts| {
                *counts.expired_rows.get_or_insert(0) += done;
                *counts.removed_records.get_or_insert(0) += done * cost;
                *counts.deferred_rows.get_or_insert(0) += deferred;
            });
            return Ok(step.go_on(Saved::Yes, done));
        }
        let mut waits = Vec::new();
        if let Some(at_ms) = scan.next {
            waits.push(WaitsFor::Time { at_ms })
        }
        if let Some(checked) = scan.blocked {
            // A later batch or another table may have removed the last reference.
            if staged.changes.base().commit() != checked {
                return Ok(JobState::MoreToDo);
            }
            waits.push(WaitsFor::ReferringRows)
        }
        Ok(if waits.is_empty() {
            JobState::Done
        } else {
            JobState::Waits(waits)
        })
    }
}
