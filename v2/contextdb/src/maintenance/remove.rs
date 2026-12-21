//! The one removal loop: rows past their table's `RETAIN` bound, deleted as a statement deletes
//! them, and the records owed ranges hold, a batch of at most [`BATCH`] records at a time. A
//! cycle runs at most eight batches, taking the sources in turn, and looks for a cancel between
//! them.
use std::ops::Bound::{Included, Unbounded};
use std::sync::Mutex;

use super::{MaintenanceReport, State};
use crate::commit::Open;
use crate::schema::Table;
use crate::store::{BATCH, IndexId, Key, Read, Reclaim};
use crate::system::locked;
use crate::types::{Error, Result, RetainUnit, Value};
use crate::{query, stage, system};

/// The rotation is absent while a cycle holds it.
pub(super) struct Sweep(Option<Rotation>);

impl Default for Sweep {
    fn default() -> Self {
        Self(Some(Rotation::default()))
    }
}

#[derive(Default)]
struct Rotation {
    // Busy sources carry over to the next cycle. A changed index list starts a new sweep.
    sources: Vec<(IndexId, bool)>,
    at: usize,
    owed_tried: bool,
    expired: bool,
    deferred: bool,
}

struct Held<'a>(&'a Mutex<Sweep>, Rotation);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        *locked(self.0) = Sweep(Some(std::mem::take(&mut self.1)));
    }
}

#[derive(PartialEq, Eq)]
pub(super) enum Remaining {
    Done,
    Ready,
    /// Only owed work that has had a turn in this sweep may remain.
    Owed,
}

fn bound(table: &Table, id: IndexId, now: i64) -> Result<Option<Key>> {
    let value = if table.index_ids.last() == Some(&id) {
        let retain = table.meta.retain.as_ref().unwrap();
        let scale = match retain.unit {
            RetainUnit::Seconds => 1,
            RetainUnit::Minutes => 60,
            RetainUnit::Hours => 3600,
            RetainUnit::Days => 86400,
        };
        let now = (now / 1000).clamp(0, i64::from(u32::MAX)) as u64;
        now.checked_sub(retain.count.saturating_mul(scale))
            .filter(|&n| n >= u64::from(table.rules.retain_since.unwrap()))
            .map(|n| Value::Int64(n as i64))
    } else {
        Some(Value::Timestamp(now.clamp(-1, i64::MAX - 1)))
    };
    value.map(|v| Key::from_values(&[v], &[])).transpose()
}

fn add(field: &mut Option<u64>, n: u64) {
    *field = Some(field.unwrap_or(0) + n);
}

/// Runs the cycle's batches into `report`, carrying unfinished sources to the next cycle.
pub(super) fn run(
    open: &Open,
    state: &State,
    report: &mut MaintenanceReport,
    check: &dyn Fn() -> Result<()>,
) -> Result<Remaining> {
    let Some(rotation) = locked(&state.removal).0.take() else {
        return Ok(Remaining::Ready);
    };
    let mut held = Held(&state.removal, rotation);
    let sweep = &mut held.1;
    let now = system::now_millis(&*open.clock);
    let (_, catalog) = open.newest()?;
    let tables = catalog.tables();
    locked(&state.expiry).retain(|id, _| tables.iter().any(|t| t.index_ids.contains(id)));
    let mut units = Vec::new();
    for table in tables.into_iter().filter(|t| t.meta.retain.is_some()) {
        let ids = table.index_ids.iter().enumerate().filter(|(at, _)| {
            *at == table.meta.indexes.len() || table.meta.indexes[*at].name.starts_with("__retain_")
        });
        units.extend(ids.map(|(_, id)| (*id, table.name.clone())));
    }
    drop(catalog);
    let ids = units.iter().map(|&(id, _)| id);
    if sweep.sources.iter().map(|&(id, _)| id).ne(ids.clone()) {
        *sweep = Rotation {
            sources: ids.map(|id| (id, true)).collect(),
            ..Rotation::default()
        };
    }

    for field in [&mut report.expired_rows, &mut report.versions_removed] {
        add(field, 0);
    }
    add(&mut report.removed_records, 0);
    let mut pending = sweep.sources.iter().filter(|(_, busy)| *busy).count();
    let (mut batches, mut owing) = (0, true);
    while batches < 8 && (pending > 0 || owing) {
        let at = sweep.at;
        let next = (at + 1) % (units.len() + 1);
        let batch = match units.get(at) {
            Some((id, name)) if sweep.sources[at].1 => expire(open, state, name, *id, now, report),
            None if owing => owed(open, report),
            _ => {
                sweep.at = next;
                continue;
            }
        };
        // A refusal is this source's alone; the cycle goes on.
        let (committed, more) = match batch {
            Err(Error::MemoryLimitExceeded { .. }) => {
                report.memory_refused = Some(true);
                (false, false)
            }
            Err(Error::DiskLimitExceeded { .. } | Error::DiskFull { .. })
            | Err(Error::SinkBacklogFull { .. }) => (false, false),
            other => other?,
        };
        if let Some((_, busy)) = sweep.sources.get_mut(at) {
            *busy = more;
            pending -= usize::from(!more);
            sweep.expired |= report.expired_rows > Some(0);
            sweep.deferred |= report.deferred > Some(0);
        } else {
            sweep.owed_tried = true;
            owing = more;
        }
        sweep.at = next;
        if committed {
            batches += 1;
            check()?;
        }
    }
    if pending > 0 || !sweep.owed_tried {
        return Ok(Remaining::Ready);
    }
    // A deletion may free a deferred row, even when they were seen in different cycles.
    let remaining = if sweep.expired && sweep.deferred {
        Remaining::Ready
    } else if owing {
        Remaining::Owed
    } else {
        Remaining::Done
    };
    sweep.sources.iter_mut().for_each(|(_, busy)| *busy = true);
    sweep.owed_tried = false;
    sweep.expired = false;
    sweep.deferred = false;
    Ok(remaining)
}

/// One batch of rows past `id`'s bound, from where the last batch of the walk stopped: rows until
/// their records reach [`BATCH`], and at least one. Rows a reference holds are passed by until
/// the walk begins again.
fn expire(
    open: &Open,
    state: &State,
    name: &str,
    id: IndexId,
    now: i64,
    report: &mut MaintenanceReport,
) -> Result<(bool, bool)> {
    let mut staged = open.turn()?.begin()?;
    let catalog = staged.catalog.clone();
    let Some(table) = catalog.table(name).filter(|t| t.index_ids.contains(&id)) else {
        return Ok((false, false));
    };
    let Some(to) = bound(table, id, now)? else {
        return Ok((false, false));
    };
    let cost = 1 + table.index_ids.len() as u64 + table.vectors.len() as u64;
    let after = locked(&state.expiry).get(&id).cloned();
    let mut room = open.quota.lease(0, "expiry keys")?;
    let (mut keys, mut place, mut more) = (Vec::new(), None, false);
    let (start, to) = query::resumed((Unbounded, Included(&to)), after.as_ref(), false);
    for entry in staged.changes.index(id, start, to, false)? {
        if keys.len() as u64 * cost >= BATCH {
            more = true;
            break;
        }
        let (entry, key, _) = entry?;
        room.grow(key.as_bytes().len() as u64 + 64)?;
        place = Some(query::index_place(&entry, &key, &mut room)?.0);
        room.room(&mut keys, 1024)?;
        keys.push(key);
    }
    if keys.is_empty() {
        locked(&state.expiry).remove(&id);
        return Ok((false, false));
    }
    keys.sort();
    let s = staged.work();
    let (done, deferred) =
        stage::expire_keys(name, &keys, s.catalog, s.quota, s.changes, s.partitions)?;
    staged.commit(crate::commit::CommitKind::Bookkeeping)?;
    // The walk goes on from a batch only once it has committed; a failed one is walked again.
    match place.filter(|_| more) {
        Some(place) => locked(&state.expiry).insert(id, place),
        None => locked(&state.expiry).remove(&id),
    };
    add(&mut report.expired_rows, done);
    add(&mut report.removed_records, done * cost);
    add(&mut report.deferred, deferred);
    Ok((true, more))
}

/// One batch of the records owed ranges hold, from the first mark.
fn owed(open: &Open, report: &mut MaintenanceReport) -> Result<(bool, bool)> {
    let mut staged = open.turn()?.begin()?;
    if !open.newest()?.0.any_owed()? {
        report.owed = Some(false);
        return Ok((false, false));
    }
    let asked = std::sync::Arc::new(std::sync::Mutex::new(Reclaim::default()));
    staged.work().changes.reclaim = Some(asked.clone());
    staged.commit(crate::commit::CommitKind::Bookkeeping)?;
    let asked = std::mem::take(&mut *locked(&asked));
    add(&mut report.removed_records, asked.removed);
    add(&mut report.versions_removed, asked.versions);
    report.removal_advanced = Some(report.removal_advanced == Some(true) || asked.advanced);
    let more = open.newest()?.0.any_owed()?;
    report.owed = Some(more);
    Ok((true, more))
}
