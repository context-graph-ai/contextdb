//! The one removal loop: rows past their table's `RETAIN` bound, deleted as a statement deletes
//! them, and the records owed ranges hold, a batch of at most [`BATCH`] records at a time. A
//! cycle runs at most eight batches, taking the sources in turn, and looks for a cancel between
//! them.
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Mutex;

use super::{MaintenanceReport, State};
use crate::commit::Open;
use crate::schema::{Catalog, Table};
use crate::store::{BATCH, ChangeSet, IndexId, Key, Keys, Read, Reclaim};
use crate::system::locked;
use crate::types::{Error, Result, RetainUnit, TxId, Value};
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
    commit: Option<TxId>,
    started_now: Option<i64>,
}

impl Rotation {
    fn restart(&mut self) {
        self.sources.iter_mut().for_each(|(_, busy)| *busy = true);
        self.owed_tried = false;
        self.expired = false;
        self.deferred = false;
        self.started_now = None;
    }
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

fn newly_due(
    read: &impl Read,
    catalog: &Catalog,
    units: &[(IndexId, String)],
    started_now: i64,
    now: i64,
) -> Result<bool> {
    for (id, name) in units {
        let id = *id;
        let table = catalog.table(name).unwrap();
        let Some(to) = bound(table, id, now)? else {
            continue;
        };
        let from = bound(table, id, started_now)?;
        if from.as_ref().is_some_and(|from| from >= &to) {
            continue;
        }
        let from = from.as_ref().map_or(Unbounded, Excluded);
        let mut entries = read.counted(Keys::Index(id), from, Included(&to))?;
        if entries.next().transpose()?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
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
    let (view, catalog) = open.newest()?;
    let mut expected = Some(view.commit());
    drop(view);
    let tables = catalog.tables();
    let mut units = Vec::new();
    for table in tables.into_iter().filter(|t| t.meta.retain.is_some()) {
        let ids = table.index_ids.iter().enumerate().filter(|(at, _)| {
            *at == table.meta.indexes.len() || table.meta.indexes[*at].name.starts_with("__retain_")
        });
        units.extend(ids.map(|(_, id)| (*id, table.name.clone())));
    }
    let ids = units.iter().map(|&(id, _)| id);
    let changed = sweep.sources.iter().map(|&(id, _)| id).ne(ids.clone());
    if changed || sweep.commit != expected {
        locked(&state.expiry).clear();
        sweep.restart();
    }
    if changed {
        sweep.sources = ids.map(|id| (id, true)).collect();
        sweep.at = 0;
    }
    drop(catalog);
    let started_now = *sweep.started_now.get_or_insert(now);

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
            Some((id, name)) if sweep.sources[at].1 => {
                expire(open, state, name, *id, now, report, &mut expected)
            }
            None if owing => owed(open, report, &mut expected),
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
    let (view, catalog) = open.newest()?;
    let commit = Some(view.commit());
    let remaining = if expected != commit {
        // A write between batches can change rows we already passed.
        locked(&state.expiry).clear();
        sweep.restart();
        Remaining::Ready
    } else if pending > 0 || !sweep.owed_tried {
        Remaining::Ready
    } else {
        // A deletion may free a deferred row, even when they were seen in different cycles.
        let ready = sweep.expired && sweep.deferred
            || (now > started_now && newly_due(&view, &catalog, &units, started_now, now)?);
        sweep.restart();
        if ready {
            Remaining::Ready
        } else if owing {
            Remaining::Owed
        } else {
            Remaining::Done
        }
    };
    sweep.commit = commit;
    Ok(remaining)
}

/// The commit this batch will leave if no other write has come in.
fn after_batch(expected: Option<TxId>, changes: &ChangeSet) -> Option<TxId> {
    let base = changes.base().commit();
    let after = if changes.is_empty() {
        base
    } else {
        changes.commit_number()
    };
    (expected == Some(base)).then_some(after)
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
    expected: &mut Option<TxId>,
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
    let after = after_batch(*expected, s.changes);
    staged.commit(crate::commit::CommitKind::Bookkeeping)?;
    *expected = after;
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
fn owed(
    open: &Open,
    report: &mut MaintenanceReport,
    expected: &mut Option<TxId>,
) -> Result<(bool, bool)> {
    let mut staged = open.turn()?.begin()?;
    if !open.newest()?.0.any_owed()? {
        report.owed = Some(false);
        return Ok((false, false));
    }
    let asked = std::sync::Arc::new(std::sync::Mutex::new(Reclaim::default()));
    let changes = staged.work().changes;
    changes.reclaim = Some(asked.clone());
    let after = after_batch(*expected, changes);
    staged.commit(crate::commit::CommitKind::Bookkeeping)?;
    *expected = after;
    let asked = std::mem::take(&mut *locked(&asked));
    add(&mut report.removed_records, asked.removed);
    add(&mut report.versions_removed, asked.versions);
    report.removal_advanced = Some(report.removal_advanced == Some(true) || asked.advanced);
    let more = open.newest()?.0.any_owed()?;
    report.owed = Some(more);
    Ok((true, more))
}
