//! Erases the saved row events of rows a `PURGE` or a `DROP TABLE` takes. An erased event keeps
//! its id and nothing else, so the ids kept stay without a gap.

use std::cell::RefCell;
use std::ops::Bound::{Excluded, Unbounded};

use crate::memory::{Lease, PeakLease, Quota};
use crate::schema::Table;
use crate::store::{
    ChangeSet, EventRecord, Key, Read as _, RowHeader, StoredEvent, TableId, View, read_event,
};
use crate::types::event::EventId;
use crate::types::{Result, Value};

/// What an erase does with the key and row of a saved copy it takes.
pub(crate) type Taken<'a> = dyn FnMut(&mut ChangeSet, &Key, &[Value]) -> Result<()> + 'a;

/// How many events one walk of the log gathers before it erases them.
const ERASE_BATCH: usize = 256;

/// Erases the row events of every key this PURGE took, 256 at a time. A key taken only by its
/// saved row events, with no row or version left, had each of those chosen by `erase_gone`.
pub(crate) fn erase_taken(changes: &mut ChangeSet, quota: &Quota) -> Result<()> {
    erase_where(changes, quota, &mut |changes, header| {
        changes.noted(b'N', header.table, &Key::from_bytes(header.key), quota)
    })
}

/// Erases every row event of a dropped table.
pub(crate) fn erase_table(changes: &mut ChangeSet, table: TableId, quota: &Quota) -> Result<()> {
    erase_where(changes, quota, &mut |_, header| Ok(header.table == table))
}

/// Erases each row event whose header `chosen` picks: the log is walked for at most
/// [`ERASE_BATCH`] of them at a time, which are then erased, and the walk goes on after them.
fn erase_where(
    changes: &mut ChangeSet,
    quota: &Quota,
    chosen: &mut dyn FnMut(&ChangeSet, &RowHeader<'_>) -> Result<bool>,
) -> Result<()> {
    let _held = quota.lease((ERASE_BATCH * size_of::<EventId>()) as u64, "erased events")?;
    let mut after = Unbounded;
    loop {
        let (mut batch, mut found) = ([EventId::new(crate::types::TxId(0), 0); ERASE_BATCH], 0);
        let mut last = None;
        let base = changes.base().clone();
        base.events_oldest_first((after, Unbounded), &mut |id, bytes| {
            last = Some(id);
            let record =
                read_event(bytes).ok_or_else(|| base.damaged("an invalid event record"))?;
            let header = match record {
                StoredEvent::Kept(record) => record.row_header(),
                StoredEvent::Erased => None,
            };
            if let Some(header) = header
                && chosen(changes, &header)?
            {
                batch[found] = id;
                found += 1;
            }
            Ok(found < ERASE_BATCH)
        })?;
        for id in &batch[..found] {
            changes.erase_event(*id)?;
        }
        match last {
            Some(last) if found == ERASE_BATCH => after = Excluded(last),
            _ => return Ok(()),
        }
    }
}

/// For rows that are gone and keep no version: erases each saved copy that `passes`, and hands
/// `each` its key and row. `reach` lists the keys a condition can reach. The body of any other key
/// is not read.
pub(crate) fn erase_gone(
    slot: &RefCell<&mut ChangeSet>,
    table: &Table,
    reach: Option<&[Key]>,
    quota: &Quota,
    passes: &mut dyn FnMut(&[Value]) -> Result<bool>,
    each: &mut Taken<'_>,
) -> Result<()> {
    let first = slot.borrow().first().clone();
    let mut cover = quota.peak_lease("purge event row")?;
    first.events_oldest_first((Unbounded, Unbounded), &mut |id, bytes| {
        let record = read_event(bytes).ok_or_else(|| first.damaged("an invalid event record"))?;
        let StoredEvent::Kept(record) = record else {
            return Ok(true);
        };
        let given = (&first, table, reach);
        let Some(gone) = gone_copy_to_erase(given, &record, (quota, &mut cover), passes)? else {
            return Ok(true);
        };
        let changes = &mut **slot.borrow_mut();
        changes.erase_event(id)?;
        each(changes, &gone.key, &gone.row)?;
        Ok(true)
    })
}

/// A saved copy `erase_gone` erases: its key, and its row charged to `_decoded`.
struct GoneCopy {
    key: Key,
    row: Vec<Value>,
    _decoded: Lease,
}

/// The saved copy in `record` if it is one `erase_gone` erases: a row event of `table` whose
/// key `reach` lists, whose row is gone and keeps no version, and whose row `passes`.
fn gone_copy_to_erase(
    (first, table, reach): (&View, &Table, Option<&[Key]>),
    record: &EventRecord<'_>,
    (quota, cover): (&Quota, &mut PeakLease),
    passes: &mut dyn FnMut(&[Value]) -> Result<bool>,
) -> Result<Option<GoneCopy>> {
    let Some(header) = record
        .row_header()
        .filter(|header| header.table == table.id)
    else {
        return Ok(None);
    };
    let mut decoded = quota.lease(header.key.len() as u64, "purge event")?;
    let key = Key::from_bytes(header.key);
    if reach.is_some_and(|keys| keys.binary_search(&key).is_err())
        || first.row(table.id, &key, cover)?.is_some()
        || first
            .versions(table.id, &key, cover)?
            .next()
            .transpose()?
            .is_some()
    {
        return Ok(None);
    }
    let mut values = record.row_values(first, &mut decoded, |_| true)?;
    let columns = table.meta.columns.iter().zip(&table.missing);
    let row: Vec<_> = columns
        .map(|(column, missing)| {
            values
                .remove(&column.name)
                .unwrap_or_else(|| missing.clone())
        })
        .collect();
    Ok(passes(&row)?.then_some(GoneCopy {
        key,
        row,
        _decoded: decoded,
    }))
}
