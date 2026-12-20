//! Erases the saved row events of rows a `PURGE` or a `DROP TABLE` takes. An erased event keeps
//! its id and nothing else, so the ids kept stay without a gap.

use std::ops::Bound::{Excluded, Unbounded};

use crate::memory::Quota;
use crate::schema::{Catalog, Table};
use crate::store::{ChangeSet, Key, Read as _, RowHeader, StoredEvent, TableId};
use crate::types::event::{EventId, EventType};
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
        let base = changes.base();
        base.events_oldest_first((after, Unbounded), &mut |id, bytes| {
            if let StoredEvent::Kept(record) = base.read_event(bytes)?
                && let Some(header) = record.row_header()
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
        if found < ERASE_BATCH {
            return Ok(());
        }
        after = Excluded(batch[found - 1]);
    }
}

/// For rows that are gone and keep no version: erases each saved copy that `passes`, and hands
/// `each` its key and row. `reach` lists the keys a condition can reach. The body of any other key
/// is not read. A saved copy supplies only the columns needed for the condition, visibility
/// and references. A condition cannot match a copy that omitted a column it names.
pub(crate) fn erase_gone(
    changes: &mut ChangeSet,
    (catalog, table): (&Catalog, &Table),
    reach: Option<&[Key]>,
    (wanted, condition): (&[bool], &[bool]),
    quota: &Quota,
    passes: &mut dyn FnMut(&mut ChangeSet, &[Value]) -> Result<bool>,
    each: &mut Taken<'_>,
) -> Result<()> {
    let first = changes.first().clone();
    let routed = super::select::row_routes(catalog, table.id, None)
        .next()
        .is_some();
    let mut cover = quota.peak_lease("purge event row")?;
    first.events_oldest_first((Unbounded, Unbounded), &mut |id, bytes| {
        let StoredEvent::Kept(record) = first.read_event(bytes)? else {
            return Ok(true);
        };
        let Some(header) = record.row_header() else {
            return Ok(true);
        };
        if header.table != table.id || record.event_type() == EventType::RowPurge {
            return Ok(true);
        }
        let mut decoded = quota.lease(header.key.len() as u64, "purge event")?;
        let key = Key::from_bytes(header.key);
        if reach.is_some_and(|keys| keys.binary_search(&key).is_err())
            || first.contains(table.id, &key)?
            || first
                .versions(table.id, &key, &mut cover)?
                .next()
                .transpose()?
                .is_some()
        {
            return Ok(true);
        }
        let columns = &table.meta.columns;
        let needs = |read: &[bool], name: &str| {
            columns
                .iter()
                .zip(read)
                .any(|(col, &used)| used && col.name == name)
        };
        let (mut values, omitted) =
            record.row_values(&first, &mut decoded, |name| needs(wanted, name))?;
        if omitted.iter().any(|name| needs(condition, name)) {
            return Ok(true);
        }
        decoded.grow((columns.len() * size_of::<Value>()) as u64)?;
        let mut row = vec![Value::Null; columns.len()];
        for (at, column) in columns.iter().enumerate().filter(|(at, _)| wanted[*at]) {
            if let Some(value) = values.remove(&column.name) {
                row[at] = value;
            } else if !omitted.contains(&column.name) {
                row[at] = table.default_value(at, &mut decoded)?;
            } else if let Some((label, _)) = &table.rules.scope_labels
                && *label == at
                && let Some(text) = header.access.label
            {
                // Of the access fields only a text label can exceed the inline limit.
                decoded.grow(text.len() as u64)?;
                row[at] = Value::Text(text.to_owned());
            }
        }
        if !passes(changes, &row)? {
            return Ok(true);
        }
        if routed && !changes.noted(b'V', table.id, &key, quota)? {
            // The first view keeps the access header of the matching event until the notice is saved.
            let _held = quota.lease(12, "purged event id")?;
            let mut saved = [0; 12];
            saved[..8].copy_from_slice(&id.commit().get().to_le_bytes());
            saved[8..].copy_from_slice(&id.index().to_le_bytes());
            changes.queue(b'P', table.id, &Key::from_bytes(&saved))?;
        }
        changes.erase_event(id)?;
        each(changes, &key, &row)?;
        Ok(true)
    })
}
