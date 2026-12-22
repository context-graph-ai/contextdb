//! Erases the saved row events of rows a `PURGE` or a `DROP TABLE` takes. An erased event keeps
//! its id and nothing else, so the ids kept stay without a gap.

use std::ops::Bound::Unbounded;

use super::select::row_routes;
use crate::memory::Quota;
use crate::schema::{Catalog, Table};
use crate::store::{ChangeSet, EventRecord, Key, Read as _, RowHeader, StoredEvent, TableId};
use crate::types::event::{EventId, EventType};
use crate::types::{Result, Value};

/// Walk the original log so that writing a part cannot disturb the cursor. Remember the
/// tables of every row header, including old purge notices, only after a complete walk.
fn walk(
    changes: &mut ChangeSet,
    saved: &mut Option<u128>,
    wanted: u128,
    mut each: impl FnMut(&mut ChangeSet, EventId, EventRecord<'_>, RowHeader<'_>) -> Result<()>,
) -> Result<()> {
    if wanted == 0 || saved.is_some_and(|bits| bits & wanted == 0) {
        return Ok(());
    }
    let first = changes.first().clone();
    let mut seen = 0;
    first.events_oldest_first((Unbounded, Unbounded), &mut |id, bytes| {
        if let StoredEvent::Kept(record) = first.read_event(bytes)?
            && let Some(header) = record.row_header()
        {
            let bit = header.table.event_bit();
            seen |= bit;
            if wanted & bit != 0 {
                each(changes, id, record, header)?;
            }
        }
        Ok(true)
    })?;
    *saved = Some(seen);
    Ok(())
}

/// A single walk covers every table dropped by this transaction.
pub(crate) fn erase_table(changes: &mut ChangeSet, saved: &mut Option<u128>) -> Result<()> {
    let dropped = changes
        .dropped_tables()
        .fold(0, |bits, id| bits | id.event_bit());
    walk(changes, saved, dropped, |changes, id, _, header| {
        if changes.dropped_tables().any(|id| id == header.table) {
            changes.erase_event(id)?;
        }
        Ok(())
    })
}

type SavedRow<'a> = (EventId, EventRecord<'a>, RowHeader<'a>, &'a Key);

/// A key taken by row or version loses every event, even an earlier purge notice. For
/// the remaining keys, let `gone` choose the individual copies.
pub(crate) fn erase_taken(
    changes: &mut ChangeSet,
    saved: &mut Option<u128>,
    table: TableId,
    quota: &Quota,
    mut gone: impl FnMut(&mut ChangeSet, SavedRow<'_>) -> Result<()>,
) -> Result<()> {
    let wanted = table.event_bit();
    walk(changes, saved, wanted, |changes, id, record, header| {
        if header.table != table {
            return Ok(());
        }
        let _held = quota.lease(header.key.len() as u64, "purge event")?;
        let key = Key::from_bytes(header.key);
        if changes.noted(b'N', table, &key, quota)? {
            changes.erase_event(id)?;
        } else if record.event_type() != EventType::RowPurge {
            gone(changes, (id, record, header, &key))?;
        }
        Ok(())
    })
}

/// For rows that are gone and keep no version, erases each saved copy that `passes`, and hands
/// `each` its key and row. If `reach` lists keys, reads event bodies only for those keys.
/// If the event left out a column the condition needs, tells `passes` the condition is
/// undecidable.
pub(crate) fn erase_gone(
    (catalog, table): (&Catalog, &Table),
    reach: Option<&[Key]>,
    (wanted, condition): (&[bool], &[bool]),
    quota: &Quota,
    mut passes: impl FnMut(&mut ChangeSet, &[Value], bool) -> Result<bool>,
    mut each: impl FnMut(&mut ChangeSet, &Key, &[Value]) -> Result<()>,
) -> Result<impl FnMut(&mut ChangeSet, SavedRow<'_>) -> Result<()>> {
    let routed = row_routes(catalog, table.id, None).next().is_some();
    let mut cover = quota.peak_lease("purge event row")?;
    Ok(move |changes: &mut ChangeSet, saved: SavedRow<'_>| {
        let (id, record, header, key) = saved;
        let first = changes.first();
        if reach.is_some_and(|keys| keys.binary_search(key).is_err())
            || first.contains(table.id, key)?
            || first
                .versions(table.id, key, &mut cover)?
                .next()
                .transpose()?
                .is_some()
        {
            return Ok(());
        }
        let mut decoded = quota.lease(0, "purge event")?;
        let columns = &table.meta.columns;
        let needs = |read: &[bool], name: &str| {
            columns
                .iter()
                .zip(read)
                .any(|(col, &used)| used && col.name == name)
        };
        let (mut values, omitted) =
            record.row_values(first, &mut decoded, |name| needs(wanted, name))?;
        let undecidable = omitted.iter().any(|name| needs(condition, name));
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
        if !passes(changes, &row, undecidable)? {
            return Ok(());
        }
        if routed && !changes.noted(b'V', table.id, key, quota)? {
            // The first view keeps the access header of the matching event until the notice is saved.
            let _held = quota.lease(12, "purged event id")?;
            changes.queue(b'P', table.id, &Key::from_bytes(&id.to_le_bytes()))?;
        }
        changes.erase_event(id)?;
        each(changes, key, &row)
    })
}
