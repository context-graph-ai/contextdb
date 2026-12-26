//! Erases the saved row events of rows a `PURGE` or a `DROP TABLE` takes. An erased event keeps
//! its id and nothing else, so the ids kept stay without a gap.

use std::ops::Bound::Unbounded;

use super::select::row_routes;
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Table};
use crate::sql::{self, Statement, ast::AlterAction};
use crate::store::{
    ChangeSet, EventRecord, EventScratch, Key, Read as _, RowHeader, StoredEvent, View,
};
use crate::types::event::{Change, EventId, EventType, SchemaObject};
use crate::types::{Damage, Result, TxId, Value};

/// A single walk covers every table dropped by this transaction. Both walks remember the
/// tables of every row header, including old purge notices, only after a complete walk.
pub(crate) fn erase_table(changes: &mut ChangeSet, saved: &mut Option<u128>) -> Result<()> {
    let dropped = changes
        .dropped_tables()
        .fold(0, |bits, id| bits | id.event_bit());
    if dropped == 0 || saved.is_some_and(|bits| bits & dropped == 0) {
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
            if dropped & bit != 0 && changes.dropped_tables().any(|id| id == header.table) {
                changes.erase_event(id)?;
            }
        }
        Ok(true)
    })?;
    *saved = Some(seen);
    Ok(())
}

/// Current columns in order, each under the name it had when this event was written.
/// None means the column was added later, even if its name was used before.
pub(crate) struct SavedRow<'a> {
    id: EventId,
    record: EventRecord<'a>,
    header: RowHeader<'a>,
    key: &'a Key,
    names: &'a [Option<String>],
    /// Whether the table has kept the versions of deleted rows ever since this event.
    versions_kept: bool,
}

/// Step back through a table's declarations in the same walk as its rows. A dropped
/// column is already absent from the mapping. Only a rename or addition can change it.
fn before_alter(
    first: &View,
    record: EventRecord<'_>,
    (names, versions_kept): (&mut [Option<String>], &mut bool),
    held: &mut Lease,
    quota: &Quota,
) -> Result<()> {
    let mut scratch = EventScratch::new(held.split(0));
    let damaged = || first.damaged(Damage::AlterEvent);
    let Change::Schema {
        object: SchemaObject::Table,
        name,
        statement,
        ..
    } = record.change(first, &mut scratch)?.ok_or_else(damaged)?
    else {
        return Ok(());
    };
    let (Statement::AlterTable(alter), _parsed, _) = sql::parse(statement, quota)? else {
        return Err(damaged());
    };
    if alter.table != name {
        return Err(damaged());
    }
    let (after, before) = match alter.action {
        AlterAction::RenameColumn { from, to } => (to, Some(from)),
        AlterAction::AddColumn(column) => (column.name, None),
        AlterAction::DropRetain | AlterAction::SetHistory(_) => {
            *versions_kept = false;
            return Ok(());
        }
        _ => return Ok(()),
    };
    if let Some(slot) = names.iter_mut().find(|n| n.as_ref() == Some(&after)) {
        held.grow(before.as_ref().map_or(0, String::capacity) as u64)?;
        held.shrink(std::mem::replace(slot, before).map_or(0, |s| s.capacity()) as u64);
    }
    Ok(())
}

/// A key taken by row or version loses every event, even an earlier purge notice. Its
/// older events can name other values for children to follow. For the remaining keys,
/// let `gone` choose the individual copies. `passed` is given the bytes of each event read.
pub(crate) fn erase_taken(
    changes: &mut ChangeSet,
    saved: &mut Option<u128>,
    (table, history): (&Table, Option<&[bool]>),
    quota: &Quota,
    passed: impl FnMut(u64) -> Result<()>,
    mut gone: impl FnMut(&mut ChangeSet, SavedRow<'_>) -> Result<()>,
    mut follow: impl FnMut(&mut ChangeSet, &[Value]) -> Result<()>,
) -> Result<()> {
    if saved.is_some_and(|bits| bits & table.id.event_bit() == 0) {
        return Ok(());
    }
    let columns = &table.meta.columns;
    let bytes = columns
        .iter()
        .map(|c| size_of::<Option<String>>() + c.name.len())
        .sum::<usize>();
    let mut held = quota.lease(bytes as u64, "purge column names")?;
    let mut names: Vec<_> = columns.iter().map(|c| Some(c.name.clone())).collect();
    let first = changes.first().clone();
    let mut seen = 0;
    let mut versions_kept = table.keeps_deleted();
    first.walk_events_newest_first(None, &mut held.split(0), passed, &mut |event| {
        let (id, record) = (event.id, event.record);
        let Some(header) = record.row_header() else {
            if record.event_type() == EventType::SchemaAlter
                && record.subject() == Some(table.name.as_str())
            {
                let state = (&mut names[..], &mut versions_kept);
                before_alter(&first, record, state, &mut held, quota)?;
            }
            return Ok(true);
        };
        seen |= header.table.event_bit();
        if header.table != table.id {
            return Ok(true);
        }
        let _held = quota.lease(header.key.len() as u64, "purge event")?;
        let key = Key::from_bytes(header.key);
        let row = SavedRow {
            id,
            record,
            header,
            key: &key,
            names: &names,
            versions_kept,
        };
        if changes.noted(b'N', table.id, &key, quota)? {
            if let Some(columns) = history
                && record.event_type() != EventType::RowPurge
            {
                let mut decoded = quota.lease(0, "purge event")?;
                let (values, _) = saved_values(&first, table, &row, columns, &[], &mut decoded)?;
                follow(changes, &values)?;
            }
            changes.erase_event(id)?;
        } else if record.event_type() != EventType::RowPurge {
            gone(changes, row)?;
        }
        Ok(true)
    })?;
    *saved = Some(seen);
    Ok(())
}

/// An event goes with the first version its row left after it, when it is sure to be of that row or
/// leaves out a column the condition needs. Otherwise, where versions were not kept all along,
/// erases each saved copy that `passes`, and hands `each` its key, and its row unless that was a
/// doubt; one that may be of the row that has the key now, only if the copy itself meets the
/// condition. If `reach` lists keys, reads event bodies only for those keys.
/// If the event left out a column the condition needs, tells `passes` the condition is
/// undecidable.
pub(crate) fn erase_gone(
    (catalog, table): (&Catalog, &Table),
    reach: Option<&[Key]>,
    (wanted, condition): (&[bool], &[bool]),
    quota: &Quota,
    mut passes: impl FnMut(&mut ChangeSet, &[Value], bool) -> Result<Option<bool>>,
    mut each: impl FnMut(&mut ChangeSet, &Key, Option<&[Value]>) -> Result<()>,
) -> Result<impl FnMut(&mut ChangeSet, SavedRow<'_>) -> Result<()>> {
    let routed = row_routes(catalog, table.id, None).next().is_some();
    Ok(move |changes: &mut ChangeSet, saved: SavedRow<'_>| {
        let key = saved.key;
        let first = changes.first();
        if reach.is_some_and(|keys| keys.binary_search(key).is_err()) {
            return Ok(());
        }
        // The event is of the row that the first version left after it is of, unless that row
        // ended before.
        let (commit, change) = (saved.id.commit(), saved.record.event_type());
        let deleted = change == EventType::RowDelete;
        let next = first.next_version(table.id, key, TxId(commit.0 + u64::from(!deleted)))?;
        let in_use = first.contains(table.id, key)?;
        let known = in_use || next.is_some();
        // It ended with its delete, or by the first start or end of a row under this key after the
        // event: the walk is newest first and has noted it.
        let mut ended = deleted.then(|| key.version_key(commit));
        if known {
            if !deleted {
                let later = key.version_key(TxId(commit.0 + 1));
                let noted = changes.noted_from(b'O', table.id, &later, quota)?;
                ended = noted.map(|(at, _)| at).filter(|at| at.starts_with(key));
            }
            if deleted || change == EventType::RowInsert {
                changes.note(b'O', table.id, &key.version_key(commit))?;
            }
        }
        let of_erased = match &next {
            Some(version) if ended.as_ref().is_none_or(|at| at >= version) => {
                changes.noted(b'E', table.id, version, quota)?
            }
            _ => false,
        };
        if known && saved.versions_kept || of_erased && deleted {
            return if of_erased {
                changes.erase_event(saved.id)
            } else {
                Ok(())
            };
        }
        let of_row_there = in_use && ended.is_none();
        let first = changes.first();
        let mut decoded = quota.lease(0, "purge event")?;
        let (row, undecidable) =
            saved_values(first, table, &saved, wanted, condition, &mut decoded)?;
        // Another row, which left no version, may have had the key between the event and that
        // version. So what the event says decides, and the version where it says nothing.
        if undecidable && of_erased {
            return changes.erase_event(saved.id);
        }
        if undecidable && of_row_there {
            return Ok(());
        }
        let Some(sure) = passes(changes, &row, undecidable)? else {
            return Ok(());
        };
        // Whoever hears that a key is purged drops the row that has it now.
        if routed && !in_use && !of_erased {
            super::rows::note_purge(changes, saved.header, saved.id, quota)?;
        }
        changes.erase_event(saved.id)?;
        each(changes, key, sure.then_some(&row))
    })
}

/// Use a default only for a known later addition. If retention took a rename and a
/// condition column cannot be recovered, the condition is still undecidable.
fn saved_values(
    first: &View,
    table: &Table,
    saved: &SavedRow<'_>,
    wanted: &[bool],
    condition: &[bool],
    decoded: &mut Lease,
) -> Result<(Vec<Value>, bool)> {
    let names = saved.names;
    let header = saved.header;
    let (mut values, _) = saved.record.row_values(first, decoded, |name| {
        names
            .iter()
            .zip(wanted)
            .any(|(col, &used)| used && col.as_deref() == Some(name))
    })?;
    decoded.grow((names.len() * size_of::<Value>()) as u64)?;
    let mut row = vec![Value::Null; names.len()];
    let mut undecidable = false;
    let rules = &table.rules;
    for (at, name) in names.iter().enumerate().filter(|(at, _)| wanted[*at]) {
        let Some(name) = name else {
            row[at] = table.value_for_missing_cell(at, decoded)?;
            continue;
        };
        if let Some(value) = values.remove(name) {
            row[at] = value;
        } else if rules
            .scope_labels
            .as_ref()
            .is_some_and(|(label, _)| *label == at)
            && let Some(text) = header.access.label
        {
            decoded.grow(text.len() as u64)?;
            row[at] = Value::Text(text.to_owned());
        } else if rules.context_column == Some(at)
            && let Some(context) = header.access.context
        {
            row[at] = Value::Uuid(context.0);
        } else if rules.acl.as_ref().is_some_and(|(grant, ..)| *grant == at)
            && let Some(grant) = header.access.grant
        {
            row[at] = Value::Uuid(grant);
        } else if condition.get(at) == Some(&true) {
            undecidable = true;
        }
    }
    Ok((row, undecidable))
}
