//! Saves, in the commit's own write, one event for each row of a commit that a route selects,
//! and a schedule's tick, whether or not a route takes it. The event names every route that
//! selected it, so a later DROP ROUTE does not take a delivery back. A row that no route selects
//! saves nothing.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound::Included;

use super::select::{ListeningRoute, job_routes, row_routes};
use crate::memory::{Lease, Quota};
use crate::query;
use crate::schema::{Catalog, RowRead, Table};
use crate::store::{
    Access, Cell, ChangeSet, ChangedRow, ChangedTable, EventRoute, Key, NOTE, PurgedRow, Read as _,
    Row, RowHeader, StoredEvent, TableId, View,
};
use crate::types::RowOperation::{self, Delete, Insert, Update};
use crate::types::event::{Commit, EventId};
use crate::types::{
    Ceiling, ColumnType, ContextId, Damage, Error, Result, SinkOverflowPolicy, TxId, Value, excerpt,
};
use crate::user_texts::MemoryHelp;

/// Saves rows in table and key order and returns whether to wake delivery. Each route tests
/// the row as the commit leaves it, or the removed row for a delete.
pub(crate) fn stage_row_events(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    catalog: &Catalog,
    quota: &Quota,
    inline: Ceiling,
) -> Result<bool> {
    let mut held = quota.lease(0, "routed rows")?;
    let listens = |table: &ChangedTable| {
        [Insert, Update, Delete].into_iter().any(|op| {
            table.ops.may_include(op) && row_routes(catalog, table.id, Some(op)).next().is_some()
        })
    };
    let (mut routed, mut access_kept) = (Vec::new(), Vec::new());
    for table in changes.changed_tables().filter(listens) {
        held.reserve(&mut routed)?;
        routed.push(table.id);
        // When no INSERT wrote the table, each of its updated rows is the row its key held.
        let fixed = catalog.by_id(table.id).is_some_and(access_fixed);
        if fixed && !table.written_by.may_include(Insert) {
            held.reserve(&mut access_kept)?;
            access_kept.push(table.id);
        }
    }
    if routed.is_empty() {
        return Ok(false);
    }
    // In id order, as the changed tables are.
    let is_routed = |id: TableId| routed.binary_search(&id).is_ok();
    let mut staged = Vec::new();
    for (table, key, values, new_key) in changes.rows_changed() {
        if is_routed(table) {
            held.grow(key.as_bytes().len() as u64 + 64)?;
            held.reserve(&mut staged)?;
            staged.push((table, key.clone(), values.is_some(), new_key));
        }
    }
    // A transaction written through to disk finds its rows by their notes. A key absent when
    // the transaction began is new; a deleted row is read as it was when it began.
    let (first, mut after) = (changes.first().clone(), vec![b'N']);
    let mut read = quota.peak_lease("routed row")?;
    let mut staged = staged.into_iter();
    let mut chosen = Vec::new();
    let mut waiting = BTreeMap::new();
    let mut always = Vec::new();
    let mut inserted = None;
    loop {
        let (id, key, mut present, new_key) = match inserted.take().or_else(|| staged.next()) {
            Some(row) => row,
            None if changes.streaming() => {
                let cover = (quota, &mut read);
                let next = changes.next_written(&*changes, &mut after, &is_routed, cover)?;
                let Some((id, key, row)) = next else {
                    break;
                };
                let new_key = !first.contains(id, &key)?;
                (id, key, row.is_some(), new_key)
            }
            None => break,
        };
        // A row in the place of one deleted in this commit is another row: the event of the
        // delete comes first, then that of its insert.
        if present && !new_key && changes.replaces_deleted(id, &key, quota)? {
            inserted = Some((id, key.clone(), true, true));
            present = false;
        }
        let Some(op) = row_operation(present, new_key) else {
            continue;
        };
        let Some(table) = catalog.by_id(id) else {
            continue;
        };
        let mut row = ChangedRow {
            table: id,
            table_name: &table.name,
            key: &key,
            operation: op,
            columns: &table.meta.columns,
            missing: &table.missing,
            access: Access::default(),
            access_before: None,
            event_excluded: &table.rules.event_excluded_columns,
        };
        let routes = (&mut chosen, &mut always);
        select_routes((changes, catalog, table), &row, routes, (&mut held, quota))?;
        if chosen.is_empty() {
            continue;
        }
        let mut access_lease = held.split(0);
        let values = access_values(table, |at| {
            changes.with_changed_value(&row, at, &mut access_lease, |value, held| {
                if let Cow::Borrowed(value) = value {
                    held.grow(crate::types::heap_bytes(value))?;
                }
                Ok(value.into_owned())
            })
        })?;
        row.access = access(&values);
        // Compare with the first view even if the transaction updated this key several times,
        // unless the row's table keeps every row's access as it was in this write.
        let (old, before);
        let kept = access_kept.binary_search(&id).is_ok();
        if op == Update && values.iter().any(Option::is_some) && !kept {
            old = first
                .row(id, &key, &mut read)?
                .ok_or_else(|| first.damaged(Damage::ChangedRow))?;
            before = stored_access(&first, table, &old, &mut access_lease)?;
            let previous = access(&before);
            row.access_before = (previous != row.access).then_some(previous);
        }
        let event = changes.put_row_event(commit, &row, &chosen, &always, inline)?;
        count_routes(&mut waiting, &chosen, event, &mut held)?;
    }
    save_waiting(changes, catalog, waiting, false)
}

/// Saves one tick and counts every selected route at its destination.
/// Returns whether any route selected the tick.
pub(crate) fn save_job_event(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    catalog: &Catalog,
    kind: crate::types::event::EventType,
    name: &str,
    count: u64,
    quota: &Quota,
) -> Result<bool> {
    let mut held = quota.lease(0, "routed tick")?;
    let mut chosen = Vec::new();
    for listening in job_routes(catalog, kind, name) {
        choose(&mut chosen, listening, &mut held)?;
    }
    let event = changes.put_job_event(commit, kind, name, count, &chosen)?;
    let mut waiting = BTreeMap::new();
    count_routes(&mut waiting, &chosen, event, &mut held)?;
    save_waiting(
        changes,
        catalog,
        waiting,
        kind != crate::types::event::EventType::ScheduleDue,
    )
}

/// First event, number of deliveries and bytes billed, counted once per route.
type Waiting<'a> = BTreeMap<&'a str, (EventId, u64, u64)>;

fn count_routes<'a>(
    waiting: &mut Waiting<'a>,
    chosen: &[EventRoute<'a>],
    (event, bill): (EventId, u64),
    held: &mut Lease,
) -> Result<()> {
    for route in chosen {
        if !waiting.contains_key(route.sink) {
            held.grow(route.sink.len() as u64 + 96)?;
        }
        let (_, count, bytes) = waiting.entry(route.sink).or_insert((event, 0, 0));
        *count += 1;
        *bytes = bytes
            .checked_add(bill)
            .ok_or_else(|| Error::SinkBytesUncountable {
                sink: excerpt(route.sink),
            })?;
    }
    Ok(())
}

/// Adds the new deliveries of each sink and enforces its byte limit. A sink can drop its
/// oldest deliveries on any commit. It cannot refuse a PURGE after readers have been cut off.
/// Returns whether any route selected an event.
fn save_waiting(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    waiting: Waiting<'_>,
    audit: bool,
) -> Result<bool> {
    let routed = !waiting.is_empty();
    for (sink, (first, count, bytes)) in waiting {
        let (_, declared) = catalog
            .sink(sink)
            .ok_or_else(|| changes.damaged(Damage::RouteWithoutSink))?;
        changes.add_waiting(sink, first, count, bytes)?;
        changes.routed.insert(sink.to_owned());
        if audit {
            continue;
        }
        let Some(limit) = declared.max_waiting_bytes else {
            continue;
        };
        if declared.overflow_policy == SinkOverflowPolicy::DropOldest {
            changes.drop_oldest_deliveries(sink, limit)?;
        } else if !changes.purging
            && changes
                .staged_position(sink)?
                .is_some_and(|p| p.waiting_bytes > limit)
        {
            return Err(Error::SinkBacklogFull {
                sink: sink.to_owned(),
            });
        }
    }
    Ok(routed)
}

/// Access columns come from the same values SELECT would read, including defaults of older rows.
fn access_values<T>(
    table: &Table,
    mut read: impl FnMut(usize) -> Result<T>,
) -> Result<[Option<T>; 3]> {
    let [context, label, grant] = table.rules.access_columns();
    Ok([
        context.map(&mut read).transpose()?,
        label.map(&mut read).transpose()?,
        grant.map(read).transpose()?,
    ])
}

/// Whether no statement can change the access columns of a row of `table`: the table is
/// IMMUTABLE, or it declares every access column IMMUTABLE. In a write no INSERT took part in,
/// each updated row of such a table is the row its key held when the write began, with the
/// access it had then.
fn access_fixed(table: &Table) -> bool {
    let rules = &table.rules;
    let fixed = |at: &usize| rules.immutable_columns.contains(at);
    table.meta.immutable || rules.access_columns().iter().flatten().all(fixed)
}

/// Builds the event header from the row's context, scope label and grant, borrowing the label.
fn access<T: std::borrow::Borrow<Value>>(values: &[Option<T>; 3]) -> Access<'_> {
    let [context, label, grant] = values
        .each_ref()
        .map(|value| value.as_ref().map(std::borrow::Borrow::borrow));
    let uuid = |value: Option<&Value>| match value {
        Some(Value::Uuid(id)) => Some(*id),
        _ => None,
    };
    Access {
        context: uuid(context).map(ContextId),
        label: match label {
            Some(Value::Text(label)) => Some(label),
            _ => None,
        },
        grant: uuid(grant),
    }
}

/// Reads the access columns before an update or purge. Only values stored beside the row
/// need loading and a charge to `held`.
fn stored_access<'a>(
    view: &View,
    table: &'a Table,
    row: &'a Row,
    held: &mut Lease,
) -> Result<[Option<Cow<'a, Value>>; 3]> {
    access_values(table, |column| match row.cells.get(column) {
        Some(Cell::Here(value)) => Ok(Cow::Borrowed(value)),
        Some(Cell::Beside(place)) => view.load(place, held).map(Cow::Owned),
        None => Ok(Cow::Borrowed(&table.missing[column])),
    })
}

/// A later round through the followers can select a newer copy. Keep the newest
/// matching event across all rounds, in the framing that next_note reads.
pub(super) fn note_purge(
    changes: &mut ChangeSet,
    header: RowHeader<'_>,
    id: EventId,
    quota: &Quota,
) -> Result<()> {
    let table = header.table.0.to_be_bytes();
    let event = id.to_le_bytes();
    let bytes = 1 + 2 * table.len() + header.key.len() + event.len();
    let _held = quota.lease(bytes as u64, "purged event id")?;
    let note = [&b"P"[..], &table, header.key].concat();
    if let Some(((_, previous), _held)) =
        changes.next_temp(NOTE, (Included(&note), Included(&note)), quota)?
    {
        let bytes = previous[table.len()..]
            .try_into()
            .map_err(|_| changes.damaged(Damage::EventKey))?;
        if EventId::from_le_bytes(bytes) >= id {
            return Ok(());
        }
    }
    let value = [&table[..], &event].concat();
    changes.put_temp(NOTE, &note, &value)
}

/// Saves key-only purge events for erased rows and versions, for keys found only in saved events,
/// and for each earlier row of a key that no row has: whoever hears that a key is purged drops
/// the row that has it. Their notes identify the newest matching copy in the purge's first view.
/// Returns whether to wake delivery.
pub(crate) fn save_purges(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<bool> {
    let routed = changes
        .changed_tables()
        .any(|t| row_routes(catalog, t.id, None).next().is_some());
    if !routed {
        return Ok(false);
    }
    let first = changes.first().clone();
    let mut cover = quota.peak_lease("purged row access")?;
    let mut held = quota.lease(0, "purge routes")?;
    let mut waiting = BTreeMap::new();
    let mut chosen = Vec::new();
    for kind in [b'N', b'P', b'E'] {
        let mut after = vec![kind];
        while let Some((id, noted, _note)) = changes.next_note(kind, &mut after, quota)? {
            let Some(table) = catalog.by_id(id) else {
                continue;
            };
            chosen.clear();
            for listening in row_routes(catalog, id, None) {
                choose(&mut chosen, listening, &mut held)?;
            }
            if chosen.is_empty() {
                continue;
            }
            let damaged = || first.damaged(Damage::PurgedRow);
            let mut scratch = held.split(0);
            let mut save = |key: &Key, access: Access<'_>| {
                let row = (key, access);
                let event = put_purged(changes, commit, table, row, &chosen, &mut held.split(0))?;
                count_routes(&mut waiting, &chosen, event, &mut held)
            };
            if kind != b'P' {
                let (earlier, mut key, mut left) = (kind == b'E', noted, TxId::MAX);
                if earlier {
                    let version = key.as_bytes().split_last_chunk().ok_or_else(damaged)?;
                    left = TxId(u64::from_be_bytes(*version.1));
                    key = Key::from_bytes(version.0);
                }
                let row = match first.row(id, &key, &mut cover)? {
                    Some(_) if earlier => continue,
                    Some(row) => row,
                    None => {
                        let mut versions = first.versions(id, &key, left, &mut cover)?;
                        versions.next().transpose()?.ok_or_else(damaged)?.1
                    }
                };
                if earlier && !row.row_ended {
                    continue;
                }
                let fields = stored_access(&first, table, &row, &mut scratch)?;
                save(&key, access(&fields))?;
            } else {
                let saved =
                    EventId::from_le_bytes(noted.as_bytes().try_into().map_err(|_| damaged())?);
                let found = first.with_event(saved, |bytes| {
                    let StoredEvent::Kept(record) = first.read_event(bytes)? else {
                        return Err(damaged());
                    };
                    let header = record
                        .row_header()
                        .filter(|h| h.table == id)
                        .ok_or_else(damaged)?;
                    scratch.grow(header.key.len() as u64)?;
                    save(&Key::from_bytes(header.key), header.access)
                })?;
                if !found {
                    return Err(damaged());
                }
            }
        }
    }
    save_waiting(changes, catalog, waiting, false)
}

/// Decodes only declared primary-key columns for a purge or a row leaving a sink's view.
/// A child following its parent's purge can have just a hidden storage key.
pub(crate) fn primary_key<'a>(
    view: &View,
    table: &'a Table,
    key: &Key,
    held: &mut Lease,
) -> Result<Vec<(&'a str, Value)>> {
    let width = table.key.len();
    if width == 0 {
        return Ok(Vec::new());
    }
    let damaged = || view.damaged(Damage::RowEvent);
    if !key.has_arity(width) {
        return Err(damaged());
    }
    let bytes = width * (size_of::<Value>() + size_of::<(&str, Value)>());
    held.grow((key.as_bytes().len() + bytes) as u64)?;
    let name = |&at: &usize| table.meta.columns[at].name.as_str();
    let values = key.values().ok_or_else(damaged)?;
    Ok(table.key.iter().map(name).zip(values).collect())
}

/// Saves the erased row's access header and routes with only its declared key in the body.
/// Returns the event id and the bytes billed for each delivery.
fn put_purged(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    table: &Table,
    (key, access): (&Key, Access<'_>),
    routes: &[EventRoute<'_>],
    held: &mut Lease,
) -> Result<(EventId, u64)> {
    let primary_key = primary_key(changes.first(), table, key, held)?;
    let row = PurgedRow {
        table: table.id,
        table_name: &table.name,
        key,
        primary_key: &primary_key,
        access,
    };
    changes.put_purge_event(commit, &row, routes)
}

/// What a commit did to a row, by whether the row is there after it and whether its key was new
/// to the transaction; `None` for a row it made and then deleted.
fn row_operation(present: bool, new_key: bool) -> Option<RowOperation> {
    match (present, new_key) {
        (false, true) => None,
        (false, false) => Some(Delete),
        (true, true) => Some(Insert),
        (true, false) => Some(Update),
    }
}

/// The refusal of a write because a route's WHERE looks into a value that does not fit in the
/// memory left.
fn with_help_of_a_route(mut error: Error) -> Error {
    if let Error::MemoryLimitExceeded { help, .. } = &mut error {
        *help = MemoryHelp::TestAColumnOfItsOwn;
    }
    error
}

/// Puts in `chosen` the routes that select `row`: each route listening to its change whose
/// `WHERE` holds for the row as the commit leaves it, or as it was for a delete.
/// `always` holds the key, purge reference columns, INCLUDE columns and text or JSON a selected
/// function reads.
/// Both lists are charged to `held`.
fn select_routes<'c>(
    (changes, catalog, table): (&ChangeSet, &'c Catalog, &Table),
    row: &ChangedRow<'_>,
    (chosen, always): (&mut Vec<EventRoute<'c>>, &mut Vec<usize>),
    (held, quota): (&mut Lease, &Quota),
) -> Result<()> {
    chosen.clear();
    always.clear();
    for &at in &table.key {
        held.reserve(always)?;
        always.push(at);
    }
    let mut asked = None;
    for listening in row_routes(catalog, row.table, Some(row.operation)) {
        if let Some(condition) = &listening.route.condition {
            let (scope, values) = match &asked {
                Some(asked) => asked,
                None => asked.insert((query::scope(table), changes.changed_values(row, quota)?)),
            };
            if !query::takes(&condition.expr, scope, values).map_err(with_help_of_a_route)? {
                continue;
            }
        }
        let mut keep = |name: &str, included: bool| -> Result<()> {
            let at = table.column(name)?;
            let kind = &table.meta.columns[at].column_type;
            if included || matches!(kind, ColumnType::Text | ColumnType::Json) {
                keep_column(at, always, held)?;
            }
            Ok(())
        };
        for name in &listening.event_type.include_columns {
            keep(name, true)?;
        }
        if let Some((_, sink)) = catalog.sink(&listening.route.sink)
            && let Some(function) = sink.sink_type.function()
            && let RowRead::Columns { columns, .. } =
                &catalog.function_entry(function, changes)?.reads
        {
            for name in columns {
                keep(name, false)?;
            }
        }
        choose(chosen, listening, held)?;
    }
    if !chosen.is_empty() {
        for &at in table
            .rules
            .references
            .iter()
            .filter(|r| r.follows_parent_purge)
            .flat_map(|r| &r.columns)
        {
            keep_column(at, always, held)?;
        }
        for name in catalog.purge_parent_columns(table) {
            keep_column(table.column(name)?, always, held)?;
        }
    }
    Ok(())
}

fn keep_column(at: usize, always: &mut Vec<usize>, held: &mut Lease) -> Result<()> {
    if !always.contains(&at) {
        held.reserve(always)?;
        always.push(at);
    }
    Ok(())
}

fn choose<'a>(
    chosen: &mut Vec<EventRoute<'a>>,
    listening: ListeningRoute<'a>,
    held: &mut Lease,
) -> Result<()> {
    held.reserve(chosen)?;
    // Both delivery and overflow take siblings in route-name order.
    let at = chosen.partition_point(|r| r.route < listening.route.name.as_str());
    chosen.insert(
        at,
        EventRoute {
            sink: &listening.route.sink,
            event_type: &listening.event_type.name,
            route: &listening.route.name,
        },
    );
    Ok(())
}

#[cfg(test)]
#[test]
fn a_row_reads_as_inserted_updated_deleted_or_never_there() {
    let cases = [(true, true), (true, false), (false, false), (false, true)];
    let ops = cases.map(|(present, new_key)| row_operation(present, new_key));
    assert_eq!(ops, [Some(Insert), Some(Update), Some(Delete), None]);
}
