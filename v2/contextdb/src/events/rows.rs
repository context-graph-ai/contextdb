//! Saves one event for each row of a commit that a route selects, in the commit's own write.
//! The event names every route that selected the row, so a later DROP ROUTE does not take a
//! delivery back. A row that no route selects saves nothing.

use std::collections::BTreeMap;

use super::select::{RouteChange, routes_on};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Table};
use crate::store::{ChangeSet, ChangedRow, ChangedTable, EventRoute, Read as _, TableId};
use crate::types::RowOperation::{self, Delete, Insert, Update};
use crate::types::event::{Commit, EventId};
use crate::types::{Result, Value};

/// How many row events a commit saved. More than zero wakes the delivery pass.
pub(crate) struct SavedRows {
    pub(crate) count: u64,
}

/// Saves the row events, by table and then by key. It asks each route's WHERE of the row as the
/// commit leaves it, or of the removed row for a delete.
pub(crate) fn save_rows(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<SavedRows> {
    let mut held = quota.lease(0, "routed rows")?;
    let listens = |table: &ChangedTable| {
        let listening = |operation| {
            let change = RouteChange::Row {
                table: table.id,
                operation,
            };
            table.ops.may_include(operation) && routes_on(catalog, change).next().is_some()
        };
        [Insert, Update, Delete].into_iter().any(listening)
    };
    let mut routed = Vec::new();
    for table in changes.changed_tables().filter(listens) {
        held.room(&mut routed, usize::MAX)?;
        routed.push(table.id);
    }
    if routed.is_empty() {
        return Ok(SavedRows { count: 0 });
    }
    // In id order, as the changed tables are.
    let is_routed = |id: TableId| routed.binary_search(&id).is_ok();
    let mut staged = Vec::new();
    for (table, key, values, new_key) in changes.rows_changed() {
        if is_routed(table) {
            held.grow(key.as_bytes().len() as u64 + 64)?;
            held.room(&mut staged, usize::MAX)?;
            staged.push((table, key.clone(), values.is_some(), new_key));
        }
    }
    // A transaction written through to disk finds its rows by their notes. A key absent when
    // the transaction began is new; a deleted row is read as it was when it began.
    let (first_view, mut after) = (changes.first().clone(), vec![b'N']);
    let mut read = quota.peak_lease("routed row")?;
    let mut staged = staged.into_iter();
    let (mut chosen, mut loaded) = (Vec::new(), quota.lease(0, "routed row value")?);
    let mut waiting: BTreeMap<&str, (EventId, u64)> = BTreeMap::new();
    let mut count = 0;
    loop {
        let (id, key, present, new_key) = match staged.next() {
            Some(row) => row,
            None if changes.streaming() => {
                let cover = (quota, &mut read);
                let next = changes.next_written(&*changes, &mut after, &is_routed, cover)?;
                let Some((id, key, row)) = next else {
                    break;
                };
                let new_key = !first_view.contains(id, &key)?;
                (id, key, row.is_some(), new_key)
            }
            None => break,
        };
        let Some(op) = row_operation(present, new_key) else {
            continue;
        };
        let Some(table) = catalog.by_id(id) else {
            continue;
        };
        let row = ChangedRow {
            table: id,
            table_name: &table.name,
            key: &key,
            operation: op,
            columns: &table.meta.columns,
            missing: &table.missing,
        };
        let given = (&*changes, catalog, table);
        select_routes(given, &row, &mut chosen, (&mut held, &mut loaded))?;
        if chosen.is_empty() {
            continue;
        }
        let event = changes.put_row_event(commit, &row, &chosen)?;
        count += 1;
        for route in &chosen {
            if !waiting.contains_key(route.sink) {
                held.grow(route.sink.len() as u64 + 96)?;
            }
            waiting.entry(route.sink).or_insert((event, 0)).1 += 1;
        }
    }
    for (sink, (first_event, deliveries)) in waiting {
        changes.add_waiting(sink, first_event, deliveries)?;
    }
    Ok(SavedRows { count })
}

/// Saves one tick and counts every selected route at its destination.
/// Returns the number of deliveries added, including siblings at one sink.
pub(crate) fn save_schedule_due(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    catalog: &Catalog,
    schedule: &str,
    quota: &Quota,
) -> Result<usize> {
    let mut held = quota.lease(0, "routed tick")?;
    let mut chosen = Vec::new();
    for listening in routes_on(catalog, RouteChange::Schedule(schedule)) {
        held.room(&mut chosen, usize::MAX)?;
        chosen.push(EventRoute {
            sink: &listening.route.sink,
            event_type: &listening.event_type.name,
            route: &listening.route.name,
        });
    }
    let event = changes.put_schedule_due(commit, schedule, &chosen)?;
    let mut waiting: BTreeMap<&str, u64> = BTreeMap::new();
    for route in &chosen {
        if !waiting.contains_key(route.sink) {
            held.grow(route.sink.len() as u64 + 96)?;
        }
        *waiting.entry(route.sink).or_default() += 1;
    }
    for (sink, deliveries) in waiting {
        changes.add_waiting(sink, event, deliveries)?;
    }
    Ok(chosen.len())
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

/// Puts in `chosen` the routes that select `row`: each route listening to its change whose
/// `WHERE column IN (...)` holds for the row as the commit leaves it, or as it was for a delete.
/// `chosen` is charged to `held`, and a value read for a `WHERE` to `loaded` while it is asked.
fn select_routes<'c>(
    (changes, catalog, table): (&ChangeSet, &'c Catalog, &Table),
    row: &ChangedRow<'_>,
    chosen: &mut Vec<EventRoute<'c>>,
    (held, loaded): (&mut Lease, &mut Lease),
) -> Result<()> {
    chosen.clear();
    let change = RouteChange::Row {
        table: row.table,
        operation: row.operation,
    };
    for listening in routes_on(catalog, change) {
        if let Some(predicate) = &listening.route.where_in {
            let value = changes.changed_value(row, table.column(&predicate.column)?, loaded)?;
            let selected =
                matches!(value.as_ref(), Value::Text(text) if predicate.values.contains(text));
            drop(value);
            loaded.shrink(loaded.bytes());
            if !selected {
                continue;
            }
        }
        held.room(chosen, usize::MAX)?;
        chosen.push(EventRoute {
            sink: &listening.route.sink,
            event_type: &listening.event_type.name,
            route: &listening.route.name,
        });
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn a_row_reads_as_inserted_updated_deleted_or_never_there() {
    let cases = [(true, true), (true, false), (false, false), (false, true)];
    let ops = cases.map(|(present, new_key)| row_operation(present, new_key));
    assert_eq!(ops, [Some(Insert), Some(Update), Some(Delete), None]);
}
