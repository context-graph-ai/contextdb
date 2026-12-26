//! The rules of a whole transaction, checked by the commit function over everything the
//! transaction staged: every reference, from the row that names a parent and from the parent
//! that is named, and, for a transaction another commit overtook, its keys, its unique values,
//! its edges, the rows it changed and the rows it guarded.

use std::collections::HashMap;
use std::ops::Bound;

use super::{Given, Rules, pick};
use crate::memory::{Lease, Quota};
use crate::query::{self, Gateway, equal};
use crate::schema::{Catalog, Reference, Table};
use crate::store::{Cell, ChangeSet, Key, Read, Row, RowGuard, StagedValues, TableId, View};
use crate::types::{Error, Result, Value, excerpt, listed, shown};

pub(crate) fn put_expiry_entries(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    now: u32,
    quota: &Quota,
) -> Result<()> {
    let mut held = quota.lease(0, "retention entries")?;
    let mut cover = held.peak_lease();
    let changed = changes
        .changed_tables()
        .filter_map(|changed| catalog.by_id(changed.id));
    let retained: Vec<&Table> = changed.filter(|t| t.meta.retain.is_some()).collect();
    for table in retained {
        changes.stamp_table(table.id, now);
        let (id, mut keys) = (*table.index_ids.last().unwrap(), Vec::new());
        changes.staged(table.id, &mut |key| {
            held.grow(key.as_bytes().len() as u64 + 32)?;
            keys.push(key.clone());
            Ok(true)
        })?;
        let entry = |r| table.retention_entry(&r);
        for key in keys {
            if let Some(old) = changes
                .base()
                .row(table.id, &key, &mut cover)?
                .and_then(entry)
            {
                changes.delete_index(id, &old.key, &key)?;
            }
            if let Some(row) = changes.row(table.id, &key, &mut cover)? {
                let due = match table
                    .rules
                    .expires_column
                    .map(|at| table.cell(&row, at))
                    .as_deref()
                {
                    Some(Cell::Here(Value::Timestamp(t))) => *t,
                    _ => {
                        if let Some(new) = entry(row) {
                            changes.put_index(id, new, key)?;
                        }
                        table.expires(now)
                    }
                };
                let first = changes.expiry.entry(table.id).or_insert(due);
                *first = (*first).min(due);
            }
        }
    }
    Ok(())
}

/// Checks everything a transaction staged against the moment its change set is laid over.
///
/// The commit function calls this, under its lock, for every commit. `before` is the moment
/// the change set was laid over until another commit overtook it, and `None` for a
/// transaction that none overtook.
///
/// For every commit, a reference is checked both ways over the complete set, so a parent may
/// be written after the row that names it: a staged row whose reference has no NULL must find
/// its parent row, and a parent row that was removed, or lost the values it was named by, must
/// be named by no row: `ParentRowMissing` and `RowStillReferenced`.
///
/// For an overtaken one, also: a key or unique value that the other commit took is refused
/// with `UniqueViolation`, and an edge that closes a cycle with the other commit's edges with
/// `CycleDetected`. A row this transaction changed or deleted that is no longer as it found
/// it, and a guarded row that is gone or no longer holds its guarded values, are counted and
/// refused together with `ConditionalUpdateConflict`. A transaction that none overtook met
/// each of these rules in its statements, over the moment it commits on.
///
/// `rows_changed` yields one staged row per key. A row whose key an UPDATE changed is two of
/// them: its old key as a delete, and its new key as a row marked new.
///
/// Costs one lookup of the parent per staged row and reference, and one row read and one
/// lookup in the child's index per changed or removed row and reference that names its table;
/// for an overtaken transaction two more lookups per changed row and per guard, one per new
/// row, one per staged row and unique column, and a walk per staged edge of a DAG type.
pub(crate) fn check_rows_against_others(
    changes: &ChangeSet,
    gateway: Gateway<'_>,
    before: Option<&View>,
    quota: &Quota,
    visit: impl FnOnce(
        &mut dyn FnMut((TableId, &Key, Option<StagedValues<'_>>, bool)) -> Result<()>,
    ) -> Result<()>,
) -> Result<()> {
    let (params, catalog) = (HashMap::new(), gateway.policy());
    let kept = query::Kept::new(quota.peak_lease("expression evaluation")?);
    let given = Given::engine(&params, gateway, quota, &kept);
    let base = changes.first();
    let mut cover = quota.peak_lease("commit row")?;
    // The table the staged rows now walked are of, with the references that name it as their
    // parent, each with its own table.
    let mut of: Option<(Rules, Vec<(&Table, _)>)> = None;
    visit(&mut |(id, key, row, new_key)| {
        if of.as_ref().is_none_or(|(rules, _)| rules.table.id != id) {
            of = None;
            if let Some(table) = catalog.by_id(id) {
                let name = &table.name;
                let children = catalog.children(table).flat_map(|child| {
                    let references = child.rules.references.iter();
                    let named = references.filter(move |reference| reference.parent == *name);
                    named.map(move |reference| (child, reference))
                });
                of = Some((Rules::of(table, &given)?, children.collect()));
            }
        }
        let Some((rules, children)) = &of else {
            return Ok(());
        };
        let named = !new_key && !children.is_empty();
        let there = match before.is_some() || named {
            true => base.row(id, key, &mut cover)?,
            false => None,
        };
        if let (Some(_), true, Some((row, _)), Some(_)) = (before, new_key, row, &there) {
            return Err(rules.violation(&rules.table.key, row));
        }
        let was = there.as_ref().filter(|_| named);
        // The large values a reference reads stay taken until the row is checked in full.
        let mut loaded = quota.lease(0, "query")?;
        check_references(rules, children, changes, row, was, &mut loaded)?;
        let (Some(_), Some((row, _))) = (before, row) else {
            return Ok(());
        };
        rules.acyclic(changes, rules.edge(None, row)?)?;
        // A large value the row left where it is reads as NULL here, which takes the row out
        // of a unique rule over it: the statement that staged the row changed no entry of that
        // rule, so the row holds what it held.
        for index in &rules.indexes {
            if index.rule(row)
                && let Some(entry) = index.entry(row)?
                && rules.taken(changes, index, &entry, row, key)?
            {
                return Err(rules.violation(&index.columns, row));
            }
        }
        Ok(())
    })
}

/// The references of one row, both ways: no row may name it by the values it no longer holds,
/// and every parent it names must be there. `was` is the row before, if a table names it.
fn check_references(
    rules: &Rules<'_>,
    children: &[(&Table, &Reference)],
    changes: &ChangeSet,
    row: Option<StagedValues<'_>>,
    was: Option<&Row>,
    loaded: &mut Lease,
) -> Result<()> {
    let (table, given) = (rules.table, rules.given);
    // The values this row was named by until now: when it no longer holds them, no row
    // may name them, unless another row of the table holds them now.
    if let Some(was) = was {
        let mut loaded = given.quota.lease(0, "query_decode")?;
        for &(child, reference) in children {
            let at = reference.parent_columns.iter();
            let at: Vec<usize> = at.map(|name| table.column(name)).collect::<Result<_>>()?;
            let old = at
                .iter()
                .map(|&at| held(table, was, at, changes.first(), &mut loaded));
            let old: Vec<Value> = old.collect::<Result<_>>()?;
            let whole = !old.contains(&Value::Null);
            if whole
                && !row.is_some_and(|(row, _)| pick(&at, row) == old)
                && holds(
                    child,
                    reference.index,
                    &reference.columns,
                    &old,
                    changes,
                    given,
                )?
                && !parent(table, &reference.parent_columns, &old, changes, given)?
            {
                return Err(Error::RowStillReferenced {
                    table: excerpt(&child.name),
                    columns: column_names(child, reference),
                    parent: excerpt(&reference.parent),
                    key: shown(&old),
                });
            }
        }
    }
    // A large value the row left where it is is read, as a row written through keeps every
    // large value beside it.
    let Some((row, left)) = row else {
        return Ok(());
    };
    for reference in &table.rules.references {
        let value = |&at: &usize| match left.iter().find(|(slot, _)| *slot == at) {
            Some((_, beside)) => changes.load(beside, loaded),
            None => Ok(row[at].clone()),
        };
        let values: Vec<Value> = reference.columns.iter().map(value).collect::<Result<_>>()?;
        if values.contains(&Value::Null) {
            continue;
        }
        let found = match given.gateway.policy().table(&reference.parent) {
            Some(to) => parent(to, &reference.parent_columns, &values, changes, given)?,
            None => false,
        };
        if !found {
            return Err(Error::ParentRowMissing {
                table: excerpt(&table.name),
                columns: column_names(table, reference),
                parent: excerpt(&reference.parent),
                key: shown(&values),
            });
        }
    }
    Ok(())
}

/// Hands `each` every row a change set written through has written, as `check_rows_against_others`
/// visits it: by its note, read back as it now is, `None` for a row it removed. A row of a
/// table that names no parent and that no reference names is passed by.
pub(crate) fn written(
    changes: &ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    mut each: impl FnMut((TableId, &Key, Option<StagedValues<'_>>, bool)) -> Result<()>,
) -> Result<()> {
    let checked = |id| {
        let table = catalog.by_id(id);
        table
            .is_some_and(|t| !t.rules.references.is_empty() || catalog.children(t).next().is_some())
    };
    let (mut after, mut cover) = (vec![b'N'], quota.peak_lease("commit row")?);
    while let Some((id, key, row)) =
        changes.next_written(changes, &mut after, &checked, (quota, &mut cover))?
    {
        let row = row.map(|row| super::split(row.cells));
        each((id, &key, row.as_ref().map(|(v, l)| (&v[..], &l[..])), false))?;
    }
    Ok(())
}

/// Two stored values are the same when they sort as equal.
fn same(a: &Value, b: &Value) -> bool {
    crate::query::sort_order(a, b).is_eq()
}

/// Rejects overtaken inputs before callbacks load their large cells.
pub(crate) fn check_rows_unchanged_since(
    changes: &ChangeSet,
    before: &View,
    quota: &Quota,
) -> Result<()> {
    let base = changes.base();
    let mut overtaken = 0;
    for (id, key, row, new_key) in changes.rows_changed() {
        if !(new_key && row.is_some() || before.same_row(base, id, key, quota, same)?) {
            overtaken += 1;
        }
    }
    for guard in changes.guards() {
        overtaken += u64::from(lost(guard, before, base, quota)?);
    }
    if overtaken > 0 {
        return Err(Error::ConditionalUpdateConflict { count: overtaken });
    }
    Ok(())
}

/// Whether a guard lost its row or a guarded value between `before` and `now`.
/// A row unchanged between those views keeps the guard, including its own staged writes.
fn lost(guard: &RowGuard, before: &View, now: &View, quota: &Quota) -> Result<bool> {
    let mut cover = quota.peak_lease("guard row")?;
    if before.same_row(now, guard.table, &guard.key, quota, same)? {
        return Ok(false);
    }
    let Some(row) = now.row(guard.table, &guard.key, &mut cover)? else {
        return Ok(true);
    };
    let mut loaded = quota.lease(0, "query_decode")?;
    for (cell, value) in &guard.columns {
        // A position the row has no cell at is a column added after the row was written: the
        // row reads there what it read when the guard was asked.
        let kept = match row.cells.get(*cell) {
            Some(Cell::Here(held)) => same(held, value),
            Some(Cell::Beside(beside)) => same(&now.load(beside, &mut loaded)?, value),
            None => true,
        };
        if !kept {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The value a stored row holds in a column: its cell's, loaded when it is kept beside the
/// row, or what the table says a row written before the column was added reads as.
fn held(
    table: &Table,
    row: &Row,
    column: usize,
    read: &dyn Read,
    loaded: &mut Lease,
) -> Result<Value> {
    match table.cell(row, column).into_owned() {
        Cell::Here(value) => Ok(value),
        Cell::Beside(beside) => read.load(&beside, loaded),
    }
}

/// True when `read` shows a row of `table` that holds `values` in the columns `named`: the
/// columns of its key or of one of its UNIQUE rules, in the rule's order.
pub(crate) fn parent(
    table: &Table,
    named: &[String],
    values: &[Value],
    read: &dyn Read,
    given: &Given,
) -> Result<bool> {
    // A reference names the columns of its rule in the rule's order.
    let rule = table.meta.indexes.iter().position(|index| {
        (index.name.starts_with("__pk_") || index.name.starts_with("__unique_"))
            && index.columns.iter().map(|(name, _)| name).eq(named)
    });
    let Some(rule) = rule else {
        return Ok(false);
    };
    let at = named.iter().map(|name| table.column(name));
    let at: Vec<usize> = at.collect::<Result<_>>()?;
    holds(table, rule, &at, values, read, given)
}

/// True when `read` shows a row of `table` that holds `values` in `columns`, the first columns
/// of the index at `index` of the table's indexes.
///
/// Costs one read of the first row or entry under those values. When one of them is too long
/// to be whole in an entry, the entry says only that such a row may be there: the rows are
/// then read through the table source and compared by their values.
fn holds(
    table: &Table,
    index: usize,
    columns: &[usize],
    values: &[Value],
    read: &dyn Read,
    given: &Given,
) -> Result<bool> {
    // The index behind the primary key holds no entries: a row is kept under its key.
    if table.meta.indexes[index].name.starts_with("__pk_") {
        let key = Key::from_values(values, &[])?;
        return read.contains(table.id, &key);
    }
    let entry = table.entry_shape(index).entry(values)?;
    let at = Bound::Included(&entry.key);
    let found = read.index(table.index_ids[index], at, at, false)?.next();
    if found.transpose()?.is_none() {
        return Ok(false);
    }
    if entry.cut.is_none() {
        return Ok(true);
    }
    let (filter, bound) = equal(table, columns, values);
    let asked = query::Asked {
        keys: None,
        table,
        filter: Some(&filter),
        assigned: &[],
        needed: &vec![false; table.meta.columns.len()],
        gateway: given.gateway,
        ctx: query::EvalContext::new(&bound, given.now, given.kept),
    };
    Ok(asked.raw().rows(None, read, given.quota)?.is_some())
}

/// The referencing columns, as `reference` of `table` lists them.
fn column_names(table: &Table, reference: &Reference) -> String {
    let columns = reference.columns.iter();
    let names = columns.map(|&at| &*table.meta.columns[at].name);
    listed(&names.collect::<Vec<_>>())
}
