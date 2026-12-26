//! The older versions of one row, for a read session and for the writing handle.

use crate::memory::Quota;
use crate::query::{self, QueryResult};
use crate::store::{Cell, Key, Read, View};
use crate::types::{Error, Result, TxId, Value, excerpt, typed};

/// Older versions of one row, newest first, as [`crate::ReadSession::row_versions`] lists them: the
/// columns `replaced_by_commit` and then the table's, and whether there are more.
#[non_exhaustive]
pub struct RowVersions {
    pub rows: QueryResult,
    pub more: bool,
}

pub(crate) fn row_versions(
    view: &View,
    gateway: query::Gateway<'_>,
    quota: &Quota,
    (name, key, limit): (&str, &[Value], usize),
) -> Result<RowVersions> {
    let table = gateway.policy().require_table(name)?;
    if key.len() != table.key.len() || key.is_empty() {
        return Err(Error::KeyValueCount {
            table: excerpt(name),
            values: table.key.len(),
        });
    }
    let columns = table.key.iter().map(|&at| &table.meta.columns[at]);
    let key = columns
        .zip(key)
        .map(|(column, value)| typed(name, column, value.clone()));
    let key = Key::from_values(&key.collect::<Result<Vec<_>>>()?, &[])?;
    let mut held = quota.lease(0, "versions")?;
    let mut seeing = quota.lease(0, "visibility")?;
    let mut visible = query::Visible::new(table, gateway, &mut seeing)?;
    let width = table.meta.columns.len();
    let _mask = quota.lease(width as u64, "visibility columns")?;
    let mut needed = vec![false; width];
    visible.reads(&mut needed);
    let (mut cover, mut rows, mut more) = (quota.peak_lease("versions")?, Vec::new(), false);
    for row in view.versions(table.id, &key, TxId::MAX, &mut cover)? {
        let (commit, row) = row?;
        gateway.breaker().passed(1, row.bytes)?;
        let mut decoded = held.split(0);
        decoded.grow(((width + 1) * size_of::<Value>()) as u64)?;
        let mut values = vec![Value::Null; width + 1];
        values[0] = Value::TxId(commit);
        let mut load = |at| {
            let value = match row.cells.get(at) {
                Some(Cell::Here(value)) => value,
                Some(Cell::Beside(beside)) => return view.load(beside, &mut decoded),
                None => &table.missing[at],
            };
            decoded.grow(crate::types::heap_bytes(value))?;
            Ok(value.clone())
        };
        for (at, _) in needed.iter().enumerate().filter(|(_, used)| **used) {
            values[at + 1] = load(at)?;
        }
        if let Some(refusal) = visible.hidden(&values[1..], view)? {
            return Err(refusal);
        }
        if rows.len() == limit {
            more = true;
            break;
        }
        for (at, _) in needed.iter().enumerate().filter(|(_, used)| !**used) {
            values[at + 1] = load(at)?;
        }
        held.room(&mut rows, usize::MAX)?;
        let bytes = decoded.bytes();
        decoded.give(&mut held, bytes);
        rows.push(values);
    }
    let names = table.meta.columns.iter().map(|column| column.name.clone());
    let columns = std::iter::once("replaced_by_commit".into()).chain(names);
    let rows = QueryResult::answer(columns.collect(), rows, held);
    Ok(RowVersions { rows, more })
}
