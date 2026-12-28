//! `USE RANK`: the order a VECTOR column's rank policy gives the rows a similarity search
//! compares. A row's joined row is found by one lookup, and the policy's formula is worked out
//! by the one evaluator over the row, the joined row and `vector_score`, which is one minus the
//! row's distance.

use std::cmp::Ordering;

use super::expression::{Scope, column_index, compare, eval, reads};
use super::row_overhead;
use super::row_visibility::Visible;
use super::select::Given;
use super::table::Source;
use crate::memory::Lease;
use crate::schema::Table;
use crate::sql::Expr;
use crate::sql::ast::ColumnRef;
use crate::types::{ColumnDef, Result, Value, heap_bytes};

/// A rank policy ready to rank rows.
pub(super) struct Rank<'a> {
    formula: Expr,
    _formula: Lease,
    /// The columns of the table, then those of the joined table, then `vector_score`.
    scope: Scope<'a>,
    /// The joined table's rows the reader may see, read for what the formula reads of them.
    lookup: Source<'a>,
    width: usize,
    /// The column of the joined table its row is found by, and the column of the table whose
    /// value finds it.
    on: usize,
    anchor: usize,
}

impl<'a> Rank<'a> {
    /// The policy at `policy` among those of `table`; `score` is the column `vector_score`, and
    /// the joined rows are read through `seeing`. Marks in `read`, which has one place for each
    /// column of the table, the columns of it the formula reads and the one the joined row is
    /// found by.
    pub(super) fn of(
        table: &'a Table,
        policy: usize,
        score: &'a [ColumnDef],
        given: &'a Given<'a>,
        seeing: &'a mut Lease,
        read: &mut [bool],
    ) -> Result<Rank<'a>> {
        let (ranked, catalog) = (&table.rules.rank_policies[policy], given.gateway.policy());
        let policy = &ranked.policy;
        let joined = catalog.require_table(&policy.table)?;
        let on = ColumnRef {
            table: None,
            column: policy.column.clone(),
        };
        let scope = Scope::of(&table.name, &table.meta.columns);
        let scope = scope.and(&joined.name, &joined.meta.columns).and("", score);
        let (formula, held) = crate::sql::formula(&policy.formula, given.quota)?;
        let mut every = vec![false; scope.columns().count()];
        reads(&formula, &scope, &given.ctx, &mut every)?;
        // The joined column is read: a row found through a digest is checked against it.
        let on = column_index(joined, &on)?;
        every[read.len() + on] = true;
        let (own, rest) = every.split_at(read.len());
        read.iter_mut().zip(own).for_each(|(read, by)| *read |= by);
        read[ranked.anchor] = true;
        let width = joined.meta.columns.len();
        let visible = Visible::new(joined, given.gateway, seeing)?;
        let lookup = Source::new(None, &given.ctx, given.read, visible, None);
        let lookup = lookup.reading(vec![false; width], rest);
        Ok(Rank {
            formula,
            _formula: held,
            scope,
            lookup,
            width,
            on,
            anchor: ranked.anchor,
        })
    }

    /// The formula reads the visible joined row with the lowest key, or NULLs if absent.
    pub(super) fn score(
        &self,
        row: &[Value],
        distance: f64,
        given: &Given,
        lease: &mut Lease,
    ) -> Result<Value> {
        // The joined row found so far stays counted until the score is worked out.
        let (mut lowest, mut joined, mut held) = (None, vec![Value::Null; self.width], 0);
        let path = (self.lookup).given(&[(self.on, Some(&row[self.anchor]))], &[], &[])?;
        // A value that is no key of the joined column, NULL among them, finds no row.
        if path.pinned > 0 {
            self.lookup
                .walk(&path, lease, |key, values, bytes, lease| {
                    let mut dropped = bytes;
                    // An index entry of a long text stands for every text with its digest.
                    let equal =
                        compare(&values[self.on], &row[self.anchor]) == Some(Ordering::Equal);
                    if equal && lowest.as_ref().is_none_or(|lowest| key < *lowest) {
                        (lowest, joined, dropped) = (Some(key), values, held);
                        held = bytes;
                    }
                    lease.shrink(dropped);
                    Ok(true)
                })?;
        }
        let copied =
            row_overhead(row.len() + joined.len() + 1) + row.iter().map(heap_bytes).sum::<u64>();
        lease.grow(copied)?;
        let values = row.iter().cloned().chain(joined);
        let values = values.chain([Value::Float64(1.0 - distance)]);
        let values: Vec<Value> = values
            .map(|value| match value {
                Value::Bool(yes) => Value::Int64(i64::from(yes)),
                value => value,
            })
            .collect();
        let score = match *eval(&self.formula, &self.scope, &values, &given.ctx)? {
            Value::Int64(whole) => Value::Int64(whole),
            Value::Float64(real) => Value::Float64(real),
            _ => Value::Null,
        };
        drop(values);
        lease.shrink(held + copied);
        Ok(score)
    }
}
