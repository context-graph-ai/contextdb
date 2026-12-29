//! UNION ALL and UNION: the rows of one SELECT after another's, each SELECT read in turn. UNION
//! ALL hands each row on and holds nothing; the SELECTs up to the last UNION pass through one
//! table that holds one entry for each different row, as DISTINCT does.

use super::expression::{Scope, reads};
use super::join::Parts;
use super::select::{Cut, Distinct, Each, Given, Source, limits};
use super::sort::{Sort, SortInput};
use super::subquery::{Pass, Then, Whole};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::plan::{ProjectColumn, SelectPlan};
use crate::types::ColumnType::{self, Integer, Real};
use crate::types::{Error, Result};
use crate::types::{Value, WordSearch};

/// The proven type of each column across the arms bound so far, and its lease.
pub(super) type Agreement = (Option<Vec<Option<ColumnType>>>, Lease);

pub(super) fn agree(
    (keys, lease): &mut Agreement,
    types: impl ExactSizeIterator<Item = Option<ColumnType>>,
) -> Result<()> {
    if let Some(keys) = keys {
        for (key, of) in keys.iter_mut().zip(types) {
            *key = key.filter(|&key| Some(key) == of);
        }
    } else {
        lease.grow((types.len() * size_of::<Option<ColumnType>>()) as u64)?;
        *keys = Some(types.collect());
    }
    Ok(())
}

/// Puts the SELECTs of the UNION of `select` one after another, each read `depth` statements
/// deep, under the ORDER BY, LIMIT and OFFSET of `select`, which are over the whole and name its
/// columns, and hands the whole to `then`. Each SELECT gives as many columns as the first, of its
/// types (a whole number and a REAL are one, as are two VECTOR lengths), or a NULL that takes the
/// other's type: refused when the statement is bound, whatever the tables hold.
pub(super) fn after<R>(
    select: &SelectPlan,
    depth: usize,
    given: &Given<'_>,
    pass: &mut Pass<'_>,
    then: &mut Then<'_, R>,
) -> Result<R> {
    // A column of NULL has no type of its own: the first SELECT that gives another types it.
    let null = |list: &[ProjectColumn], at: usize| {
        let expr = list.get(at).map(|column| &column.expr);
        matches!(expr, Some(Expr::Literal(Value::Null)))
    };
    let (mut columns, mut typed, mut sources) = (Vec::new(), Vec::new(), Vec::new());
    let membership = given.ctx.membership.filter(|(at, _)| *at == select.at.0);
    let distinct = select.union.iter().rposition(|(all, _)| !all);
    let mut keys = (None, pass.lease.split(0));
    for (_, arm) in &select.union {
        let arm = Whole {
            select: arm,
            given,
            depth,
        };
        let theirs = arm.bound(membership.map(|_| &mut keys))?;
        if sources.is_empty() {
            (columns, typed) = (theirs.clone(), vec![false; theirs.len()]);
        }
        if theirs.len() != columns.len() {
            return Err(Error::UnionColumnsDiffer);
        }
        for (at, (column, next)) in columns.iter_mut().zip(&theirs).enumerate() {
            if null(&arm.select.columns, at) {
            } else if !typed[at] {
                (column.column_type, typed[at]) = (next.column_type, true);
                column.word_search = next.word_search;
            } else {
                column.word_search = both(column.word_search, next.word_search);
                column.column_type =
                    meet(column.column_type, next.column_type).ok_or(Error::UnionColumnsDiffer)?;
            }
        }
        sources.push(Box::new(arm) as Box<dyn Source>);
    }
    if let Some((_, one)) = membership {
        one.set(Some(keys.0.iter().flatten().all(Option::is_some)));
    }
    drop(keys);
    if let Some(last) = distinct {
        let rest = sources.split_off(last + 1);
        let input = Box::new(Parts(std::mem::replace(&mut sources, rest), &columns));
        let disk = given.ctx.disk;
        sources.insert(0, Box::new(Distinct { input, disk }));
    }
    let mut scope = Scope::of("", &columns);
    scope.checked = true;
    let read = &mut vec![false; columns.len()];
    for key in &select.order_by {
        let Expr::Column(_) = key.expr else {
            return Err(Error::UnionOrderByExpression);
        };
        reads(&key.expr, &scope, &given.ctx, read)?;
    }
    let (limit, offset) = limits(select, given.params)?;
    let mut input: Box<dyn Source + '_> = Box::new(Parts(sources, &columns));
    if !select.order_by.is_empty() {
        given.ctx.say(|| "Sort".into());
        input = Box::new(Sort {
            input: SortInput::InArrivalOrder(input),
            scored: None,
            scope,
            order: &select.order_by,
            ctx: &given.ctx,
            most: limit.saturating_add(offset),
            made: Vec::new(),
        });
    }
    let cut = Cut {
        input,
        offset,
        limit,
    };
    then(&columns, &cut, pass)
}

/// The type values of two types share, as in Postgres: a REAL for a whole number and a REAL.
pub(super) fn meet(left: ColumnType, right: ColumnType) -> Option<ColumnType> {
    let real = matches!((left, right), (Integer, Real) | (Real, Integer));
    let same = std::mem::discriminant(&left) == std::mem::discriminant(&right);
    (same || real).then_some(if real { Real } else { left })
}

/// How a column of a UNION can be searched by words, out of how two of its SELECTs' can, or one
/// that a graph gives, out of how two tables' can. `<@>` needs one index over both, `@@` only one
/// language.
pub(super) fn both(one: WordSearch, other: WordSearch) -> WordSearch {
    match (one.language(), other.language()) {
        _ if one == other => one,
        (Some(language), same) if same == Some(language) => WordSearch::WithoutIndex(language),
        _ => WordSearch::LanguagesDiffer,
    }
}

impl<S: Source + ?Sized> Source for &S {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        (**self).rows(lease, each)
    }
}
