//! UNION ALL and UNION: the rows of one SELECT after another's, each SELECT read in turn. UNION
//! ALL hands each row on and holds nothing; the SELECTs up to the last UNION pass through one
//! table that holds one entry for each different row, as DISTINCT does.

use super::expression::{Scope, reads};
use super::join::Parts;
use super::plan::{Cut, Distinct, Each, Given, Source, limits, list};
use super::sort::{Sort, proven_types};
use super::subquery::{Named, Pass, Then, Whole};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::plan::{FromItem, ProjectColumn, SelectPlan};
use crate::types::ColumnType::{self, Integer, Real};
use crate::types::Value;
use crate::types::{Error, Result};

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
    let mismatch = || {
        let why = "the SELECTs of a UNION give the same number of columns, of types that match";
        Error::PlanError(why.to_owned())
    };
    // A column of NULL has no type of its own: the first SELECT that gives another types it.
    let null = |list: &[ProjectColumn], at: usize| {
        let expr = list.get(at).map(|column| &column.expr);
        matches!(expr, Some(Expr::Literal(Value::Null)))
    };
    let mut first = select.clone();
    (first.with, first.union, first.order_by) = (Vec::new(), Vec::new(), Vec::new());
    (first.limit, first.offset, first.limit_name) = (None, None, None);
    first.offset_name = None;
    let (mut columns, mut typed, mut sources) = (Vec::new(), Vec::new(), Vec::new());
    let arms = select.union.iter().map(|(_, arm)| arm);
    for arm in std::iter::once(&first).chain(arms) {
        let arm = Whole {
            select: arm,
            given,
            depth,
        };
        let theirs = arm.bound()?;
        if sources.is_empty() {
            (columns, typed) = (theirs.clone(), vec![false; theirs.len()]);
        }
        if theirs.len() != columns.len() {
            return Err(mismatch());
        }
        for (at, (column, next)) in columns.iter_mut().zip(&theirs).enumerate() {
            if null(&arm.select.columns, at) {
            } else if !typed[at] {
                (column.column_type, typed[at]) = (next.column_type, true);
            } else {
                column.column_type =
                    meet(column.column_type, next.column_type).ok_or_else(mismatch)?;
            }
        }
        sources.push(Box::new(arm) as Box<dyn Source>);
    }
    // The rows of an arm have one order on disk when each column, typed by the stored tables
    // the arm's FROM and JOINs name, does; an IN list's values are of one type when every
    // arm's are.
    let keyed = |arm: &SelectPlan, only: Option<&[bool]>| {
        let items = arm
            .from
            .iter()
            .chain(arm.joins.iter().map(|join| &join.item));
        let (mut scope, mut star) = (Scope::default(), Vec::new());
        for item in items {
            let FromItem::Table { name, alias } = item else {
                return None;
            };
            // A WITH name's column may hold values of more than the type it is given.
            let table = given.catalog.table(name);
            let table = table.filter(|_| Named::find(given, name).is_none())?;
            scope = scope.and(alias.as_deref().unwrap_or(name), &table.meta.columns);
            star.extend(table.meta.columns.iter().map(|c| match c.column_type {
                Integer => Real,
                other => other,
            }));
        }
        let keep = |i| only.is_none_or(|mask| mask.get(i).copied().unwrap_or(false));
        match list(arm) {
            Some(list) => {
                let exprs = list
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| keep(*i))
                    .map(|(_, column)| &column.expr);
                proven_types(exprs, &scope, &given.ctx)
            }
            None => Some(
                star.into_iter()
                    .enumerate()
                    .filter(|(i, _)| keep(*i))
                    .map(|(_, of)| of)
                    .collect(),
            ),
        }
    };
    let agreed = |arms: &[&SelectPlan], only: Option<&[bool]>| {
        let first = arms.first().and_then(|arm| keyed(arm, only))?;
        arms[1..]
            .iter()
            .all(|arm| keyed(arm, only).as_ref() == Some(&first))
            .then_some(())
    };
    let all_arms: Vec<&SelectPlan> = std::iter::once(select)
        .chain(select.union.iter().map(|(_, arm)| arm))
        .collect();
    if let Some((at, one)) = given.ctx.membership
        && at == select.at.0
    {
        one.set(Some(agreed(&all_arms, None).is_some()));
    }
    if let Some(last) = select.union.iter().rposition(|(all, _)| !all) {
        let rest = sources.split_off(last + 2);
        let input = Box::new(Parts(std::mem::replace(&mut sources, rest), &columns));
        let disk = given
            .ctx
            .disk
            .filter(|_| agreed(&all_arms[..=last + 1], None).is_some());
        sources.insert(0, Box::new(Distinct { input, disk }));
    }
    let mut scope = Scope::of("", &columns);
    scope.checked = true;
    let read = &mut vec![false; columns.len()];
    for key in &select.order_by {
        let Expr::Column(_) = key.expr else {
            let why = "the ORDER BY of a UNION names columns of its result, not expressions";
            return Err(Error::PlanError(why.to_owned()));
        };
        reads(&key.expr, &scope, given.params, read)?;
    }
    let (limit, offset) = limits(select, given.params)?;
    let mut sort_ctx = given.ctx;
    if !select.order_by.is_empty() && agreed(&all_arms, Some(read)).is_none() {
        sort_ctx.disk = None;
    }
    let mut input: Box<dyn Source + '_> = Box::new(Parts(sources, &columns));
    if !select.order_by.is_empty() {
        input = Box::new(Sort {
            input,
            scope,
            order: &select.order_by,
            ctx: &sort_ctx,
            most: limit.saturating_add(offset),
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

impl<S: Source + ?Sized> Source for &S {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        (**self).rows(lease, each)
    }
}
