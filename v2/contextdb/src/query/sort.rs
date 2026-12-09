//! ORDER BY for rows that do not arrive in the order asked for: every row of the input is read,
//! and only the rows that can still leave are kept, in memory or, past it, on disk.

use std::cmp::Ordering;

use super::bind;
use super::expression::{EvalContext, Scalar, Scope, eval, holds, most_bytes, scalar, sort_order};
use super::held::Sorted;
use super::plan::{Each, Source};
use super::row_overhead;
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::ast::SortDirection;
use crate::sql::plan::SortKey;
use crate::types::{ColumnType, Result, Value};

/// The one type a key's values are proven to have, whose bytes on disk order and find them as
/// SQL does; `None` when that is not known: a value of no known type, a COALESCE whose values
/// may be of two types, or a computed vector, which may hold NaN.
fn proven(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> Option<ColumnType> {
    if let Expr::FunctionCall { name, args } = expr
        && let Some(Scalar::Coalesce) = scalar(name)
    {
        let given = args
            .iter()
            .filter(|arg| !matches!(arg, Expr::Literal(Value::Null)));
        let mut of = given.map(|arg| proven(arg, scope, ctx));
        let first = of.next()??;
        return of.all(|of| of == Some(first)).then_some(first);
    }
    // An aggregate over a group's rows: a count or sum is a number, a least or greatest its own.
    if let Expr::FunctionCall { name, args } = expr
        && let [of] = &args[..]
    {
        match name.to_ascii_lowercase().as_str() {
            "min" | "max" => return proven(of, scope, ctx),
            "count" | "sum" | "avg" => return Some(ColumnType::Real),
            _ => {}
        }
    }
    if let Expr::UnaryOp {
        op: crate::sql::ast::UnaryOp::Neg,
        operand,
    } = expr
    {
        return proven(operand, scope, ctx)
            .filter(|of| matches!(of, ColumnType::Integer | ColumnType::Real));
    }
    if matches!(expr, Expr::Subquery(_)) {
        return None;
    }
    match bind::kind(expr, scope, ctx.params).ok().flatten() {
        Some(ColumnType::Vector(_)) if !matches!(expr, Expr::Column(_)) => None,
        of => of,
    }
}

/// Whether entries under `keys` have one order on disk: each key's type is proven.
pub(super) fn on_disk<'e>(
    mut keys: impl Iterator<Item = &'e Expr>,
    scope: &Scope,
    ctx: &EvalContext,
) -> bool {
    keys.all(|key| proven(key, scope, ctx).is_some())
}

/// The proven disk-key storage forms of `keys` (integers and reals share one numeric form),
/// or `None` when any key is not proven of one storage form.
pub(super) fn proven_types<'e>(
    keys: impl Iterator<Item = &'e Expr>,
    scope: &Scope,
    ctx: &EvalContext,
) -> Option<Vec<ColumnType>> {
    keys.map(|key| {
        proven(key, scope, ctx).map(|of| match of {
            ColumnType::Integer => ColumnType::Real,
            other => other,
        })
    })
    .collect()
}

/// Whether evaluating `expr` on any bound row cannot raise a runtime error.
pub(super) fn infallible(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::FunctionCall { name, args } if matches!(scalar(name), Some(Scalar::Coalesce)) => {
            args.iter().all(infallible)
        }
        _ => false,
    }
}

/// Whether evaluating boolean predicate `expr` on any bound row cannot raise a runtime error,
/// so a later equality key may safely skip pairs before `expr` runs.
pub(super) fn infallible_predicate(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    use crate::sql::ast::{BinOp, UnaryOp};
    match expr {
        Expr::IsNull { expr, .. } => infallible(expr),
        Expr::UnaryOp {
            op: UnaryOp::Not,
            operand,
        } => infallible_predicate(operand, scope, ctx),
        Expr::BinaryOp { left, op, right } => match op {
            BinOp::And | BinOp::Or => {
                infallible_predicate(left, scope, ctx) && infallible_predicate(right, scope, ctx)
            }
            BinOp::Eq | BinOp::Neq | BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => {
                infallible(left)
                    && infallible(right)
                    && !matches!(
                        (proven(left, scope, ctx), proven(right, scope, ctx)),
                        (Some(ColumnType::Text), Some(ColumnType::Json))
                            | (Some(ColumnType::Json), Some(ColumnType::Text))
                            | (None, _)
                            | (_, None)
                    )
            }
        },
        _ => infallible(expr) && proven(expr, scope, ctx) == Some(ColumnType::Boolean),
    }
}

/// Whether two keys a join meets by equality can be precomputed and found by their bytes as SQL
/// finds them: both are safe to evaluate on every row and proven of one type, so eager
/// evaluation cannot raise and no value the lookup passes over is one SQL calls equal or refuses
/// to compare.
pub(super) fn meet_on_disk(left: &Expr, right: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    infallible(left)
        && infallible(right)
        && proven(left, scope, ctx).is_some_and(|of| proven(right, scope, ctx) == Some(of))
}

/// The rows of its input, whose columns are `scope`, in the order of the sort keys; rows the
/// keys do not tell apart stay in the order they arrived in. The keys are worked out with the
/// caller's `ctx`. Holds each kept row and the values it sorts by, and never more than `most`
/// rows and the one that has just arrived: with a LIMIT that is the rows LIMIT and OFFSET let
/// leave, the best so far.
pub(super) struct Sort<'s> {
    pub(super) input: Box<dyn Source + 's>,
    pub(super) scope: Scope<'s>,
    pub(super) order: &'s [SortKey],
    pub(super) ctx: &'s EvalContext<'s>,
    pub(super) most: usize,
}

impl Source for Sort<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (scope, ctx) = (&self.scope, self.ctx);
        // A row whose distance in a sort key is NULL is in no answer.
        let distance = |expr: &Expr| matches!(expr, Expr::Distance { .. });
        // The order of arrival is the last key, so rows the keys do not tell apart keep it.
        let order = self.order.iter();
        let descending = order.map(|key| key.direction == SortDirection::Desc);
        let descending: Vec<bool> = descending.chain([false]).collect();
        let keys = self.order.iter().map(|key| &key.expr);
        let disk = ctx.disk.filter(|_| on_disk(keys, scope, ctx));
        let mut held = Sorted::new(lease, disk, (&descending, "sort"));
        let mut arrived = 0_i64;
        let done = self.input.rows(lease, &mut |row, bytes, lease| {
            let order = self.order.iter();
            let most = order.map(|key| most_bytes(&key.expr, scope, &row, ctx));
            let beside = row_overhead(descending.len()) + most.sum::<u64>();
            lease.grow(beside)?;
            let order = self.order.iter();
            let keys = order
                .map(|key| eval(&key.expr, scope, &row, ctx).map(std::borrow::Cow::into_owned));
            let keys: Vec<Value> = keys
                .chain([Ok(Value::Int64(arrived))])
                .collect::<Result<_>>()?;
            let mut keyed = self.order.iter().zip(&keys);
            if keyed.any(|(key, value)| *value == Value::Null && holds(&key.expr, distance)) {
                lease.shrink(bytes + beside);
                return Ok(true);
            }
            held.put(lease, keys, (row, bytes, beside))?;
            arrived += 1;
            if held.len() > self.most {
                held.drop_last();
            }
            Ok(true)
        });
        held.drain(done, lease, each)
    }
}

/// Values in the order of the keys they were worked out for, each greatest first where the flag
/// beside it says so (going up where no flag is), and what rides with them, which takes no part
/// in the order. Values that no key tells apart are equal, as two NULLs are.
#[derive(Clone)]
pub(crate) struct Key<'s, T>(pub(super) Vec<Value>, pub(super) &'s [bool], pub(super) T);

impl<T> Ord for Key<'_, T> {
    fn cmp(&self, other: &Self) -> Ordering {
        let flags = self.1.iter().chain(std::iter::repeat(&false));
        let values = self.0.iter().zip(&other.0).zip(flags);
        let mut orders = values.map(|((left, right), descending)| match descending {
            true => sort_order(left, right).reverse(),
            false => sort_order(left, right),
        });
        orders
            .find(|order| order.is_ne())
            .unwrap_or(Ordering::Equal)
    }
}

impl<T> PartialOrd for Key<'_, T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> PartialEq for Key<'_, T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<T> Eq for Key<'_, T> {}
