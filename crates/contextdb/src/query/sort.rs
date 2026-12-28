//! ORDER BY for rows that do not arrive in the order asked for: every row of the input is read,
//! and only the rows that can still leave are kept, in memory or, past it, on disk.

use std::cmp::Ordering;

use super::aggregate::Function;
use super::expression::{
    EvalContext, Scalar, Scope, eval, most_bytes, numbers, scalar, sort_order,
};
use super::expression_check::{self, constant};
use super::row_overhead;
use super::select::{Each, Source};
use super::spill::Sorted;
use crate::memory::Lease;
use crate::sql::ast::SortDirection;
use crate::sql::plan::{ProjectColumn, SortKey};
use crate::sql::{Expr, holds};
use crate::types::{ColumnType, Result, Value, heap_bytes};

/// The one type of every value an expression gives, when it is known: SQL's `=` over such values
/// finds what a lookup by their stored bytes finds. COALESCE needs every
/// non-NULL alternative to agree. MIN and MAX preserve their input type, while COUNT,
/// SUM and AVG use the numeric order.
pub(super) fn proven(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> Option<ColumnType> {
    if let Expr::FunctionCall { name, args } = expr {
        if matches!(scalar(name), Some(Scalar::Coalesce)) {
            let mut types = args
                .iter()
                .filter(|arg| !matches!(arg, Expr::Literal(Value::Null)))
                .map(|arg| proven(arg, scope, ctx));
            let first = types.next()??;
            return types.all(|of| of == Some(first)).then_some(first);
        }
        if let ([arg], Some(function)) = (&args[..], Function::of(expr)) {
            return match function {
                Function::Min | Function::Max => proven(arg, scope, ctx),
                Function::Count | Function::Sum | Function::Avg => Some(ColumnType::Real),
            };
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
    match expression_check::kind(expr, scope, ctx.into())
        .ok()
        .flatten()
    {
        Some(ColumnType::Integer) => Some(ColumnType::Real),
        Some(ColumnType::Vector(_)) if !matches!(expr, Expr::Column(_)) => None,
        of => of,
    }
}

/// Whether evaluating `expr` on any bound row cannot raise a runtime error.
pub(super) fn infallible(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    // What a column of a WITH holds need not have its type.
    let typed = |expr: &Expr| matches!(expr, Expr::Column(_)) && scope.stored.is_some();
    let given = |expr: &Expr| matches!(expr, Expr::Literal(_) | Expr::Parameter(_));
    match expr {
        Expr::Column(_) | Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::FunctionCall { name, args } => match (scalar(name), &args[..]) {
            (Some(Scalar::Coalesce), args) => args.iter().all(|arg| infallible(arg, scope, ctx)),
            (Some(Scalar::Now), _) => true,
            // Binding has refused two types that have no difference.
            (Some(Scalar::AbsDiff), [_, _]) => args.iter().all(|arg| {
                let now = |name: &str| matches!(scalar(name), Some(Scalar::Now));
                let now = matches!(arg, Expr::FunctionCall { name, .. } if now(name));
                typed(arg) || given(arg) || now
            }),
            _ => false,
        },
        // Binding has read a constant that is cast.
        Expr::Cast { expr, .. } => given(expr),
        Expr::Contains { text, words, .. } | Expr::Fit { text, words } => {
            matches!(**text, Expr::Column(_)) && given(words)
        }
        Expr::Distance { left, right } => match (&**left, &**right) {
            (of @ Expr::Column(column), near) | (near, of @ Expr::Column(column))
                if typed(of) && given(near) =>
            {
                let length = scope.find(column).map(|(_, of)| of).ok();
                let near = constant(near, ctx.params).map_or(Ok(None), numbers);
                near.is_ok_and(|near| {
                    near.is_none_or(|mut near| {
                        length == Some(ColumnType::Vector(near.clone().count()))
                            && near.all(f32::is_finite)
                    })
                })
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether evaluating boolean predicate `expr` on any bound row cannot raise a runtime error,
/// so a later equality key may safely skip pairs before `expr` runs.
pub(super) fn infallible_predicate(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    use crate::sql::ast::{BinOp, UnaryOp};
    let compares = |left: &Expr, right: &Expr| {
        infallible(left, scope, ctx)
            && infallible(right, scope, ctx)
            && !matches!(
                (proven(left, scope, ctx), proven(right, scope, ctx)),
                (Some(ColumnType::Text), Some(ColumnType::Json))
                    | (Some(ColumnType::Json), Some(ColumnType::Text))
                    | (None, _)
                    | (_, None)
            )
    };
    match expr {
        Expr::IsNull { expr, .. } => infallible(expr, scope, ctx),
        Expr::UnaryOp {
            op: UnaryOp::Not,
            operand,
        } => infallible_predicate(operand, scope, ctx),
        Expr::BinaryOp { left, op, right } => match op {
            BinOp::And | BinOp::Or => {
                infallible_predicate(left, scope, ctx) && infallible_predicate(right, scope, ctx)
            }
            _ => compares(left, right),
        },
        Expr::InList { expr, list, .. } => list.iter().all(|item| compares(expr, item)),
        Expr::Between {
            expr, low, high, ..
        } => compares(expr, low) && compares(expr, high),
        Expr::Like { expr, pattern, .. } => {
            infallible(expr, scope, ctx) && infallible(pattern, scope, ctx)
        }
        _ => infallible(expr, scope, ctx) && proven(expr, scope, ctx) == Some(ColumnType::Boolean),
    }
}

/// Whether ORDER BY leaves out the rows for which its first sort key is NULL: it asks how near or
/// how well a row fits, and a row without the vector or without any of the words does not. In any
/// other key a NULL sorts as it does everywhere.
pub(super) fn leaves_rows_out(order: &[SortKey]) -> bool {
    use Expr::{BestMatch, Distance, Fit};
    let asks = |expr: &Expr| matches!(expr, Distance { .. } | Fit { .. } | BestMatch(_));
    order.first().is_some_and(|first| holds(&first.expr, asks))
}

/// Whether `expr` casts a column or a field of one: nothing but the text can refuse it.
pub(super) fn casts_a_text(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    fn field(expr: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
        match expr {
            Expr::Field { json, key, .. } => field(json, scope, ctx) && infallible(key, scope, ctx),
            _ => infallible(expr, scope, ctx),
        }
    }
    matches!(expr, Expr::Cast { expr, .. } if field(expr, scope, ctx))
}

/// Whether two keys a join meets by equality can be precomputed and found by their bytes as SQL
/// finds them: only a cast can refuse either, which the join leaves to the pairs, and both are
/// proven of one type, so no value the lookup passes over is one SQL calls equal or refuses to
/// compare.
pub(super) fn meet_on_disk(left: &Expr, right: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    let read = |key| infallible(key, scope, ctx) || casts_a_text(key, scope, ctx);
    read(left)
        && read(right)
        && proven(left, scope, ctx).is_some_and(|of| proven(right, scope, ctx) == Some(of))
}

/// The rows of its input, whose columns are `scope`, in the order of the sort keys; rows the
/// keys do not tell apart stand by the stored key behind their values, or without one stay in the
/// order they arrived in. The keys are worked out with the caller's `ctx`. Holds each kept row and
/// the values it sorts by, and never more than `most` rows and the one that has just arrived: with
/// a LIMIT that is the rows LIMIT and OFFSET let leave, the best so far.
pub(super) struct Sort<'s> {
    pub(super) input: Box<dyn Source + 's>,
    pub(super) scope: Scope<'s>,
    pub(super) order: &'s [SortKey],
    pub(super) ctx: &'s EvalContext<'s>,
    pub(super) most: usize,
    /// What is made once for each row, before it is sorted, and put after its other values.
    pub(super) made: Vec<&'s Expr>,
}

/// The items of a select list that make an id. `moved` is told where a row that [`Sort`] has made
/// them for holds each: from `width` on.
pub(super) fn made<'s>(
    columns: &'s [ProjectColumn],
    width: usize,
    moved: &mut [Option<usize>],
) -> Vec<&'s Expr> {
    let id = |e: &Expr| matches!(e, Expr::FunctionCall { name, .. } if name.eq_ignore_ascii_case("uuidv7"));
    let items = columns.iter().zip(moved);
    let made = items.filter(|(item, _)| holds(&item.expr, id)).enumerate();
    made.map(|(at, (item, moved))| {
        *moved = Some(width + at);
        &item.expr
    })
    .collect()
}

/// Puts a key behind the values of a row, as a text that sorts as its bytes do: one char for each.
/// Answers the bytes it takes.
pub(super) fn put_key(row: &mut Vec<Value>, key: &[u8], lease: &mut Lease) -> Result<u64> {
    let key: String = key.iter().map(|byte| char::from(*byte)).collect();
    let bytes = (size_of::<Value>() + key.capacity()) as u64;
    lease.grow(bytes)?;
    row.push(Value::Text(key));
    Ok(bytes)
}

impl Source for Sort<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (scope, ctx) = (&self.scope, self.ctx);
        // The stored key or the place of arrival is the last key.
        let order = self.order.iter();
        let descending = order.map(|key| key.direction == SortDirection::Desc);
        let descending: Vec<bool> = descending.chain([false]).collect();
        let mut held = Sorted::new(lease, ctx.disk, (&descending, "sort"));
        let mut arrived = 0_i64;
        let width = scope.columns().count();
        let leaves_out = leaves_rows_out(self.order);
        let done = self.input.rows(lease, &mut |mut row, mut bytes, lease| {
            // A stored key takes what it was charged along, out of the row and to the sort keys.
            let cell = size_of::<Value>() as u64;
            let charged = row.get(width).map_or(0, |key| cell + heap_bytes(key));
            bytes -= charged;
            let last = match row.len() > width {
                true => row.remove(width),
                false => Value::Int64(arrived),
            };
            for (at, expr) in self.made.iter().enumerate() {
                let room = size_of::<Value>() as u64 + most_bytes(expr, scope, &row, ctx);
                lease.grow(room)?;
                bytes += room;
                let value = eval(expr, scope, &row, ctx)?.into_owned();
                row.insert(width + at, value);
            }
            let order = self.order.iter();
            let most = order.map(|key| most_bytes(&key.expr, scope, &row, ctx));
            let beside = row_overhead(descending.len()) + most.sum::<u64>();
            lease.grow(beside)?;
            let beside = beside + charged;
            let made = |key: &SortKey| self.made.iter().position(|made| **made == key.expr);
            let keys = self.order.iter().map(|key| match made(key) {
                Some(at) => Ok(row[width + at].clone()),
                None => eval(&key.expr, scope, &row, ctx).map(std::borrow::Cow::into_owned),
            });
            let keys: Vec<Value> = keys.chain([Ok(last)]).collect::<Result<_>>()?;
            if leaves_out && keys[0] == Value::Null {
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
            true => sort_order(right, left),
            false => sort_order(left, right),
        });
        orders
            .find(|order| order.is_ne())
            .unwrap_or_else(|| self.0.len().cmp(&other.0.len()))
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
