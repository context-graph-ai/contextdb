//! ORDER BY for rows that do not arrive in the order asked for: every row of the input is read,
//! and only the rows that can still leave are kept, in memory or, past it, on disk.

use std::cmp::Ordering;

use super::aggregate::Function;
use super::best_match::Scored;
use super::expression::{
    EvalContext, Scalar, Scope, eval, most_bytes, numbers, scalar, sort_order,
};
use super::expression_check::{self, constant};
use super::row_overhead;
use super::select::{Each, Rows, Source};
use super::spill::Sorted;
use super::vector_search::Search;
use crate::memory::Lease;
use crate::sql::ast::SortDirection;
use crate::sql::plan::{ProjectColumn, SortKey};
use crate::sql::{Expr, holds};
use crate::store;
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

/// Rows for a [`Sort`]. Those that its keys do not tell apart stand by their stored key.
pub(super) enum SortInput<'s> {
    Table(Box<Rows<'s>>),
    Search(Box<Search<'s>>),
    /// Any others, and there such rows stand in the order they arrive in.
    InArrivalOrder(Box<dyn Source + 's>),
}

impl<'s> SortInput<'s> {
    /// The rows for a stage that does not sort them.
    pub(super) fn into_source(self) -> Box<dyn Source + 's> {
        match self {
            SortInput::InArrivalOrder(rows) => rows,
            SortInput::Table(rows) => rows,
            SortInput::Search(rows) => rows,
        }
    }

    /// Hands on each row, with the key it stands by.
    pub(super) fn rows(
        &self,
        lease: &mut Lease,
        mut each: impl FnMut(Option<&store::Key>, Vec<Value>, u64, &mut Lease) -> Result<bool>,
    ) -> Result<()> {
        match self {
            SortInput::InArrivalOrder(rows) => rows.rows(lease, &mut |row, bytes, lease| {
                each(None, row, bytes, lease)
            }),
            SortInput::Table(rows) => rows.read(lease, |key, row, bytes, lease| {
                each(Some(key), row, bytes, lease)
            }),
            SortInput::Search(rows) => rows
                .rows_with_distance(lease, |key, _, row, bytes, lease| {
                    each(Some(key), row, bytes, lease)
                }),
        }
    }
}

/// The rows of its input, whose columns are `scope`, in the order of the sort keys, which are
/// worked out with the caller's `ctx`. Holds each kept row and the values it sorts by, and never
/// more than `most` rows and the one that has just arrived: with a LIMIT that is the rows LIMIT and
/// OFFSET let leave, the best so far.
pub(super) struct Sort<'s> {
    pub(super) input: SortInput<'s>,
    /// What works out the best_match of each row, where the rows are found by clues.
    pub(super) scored: Option<Box<Scored<'s>>>,
    pub(super) scope: Scope<'s>,
    pub(super) order: &'s [SortKey],
    pub(super) ctx: &'s EvalContext<'s>,
    pub(super) most: usize,
    /// What is made once for each row, before it is sorted, and put after its other values.
    pub(super) made: Vec<&'s Expr>,
}

/// The items of a select list that make an id or are the best_match. `moved` is told where a row
/// that [`Sort`] has made them for holds each: from `width` on.
pub(super) fn made<'s>(
    columns: &'s [ProjectColumn],
    width: usize,
    moved: &mut [Option<usize>],
) -> Vec<&'s Expr> {
    let id = |e: &Expr| matches!(e, Expr::FunctionCall { name, .. } if name.eq_ignore_ascii_case("uuidv7"));
    let items = columns.iter().zip(moved);
    let once = |e: &Expr| matches!(e, Expr::BestMatch(_)) || holds(e, id);
    let made = items.filter(|(item, _)| once(&item.expr)).enumerate();
    made.map(|(at, (item, moved))| {
        *moved = Some(width + at);
        &item.expr
    })
    .collect()
}

/// A key as a text that sorts as its bytes do: one char for each.
pub(super) fn key_text(key: &store::Key) -> Value {
    let chars = || key.as_bytes().iter().map(|byte| char::from(*byte));
    // No larger than it is when it comes back from disk.
    let mut text = String::with_capacity(chars().map(char::len_utf8).sum());
    text.extend(chars());
    Value::Text(text)
}

impl Source for Sort<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (scope, ctx) = (&self.scope, self.ctx);
        // A best_match sorts by two values. The stored key or the place of arrival is the last key.
        let descending = self.order.iter().flat_map(|key| {
            let values = 1 + usize::from(matches!(key.expr, Expr::BestMatch(_)));
            std::iter::repeat_n(key.direction == SortDirection::Desc, values)
        });
        let descending: Vec<bool> = descending.chain([false]).collect();
        let mut held = Sorted::new(lease, ctx.disk, (&descending, "sort"));
        let mut arrived = 0_i64;
        let width = scope.columns().count();
        let leaves_out = leaves_rows_out(self.order);
        let mut take = |key: Option<&store::Key>,
                        score: Option<[Value; 2]>,
                        mut row: Vec<Value>,
                        mut bytes,
                        lease: &mut Lease| {
            let last = key.map_or(Value::Int64(arrived), key_text);
            row.reserve_exact(self.made.len());
            for expr in &self.made {
                let room = size_of::<Value>() as u64 + most_bytes(expr, scope, &row, ctx);
                lease.grow(room)?;
                bytes += room;
                row.push(match (expr, &score) {
                    (Expr::BestMatch(_), Some([missing, _])) => missing.clone(),
                    _ => eval(expr, scope, &row, ctx)?.into_owned(),
                });
            }
            let order = self.order.iter();
            let most = order.map(|key| most_bytes(&key.expr, scope, &row, ctx));
            let beside = row_overhead(descending.len()) + most.sum::<u64>() + heap_bytes(&last);
            lease.grow(beside)?;
            let made = |key: &SortKey| self.made.iter().position(|made| **made == key.expr);
            let mut keys = Vec::with_capacity(descending.len());
            for key in self.order {
                match (&key.expr, &score, made(key)) {
                    (Expr::BestMatch(_), Some(score), _) => keys.extend_from_slice(score),
                    (_, _, Some(at)) => keys.push(row[width + at].clone()),
                    (expr, _, None) => keys.push(eval(expr, scope, &row, ctx)?.into_owned()),
                }
            }
            keys.push(last);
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
        };
        let done = match &self.scored {
            Some(scored) => scored.rows(self, lease, |key, score, row, bytes, lease| {
                let values =
                    score.map(|it| [it.missing_score, -it.best_vector_score].map(Value::Float64));
                let values = values.unwrap_or([Value::Null, Value::Null]);
                take(Some(key), Some(values), row, bytes, lease)
            }),
            None => (self.input).rows(lease, |key, row, bytes, lease| {
                take(key, None, row, bytes, lease)
            }),
        };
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
