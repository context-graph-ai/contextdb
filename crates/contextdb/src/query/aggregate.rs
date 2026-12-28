//! GROUP BY, the aggregates and HAVING: one row for each set of grouping values, in the order
//! of those values, and for a statement of aggregates with no GROUP BY one row over every row
//! of its input.

use std::cmp::Ordering;
use std::ops::Bound;

use super::expression::{
    Arithmetic, EvalContext, Scope, arithmetic, compare, eval, mark, most_bytes, real,
};
use super::expression_check::{bind, kind};
use super::filter::{self, Columns};
use super::maintained_count::{given_values, say_undeclared, say_unused, used};
use super::row_overhead;
use super::row_visibility::Reader;
use super::select::{Each, Filter, Source, listed};
use super::sort::Key;
use super::spill::Keyed;
use crate::memory::Lease;
use crate::schema::Table;
use crate::sql::ast::ColumnRef;
use crate::sql::plan::{ProjectColumn, SelectPlan, SortKey};
use crate::sql::{AGGREGATES, Expr, holds, inside_mut, try_inside_mut};
use crate::store::{self, CountId, Read};
use crate::types::heap_bytes;
use crate::types::{ColumnDef, ColumnType, Damage, Error, Result, SortDirection, Value, excerpt};

/// How a grouped statement is answered: what its rows are grouped by, the aggregates it
/// writes, and its HAVING, ORDER BY and select list written over a row of one group, which
/// holds the grouping values and then the answer of each aggregate.
pub(super) struct Groups {
    keys: Vec<Expr>,
    /// For each grouping value, whether its groups leave greatest first.
    descending: Vec<bool>,
    calls: Vec<Call>,
    /// The columns of a group's row. Each aggregate supplies its result type.
    columns: Vec<ColumnDef>,
    having: Option<Expr>,
    order: Vec<SortKey>,
    list: Vec<ProjectColumn>,
}

/// One aggregate as it was written.
struct Call {
    function: Function,
    /// What is counted, added or compared; `None` for `COUNT(*)`.
    of: Option<Expr>,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Function {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl Function {
    /// Whether `expr` calls one of the planner's aggregates.
    pub(super) fn of(expr: &Expr) -> Option<Function> {
        let Expr::FunctionCall { name, .. } = expr else {
            return None;
        };
        let at = AGGREGATES
            .iter()
            .position(|known| known.eq_ignore_ascii_case(name))?;
        Some([Self::Count, Self::Sum, Self::Min, Self::Max, Self::Avg][at])
    }

    fn result_type(self) -> Option<ColumnType> {
        match self {
            Self::Count => Some(ColumnType::Integer),
            Self::Avg => Some(ColumnType::Real),
            _ => None,
        }
    }
}

/// A column that a stage makes for the stages above it, and the expression that reads it.
pub(super) fn made(table: Option<&str>, name: &str) -> (ColumnDef, Expr) {
    made_as(table, name, ColumnType::Integer)
}

fn made_as(table: Option<&str>, name: &str, column_type: ColumnType) -> (ColumnDef, Expr) {
    let column = ColumnDef {
        name: name.to_owned(),
        column_type,
        nullable: true,
        primary_key: false,
        unique: false,
        default: None,
        word_search: Default::default(),
    };
    let read = Expr::Column(ColumnRef {
        table: table.map(str::to_owned),
        column: name.to_owned(),
    });
    (column, read)
}

impl Groups {
    /// The grouping of a SELECT that has GROUP BY, HAVING or an aggregate; `None` for any
    /// other. Everything it names is bound against `scope`, the columns of the rows it reads,
    /// and each column it reads is marked in `wanted`. An item that is neither a grouping
    /// expression nor inside an aggregate is refused here, whatever rows there are.
    ///
    /// Groups leave in the order of their grouping values, each going up unless a count list
    /// of `table` declares that column DESC, NULL last.
    pub(super) fn of(
        select: &SelectPlan,
        scope: &Scope,
        table: Option<&Table>,
        ctx: &EvalContext,
        wanted: &mut [bool],
    ) -> Result<Option<Groups>> {
        let mut groups = Groups {
            keys: select.group_by.clone(),
            descending: Vec::new(),
            calls: Vec::new(),
            columns: Vec::new(),
            having: select.having.clone(),
            order: select.order_by.clone(),
            list: select.columns.clone(),
        };
        for key in &groups.keys {
            let column_type = kind(key, scope, ctx.into())?.unwrap_or(ColumnType::Text);
            mark(key, scope, wanted);
            let name = groups.columns.len().to_string();
            let (mut column, _) = made_as(None, &name, column_type);
            column.word_search = scope.word_search(key);
            groups.columns.push(column);
            let at = match key {
                Expr::Column(column) => Some(scope.find(column)?.0),
                _ => None,
            };
            let mut declared = table.into_iter().flat_map(|table| {
                table
                    .rules
                    .counts
                    .iter()
                    .flat_map(move |c| table.count_columns(c))
            });
            let declared = declared.find(|(column, _)| Some(*column) == at);
            let descending = declared.is_some_and(|(_, way)| *way == SortDirection::Desc);
            groups.descending.push(descending);
        }
        let written: Vec<String> = groups.keys.iter().map(|key| spelled(key, scope)).collect();
        // What stands outside every group is refused only once the statement is known to be
        // grouped: an aggregate may be written after it.
        let mut outside = None;
        let given = (scope, ctx);
        let mut over = |expr: &mut Expr| {
            let output = (&mut groups.calls, &mut groups.columns);
            over_group(expr, &written, output, given, wanted, &mut outside)
        };
        groups.having.iter_mut().try_for_each(&mut over)?;
        let order = groups.order.iter_mut().map(|key| &mut key.expr);
        let list = groups.list.iter_mut().map(|column| &mut column.expr);
        order.chain(list).try_for_each(&mut over)?;
        if groups.keys.is_empty() && groups.calls.is_empty() && groups.having.is_none() {
            return Ok(None);
        }
        outside.map_or(Ok(()), Err)?;
        // What is written over the groups is bound as it was written, each aggregate as a
        // value of the type of its answer: a comparison of types that do not compare is
        // refused here.
        let order = select.order_by.iter().map(|key| &key.expr);
        let list = select.columns.iter().map(|column| &column.expr);
        for expr in select.having.iter().chain(order).chain(list) {
            let mut expr = expr.clone();
            typed(&mut expr);
            bind(&expr, scope, ctx.into())?;
        }
        Ok(Some(groups))
    }

    /// True when the answer is known from the number of rows alone: no GROUP BY, and every
    /// aggregate a `COUNT(*)`.
    pub(super) fn counts_every_row(&self) -> bool {
        let every_row = self.calls.iter().all(|call| call.of.is_none());
        self.keys.is_empty() && every_row && !self.calls.is_empty()
    }

    /// A kept count can supply grouping keys and COUNT(*) for a whole-store reader when the
    /// filter pins its leading columns and the remaining columns are the grouping keys.
    /// The count's keys must be ascending so their values can be read back.
    pub(super) fn kept(
        &self,
        table: &Table,
        scope: &Scope,
        filter: Option<&Expr>,
        reader: &Reader,
        ctx: &EvalContext,
    ) -> Result<Option<Kept>> {
        let counted = self.calls.iter().all(|call| call.of.is_none());
        if self.keys.is_empty() || !counted {
            return Ok(None);
        }
        let mut grouped = Vec::new();
        for key in &self.keys {
            let Expr::Column(column) = key else {
                return Ok(None);
            };
            grouped.push(scope.find(column)?.0);
        }
        let reading = filter::read(
            filter,
            &Columns {
                scope,
                table: Some(table),
            },
            ctx,
        )?;
        let case = match given_values(reader, &reading) {
            Ok(case) => case,
            Err(why) => {
                say_unused(table, ctx, why);
                return Ok(None);
            }
        };
        let given = |column: usize| {
            let mut case = case.iter();
            case.find_map(|&(at, value)| (at == column).then(|| value.clone()))
        };
        for count in &table.rules.counts {
            let columns = table.count_columns(count);
            let Some(given_for) = columns.len().checked_sub(grouped.len()) else {
                continue;
            };
            let (first, last) = columns.split_at(given_for);
            let values: Option<Vec<Value>> = first.iter().map(|column| given(column.0)).collect();
            let places = grouped
                .iter()
                .map(|at| last.iter().position(|column| column.0 == *at));
            let places: Option<Vec<usize>> = places.collect();
            let places = places.filter(|places| (0..places.len()).all(|at| places.contains(&at)));
            let ascending = columns.iter().all(|column| column.1 == SortDirection::Asc);
            let pinned = (case.iter()).all(|(at, _)| first.iter().any(|column| column.0 == *at));
            if let (Some(values), Some(places), true, true) = (values, places, ascending, pinned) {
                ctx.say(|| used(table, columns));
                return Ok(Some(Kept {
                    count: count.id,
                    given: store::Key::from_values(&values, &[])?,
                    places: places.into_iter().map(|at| given_for + at).collect(),
                }));
            }
        }
        let wanted = case.iter().map(|(at, _)| *at).chain(grouped);
        say_undeclared(table, ctx, wanted);
        Ok(None)
    }
}

/// The records of a kept count that are the groups of a statement.
pub(super) struct Kept {
    count: CountId,
    /// What every record of these groups begins with: the values the filter gives.
    given: store::Key,
    /// For each grouping value, where it is among the values of a record.
    places: Vec<usize>,
}

/// How a written expression is told from another: a column by where it sits in a row, whatever
/// qualifier it was written with, and anything else by how it is written.
pub(super) fn spelled(expr: &Expr, scope: &Scope) -> String {
    let at = match expr {
        Expr::Column(column) => scope.find(column).ok(),
        _ => None,
    };
    at.map_or_else(|| format!("{expr:?}"), |(at, _)| format!("#{at}"))
}

/// Puts in place of each aggregate inside `expr` something of the type of its answer, so that
/// what is written over the groups binds as any expression does.
pub(super) fn typed(expr: &mut Expr) {
    // A cast is of the answer, which only a row settles: MIN over none is NULL.
    if let Expr::Cast { expr: of, .. } = expr
        && holds(of, |expr| Function::of(expr).is_some())
    {
        typed(of);
        let answer = std::mem::replace(&mut **of, Expr::Literal(Value::Null));
        let (name, message) = ("coalesce".to_owned(), "".into());
        let args = vec![Expr::Raise { message }, answer];
        **of = Expr::FunctionCall { name, args };
        return;
    }
    let Some(function) = Function::of(expr) else {
        return inside_mut(expr, typed);
    };
    *expr = match (function.result_type(), &mut *expr) {
        (Some(ColumnType::Integer), _) => Expr::Literal(Value::Int64(0)),
        (Some(ColumnType::Real), _) => Expr::Literal(Value::Float64(0.0)),
        (_, Expr::FunctionCall { args, .. }) if args.len() == 1 => args.remove(0),
        (_, other) => return inside_mut(other, typed),
    };
}

/// Writes `expr` over a group's row: a grouping expression becomes the column of its value,
/// and an aggregate, which joins `calls`, the column of its answer. The refusal of a column or
/// window outside a group becomes `outside`.
fn over_group(
    expr: &mut Expr,
    keys: &[String],
    (calls, columns): (&mut Vec<Call>, &mut Vec<ColumnDef>),
    given: (&Scope, &EvalContext),
    wanted: &mut [bool],
    outside: &mut Option<Error>,
) -> Result<()> {
    let (scope, ctx) = given;
    if let Some(at) = keys.iter().position(|key| *key == spelled(expr, scope)) {
        *expr = made(None, &at.to_string()).1;
        return Ok(());
    }
    let function = Function::of(expr);
    let (function, name, args) = match (function, &mut *expr) {
        (Some(function), Expr::FunctionCall { name, args }) => (function, name, args),
        (_, Expr::Column(column)) => {
            outside.get_or_insert_with(|| Error::ColumnNotGrouped {
                column: excerpt(&column.column),
            });
            return Ok(());
        }
        (_, Expr::RowNumber { .. }) => {
            outside.get_or_insert(Error::WindowBesideGroupsNotSupported);
            return Ok(());
        }
        (_, other) => {
            return try_inside_mut(other, |inner| {
                over_group(inner, keys, (calls, columns), given, wanted, outside)
            });
        }
    };
    let [of] = args.as_slice() else {
        return Err(Error::AggregateArgumentCount {
            function: excerpt(name),
        });
    };
    let every_row =
        function == Function::Count && matches!(of, Expr::Column(column) if column.column == "*");
    let column_type = if every_row {
        None
    } else {
        let kind = kind(of, scope, ctx.into())?;
        mark(of, scope, wanted);
        kind
    };
    let column_type = match (function, of, column_type) {
        (Function::Sum | Function::Avg, Expr::Column(column), kind)
            if !matches!(kind, Some(ColumnType::Integer | ColumnType::Real)) =>
        {
            return Err(Error::AggregateNeedsNumbers {
                function: name.to_uppercase(),
                column: excerpt(&column.column),
            });
        }
        (Function::Min | Function::Max, _, Some(ColumnType::Vector(_))) => {
            return Err(Error::AggregateOfVectors {
                function: name.to_lowercase(),
            });
        }
        (_, _, kind) => function.result_type().or(kind).unwrap_or(ColumnType::Text),
    };
    let (mut column, read) = made_as(None, &columns.len().to_string(), column_type);
    // Looking for the `*` of a COUNT(*) among the columns costs a kept count 1.5 %.
    if column_type == ColumnType::Text {
        column.word_search = scope.word_search(of);
    }
    columns.push(column);
    calls.push(Call {
        function,
        of: (!every_row).then(|| of.clone()),
    });
    *expr = match (function, of) {
        (Function::Count | Function::Avg, _) => read,
        (_, Expr::Literal(Value::Null)) => Expr::Literal(Value::Null),
        _ => read,
    };
    Ok(())
}

/// The rows of a grouped statement: its input, whose columns are `scope`, taken into one entry
/// for each group, then HAVING, ORDER BY and the select list over the groups. Reads every row
/// of its input and holds the row it is taking in and, for each group, its grouping values and
/// each aggregate's answer so far. With `counted`, the number of rows the input has, or `kept`,
/// the count records that are its groups, the input is not read.
pub(super) struct Grouped<'a> {
    pub(super) input: Box<dyn Source + 'a>,
    pub(super) scope: Scope<'a>,
    pub(super) groups: Groups,
    pub(super) ctx: &'a EvalContext<'a>,
    pub(super) read: &'a dyn Read,
    pub(super) breaker: &'a super::Breaker<'a>,
    pub(super) counted: Option<u64>,
    pub(super) kept: Option<Kept>,
    /// How many rows can leave, as [`Sort`](super::sort::Sort) has it.
    pub(super) most: usize,
}

impl Source for Grouped<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let groups = &self.groups;
        let (scope, ctx) = (Scope::of("", &groups.columns), self.ctx);
        let mut rows: Box<dyn Source + '_> = Box::new(Entries(self));
        if let Some(filter) = &groups.having {
            rows = Box::new(Filter {
                input: rows,
                scope: scope.clone(),
                filter,
                ctx,
            });
        }
        let written = (groups.order.as_slice(), groups.list.as_slice());
        listed(rows, scope, written, ctx, self.most).rows(lease, each)
    }
}

/// One row for each group of a grouped statement, in the order of the grouping values: those
/// values, then the answer of each aggregate.
struct Entries<'s, 'a>(&'s Grouped<'a>);

impl Source for Entries<'_, '_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let grouped = self.0;
        let (groups, scope) = (&grouped.groups, &grouped.scope);
        let (ctx, read) = (grouped.ctx, grouped.read);
        // An entry holds the group's first key values, then a count and a value per aggregate.
        // Charge for both the key and the entry.
        let (width, calls) = (groups.keys.len(), groups.calls.len());
        let place = row_overhead(width) + row_overhead(width + 2 * calls) + 64;
        let fresh = |seen: i64| {
            move |key: &Key<'_, ()>, lease: &mut Lease| -> Result<(Vec<Value>, u64)> {
                let bytes = place + 2 * key.0.iter().map(heap_bytes).sum::<u64>();
                lease.grow(bytes)?;
                let mut entry = Vec::with_capacity(width + 2 * calls);
                entry.extend(key.0.iter().cloned());
                entry.extend((0..calls).flat_map(|_| [Value::Int64(seen), Value::Null]));
                Ok((entry, bytes))
            }
        };
        let mut held = Keyed::new(lease, ctx.disk, (&groups.descending, "group"));
        let as_is = |_: &mut Vec<Value>, bytes, _: &mut Lease| Ok(bytes);
        let done = (|| {
            if let Some(kept) = &grouped.kept {
                let damaged = || read.damaged(Damage::KeptCountRecord);
                let end = kept.given.prefix_end();
                let end = end.as_ref().map_or(Bound::Unbounded, Bound::Excluded);
                for record in
                    read.maintained_count_groups(kept.count, Bound::Included(&kept.given), end)?
                {
                    let (key, rows) = record?;
                    grouped.breaker.passed(1, key.as_bytes().len() as u64)?;
                    let values = key.values().ok_or_else(damaged)?;
                    let found: Option<Vec<_>> = kept
                        .places
                        .iter()
                        .map(|&at| values.get(at).cloned())
                        .collect();
                    let key = Key(found.ok_or_else(damaged)?, &groups.descending, ());
                    held.change(lease, key, fresh(sql_count(read, rows)?), as_is)?;
                }
            } else if grouped.counted.is_none() {
                grouped.input.rows(lease, &mut |row, bytes, lease| {
                    let estimate = |key| most_bytes(key, scope, &row, ctx);
                    let most = groups.keys.iter().map(estimate).sum();
                    lease.grow(most)?;
                    let value = |key| Ok(eval(key, scope, &row, ctx)?.into_owned());
                    let values = groups.keys.iter().map(value).collect::<Result<_>>()?;
                    let key = Key(values, &groups.descending, ());
                    held.change(lease, key, fresh(0), |entry, held, lease| {
                        let running = entry[width..].chunks_exact_mut(2);
                        // What one answer gave back pays for what another grew by.
                        let (mut grew, mut shrank) = (0, 0);
                        for (call, running) in groups.calls.iter().zip(running) {
                            let (more, less) = add(call, (scope, &row, ctx), running, lease)?;
                            (grew, shrank) = (grew + more, shrank + less);
                        }
                        lease.shrink(grew.min(shrank));
                        Ok(held + grew - shrank)
                    })?;
                    lease.shrink(most + bytes);
                    Ok(true)
                })?;
            }
            // Without GROUP BY every row is in the one group, which is there with no row too.
            if groups.keys.is_empty() && held.len() == 0 {
                let key = Key(Vec::new(), &[], ());
                let rows = sql_count(read, grouped.counted.unwrap_or(0))?;
                held.change(lease, key, fresh(rows), as_is)?;
            }
            Ok(())
        })();
        held.drain(done, lease, &mut |mut entry, bytes, lease| {
            for (at, call) in groups.calls.iter().enumerate() {
                let pair = &mut entry[width + 2 * at..];
                if call.function == Function::Avg
                    && let [Value::Int64(n), sum, ..] = pair
                {
                    *sum = match *sum {
                        Value::Int64(x) if x % *n == 0 => Value::Float64((x / *n) as f64),
                        _ => arithmetic(Arithmetic::Div, sum, &Value::Float64(*n as f64))?,
                    };
                }
                let answer = width + 2 * at + usize::from(call.function != Function::Count);
                entry.swap(width + at, answer);
            }
            entry.truncate(width + calls);
            each(entry, bytes, lease)
        })
    }
}

/// Takes one row into an aggregate's rows that took part and its answer so far, `running`,
/// and answers the bytes the answer grew by, charged to `lease`, and the bytes it shrank by. A NULL takes no part
/// in any aggregate but `COUNT(*)`. A count of nothing is zero, every other aggregate of nothing NULL.
fn add(
    call: &Call,
    (scope, row, ctx): (&Scope, &[Value], &EvalContext),
    running: &mut [Value],
    lease: &mut Lease,
) -> Result<(u64, u64)> {
    let [count, so_far] = running else {
        unreachable!("a group's entry holds a count and an answer for each aggregate")
    };
    let Some(of) = &call.of else {
        *count = arithmetic(Arithmetic::Add, count, &Value::Int64(1))?;
        return Ok((0, 0));
    };
    let most = most_bytes(of, scope, row, ctx);
    lease.grow(most)?;
    let value = eval(of, scope, row, ctx)?.into_owned();
    lease.shrink(most);
    if value == Value::Null {
        return Ok((0, 0));
    }
    let before = match *so_far {
        Value::Null => &Value::Int64(0),
        _ => &*so_far,
    };
    let better = match call.function {
        Function::Count | Function::Avg => {
            *count = arithmetic(Arithmetic::Add, count, &Value::Int64(1))?;
            if call.function == Function::Count {
                return Ok((0, 0));
            }
            average(before, &value, count)?
        }
        Function::Sum => arithmetic(Arithmetic::Add, before, &value)?,
        Function::Min | Function::Max if *so_far == Value::Null => value,
        Function::Min if compare(&value, so_far) == Some(Ordering::Less) => value,
        Function::Max if compare(&value, so_far) == Some(Ordering::Greater) => value,
        Function::Min | Function::Max => return Ok((0, 0)),
    };
    let (after, before) = (heap_bytes(&better), heap_bytes(so_far));
    lease.grow(after.saturating_sub(before))?;
    *so_far = better;
    Ok((after.saturating_sub(before), before.saturating_sub(after)))
}

// Keep an integer sum while it fits. Only a REAL sum that overflows needs a running
// mean. Its divisor is stored as a REAL so a spilled mean is never divided again.
fn average(total: &Value, value: &Value, count: &mut Value) -> Result<Value> {
    use Value::{Float64, Int64};
    if let (Int64(a), Int64(b)) = (total, value)
        && let Some(sum) = a.checked_add(*b)
    {
        return Ok(Int64(sum));
    }
    let (mut mean, x, n) = (real(total)?, real(value)?, real(count)?);
    let sum = mean + x;
    let adding = matches!(count, Int64(_));
    if !mean.is_finite() || !x.is_finite() || (adding && sum.is_finite()) {
        return Ok(Float64(sum));
    }
    if adding {
        mean /= n - 1.0;
        *count = Float64(n);
    }
    let next = if mean.is_sign_positive() == x.is_sign_positive() {
        mean + (x - mean) / n
    } else {
        (mean - mean / n) + x / n
    };
    Ok(Float64(next))
}

fn sql_count(read: &dyn Read, rows: u64) -> Result<i64> {
    i64::try_from(rows).map_err(|_| read.damaged(Damage::RowCountRange))
}
