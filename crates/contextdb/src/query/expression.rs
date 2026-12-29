//! The expression evaluator, and how two values compare and sort.

use super::question::{KeptQuestion, question_bytes};
use super::subquery::ItemReading;
use super::subquery_values::List;
use super::{Breaker, Subquery, SubqueryResult};
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use serde_json::{Number, Value as Json};

use super::expression_check::bind;
use crate::memory::{Lease, PeakLease, node};
use crate::schema::Table;
use crate::sql::ast::{BinOp, ColumnRef, Select, UnaryOp};
use crate::sql::{Expr, Plan, holds};
use crate::store::ChangedValues;
use crate::types::{
    ColumnDef, ColumnType, Error, IndexId, Language, Result, Uuid, Value, WordSearch, excerpt,
    heap_bytes, json_bytes, json_heap_bytes, timestamp_millis, vector_numbers,
};
use crate::words::{Question, contains, fit, most_word_bytes, question, strengths};

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

/// A table's columns as an expression reaches them: under the table's name, in row order.
pub(crate) fn scope(table: &Table) -> Scope<'_> {
    Scope::of(&table.name, &table.meta.columns)
}

/// The columns an expression has in reach: for each table of the statement, in the order their
/// values stand in a row, the name that qualifies its columns and the columns themselves.
#[derive(Default, Clone)]
pub(crate) struct Scope<'a> {
    relations: Vec<(&'a str, &'a [ColumnDef])>,
    /// The stored table that is the whole FROM, whatever name the statement gives it.
    pub(super) stored: Option<&'a str>,
    /// Whether the statement's own names meet here, so a name two columns answer to is refused.
    pub(super) checked: bool,
    /// The `$name`s an explained search binds nothing to, each of no known type.
    pub(super) open: Vec<String>,
}

impl<'a> Scope<'a> {
    /// The scope of one table's columns.
    pub(crate) fn of(qualifier: &'a str, columns: &'a [ColumnDef]) -> Self {
        Scope::default().and(qualifier, columns)
    }

    /// This scope with one more relation after it: the columns of a row of both, those of
    /// the new relation last.
    pub(crate) fn and(mut self, qualifier: &'a str, columns: &'a [ColumnDef]) -> Self {
        self.relations.push((qualifier, columns));
        self
    }

    /// Every column in reach, in the order their values stand in a row.
    pub(super) fn columns(&self) -> impl Iterator<Item = &'a ColumnDef> {
        self.relations.iter().flat_map(|(_, columns)| *columns)
    }

    /// Where a column sits in a row, and its type. A name no table in reach has is
    /// `ColumnNotFound`, and so is a name qualified with anything but one of the tables: that
    /// refusal names the qualifier as it was written.
    pub(super) fn find(&self, column: &ColumnRef) -> Result<(usize, ColumnType)> {
        let bare = self
            .relations
            .last()
            .filter(|(q, _)| q.is_empty() && column.table.is_none());
        if let Some((_, own)) = bare
            && let Some(at) = own.iter().position(|c| c.name == column.column)
        {
            return Ok((self.columns().count() - own.len() + at, own[at].column_type));
        }
        let mut before = 0;
        for (qualifier, columns) in &self.relations {
            let named = |declared: &ColumnDef| declared.name == column.column;
            if column
                .table
                .as_deref()
                .is_none_or(|table| table == *qualifier)
                && let Some(at) = columns.iter().position(named)
            {
                return Ok((before + at, columns[at].column_type));
            }
            before += columns.len();
        }
        Err(self.missing(column))
    }

    /// As `find`, for binding: where the statement's own names can clash, a name that more than
    /// one column in reach answers to is refused, as Postgres refuses it. A name qualified with
    /// one that only `outer`, the relations of the statements around, has is a read of an outer
    /// row, which no version does, and is refused as that.
    pub(super) fn one(&self, column: &ColumnRef, outer: &[&String]) -> Result<(usize, ColumnType)> {
        let (table, name) = (column.table.as_deref(), &column.column);
        let reached = self.relations.iter();
        let reached = reached.filter(|(at, _)| table.is_none_or(|table| table == *at));
        let named = reached.flat_map(|(_, columns)| columns.iter());
        if self.checked && named.filter(|declared| declared.name == *name).count() > 1 {
            return Err(Error::AmbiguousColumn {
                column: excerpt(name),
            });
        }
        self.find(column).map_err(|refused| {
            let read = |at: &str| table == Some(at);
            let own = self.relations.iter().any(|(at, _)| read(at));
            match !own && outer.iter().any(|at| read(at)) {
                true => Error::CorrelatedSubqueryNotSupported,
                false => refused,
            }
        })
    }

    /// How a text can be searched by words: a column as it says, any other text without an index.
    pub(super) fn word_search(&self, text: &Expr) -> WordSearch {
        let at = match text {
            Expr::Column(column) => self.find(column).ok(),
            _ => None,
        };
        let declared = at.and_then(|(at, _)| self.columns().nth(at));
        declared.map_or_else(WordSearch::default, |declared| declared.word_search)
    }

    /// What a refusal calls the table of a column: the qualifier it was written with, or else the
    /// first table.
    pub(super) fn qualifier<'c>(&'c self, column: &'c ColumnRef) -> &'c str {
        let first = self.relations.first().map(|(qualifier, _)| *qualifier);
        column.table.as_deref().or(first).unwrap_or_default()
    }

    /// The refusal of a column that is not in reach.
    fn missing(&self, column: &ColumnRef) -> Error {
        Error::ColumnNotFound {
            table: excerpt(self.qualifier(column)),
            column: excerpt(&column.column),
        }
    }
}

/// The statement's parsed comparison operands, the questions of its word searches and
/// simultaneously live computed values.
pub(crate) struct Kept {
    values: RefCell<Vec<(String, Json)>>,
    pub(super) questions: RefCell<Vec<KeptQuestion>>,
    /// The readings of its WITH names, a name's before those of the names written before it.
    pub(super) readings: RefCell<Vec<ItemReading>>,
    bytes: Cell<u64>,
    live: Cell<u64>,
    cover: RefCell<PeakLease>,
}
impl Kept {
    pub(crate) fn new(cover: PeakLease) -> Self {
        Self {
            values: RefCell::default(),
            questions: RefCell::default(),
            readings: RefCell::default(),
            bytes: Cell::new(0),
            live: Cell::new(0),
            cover: RefCell::new(cover),
        }
    }
    /// A lease of no bytes on the statement's memory, for what an evaluation holds briefly.
    pub(super) fn lease(&self) -> Lease {
        self.cover.borrow_mut().lease()
    }
    pub(super) fn cover(&self, bytes: u64) -> Result<()> {
        self.cover
            .borrow_mut()
            .cover(self.bytes.get() + self.live.get() + bytes)
    }
    pub(super) fn keep(&self, bytes: u64) -> Result<()> {
        self.cover(bytes)?;
        self.bytes.set(self.bytes.get() + bytes);
        Ok(())
    }
    pub(super) fn with_json<T>(
        &self,
        expr: Option<&Expr>,
        text: &str,
        read: impl FnOnce(&Json) -> T,
    ) -> Result<T> {
        let Some(Expr::Literal(_) | Expr::Parameter(_)) = expr else {
            return Err(Error::TextComparedWithJson);
        };
        let mut entries = self.values.borrow_mut();
        let at = match entries.iter().position(|entry| entry.0 == text) {
            Some(at) => at,
            None => {
                let bytes =
                    json_bytes(text.as_bytes()) + text.len() as u64 + node::<(String, Json)>();
                self.keep(bytes)?;
                let value = crate::types::parse_json(text).ok_or(Error::TextIsNotJson)?;
                let at = entries.len();
                entries.push((text.to_owned(), value));
                at
            }
        };
        Ok(read(&entries[at].1))
    }
    /// The question of a `@@`, or with an `index` of a `<@>`, whose words are the same for every
    /// row.
    pub(super) fn with_question<T>(
        &self,
        text: &str,
        language: Option<Language>,
        index: Option<IndexId>,
        passed: &dyn Fn(u64) -> Result<()>,
        read: impl FnOnce(&KeptQuestion) -> T,
    ) -> Result<T> {
        let mut kept = self.questions.borrow_mut();
        let at = kept.iter().position(|one| one.is(text, language, index));
        let at = match at {
            Some(at) => at,
            // That of a `<@>` is prepared before the first row, with how rare its words are.
            None if index.is_some() => return Err(Error::FunctionMisplaced { function: "<@>" }),
            None => {
                kept.push(KeptQuestion::cut(text, language, self, passed)?);
                kept.len() - 1
            }
        };
        Ok(read(&kept[at]))
    }
}

/// The values available when binding an expression.
#[derive(Clone, Copy)]
pub(crate) struct Bindings<'a> {
    pub(super) params: &'a HashMap<String, Value>,
    subqueries: &'a [Subquery],
    pub(super) outer: &'a [&'a String],
}

impl<'a> Bindings<'a> {
    pub(super) fn prepared(self, query: &Select) -> Option<&'a Subquery> {
        self.subqueries.iter().find(|entry| entry.at == query.at.0)
    }
}

impl<'a> From<&'a HashMap<String, Value>> for Bindings<'a> {
    fn from(params: &'a HashMap<String, Value>) -> Self {
        Self {
            params,
            subqueries: &[],
            outer: &[],
        }
    }
}

impl<'a> From<&EvalContext<'a>> for Bindings<'a> {
    fn from(ctx: &EvalContext<'a>) -> Self {
        Self {
            params: ctx.params,
            subqueries: ctx.subqueries,
            outer: ctx.outer,
        }
    }
}

/// What an expression is worked out with beside its row: the values the statement bound, the
/// statement's one time in milliseconds, which `NOW()` answers with, and the values of the
/// statement's subqueries, each worked out once before any row; and, when the statement is
/// explained and not run, the list each choice it makes is said into and the statement.
#[derive(Clone, Copy)]
pub(crate) struct EvalContext<'a> {
    pub(super) params: &'a HashMap<String, Value>,
    subqueries: &'a [Subquery],
    /// The names FROM gives the relations of the statements around, for a subquery.
    pub(super) outer: &'a [&'a String],
    pub(super) kept: &'a Kept,
    now: i64,
    pub(super) said: Option<&'a RefCell<Vec<String>>>,
    pub(super) held: Option<&'a RefCell<Lease>>,
    pub(super) explained: Option<&'a Plan>,
    /// The IN subquery being worked out, by where its text begins, and whether it is proven
    /// to give values of one type: unknown until the SELECT, each of a UNION's, says.
    pub(super) membership: Option<(usize, &'a std::cell::Cell<Option<bool>>)>,
    /// The room in `spill/` a statement's holders may move their rows to.
    pub(super) disk: Option<&'a crate::store::StatementSpill<'a>>,
    /// The changed row that a route's WHERE is asked of, in place of a row's values.
    changed: Option<&'a ChangedValues<'a>>,
    /// What can stop the statement inside a long text whose words are read.
    breaker: &'a Breaker<'a>,
}

impl<'a> EvalContext<'a> {
    pub(crate) fn new(
        params: &'a HashMap<String, Value>,
        now: i64,
        kept: &'a Kept,
        breaker: &'a Breaker<'a>,
    ) -> Self {
        EvalContext {
            params,
            subqueries: &[],
            outer: &[],
            kept,
            now,
            said: None,
            held: None,
            explained: None,
            membership: None,
            disk: None,
            changed: None,
            breaker,
        }
    }

    /// Tells the breaker of so many bytes of a text whose words are read.
    pub(super) fn passed(&self, bytes: u64) -> Result<()> {
        self.breaker.passed(0, bytes)
    }

    /// Uses results prepared once for this statement's expression subqueries.
    pub(crate) fn over(self, subqueries: &'a [Subquery]) -> Self {
        EvalContext { subqueries, ..self }
    }

    /// Says `line` in the explanation, when the statement is explained.
    pub(super) fn say(&self, line: impl FnOnce() -> String) {
        if let Some(said) = self.said {
            said.borrow_mut().push(line());
        }
    }

    /// Returns a reached subquery's values or its deferred user refusal.
    pub(super) fn subquery(&self, query: &Select) -> Result<&'a List> {
        match self.peek_subquery(query) {
            Some(SubqueryResult::Values(values)) => Ok(values),
            Some(SubqueryResult::Raised { message }) => Err(Error::Raised {
                message: message.clone(),
            }),
            None => Err(Error::SubqueryNotRun),
        }
    }

    /// Borrows a prepared result without reporting a deferred refusal.
    pub(super) fn peek_subquery(&self, query: &Select) -> Option<&'a SubqueryResult> {
        Bindings::from(self)
            .prepared(query)
            .map(|entry| &entry.result)
    }
}

/// True if this expression or a nested SELECT can reach RAISE.
pub(super) fn contains_raise(expr: &Expr) -> bool {
    holds(expr, |e| match e {
        Expr::Raise { .. } => true,
        Expr::Subquery(q) | Expr::InSubquery { query: q, .. } => select_raises(q),
        _ => false,
    })
}

fn select_raises(select: &Select) -> bool {
    super::subquery::expressions(select).any(|expression| contains_raise(expression.expr))
        || select.with.iter().any(|(_, q)| select_raises(q))
        || select.union.iter().any(|(_, q)| select_raises(q))
}

/// Works out one expression against one row. The only expression evaluator in the library.
///
/// `row` holds one value per column of `scope`, in its order. A comparison with NULL, and one
/// between values that do not compare, is unknown: it gives NULL, and a filter keeps a row
/// only for TRUE.
///
/// A distance, `left <=> right`, is worked out from the two vectors as the vector part works it
/// out, so a row's distance is the same number wherever it is written; NULL when either side is.
pub(crate) fn eval<'a>(
    expr: &'a Expr,
    scope: &Scope,
    row: &'a [Value],
    ctx: &EvalContext<'a>,
) -> Result<Cow<'a, Value>> {
    let live = ctx.kept.live.get();
    let result = worked(expr, scope, row, ctx, false);
    ctx.kept.live.set(live);
    result
}

/// Whether a route's WHERE is true for a changed row; unknown is not.
pub(crate) fn takes(condition: &Expr, scope: &Scope, changed: &ChangedValues<'_>) -> Result<bool> {
    let (params, kept) = (HashMap::new(), Kept::new(changed.peak_lease()?));
    let work = super::Work::engine(super::Stop::Never);
    let mut ctx = EvalContext::new(&params, 0, &kept, &work.breaker);
    ctx.changed = Some(changed);
    Ok(*eval(condition, scope, &[], &ctx)? == Value::Bool(true))
}

fn worked<'a>(
    expr: &'a Expr,
    scope: &Scope,
    row: &'a [Value],
    ctx: &EvalContext<'a>,
    intermediate: bool,
) -> Result<Cow<'a, Value>> {
    let value = |expr: &'a Expr| {
        if let Expr::Literal(value) = expr {
            return Ok(Cow::Borrowed(value));
        }
        let live = ctx.kept.live.get();
        let value = worked(expr, scope, row, ctx, true);
        ctx.kept.live.set(live);
        let value = value?;
        // A column gives a value of its own from a changed row only, which has charged for it.
        if let Cow::Owned(value) = &value
            && !matches!(expr, Expr::Column(_))
        {
            ctx.kept.live.set(ctx.kept.live.get() + heap_bytes(value));
        }
        Ok(value)
    };
    Ok(Cow::Owned(match expr {
        Expr::Raise { message } => {
            return Err(Error::Raised {
                message: message.clone(),
            });
        }
        Expr::Column(column) => {
            let (at, _) = scope.find(column)?;
            return match (row.get(at), ctx.changed) {
                (Some(value), _) => Ok(Cow::Borrowed(value)),
                (None, Some(changed)) => changed.value(at),
                (None, None) => Err(scope.missing(column)),
            };
        }
        Expr::Literal(value) => return Ok(Cow::Borrowed(value)),
        Expr::Parameter(name) => {
            return ctx
                .params
                .get(name)
                .map(Cow::Borrowed)
                .ok_or_else(|| unbound(name));
        }
        Expr::BinaryOp { left, op, right } => {
            let holds: fn(Ordering) -> bool = match op {
                BinOp::Eq | BinOp::Neq
                    if matches!((&**left, &**right), (Expr::Row(_), _) | (_, Expr::Row(_))) =>
                {
                    let equal = rows_equal(
                        &side(left, value)?,
                        &side(right, value)?,
                        (Some(left.sides()), Some(right.sides())),
                        ctx,
                    )?;
                    return Ok(Cow::Owned(equal.map_or(Value::Null, |equal| {
                        Value::Bool(equal == (*op == BinOp::Eq))
                    })));
                }
                BinOp::And | BinOp::Or => {
                    // The value that decides the answer alone: FALSE for AND, TRUE for OR.
                    let settles = *op == BinOp::Or;
                    let left = truth(&*value(left)?);
                    if left == Some(settles) {
                        return Ok(Cow::Owned(Value::Bool(settles)));
                    }
                    return Ok(Cow::Owned(match (left, truth(&*value(right)?)) {
                        (_, Some(right)) if right == settles => Value::Bool(settles),
                        (Some(_), Some(_)) => Value::Bool(!settles),
                        _ => Value::Null,
                    }));
                }
                BinOp::Eq => Ordering::is_eq,
                BinOp::Neq => Ordering::is_ne,
                BinOp::Lt => Ordering::is_lt,
                BinOp::Lte => Ordering::is_le,
                BinOp::Gt => Ordering::is_gt,
                BinOp::Gte => Ordering::is_ge,
            };
            compared(
                ctx,
                (Some(left), &*value(left)?),
                (Some(right), &*value(right)?),
            )?
            .map_or(Value::Null, |order| Value::Bool(holds(order)))
        }
        Expr::UnaryOp { op, operand } => match (op, value(operand)?.as_ref()) {
            (UnaryOp::Not, value) => truth(value).map_or(Value::Null, |truth| Value::Bool(!truth)),
            (UnaryOp::Neg, Value::Null) => Value::Null,
            (UnaryOp::Neg, Value::Int64(value)) => {
                Value::Int64(value.checked_neg().ok_or(Error::IntegerOutOfRange)?)
            }
            (UnaryOp::Neg, Value::Float64(value)) => Value::Float64(-value),
            (UnaryOp::Neg, _) => {
                return Err(Error::NegateNeedsNumber);
            }
        },
        Expr::IsNull { expr, negated } => {
            let null = match (&**expr, ctx.changed) {
                (Expr::Column(column), Some(changed)) => changed.is_null(scope.find(column)?.0),
                _ => *value(expr)? == Value::Null,
            };
            Value::Bool(null != *negated)
        }
        Expr::FunctionCall { name, args } => match (scalar(name), args.as_slice()) {
            (Some(Scalar::Arithmetic(op)), [left, right]) => {
                arithmetic(op, &*value(left)?, &*value(right)?)?
            }
            (Some(Scalar::AbsDiff), [left, right]) => abs_diff(left, right, value)?,
            (Some(Scalar::Now), []) => Value::Timestamp(ctx.now),
            (Some(Scalar::Uuidv7), []) => Value::Uuid(crate::system::new_row_id(ctx.now)),
            (Some(Scalar::Coalesce), args) => {
                for arg in args {
                    let first = value(arg)?;
                    if let Value::Int64(whole) = *first
                        && super::expression_check::kind(expr, scope, ctx.into())?
                            == Some(ColumnType::Real)
                    {
                        return Ok(Cow::Owned(Value::Float64(whole as f64)));
                    }
                    if *first != Value::Null {
                        return Ok(first);
                    }
                }
                Value::Null
            }
            _ => return Err(refused(name)),
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            if let Expr::Row(_) = **expr {
                let items = list
                    .iter()
                    .map(|item| Ok((Some(item.sides()), side(item, value)?)));
                among(&side(expr, value)?, items, *negated, expr.sides(), ctx)?
            } else {
                let items = list
                    .iter()
                    .map(|item| Ok((Some(item.sides()), [value(item)?])));
                among(&[value(expr)?], items, *negated, expr.sides(), ctx)?
            }
        }
        Expr::InSubquery {
            expr,
            query,
            negated,
        } => {
            // The left side is worked out first: its refusal comes before the list's.
            let left = value(expr)?;
            match ctx.subquery(query)? {
                List::Memory(items) => {
                    let items = items.iter().map(|v| Ok((None, [Cow::Borrowed(v)])));
                    among(&[left], items, *negated, expr.sides(), ctx)?
                }
                List::Held(list, found) => super::subquery_values::member(
                    (list, found),
                    left,
                    *negated,
                    expr.sides(),
                    ctx,
                )?,
            }
        }
        // A subquery that found no row is NULL.
        Expr::Subquery(query) => {
            return Ok(Cow::Borrowed(
                ctx.subquery(query)?.small().first().unwrap_or(&Value::Null),
            ));
        }
        Expr::Row(_) => {
            return Err(Error::RowValueMisplaced);
        }
        Expr::Distance { left, right } => distance(left, right, value)?,
        Expr::Contains {
            text,
            words,
            side_by_side,
        } => has_words((text, words), *side_by_side, scope, value, ctx)?,
        Expr::Fit { text, words } => how_well((text, words), scope, value, ctx)?,
        Expr::Like {
            expr,
            pattern,
            negated,
        } => match (value(expr)?.as_ref(), value(pattern)?.as_ref()) {
            (Value::Text(text), Value::Text(pattern)) => {
                Value::Bool(like(text, pattern) != *negated)
            }
            _ => Value::Null,
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let middle = value(expr)?;
            let above = compared(ctx, (Some(expr), &middle), (Some(low), &*value(low)?))?
                .map(Ordering::is_ge);
            let below = compared(ctx, (Some(expr), &middle), (Some(high), &*value(high)?))?
                .map(Ordering::is_le);
            match (above, below) {
                (Some(false), _) | (_, Some(false)) => Value::Bool(*negated),
                (Some(true), Some(true)) => Value::Bool(!*negated),
                _ => Value::Null,
            }
        }
        Expr::Cast { expr, to } => cast(&*value(expr)?, *to)?,
        Expr::Field { json, key, as_text } => {
            let (json, key) = (value(json)?, value(key)?);
            match field_of(&json, &key) {
                None => Value::Null,
                Some(Json::Null) if *as_text => Value::Null,
                Some(field) => {
                    if intermediate {
                        ctx.kept.cover(field_bytes(field, *as_text))?;
                    }
                    match (field, as_text) {
                        (Json::String(text), true) => Value::Text(text.clone()),
                        (_, true) => Value::Text(field.to_string()),
                        _ => Value::Json(field.clone()),
                    }
                }
            }
        }
        Expr::RowNumber { .. } => {
            return Err(Error::FunctionMisplaced {
                function: "ROW_NUMBER() OVER",
            });
        }
        Expr::BestMatch(_) => {
            let function = "best_match";
            return Err(Error::FunctionMisplaced { function });
        }
    }))
}

/// Whether `left` is among `items`: TRUE when one of them equals it, else unknown when any
/// equality was.
pub(super) fn among<'a, 'e, T: AsRef<[Cow<'a, Value>]>>(
    left: &[Cow<'a, Value>],
    items: impl Iterator<Item = Result<(Option<&'e [Expr]>, T)>>,
    negated: bool,
    expr: &[Expr],
    ctx: &EvalContext,
) -> Result<Value> {
    let mut found = Some(false);
    for item in items {
        let (other, item) = item?;
        if item.as_ref().len() != left.len() {
            return Err(Error::RowValueLengthsDiffer);
        }
        match rows_equal(left, item.as_ref(), (Some(expr), other), ctx)? {
            Some(true) => return Ok(Value::Bool(!negated)),
            Some(false) => {}
            None => found = None,
        }
    }
    Ok(found.map_or(Value::Null, |found| Value::Bool(found != negated)))
}

/// Whether a text matches a LIKE pattern: `%` stands for any run of characters, `_` for any
/// one, and the character after a backslash for itself.
fn like(text: &str, pattern: &str) -> bool {
    let (mut text, mut pattern) = (text.chars(), pattern.chars());
    // The pattern after its last `%` so far, and the text that `%` has not yet taken.
    let mut retry: Option<(std::str::Chars, std::str::Chars)> = None;
    loop {
        let (mut after, mut rest) = (pattern.clone(), text.clone());
        let matched = match after.next() {
            Some('%') => {
                retry = Some((after.clone(), text.clone()));
                pattern = after;
                continue;
            }
            None if rest.next().is_none() => return true,
            None => false,
            Some('_') => rest.next().is_some(),
            Some(written) => {
                let exact = if written == '\\' { after.next() } else { None };
                rest.next() == Some(exact.unwrap_or(written))
            }
        };
        if matched {
            (pattern, text) = (after, rest);
        } else {
            // The last `%` takes one more character, if the text has one.
            let Some((after, from)) = &mut retry else {
                return false;
            };
            if from.next().is_none() {
                return false;
            }
            (pattern, text) = (after.clone(), from.clone());
        }
    }
}

/// A vector or its finite text spelling, with `None` for NULL.
pub(super) fn numbers(value: &Value) -> Result<Option<impl Iterator<Item = f32> + Clone + '_>> {
    let (vector, text) = match value {
        Value::Null => return Ok(None),
        Value::Vector(vector) => (Some(vector.as_slice()), None),
        Value::Text(text) => (None, vector_numbers(text)),
        _ => (None, None),
    };
    let invalid = text
        .as_ref()
        .and_then(|it| it.clone().find(|n| n.is_none_or(|n| !n.is_finite())));
    if vector.is_none() && (text.is_none() || invalid.is_some()) {
        return Err(match invalid {
            Some(Some(_)) => Error::VectorNotFinite,
            _ => Error::DistanceNeedsVectors,
        });
    }
    let vector = vector.unwrap_or_default().iter().copied();
    Ok(Some(vector.chain(text.into_iter().flatten().flatten())))
}

/// The values of one side of IN: those of a row value, or the one value of anything else.
fn side<'a>(
    expr: &'a Expr,
    value: impl Fn(&'a Expr) -> Result<Cow<'a, Value>>,
) -> Result<Vec<Cow<'a, Value>>> {
    expr.sides().iter().map(value).collect()
}

/// Whether two row values of one length are equal, as standard SQL has it: FALSE as soon as one
/// pair of columns is definitely different, whatever a NULL beside it holds; TRUE when every
/// pair is equal; otherwise unknown. One value is a row of one column.
fn rows_equal(
    left: &[Cow<'_, Value>],
    right: &[Cow<'_, Value>],
    expr: (Option<&[Expr]>, Option<&[Expr]>),
    ctx: &EvalContext,
) -> Result<Option<bool>> {
    let mut equal = Some(true);
    for (at, (left, right)) in left.iter().zip(right).enumerate() {
        // Texts of unlike length are told apart without a look at their bytes.
        if let (Value::Text(left), Value::Text(right)) = (&**left, &**right) {
            if left != right {
                return Ok(Some(false));
            }
            continue;
        }
        match compared(
            ctx,
            (expr.0.and_then(|items| items.get(at)), left),
            (expr.1.and_then(|items| items.get(at)), right),
        )? {
            Some(Ordering::Equal) => {}
            Some(_) => return Ok(Some(false)),
            None => equal = None,
        }
    }
    Ok(equal)
}

fn compared(
    ctx: &EvalContext,
    left: (Option<&Expr>, &Value),
    right: (Option<&Expr>, &Value),
) -> Result<Option<Ordering>> {
    let (tree, expr, text, reverse) = match (left, right) {
        ((_, Value::Json(tree)), (expr, Value::Text(text))) => (tree, expr, text, false),
        ((expr, Value::Text(text)), (_, Value::Json(tree))) => (tree, expr, text, true),
        _ => return Ok(compare(left.1, right.1)),
    };
    ctx.kept.with_json(expr, text, |cached| {
        Some(if reverse {
            json(cached, tree)
        } else {
            json(tree, cached)
        })
    })
}

/// The type of a value, or `None` for NULL, which is of any.
pub(super) fn type_of(value: &Value) -> Option<ColumnType> {
    Some(match value {
        Value::Null => return None,
        Value::Bool(_) => ColumnType::Boolean,
        Value::Int64(_) => ColumnType::Integer,
        Value::Float64(_) => ColumnType::Real,
        Value::Text(_) => ColumnType::Text,
        Value::Uuid(_) => ColumnType::Uuid,
        Value::Timestamp(_) => ColumnType::Timestamp,
        Value::Json(_) => ColumnType::Json,
        Value::Vector(vector) => ColumnType::Vector(vector.len()),
        Value::TxId(_) => ColumnType::TxId,
    })
}

/// The value as one of the type `to`: NULL stays NULL, and what `to` does not take is refused.
pub(super) fn cast(value: &Value, to: ColumnType) -> Result<Value> {
    match (value, to) {
        (Value::Uuid(id), ColumnType::Uuid) => Ok(Value::Uuid(*id)),
        (Value::Text(text), ColumnType::Uuid) => match Uuid::parse_str(text) {
            Ok(id) => Ok(Value::Uuid(id)),
            Err(_) => Err(Error::InvalidUuid {
                text: excerpt(text),
            }),
        },
        _ => match type_of(value) {
            Some(from) => Err(Error::CannotCast { from, to }),
            None => Ok(Value::Null),
        },
    }
}

/// The most memory the value of an expression can take outside its own cell. It is known
/// before the expression is worked out, so the memory is asked for before the value is made.
pub(crate) fn most_bytes(expr: &Expr, scope: &Scope, row: &[Value], ctx: &EvalContext) -> u64 {
    match expr {
        Expr::Column(column) => {
            let at = scope.find(column).ok();
            at.and_then(|(at, _)| row.get(at)).map_or(0, heap_bytes)
        }
        Expr::Literal(value) => heap_bytes(value),
        Expr::Parameter(name) => ctx.params.get(name).map_or(0, heap_bytes),
        Expr::FunctionCall { name, args } if matches!(scalar(name), Some(Scalar::Coalesce)) => {
            let each = args.iter().map(|arg| most_bytes(arg, scope, row, ctx));
            each.max().unwrap_or(0)
        }
        Expr::Subquery(query) => {
            let first = match ctx.peek_subquery(query) {
                Some(SubqueryResult::Values(found)) => found.small().first(),
                _ => None,
            };
            first.map_or(0, heap_bytes)
        }
        Expr::Field { json, key, as_text } => match (&**json, &**key) {
            (Expr::Column(column), Expr::Literal(key)) => {
                let at = scope.find(column).ok();
                let field = at.and_then(|(at, _)| field_of(row.get(at)?, key));
                field.map_or(0, |field| field_bytes(field, *as_text))
            }
            // A field is no larger than the JSON value it is taken from.
            _ => most_bytes(json, scope, row, ctx).saturating_mul(if *as_text { 18 } else { 1 }),
        },
        // Everything else gives a number, a truth, a time or NULL.
        _ => 0,
    }
}

/// The part of a JSON value that `->` and `->>` name.
fn field_of<'v>(json: &'v Value, key: &Value) -> Option<&'v Json> {
    match (json, key) {
        (Value::Json(json), Value::Text(key)) => json.get(key.as_str()),
        (Value::Json(json), Value::Int64(at)) => json.get(usize::try_from(*at).ok()?),
        _ => None,
    }
}

/// The most memory that taking this field out needs: a copy of it, or with `->>` its text. A
/// byte is written as up to six, and text that grows is there three times over while it moves.
fn field_bytes(field: &Json, as_text: bool) -> u64 {
    match field {
        Json::String(text) if as_text => text.len() as u64,
        _ if as_text => 18 * (size_of::<Json>() as u64 + json_heap_bytes(field)),
        _ => json_heap_bytes(field),
    }
}

/// Binds an expression and marks the columns it reads.
pub(crate) fn reads<'a>(
    expr: &Expr,
    scope: &Scope,
    bindings: impl Into<Bindings<'a>>,
    read: &mut [bool],
) -> Result<()> {
    bind(expr, scope, bindings.into())?;
    mark(expr, scope, read);
    Ok(())
}

pub(super) fn mark(expr: &Expr, scope: &Scope, read: &mut [bool]) {
    if let Expr::Column(column) = expr
        && let Ok((at, _)) = scope.find(column)
    {
        read[at] = true;
    }
    crate::sql::inside(expr, |inner| mark(inner, scope, read));
}

/// Where a column sits in a row of its table.
pub(super) fn column_index(table: &Table, column: &ColumnRef) -> Result<usize> {
    Ok(crate::query::scope(table).find(column)?.0)
}

pub(super) fn unbound(name: &str) -> Error {
    Error::ParameterNotBound {
        name: excerpt(name),
    }
}

/// The refusal of a call [`eval`] does not work out.
pub(super) fn refused(name: &str) -> Error {
    Error::FunctionNotSupported {
        name: excerpt(name),
    }
}

/// A function that gives one value for one row.
#[derive(Clone, Copy)]
pub(super) enum Scalar {
    Arithmetic(Arithmetic),
    Now,
    /// A new id at each call.
    Uuidv7,
    /// The first of its values that is not NULL.
    Coalesce,
    /// `a <-> b`, which arrives as the call `__abs_diff(a, b)`.
    AbsDiff,
}

/// The five operators as the parser names them: `a + b` arrives as the call `__add(a, b)`.
#[derive(Clone, Copy)]
pub(super) enum Arithmetic {
    Add,
    Sub,
    Mul,
    Div,
    /// The remainder of whole numbers, with the sign of the dividend, as Postgres `%` gives it.
    Rem,
}

/// The scalar function of this name, if it is one.
pub(super) fn scalar(name: &str) -> Option<Scalar> {
    [
        ("__add", Scalar::Arithmetic(Arithmetic::Add)),
        ("__sub", Scalar::Arithmetic(Arithmetic::Sub)),
        ("__mul", Scalar::Arithmetic(Arithmetic::Mul)),
        ("__div", Scalar::Arithmetic(Arithmetic::Div)),
        ("__mod", Scalar::Arithmetic(Arithmetic::Rem)),
        ("__abs_diff", Scalar::AbsDiff),
        ("now", Scalar::Now),
        ("uuidv7", Scalar::Uuidv7),
        ("coalesce", Scalar::Coalesce),
    ]
    .into_iter()
    .find(|(known, _)| name.eq_ignore_ascii_case(known))
    .map(|(_, scalar)| scalar)
}

/// Arithmetic as standard SQL does it: NULL in gives NULL out, two whole numbers give a whole
/// number or are refused when it would not fit, and a REAL on either side gives a REAL.
/// Dividing by zero is refused. `%` takes whole numbers only, as Postgres has no `%` of a
/// double precision; `MIN % -1` is 0, as there.
pub(super) fn arithmetic(op: Arithmetic, left: &Value, right: &Value) -> Result<Value> {
    Ok(match (left, right) {
        (Value::Null, _) | (_, Value::Null) => Value::Null,
        (Value::Int64(left), Value::Int64(right)) => Value::Int64(
            match op {
                Arithmetic::Add => left.checked_add(*right),
                Arithmetic::Sub => left.checked_sub(*right),
                Arithmetic::Mul => left.checked_mul(*right),
                Arithmetic::Div | Arithmetic::Rem if *right == 0 => {
                    return Err(Error::DivisionByZero);
                }
                Arithmetic::Div => left.checked_div(*right),
                Arithmetic::Rem => Some(left.wrapping_rem(*right)),
            }
            .ok_or(Error::IntegerOutOfRange)?,
        ),
        _ => {
            let (left, right) = (real(left)?, real(right)?);
            Value::Float64(match op {
                Arithmetic::Add => left + right,
                Arithmetic::Sub => left - right,
                Arithmetic::Mul => left * right,
                Arithmetic::Div if right == 0.0 => return Err(Error::DivisionByZero),
                Arithmetic::Div => left / right,
                Arithmetic::Rem => return Err(Error::RemainderOfReal),
            })
        }
    })
}

/// `text @@ words`. Beside [`worked`], whose frame stands on the stack once for each level of an
/// expression, so `value` works the two out from here.
fn has_words<'a>(
    (text, words): (&'a Expr, &'a Expr),
    side_by_side: bool,
    scope: &Scope,
    value: impl Fn(&'a Expr) -> Result<Cow<'a, Value>>,
    ctx: &EvalContext,
) -> Result<Value> {
    let Some(language) = scope.word_search(text).language() else {
        let column = match text {
            Expr::Column(of) => excerpt(&*of.column),
            _ => String::new(),
        };
        return Err(Error::UnionLanguagesDiffer { column });
    };
    let (Value::Text(text), Value::Text(asked)) = (&*value(text)?, &*value(words)?) else {
        return Ok(Value::Null);
    };
    let passed = |bytes| ctx.passed(bytes);
    let holds = |asked: &Question| {
        ctx.kept.cover(most_word_bytes(text))?;
        contains(text, language, asked, side_by_side, &passed)
    };
    Ok(Value::Bool(match words {
        Expr::Literal(_) | Expr::Parameter(_) => {
            let holds = |kept: &KeptQuestion| holds(&kept.question);
            (ctx.kept).with_question(asked, language, None, &passed, holds)??
        }
        // Words that a row gives are cut for that row and never kept.
        _ => {
            (ctx.kept).cover(question_bytes(asked) + most_word_bytes(text))?;
            holds(&question(asked, language, &passed)?)?
        }
    }))
}

/// `text <@> words`, beside [`worked`] as [`has_words`] is.
fn how_well<'a>(
    (text, words): (&'a Expr, &'a Expr),
    scope: &Scope,
    value: impl Fn(&'a Expr) -> Result<Cow<'a, Value>>,
    ctx: &EvalContext,
) -> Result<Value> {
    let by = scope.word_search(text);
    let (Value::Text(text), Value::Text(asked), WordSearch::Indexed(by)) =
        (&*value(text)?, &*value(words)?, by)
    else {
        return Ok(Value::Null);
    };
    let passed = |bytes| ctx.passed(bytes);
    let fits = |kept: &KeptQuestion| {
        let (_, rarity) = kept.rarity.as_ref().expect("a prepared question");
        let mut held = Vec::new();
        ctx.kept.cover(most_word_bytes(text))?;
        strengths(text, by.language, &kept.question, &mut held, &passed)?;
        Ok(fit(rarity, &held).map_or(Value::Null, Value::Float64))
    };
    (ctx.kept).with_question(asked, by.language, Some(by.index), &passed, fits)?
}

/// `left <=> right`, beside [`worked`] as [`has_words`] is.
fn distance<'a>(
    left: &'a Expr,
    right: &'a Expr,
    value: impl Fn(&'a Expr) -> Result<Cow<'a, Value>>,
) -> Result<Value> {
    match (numbers(&*value(left)?)?, numbers(&*value(right)?)?) {
        (Some(left), Some(right)) if left.clone().count() == right.clone().count() => {
            let distance = crate::vector::distance(left, right);
            if !distance.is_finite() {
                return Err(Error::VectorNotFinite);
            }
            Ok(Value::Float64(distance))
        }
        (Some(_), Some(_)) => Err(Error::VectorLengthsDiffer),
        _ => Ok(Value::Null),
    }
}

/// How far apart two numbers are, or two times in seconds. Whole numbers are subtracted before they
/// become a REAL, which past 2^53 cannot tell one from the next. A text beside a time is read as
/// one, and one that is no time is as far as NULL, as [`compare`] has it.
fn abs_diff<'a>(
    left: &'a Expr,
    right: &'a Expr,
    value: impl Fn(&'a Expr) -> Result<Cow<'a, Value>>,
) -> Result<Value> {
    let (left, right) = (value(left)?, value(right)?);
    Ok(Value::Float64(match (&*left, &*right) {
        (Value::Null, _) | (_, Value::Null) => return Ok(Value::Null),
        (Value::Int64(left), Value::Int64(right)) => left.abs_diff(*right) as f64,
        (Value::Timestamp(left), Value::Timestamp(right)) => left.abs_diff(*right) as f64 / 1000.0,
        (Value::Timestamp(time), Value::Text(text))
        | (Value::Text(text), Value::Timestamp(time)) => match timestamp_millis(text) {
            Some(other) => time.abs_diff(other) as f64 / 1000.0,
            None => return Ok(Value::Null),
        },
        _ => (real(&left)? - real(&right)?).abs(),
    }))
}

pub(super) fn real(value: &Value) -> Result<f64> {
    match value {
        Value::Int64(value) => Ok(*value as f64),
        Value::Float64(value) => Ok(*value),
        _ => Err(Error::ArithmeticNeedsNumbers),
    }
}

/// TRUE or FALSE, or `None` for NULL and for anything that is not a boolean.
fn truth(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        _ => None,
    }
}

/// How two values compare, or `None` when either is NULL or their types do not compare.
///
/// A REAL has one rule for `=`, ORDER BY and the bytes of a key: the two zeros are one value,
/// and every NaN is one value, equal to itself and above positive infinity. A whole number
/// compares with a REAL by exact value, and a UUID or a TIMESTAMP with the text that
/// spells one; two JSON values compare as [`json`] says. Two vectors compare number by number,
/// the shorter first when it is the other's beginning, as pgvector compares them; a vector
/// compares with the text that spells one.
pub(super) fn compare(left: &Value, right: &Value) -> Option<Ordering> {
    // Each mixed pair is written one way round. Reverse the result for the other.
    ordered(left, right).or_else(|| ordered(right, left).map(Ordering::reverse))
}

fn ordered(left: &Value, right: &Value) -> Option<Ordering> {
    let reals = |left: f64, right: f64| {
        let unordered = || left.is_nan().cmp(&right.is_nan());
        left.partial_cmp(&right).unwrap_or_else(unordered)
    };
    // NaN above all, then the whole parts as 128-bit numbers (the cast saturates), then the rest.
    let mixed = |whole: i64, real: f64| {
        let parts = (real.is_nan(), real.trunc() as i128);
        let rest = || reals(0.0, real.fract());
        (false, i128::from(whole)).cmp(&parts).then_with(rest)
    };
    Some(match (left, right) {
        (Value::Int64(left), Value::Int64(right)) => left.cmp(right),
        (Value::Float64(left), Value::Float64(right)) => reals(*left, *right),
        (Value::Int64(left), Value::Float64(right)) => mixed(*left, *right),
        (Value::Text(left), Value::Text(right)) => left.cmp(right),
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        (Value::Timestamp(left), Value::Timestamp(right)) => left.cmp(right),
        (Value::TxId(left), Value::TxId(right)) => left.cmp(right),
        (Value::Uuid(left), Value::Uuid(right)) => left.cmp(right),
        (Value::Uuid(left), Value::Text(right)) => left.cmp(&right.parse().ok()?),
        (Value::Timestamp(left), Value::Text(right)) => left.cmp(&timestamp_millis(right)?),
        (Value::Json(left), Value::Json(right)) => json(left, right),
        (Value::Vector(left), Value::Vector(right)) => left.partial_cmp(right)?,
        (Value::Vector(left), Value::Text(right)) => {
            let right = vector_numbers(right)?;
            if right.clone().any(|n| n.is_none()) {
                return None;
            }
            left.iter()
                .copied()
                .partial_cmp(right.map(|n| n.unwrap_or_default()))?
        }
        _ => return None,
    })
}

/// How two JSON values compare, as Postgres compares `jsonb`: null, then a string, a number, a
/// boolean, an array and an object; arrays and objects by their size, then item by item or pair
/// by pair, a key by its bytes; numbers by exact value however written, so `5` is `5.0`.
fn json(left: &Json, right: &Json) -> Ordering {
    let number = |n: &Number| n.as_i64().map(Value::Int64);
    let number = |n: &Number| number(n).unwrap_or(Value::Float64(n.as_f64().unwrap_or_default()));
    // What tells apart whole numbers that are one 64-bit real: their exact value.
    let exact = |n: &Number| n.as_i128().or(Some(n.as_f64()? as i128));
    // A kind's rank, going down.
    let kind = |j: &Json| (j.is_null(), j.is_string(), j.is_number(), j.is_boolean());
    let kind = |j: &Json| (kind(j), j.is_array());
    match (left, right) {
        (Json::Number(l), Json::Number(r)) => {
            sort_order(&number(l), &number(r)).then(exact(l).cmp(&exact(r)))
        }
        (Json::String(l), Json::String(r)) => l.cmp(r),
        (Json::Bool(l), Json::Bool(r)) => l.cmp(r),
        (Json::Array(l), Json::Array(r)) => l.len().cmp(&r.len()).then_with(|| {
            let mut items = l.iter().zip(r).map(|(l, r)| json(l, r));
            items.find(|order| order.is_ne()).unwrap_or(Ordering::Equal)
        }),
        (Json::Object(l), Json::Object(r)) => l.len().cmp(&r.len()).then_with(|| {
            // Pairs in the order Postgres stores them, a shorter key first.
            let [l, r] = [l, r].map(|pairs| {
                let pairs = pairs.iter().map(|(key, value)| ((key.len(), key), value));
                pairs.collect::<BTreeMap<_, _>>()
            });
            let pairs = l.iter().zip(&r);
            let mut pairs = pairs.map(|(l, r)| l.0.1.cmp(r.0.1).then_with(|| json(l.1, r.1)));
            pairs.find(|order| order.is_ne()).unwrap_or(Ordering::Equal)
        }),
        _ => kind(right).cmp(&kind(left)),
    }
}

/// The order of working keys, independent of SQL's cross-type conversions. Integers and reals
/// share a numeric rank, and NULL sorts last.
pub(crate) fn sort_order(left: &Value, right: &Value) -> Ordering {
    let rank = |value: &Value| match crate::store::form(value) {
        0 => 0xFE,
        kind => kind,
    };
    rank(left)
        .cmp(&rank(right))
        .then_with(|| match (left, right) {
            (Value::Vector(left), Value::Vector(right)) => {
                // Like REAL keys, vectors equate both zeros and sort all NaNs together, last.
                let canonical = |n: &f32| if n.is_nan() { f32::NAN } else { n + 0.0 };
                left.iter()
                    .zip(right)
                    .map(|(l, r)| canonical(l).total_cmp(&canonical(r)))
                    .find(|order| order.is_ne())
                    .unwrap_or_else(|| left.len().cmp(&right.len()))
            }
            _ => compare(left, right).unwrap_or(Ordering::Equal),
        })
}
