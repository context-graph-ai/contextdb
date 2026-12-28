//! FROM over more than one relation, or over a WITH name: the relations joined in the order
//! they are written. For each row of the left side the right table is read through the key
//! or index that the equalities of ON give values for; when none serves, the right side is
//! read once and its rows kept, asked for before each is kept. A row whose text a cast of ON
//! does not read is asked with every row of the other side: the error comes only where a pair
//! reaches the cast.

use std::cell::Cell;
use std::cmp::Ordering;

use super::SubqueryResult;
use super::expression::{EvalContext, Scope, compare, contains_raise, eval, mark, reads};
use super::row_overhead;
use super::row_visibility::Visible;
use super::select::{self, Cut, Each, Given, Rows, Source};
use super::sort::{Key, casts_a_text, infallible_predicate, meet_on_disk};
use super::spill::Keyed as Kept;
use super::subquery::{Named, excluded_states};
use super::subquery_values::List;
use super::table::{self, as_key};
use crate::memory::Lease;
use crate::schema::Table;
use crate::sql::ast::BinOp;
use crate::sql::plan::{FromItem, SelectPlan, SortKey};
use crate::sql::{Expr, balanced, holds};
use crate::types::heap_bytes;
use crate::types::{ColumnDef, ColumnType, Error, Result, Value, excerpt};

/// What FROM gives a SELECT: the joined rows, their columns, and what of WHERE is still to be
/// applied to them.
pub(super) struct From<'a> {
    pub(super) rows: Box<dyn Source + 'a>,
    pub(super) scope: Scope<'a>,
    pub(super) filter: Option<&'a Expr>,
}

/// One relation of FROM under the name the statement gives it.
struct Relation<'c> {
    qualifier: &'c str,
    columns: &'c [ColumnDef],
    of: Of<'c>,
}

/// What a relation is: a stored table, or a WITH name of the statement.
#[derive(Clone, Copy)]
enum Of<'c> {
    Table(&'c Table),
    Named(&'c Named<'c>),
}

/// What the sources of a FROM borrow while its rows are read.
pub(super) struct Held<'c> {
    relations: Vec<Relation<'c>>,
    /// For each relation, the parts of WHERE that read it alone, which its table source
    /// applies before the join.
    filters: Vec<Option<Expr>>,
    /// For each relation, what the reader's filter of its table holds.
    seeing: Vec<Lease>,
    /// Of each column of a joined row: whether a part of WHERE its table source applies reads
    /// it, and whether the statement reads it above the sources.
    read: (Vec<bool>, Vec<bool>),
    /// Whether a part of WHERE is left for the joined rows.
    rest: bool,
}

/// Looks up the relations of FROM, a missing table refused first, and binds WHERE against
/// them. `None` for a FROM `select::prepare_single` answers alone: nothing, a pattern, or one stored table.
pub(super) fn held<'c>(select: &'c SelectPlan, given: &Given<'c>) -> Result<Option<Held<'c>>> {
    let items = select.from.iter();
    let (mut relations, mut seeing) = (Vec::new(), Vec::new());
    for item in items.chain(select.joins.iter().map(|join| &join.item)) {
        let FromItem::Table { name, alias } = item else {
            return match select.joins.is_empty() {
                true => Ok(None),
                false => Err(Error::GraphBesideJoinNotSupported),
            };
        };
        let qualifier = alias.as_ref().unwrap_or(name);
        let mut before = relations
            .iter()
            .map(|relation: &Relation| relation.qualifier);
        if !qualifier.is_empty() && before.any(|before| before == *qualifier) {
            return Err(Error::TableNamedTwice {
                name: excerpt(qualifier),
            });
        }
        let of = match Named::find(given, name) {
            Some(named) => Of::Named(named),
            None => Of::Table(given.gateway.policy().require_table(name)?),
        };
        // A relation's columns are listed, and their names copied, as the statement is planned.
        let (columns, heap) = match of {
            Of::Named(named) => (&named.columns, 0),
            Of::Table(table) => (&table.meta.columns, table.heap),
        };
        let bytes = |c: &ColumnDef| c.name.len() as u64 + 32;
        let names = columns.iter().map(bytes).sum::<u64>();
        seeing.push(given.quota.lease(heap + names, "query")?);
        relations.push(Relation {
            qualifier,
            columns,
            of,
        });
    }
    if let []
    | [
        Relation {
            of: Of::Table(_), ..
        },
    ] = relations.as_slice()
    {
        return Ok(None);
    }

    let mut scope = Scope::default();
    scope.checked = true;
    let scope = relations.iter().fold(scope, |scope, relation| {
        scope.and(relation.qualifier, relation.columns)
    });
    let mut filters: Vec<Vec<Expr>> = relations.iter().map(|_| Vec::new()).collect();
    let (mut parts, mut rest) = (Vec::new(), false);
    let mut filtered = vec![false; scope.columns().count()];
    let wanted = wanted(select, &scope);
    if let Some(filter) = &select.filter {
        super::expression_check::bind(filter, &scope, (&given.ctx).into())?;
        split_into_terms(filter, BinOp::And, &mut parts);
        let stored = relations.iter().all(|r| matches!(r.of, Of::Table(_)));
        let safe = |part: &&Expr| {
            infallible_predicate(part, &scope, &given.ctx)
                || stored && infallible_membership(part, &scope, &given.ctx)
        };
        if contains_raise(filter) || !parts.iter().all(safe) {
            // A fallible WHERE runs in its written order and only on joined rows.
            parts.clear();
            rest = true;
        }
    }
    for part in parts {
        let mut read = vec![false; scope.columns().count()];
        mark(part, &scope, &mut read);
        // The relation that holds every column the part reads, or the first that can take a part
        // that reads none. Its table source applies the part unless it is the right side of a
        // LEFT JOIN, whose unmatched rows WHERE sees as NULL.
        let stored = |at: usize| matches!(relations[at].of, Of::Table(_));
        let takes = |at: usize| stored(at) && (at == 0 || !select.joins[at - 1].left_outer);
        let (mut start, none) = (0, !read.contains(&true));
        let home = relations.iter().enumerate().position(|(at, relation)| {
            let here = start..start + relation.columns.len();
            start = here.end;
            let elsewhere = read
                .iter()
                .enumerate()
                .any(|(at, read)| *read && !here.contains(&at));
            !elsewhere && read[here].contains(&true) || none && takes(at)
        });
        match home.filter(|at| takes(*at)) {
            Some(at) => {
                (filtered.iter_mut().zip(&read)).for_each(|(filtered, read)| *filtered |= read);
                filters[at].push(part.clone());
            }
            _ => rest = true,
        }
    }
    let all = |parts: Vec<_>| (!parts.is_empty()).then(|| balanced(parts, BinOp::And));
    Ok(Some(Held {
        seeing,
        read: (filtered, wanted),
        relations,
        filters: filters.into_iter().map(all).collect(),
        rest,
    }))
}

/// A stored column compared with prepared in-memory values needs no evaluation or I/O
/// beyond reading the column. The comparison can fail only for a JSON and TEXT pair.
fn infallible_membership(part: &Expr, scope: &Scope, ctx: &EvalContext) -> bool {
    let Expr::InSubquery { expr, query, .. } = part else {
        return false;
    };
    let Expr::Column(column) = &**expr else {
        return false;
    };
    let (Ok((_, kind)), Some(SubqueryResult::Values(List::Memory(values)))) =
        (scope.find(column), ctx.peek_subquery(query))
    else {
        return false;
    };
    match kind {
        ColumnType::Json => values.iter().all(|value| !matches!(value, Value::Text(_))),
        ColumnType::Text => values.iter().all(|value| !matches!(value, Value::Json(_))),
        _ => true,
    }
}

/// The columns of `scope` a SELECT reads of its rows above their sources: every one for `*`,
/// else those its list, ON, WHERE, GROUP BY, HAVING and ORDER BY name.
fn wanted(select: &SelectPlan, scope: &Scope) -> Vec<bool> {
    let mut wanted = vec![select::list(select).is_none(); scope.columns().count()];
    let mut mark = |expr: &Expr| mark(expr, scope, &mut wanted);
    select.columns.iter().for_each(|column| mark(&column.expr));
    select.order_by.iter().for_each(|key| mark(&key.expr));
    let on = select.joins.iter().filter_map(|join| join.on.as_ref());
    on.chain(&select.filter).for_each(&mut mark);
    select.group_by.iter().chain(&select.having).for_each(mark);
    wanted
}

/// The parts of a condition that `by`, AND or OR, joins at its top.
pub(crate) fn split_into_terms<'e>(condition: &'e Expr, by: BinOp, parts: &mut Vec<&'e Expr>) {
    match condition {
        Expr::BinaryOp { left, op, right } if *op == by => {
            split_into_terms(left, by, parts);
            split_into_terms(right, by, parts);
        }
        part => parts.push(part),
    }
}

/// The source of the relations looked up in `held`, joined in written order, each ON bound
/// against the relations written so far; a WITH name among them is read `depth` deep.
pub(super) fn from<'a, 'c: 'a>(
    select: &'a SelectPlan,
    given: &'a Given<'a>,
    held: &'a mut Held<'c>,
    depth: usize,
) -> Result<From<'a>> {
    let (relations, filters, rest) = (&held.relations, &held.filters, held.rest);
    let (mut scope, mut rows) = (Scope::default(), None::<Side<'a>>);
    scope.checked = true;
    let sides = relations.iter().zip(filters).zip(&mut held.seeing);
    for (at, ((relation, filter), seeing)) in sides.enumerate() {
        let start = scope.columns().count();
        let width = relation.columns.len();
        scope = scope.and(relation.qualifier, relation.columns);
        seeing.grow(((at + 1) * size_of::<(&str, &[ColumnDef])>()) as u64)?;
        let right = match relation.of {
            Of::Table(table) => {
                let (filtered, wanted) = (&held.read.0[start..], &held.read.1[start..]);
                let visible = Visible::new(table, given.gateway, seeing)?;
                let excluded = excluded_states(table, relation.qualifier, select, given)?;
                let table =
                    table::Source::new(filter.as_ref(), &given.ctx, given.read, visible, excluded);
                // What the statement reads of a joined row is settled above the join.
                let table = table.named(relation.qualifier);
                let table = table.reading(filtered[..width].to_vec(), wanted);
                Side::Table(Box::new(table), Cell::default())
            }
            // A statement that reads nothing but the name hands its WHERE to the name.
            Of::Named(named) => {
                let alone = relations.len() == 1;
                let bound = select.filter.as_ref().filter(|_| alone);
                Side::Named(named, given, bound, depth + select.joins.len())
            }
        };
        let Some(left) = rows else {
            if let Side::Table(table, _) = &right {
                table.say(&[], &[], &[])?;
            }
            rows = Some(right);
            continue;
        };
        let join = &select.joins[at - 1];
        // The columns of the right side that ON says equal a column of the left row, and each
        // value of the left row ON says equals one of the right side's, of the same type.
        let (mut pins, mut casts, mut equal) = (Vec::new(), Vec::new(), Vec::new());
        let mut before = [Vec::new(), Vec::new()];
        if let Some(on) = &join.on {
            reads(on, &scope, &given.ctx, &mut vec![false; start + width])?;
            let mut parts = Vec::new();
            split_into_terms(on, BinOp::And, &mut parts);
            // How many parts of ON can refuse a row.
            let refuses = |part: &&&Expr| !infallible_predicate(part, &scope, &given.ctx);
            let refusing = parts.iter().filter(refuses).count();
            // Whether an expression reads the right side's columns only, or the left's only.
            let side = |expr: &Expr| {
                let mut read = vec![false; start + width];
                reads(expr, &scope, &given.ctx, &mut read)?;
                let (left, right) = (read[..start].contains(&true), read[start..].contains(&true));
                Ok::<_, Error>((left != right).then_some(right))
            };
            for part in parts
                .iter()
                .take_while(|part| refusing > 0 && !refuses(part))
            {
                if let Some(right) = side(part)? {
                    before[usize::from(right)].push(*part);
                }
            }
            let casts_text = |key: &Expr| casts_a_text(key, &scope, &given.ctx);
            for part in parts {
                let Expr::BinaryOp {
                    left,
                    op: BinOp::Eq,
                    right,
                } = part
                else {
                    continue;
                };
                if let (Expr::Column(left), Expr::Column(right)) = (&**left, &**right) {
                    let (left, right) = (scope.find(left)?.0, scope.find(right)?.0);
                    if left.max(right) >= start && left.min(right) < start {
                        pins.push((left.max(right) - start, left.min(right)));
                    }
                }
                let (left, right) = match (side(left)?, side(right)?) {
                    (Some(false), Some(true)) => (&**left, &**right),
                    (Some(true), Some(false)) => (&**right, &**left),
                    _ => continue,
                };
                if let (true, Expr::Column(right)) = (casts_text(left), right) {
                    casts.push((scope.find(right)?.0 - start, left));
                }
                // A WITH name's column may hold values of more than the type it is given.
                let stored = relations[..=at]
                    .iter()
                    .all(|r| matches!(r.of, Of::Table(_)));
                if stored && meet_on_disk(left, right, &scope, &given.ctx) {
                    equal.push((left, right));
                }
            }
            // A pair is passed over only when nothing can refuse it but a cast it is looked up by.
            if casts.len() < refusing {
                pins.clear();
                casts.clear();
            }
            let cast = |(l, r): &&(&Expr, &Expr)| casts_text(l) || casts_text(r);
            if equal.iter().filter(cast).count() < refusing {
                equal.clear();
            }
        }
        if let Side::Table(table, _) = &right {
            let columns = pins.iter().map(|pin| pin.0);
            let columns = columns.chain(casts.iter().map(|cast| cast.0));
            table.say(&columns.collect::<Vec<_>>(), &[], &[])?;
        }
        // Keep the written scope, but let a WITH output pin a stored-first INNER join.
        let (left, right, pins, width, swapped): (Box<dyn Source>, _, _, _, _) = match (left, right)
        {
            (Side::Table(table, path), right @ Side::Named(..))
                if !join.left_outer && !pins.is_empty() && casts.is_empty() =>
            {
                let pins = pins.into_iter().map(|(a, b)| (b, a)).collect();
                equal.clear();
                let right = Box::new(right);
                (right, Side::Table(table, path), pins, start, true)
            }
            (left, right) => (Box::new(left), right, pins, width, false),
        };
        rows = Some(Side::Joined(Box::new(Join {
            left,
            right,
            on: join.on.as_ref(),
            outer: join.left_outer,
            scope: scope.clone(),
            width,
            pins,
            casts,
            equal,
            before,
            right_scope: Scope::of(relation.qualifier, relation.columns),
            ctx: &given.ctx,
            swapped,
        })));
    }
    let filter = select.filter.as_ref().filter(|_| rest);
    let from = rows.map(|rows| From {
        rows: Box::new(rows),
        scope,
        filter,
    });
    from.ok_or(Error::FromWithoutTable)
}

/// One relation as a join reads it: a stored table through its source, or a WITH name.
enum Side<'a> {
    Joined(Box<Join<'a>>),
    /// With the path its rows are read by, chosen once.
    Table(Box<table::Source<'a>>, Cell<Option<table::Path>>),
    Named(&'a Named<'a>, &'a Given<'a>, Option<&'a Expr>, usize),
}

impl Source for Side<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        match self {
            Side::Joined(join) => join.rows(lease, each),
            Side::Table(table, chosen) => {
                let path = match chosen.take() {
                    Some(path) => path,
                    None => table.by_words(table.choose(&[], &[])?)?,
                };
                let done = table.walk(&path, lease, |_, row, bytes, lease| each(row, bytes, lease));
                chosen.set(Some(path));
                done
            }
            Side::Named(named, given, bound, depth) => {
                named.rows(given, *bound, *depth, lease, each)
            }
        }
    }
}

/// `value`, or `None` when a cast refused it.
fn cast_read<T>(value: Result<T>) -> Result<Option<T>> {
    match value {
        Err(Error::InvalidUuid { .. } | Error::CannotCast { .. }) => Ok(None),
        value => value.map(Some),
    }
}

/// The rows of `left`, each put beside every row of `right` that ON holds for; for a LEFT JOIN
/// a left row that nothing matches is put beside NULLs. Holds the left row and the row it is
/// handing on, and the rows of the right side when no key or index of it serves ON.
struct Join<'a> {
    left: Box<dyn Source + 'a>,
    right: Side<'a>,
    /// `None` for CROSS JOIN.
    on: Option<&'a Expr>,
    outer: bool,
    /// The columns of both sides, the right side's last.
    scope: Scope<'a>,
    /// How many columns the right side has.
    width: usize,
    /// For each equality of ON between the two sides: the column of the right side, and where
    /// its partner stands in a left row.
    pins: Vec<(usize, usize)>,
    /// For each such equality with a cast of the left side: the column, and the cast.
    casts: Vec<(usize, &'a Expr)>,
    /// Each value of a left row ON says equals one of the right side's, and that one.
    equal: Vec<(&'a Expr, &'a Expr)>,
    /// The parts of ON that stand before a cast and read the left side alone, and those that
    /// read the right side alone.
    before: [Vec<&'a Expr>; 2],
    /// The right side's own columns, which the right of each equality reads.
    right_scope: Scope<'a>,
    ctx: &'a EvalContext<'a>,
    swapped: bool,
}

impl Join<'_> {
    /// Whether a part of ON is FALSE for this row of one side before a cast is reached, so that
    /// no pair of the row can hold or be refused.
    fn left_out(&self, right: bool, row: &[Value]) -> Result<bool> {
        let scope = if right {
            &self.right_scope
        } else {
            &self.scope
        };
        for part in &self.before[usize::from(right)] {
            if *eval(part, scope, row, self.ctx)? == Value::Bool(false) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl<'a> Source for Join<'a> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        // How many leading columns the right table's own filter gives its best path. A path
        // serves the join when a left row's values give it more, or its whole key; the right
        // side is held only when no path would.
        let served = match &self.right {
            Side::Table(table, _) if !(self.pins.is_empty() && self.casts.is_empty()) => {
                let own = table.choose(&[], &[])?.pinned;
                let any = self.pins.iter().map(|pin| (pin.0, None));
                let any: Vec<_> = any.chain(self.casts.iter().map(|c| (c.0, None))).collect();
                let path = table.given(&any, &[], &[])?;
                path.serves(own).then_some((table, own))
            }
            _ => None,
        };
        let mut kept: Option<Kept<Key<'_, ()>>> = None;
        // Whether a cast refused a row of the right side: it is held under NULLs, for each left row.
        let refused = Cell::new(false);
        let nulls = vec![Value::Null; self.equal.len()];
        let mut among = None;
        self.left.rows(lease, &mut |left, took, lease| {
            let (matched, mut more) = (Cell::new(false), true);
            let mut pair = |right: &[Value], on: Option<&Expr>, lease: &mut Lease| {
                let values = left.iter().chain(right);
                let bytes =
                    row_overhead(left.len() + right.len()) + values.map(heap_bytes).sum::<u64>();
                lease.grow(bytes)?;
                let row = if self.swapped {
                    [right, left.as_slice()]
                } else {
                    [left.as_slice(), right]
                }
                .concat();
                if let Some(on) = on
                    && *eval(on, &self.scope, &row, self.ctx)? != Value::Bool(true)
                {
                    lease.shrink(bytes);
                    return Ok(true);
                }
                matched.set(true);
                each(row, bytes, lease)
            };
            let mut given: Vec<(usize, Option<&Value>)> = (self.pins.iter())
                .map(|&(column, at)| (column, Some(&left[at])))
                .collect();
            let mut read = Vec::new();
            // Asked before a cast is read.
            let out = !self.before[0].is_empty() && self.left_out(false, &left)?;
            if !out && !self.casts.is_empty() {
                let one = |cast: &(_, &'a Expr)| eval(cast.1, &self.scope, &left, self.ctx);
                match cast_read(self.casts.iter().map(one).collect::<Result<Vec<_>>>())? {
                    Some(values) => read = values,
                    // A cast refused the row: the right side is read through.
                    None => given.clear(),
                }
                let casts = self.casts.iter().zip(&read);
                given.extend(casts.map(|(cast, value)| (cast.0, Some(&**value))));
            }
            // Nothing equals NULL: such a left row has no partner, and reads none.
            if !out && given.iter().all(|(_, value)| *value != Some(&Value::Null)) {
                if let Some((table, own)) = served {
                    let mut paired = |right: Vec<Value>, bytes, lease: &mut Lease| {
                        more = pair(&right, self.on, lease)?;
                        lease.shrink(bytes);
                        Ok(more)
                    };
                    // A value no path takes reads the right side through, holding none of it.
                    let path = table.given(&given, &[], &[])?;
                    match path.serves(own) {
                        true => {
                            let path = table.by_words_among(path, &mut among)?;
                            table.walk(&path, lease, |_, right, bytes, lease| {
                                paired(right, bytes, lease)
                            })?
                        }
                        false => self.right.rows(lease, &mut paired)?,
                    }
                } else {
                    // The right side is held once, each row under the values ON says equal
                    // the left row's and the number of its arrival, and read by them.
                    // `None` when a cast refused the row.
                    let values = |row: &[Value],
                                  right: bool,
                                  held: &mut Lease|
                     -> Result<(Option<Vec<Value>>, u64)> {
                        let scope = if right {
                            &self.right_scope
                        } else {
                            &self.scope
                        };
                        let at = |&(l, r): &(&'a Expr, &'a Expr)| if right { r } else { l };
                        let cap = self.equal.len() + 1;
                        let mut charged = (cap * size_of::<Value>()) as u64;
                        held.grow(charged)?;
                        let mut out = Vec::with_capacity(cap);
                        for pair in &self.equal {
                            let expr = at(pair);
                            let most = super::expression::most_bytes(expr, scope, row, self.ctx);
                            let mut tmp = held.split(0);
                            tmp.grow(most)?;
                            let Some(v) = cast_read(eval(expr, scope, row, self.ctx))? else {
                                return Ok((None, charged));
                            };
                            let v = v.into_owned();
                            let extra = heap_bytes(&v);
                            let keep = extra.min(most);
                            tmp.give(held, keep);
                            drop(tmp);
                            if extra > keep {
                                held.grow(extra - keep)?;
                            }
                            charged += extra;
                            out.push(v);
                        }
                        Ok((Some(out), charged))
                    };
                    if kept.is_none() {
                        let mut rows = Kept::new(lease, self.ctx.disk, (&[], "join"));
                        let done = (self.right).rows(lease, &mut |row, bytes, lease| {
                            if !self.before[1].is_empty() && self.left_out(true, &row)? {
                                lease.shrink(bytes);
                                return Ok(true);
                            }
                            // The number of its arrival makes each key one no other row has.
                            let (key, heap) = values(&row, true, lease)?;
                            refused.set(refused.get() || key.is_none());
                            let mut key = key.unwrap_or_else(|| nulls.clone());
                            key.push(Value::Int64(rows.len() as i64));
                            rows.add(lease, Key(key, &[], ()), row, bytes + heap)
                                .map(|()| true)
                        });
                        rows.prefer_disk_refusal(done)?;
                        rows.flush()?;
                        kept = Some(rows);
                    }
                    let kept = kept.as_ref().expect("read once, above");
                    let mut bounds = lease.split(0);
                    let (own, bytes) = values(&left, false, &mut bounds)?;
                    // Charge the second bound before copying it.
                    bounds.grow(bytes)?;
                    let runs = match own {
                        None => [Some((Vec::new(), nulls.clone())), None],
                        // Nothing equals NULL: such a left row has no partner.
                        Some(own) => [
                            (!own.contains(&Value::Null)).then(|| (own.clone(), own)),
                            refused.get().then(|| (nulls.clone(), nulls.clone())),
                        ],
                    };
                    for (low, mut high) in runs.into_iter().flatten() {
                        high.push(Value::Int64(i64::MAX));
                        let (low, high) = (Key(low, &[], ()), Key(high, &[], ()));
                        if more {
                            kept.range((&low, &high), lease, &mut |right, _, lease| {
                                more = pair(right, self.on, lease)?;
                                Ok(more)
                            })?;
                        }
                    }
                }
            }
            if self.outer && !matched.get() {
                more = pair(&vec![Value::Null; self.width], None, lease)?;
            }
            lease.shrink(took);
            Ok(more)
        })?;
        Ok(())
    }
}

/// What reading only the first rows of each partition of a window borrows.
pub(super) struct Firsts<'c> {
    table: &'c Table,
    qualifier: &'c str,
    /// The window's ORDER BY, and the columns the SELECT reads.
    order: &'c [SortKey],
    wanted: Vec<bool>,
    /// For each partition asked for: the SELECT's filter with the partition's value, how
    /// many of its rows are asked for, and what the reader's filter of its source holds.
    parts: Vec<(Expr, usize, Lease)>,
    excluded_states: Option<(usize, Vec<String>)>,
}

/// For the SELECT of a WITH name that numbers the rows of one stored table in partitions of
/// one column: the partitions that `bound`, the WHERE of the statement reading the name, asks
/// for, when every row it can pass is in a partition it names by `=` and has a number it
/// bounds by `<=`. `None` for any other SELECT or bound: then every row is numbered.
pub(super) fn firsts<'c>(
    select: &'c SelectPlan,
    bound: &Expr,
    given: &Given<'c>,
) -> Result<Option<Firsts<'c>>> {
    let inner = select.filter.as_ref();
    if contains_raise(bound) || inner.is_some_and(contains_raise) {
        return Ok(None);
    }
    let [FromItem::Table { name, alias }] = select.from.as_slice() else {
        return Ok(None);
    };
    let cut = select.limit.is_some() || select.offset.is_some();
    let cut = cut || select.limit_name.is_some() || select.offset_name.is_some();
    let more = cut || select.distinct || !select.group_by.is_empty() || select.having.is_some();
    let mut windows = select
        .columns
        .iter()
        .enumerate()
        .filter_map(|(at, column)| match &column.expr {
            Expr::RowNumber {
                partition_by,
                order_by,
            } => Some((at, partition_by.as_slice(), order_by.as_slice())),
            _ => None,
        });
    let (Some((numbered, [Expr::Column(partition)], order)), None, false, Some(table)) = (
        windows.next(),
        windows.next(),
        more || !select.joins.is_empty(),
        given
            .gateway
            .policy()
            .table(name)
            .filter(|_| Named::find(given, name).is_none()),
    ) else {
        return Ok(None);
    };
    // The names the reading statement knows the number and the partition's column by.
    let listed = select.columns.iter().position(
        |column| matches!(&column.expr, Expr::Column(named) if named.column == partition.column),
    );
    let Some(listed) = listed else {
        return Ok(None);
    };
    let [listed, number] = [listed, numbered].map(|at| match select.column_aliases.get(at) {
        Some(alias) => alias.clone(),
        None => select.columns[at].name(),
    });

    // `bound` is one or more alternatives joined by OR, each of parts joined by AND.
    let mut alternatives = Vec::new();
    split_into_terms(bound, BinOp::Or, &mut alternatives);
    let qualifier = alias.as_ref().unwrap_or(name);
    let kind = Scope::of(qualifier, &table.meta.columns).find(partition)?.1;
    let mut asked: Vec<(Value, &Expr, usize)> = Vec::new();
    for alternative in alternatives {
        let mut parts = Vec::new();
        split_into_terms(alternative, BinOp::And, &mut parts);
        let beside = |name: &str, wanted: BinOp| {
            parts.iter().find_map(|part| match part {
                Expr::BinaryOp { left, op, right } if *op == wanted => match &**left {
                    Expr::Column(named) if named.column == name => Some(&**right),
                    _ => None,
                },
                _ => None,
            })
        };
        let (
            Some(value @ (Expr::Literal(_) | Expr::Parameter(_))),
            Some(Expr::Literal(Value::Int64(most))),
        ) = (beside(&listed, BinOp::Eq), beside(&number, BinOp::Lte))
        else {
            return Ok(None);
        };
        let most = usize::try_from(*most).unwrap_or(0);
        // A partition is one value of its column's type, however it is written.
        let key = eval(value, &Scope::default(), &[], &given.ctx)?;
        given.ctx.kept.keep(heap_bytes(&key))?;
        let Some(key) = as_key(kind, key.into_owned()) else {
            return Ok(None);
        };
        let same =
            |(asked, ..): &(Value, &Expr, usize)| compare(asked, &key) == Some(Ordering::Equal);
        match asked.iter().position(same) {
            Some(at) => asked[at].2 = asked[at].2.max(most),
            None => asked.push((key, value, most)),
        }
    }
    // Use the general window path beyond 64 copies or for a filter with a SELECT.
    let selects = |e: &Expr| matches!(e, Expr::Subquery(_) | Expr::InSubquery { .. });
    if asked.len() > 64 || inner.is_some_and(|inner| holds(inner, selects)) {
        return Ok(None);
    }
    let named = partition.column.len() + partition.table.as_ref().map_or(0, String::len);
    let width = 32 * table.meta.columns.len() + 3 * size_of::<Expr>() + named;
    let parts = asked.into_iter().map(|(_, value, most)| {
        let copy = width as u64 + copied(value) + inner.map_or(0, copied);
        let held = given.quota.lease(copy, "query")?;
        // The partition's value first: it is the one value the path reads the column at, as
        // a list, so that it names no row the SELECT's own filter does not.
        let mut filter = Expr::InList {
            expr: Box::new(Expr::Column(partition.clone())),
            list: vec![value.clone()],
            negated: false,
        };
        if let Some(inner) = &select.filter {
            filter = Expr::BinaryOp {
                left: Box::new(filter),
                op: BinOp::And,
                right: Box::new(inner.clone()),
            };
        }
        Ok((filter, most, held))
    });
    Ok(Some(Firsts {
        table,
        qualifier,
        order,
        wanted: wanted(select, &Scope::of(qualifier, &table.meta.columns)),
        parts: parts.collect::<Result<_>>()?,
        excluded_states: excluded_states(table, qualifier, select, given)?,
    }))
}

/// What a copy of `expr` holds: its nodes, and the names and values written in them.
fn copied(expr: &Expr) -> u64 {
    let text = match expr {
        Expr::Literal(value) => heap_bytes(value),
        Expr::Parameter(name) | Expr::FunctionCall { name, .. } => name.len() as u64,
        Expr::Column(c) => (c.column.len() + c.table.as_ref().map_or(0, String::len)) as u64,
        _ => 0,
    };
    let mut children = 0;
    crate::sql::inside(expr, |child| children += copied(child));
    text + size_of::<Expr>() as u64 + children
}

/// The rows `firsts` asks for: of each partition, the first rows in the window's order, read
/// through a key or index that gives that order. `None` when a partition has none that does. A word
/// index is asked only in a `run`.
pub(super) fn first<'a, 'c: 'a>(
    firsts: &'a mut Firsts<'c>,
    given: &'a Given<'a>,
    run: bool,
) -> Result<Option<From<'a>>> {
    let mut among = None;
    let (table, qualifier, order) = (firsts.table, firsts.qualifier, firsts.order);
    let scope = Scope::of(qualifier, &table.meta.columns);
    let width = table.meta.columns.len();
    let mut parts: Vec<Box<dyn Source + 'a>> = Vec::new();
    for (filter, most, seeing) in &mut firsts.parts {
        let filter: &'a Expr = filter;
        let mut filtered = vec![false; width];
        reads(filter, &scope, &given.ctx, &mut filtered)?;
        let visible = Visible::new(table, given.gateway, seeing)?;
        let excluded = firsts.excluded_states.clone();
        let table = table::Source::new(Some(filter), &given.ctx, given.read, visible, excluded);
        let table = table.named(qualifier).reading(filtered, &firsts.wanted);
        let mut path = table.choose(order, &[])?;
        if !path.in_order {
            return Ok(None);
        }
        if run {
            path = table.by_words_among(path, &mut among)?;
        }
        table.say(&[], order, &[])?;
        parts.push(Box::new(Cut {
            input: Box::new(Rows {
                table,
                path,
                keyed: false,
            }),
            offset: 0,
            limit: *most,
        }));
    }
    Ok(Some(From {
        rows: Box::new(Parts(parts, &[])),
        scope,
        filter: None,
    }))
}

/// The rows of one source after another's, whole numbers REALs in the REAL columns given.
pub(super) struct Parts<'a>(
    pub(super) Vec<Box<dyn Source + 'a>>,
    pub(super) &'a [ColumnDef],
);

impl Source for Parts<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let mut more = true;
        for part in &self.0 {
            if !more {
                break;
            }
            part.rows(lease, &mut |mut row, bytes, lease| {
                for (value, column) in row.iter_mut().zip(self.1) {
                    if let (Value::Int64(whole), ColumnType::Real) = (&*value, column.column_type) {
                        *value = Value::Float64(*whole as f64);
                    }
                }
                more = each(row, bytes, lease)?;
                Ok(more)
            })?;
        }
        Ok(())
    }
}
