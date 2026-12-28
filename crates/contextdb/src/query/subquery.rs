//! A SELECT that reads more than one relation of its own: its WITH names, then the values of
//! the SELECTs written inside its expressions, each worked out once before its first row, and
//! then the statement itself over them. What such a statement borrows lives while its rows
//! are read, so it is bound once when it is planned and put together when it is run.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::expression::{EvalContext, Kept, Scope, mark};
use super::expression_check::{bind, kind};
use super::filter::{Columns, Fact, said};
use super::select::{self, Each, Given, Source};
use super::spill::Rows;
use super::{Gateway, Visible, aggregate, join, subquery_values::List, union};
use crate::memory::{Lease, Quota};
use crate::policy::Kind;
use crate::schema::{Catalog, Table};
use crate::sql::ast::{BinOp, OnConflict, Select};
use crate::sql::plan::{FromItem, ProjectColumn, SelectPlan};
use crate::sql::{
    Expr, MAX_EXPR_NESTING, Plan, depth_error, find_vector_search, graph_expressions, holds, inside,
};
use crate::store::{Read, StatementSpill};
use crate::types::{ColumnDef, ColumnType, Error, Result, Value, excerpt, heap_bytes};

/// A prepared subquery's values or a refusal deferred until it is reached.
pub(crate) enum SubqueryResult {
    /// The completed scalar or membership values.
    Values(List),
    /// A user refusal held until the outer expression reaches this result.
    Raised {
        /// The shared decoded message, allocated during parsing and planning.
        message: std::sync::Arc<str>,
    },
}

/// A subquery keyed by its starting position, with the type known before its rows are read.
pub(crate) struct Subquery {
    pub(super) at: usize,
    pub(super) column_type: Option<ColumnType>,
    pub(super) result: SubqueryResult,
}

pub(crate) type Values = Vec<Subquery>;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Purpose {
    Scalar,
    Membership,
    Held,
}

/// What a statement is put together with.
pub(super) struct Pass<'r> {
    /// The statement's lease: whatever is kept is asked of it first.
    pub(super) lease: &'r mut Lease,
    /// False while the statement is only bound: no row is read.
    pub(super) run: bool,
}

/// What takes a statement once it is put together: its columns and the source of its rows.
pub(super) type Then<'t, R> = dyn FnMut(&[ColumnDef], &dyn Source, &mut Pass<'_>) -> Result<R> + 't;

/// A statement that is put together when its rows are asked for, `depth` statements deep.
pub(super) struct Whole<'a> {
    pub(super) select: &'a SelectPlan,
    pub(super) given: &'a Given<'a>,
    pub(super) depth: usize,
}

impl<'a> Whole<'a> {
    /// `select` as such a statement; `None` for one SELECT of one table or of none with no
    /// SELECT inside it, which needs nothing put together.
    pub(super) fn of(select: &'a SelectPlan, given: &'a Given<'a>) -> Option<Whole<'a>> {
        let alone = select.with.is_empty() && select.union.is_empty() && select.joins.is_empty();
        (!alone || !subqueries(select).is_empty()).then_some(Whole {
            select,
            given,
            depth: 0,
        })
    }

    /// Binds the statement, reading no row: its columns, or its refusal.
    pub(super) fn bound(&self, keys: Option<&mut union::Agreement>) -> Result<Vec<ColumnDef>> {
        let Self {
            select,
            given,
            depth,
        } = *self;
        let mut nothing = given.quota.lease(0, "query")?;
        let mut pass = Pass {
            lease: &mut nothing,
            run: false,
        };
        let columns =
            &mut |columns: &[ColumnDef], _: &dyn Source, _: &mut Pass<'_>| Ok(columns.to_vec());
        frame(select, 0, depth, given, &mut pass, keys, columns)
    }
}

impl Source for Whole<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let mut pass = Pass { lease, run: true };
        frame(
            self.select,
            0,
            self.depth,
            self.given,
            &mut pass,
            None,
            &mut |_, source, pass| source.rows(pass.lease, each),
        )
    }
}

/// A WITH name in reach of a statement, and through `before` the ones written before it.
pub(super) struct Named<'a> {
    name: &'a str,
    plan: &'a SelectPlan,
    pub(super) columns: Vec<ColumnDef>,
    /// Its rows and the bytes each holds, when the statement reads the name more than once.
    kept: Option<Rows<'static>>,
    before: Option<&'a Named<'a>>,
}

/// What a SELECT asks of a column.
#[derive(Clone, PartialEq)]
pub(super) enum Asked {
    /// That it is searched.
    Searched,
    /// That it is this value, by `=` or `IN`.
    State(Value),
    /// That it, as it stands, is one of values nobody knows yet, as those of a SELECT.
    AnyState,
}

/// What is asked of the columns of one item of a FROM, each by its place.
pub(super) type AskedOf = Vec<(usize, Asked)>;

/// One reading of the rows of a WITH name, or of a table.
#[derive(PartialEq)]
pub(super) struct ItemReading {
    name: String,
    /// The SELECT that gives the rows and the one that reads them, each by its address.
    of: usize,
    by: usize,
    /// What `by` asks of the columns, each by its place.
    asked: AskedOf,
    /// A column of what `by` gives, one that it comes from, and whether it is that one as it
    /// stands, which alone can name a state.
    comes: Vec<(usize, usize, bool)>,
}

impl ItemReading {
    /// How `select` reads the item of its FROM that it calls `name`.
    fn new(
        select: &SelectPlan,
        (name, columns): (&str, &[ColumnDef]),
        (of, called): (usize, &str),
        given: &Given,
    ) -> Result<ItemReading> {
        let (scope, mut asked) = (Scope::of(name, columns), Vec::new());
        for SelectExpression { expr, .. } in expressions(select) {
            ask(expr, false, &scope, &given.ctx, &mut asked);
        }
        let on = select.joins.iter().filter_map(|join| join.on.as_ref());
        for condition in on.chain(&select.filter) {
            ask(condition, true, &scope, &given.ctx, &mut asked);
        }
        let mut comes = Vec::new();
        if let Some(list) = select::list(select) {
            for (at, ProjectColumn { expr, .. }) in list.iter().enumerate() {
                let plain = matches!(expr, Expr::Column(_));
                comes.extend(columns_in(expr, &scope).map(|from| (at, from, plain)));
            }
        } else {
            let mut start = 0;
            for (_, of) in tables(select).take_while(|(qualifier, _)| *qualifier != name) {
                start += match Named::find(given, of) {
                    Some(named) => named.columns.len(),
                    None => given.gateway.policy().require_table(of)?.meta.columns.len(),
                };
            }
            comes.extend((0..columns.len()).map(|from| (start + from, from, true)));
        }
        Ok(ItemReading {
            name: called.to_owned(),
            of,
            by: std::ptr::from_ref(select).addr(),
            asked,
            comes,
        })
    }

    /// What is asked of the columns when `around` is asked of what `by` gives.
    fn within(&self, around: &[(usize, Asked)]) -> AskedOf {
        let mut all = self.asked.clone();
        for &(at, from, plain) in &self.comes {
            let theirs = around
                .iter()
                .filter(|(of, asked)| *of == at && (plain || *asked == Asked::Searched));
            all.extend(theirs.map(|(_, asked)| (from, asked.clone())));
        }
        all
    }
}

/// Adds what `expr` searches and, when it `decides` which rows count, compares. What stands inside
/// anything but an AND or an OR decides nothing alone: a state inside NOT is ruled out.
fn ask(
    expr: &Expr,
    decides: bool,
    scope: &Scope,
    ctx: &EvalContext,
    asked: &mut Vec<(usize, Asked)>,
) {
    use BinOp::{And, Or};
    let all = |of: &Expr, what| columns_in(of, scope).map(move |at| (at, Asked::clone(&what)));
    match expr {
        Expr::Contains { text, .. } | Expr::Fit { text, .. } => {
            asked.extend(all(text, Asked::Searched));
        }
        Expr::Distance { .. } => asked.extend(all(expr, Asked::Searched)),
        Expr::BinaryOp { op: BinOp::Eq, .. }
        | Expr::InList { negated: false, .. }
        | Expr::InSubquery { negated: false, .. }
            if decides =>
        {
            let columns = &Columns { scope, table: None };
            let cases = said(expr, columns, ctx, &mut Vec::new(), &mut None);
            let cases = cases.unwrap_or_default();
            let unread = matches!(expr, Expr::InList { .. }) && cases.iter().any(Vec::is_empty);
            let select = |of: &Expr| matches!(of, Expr::Subquery(_) | Expr::InSubquery { .. });
            if unread || holds(expr, select) {
                let mut operand = |of: &Expr| {
                    let columns = of.sides().iter();
                    let columns = columns.filter(|side| matches!(side, Expr::Column(_)));
                    asked.extend(columns.flat_map(|column| all(column, Asked::AnyState)));
                };
                match expr {
                    Expr::InList { expr: left, .. } => operand(left),
                    _ => inside(expr, operand),
                }
            }
            for (at, fact) in cases.into_iter().flatten() {
                if let Fact::Among { values, .. } = fact {
                    asked.extend(values.into_iter().map(|value| (at, Asked::State(value))));
                }
            }
        }
        _ => {}
    }
    let decides = decides && matches!(expr, Expr::BinaryOp { op: And | Or, .. });
    inside(expr, |inner| ask(inner, decides, scope, ctx, asked));
}

/// The places of the columns that `expr` reads.
fn columns_in(expr: &Expr, scope: &Scope) -> impl Iterator<Item = usize> + use<> {
    let mut read = vec![false; scope.columns().count()];
    mark(expr, scope, &mut read);
    (0..read.len()).filter(move |at| read[*at])
}

/// Notes how `select` reads each WITH name of its FROM, for [`excluded_states`].
fn note_readings(select: &SelectPlan, given: &Given) -> Result<()> {
    let mut declared = given.gateway.policy().tables().into_iter();
    if declared.all(|table| table.rules.exclude_vector_states.is_empty()) {
        return Ok(());
    }
    for (qualifier, name) in tables(select) {
        let Some(named) = Named::find(given, name) else {
            continue;
        };
        // Each SELECT of a UNION gives the columns of the whole.
        let arms = named.plan.union.iter().map(|(_, arm)| arm);
        for plan in arms.chain([named.plan]) {
            let of = (std::ptr::from_ref(plan).addr(), name.as_str());
            let reading = ItemReading::new(select, (qualifier, &named.columns), of, given)?;
            let mut readings = given.ctx.kept.readings.borrow_mut();
            if !readings.contains(&reading) {
                readings.push(reading);
            }
        }
    }
    Ok(())
}

/// The state column of `table`, and the states whose rows `select`, which calls the table `name`,
/// leaves out by what it and the statements around it ask of the table's columns.
pub(super) fn excluded_states(
    table: &Table,
    name: &str,
    select: &SelectPlan,
    given: &Given,
) -> Result<Option<(usize, Vec<String>)>> {
    let (twice, asked) = asked_of([table], (name, &table.meta.columns), select, given)?;
    states_a_search_leaves_out(table, (&twice, asked.into_iter()))
}

/// What each reading of the rows of one item of a FROM asks of its columns, alike ones once, each
/// column by its place: what `select`, which calls the item `name`, asks, and what is asked around
/// `select` of a column that comes from them. Before it, the last WITH name on the way to them
/// that is read more than once. Nothing when none of `tables`, which the rows come from, declares
/// states that searches leave out.
pub(super) fn asked_of<'t>(
    tables: impl IntoIterator<Item = &'t Table>,
    (name, columns): (&str, &[ColumnDef]),
    select: &SelectPlan,
    given: &Given,
) -> Result<(String, Vec<AskedOf>)> {
    let mut declared = tables.into_iter();
    if declared.all(|table| table.rules.exclude_vector_states.is_empty()) {
        return Ok(Default::default());
    }
    let own = ItemReading::new(select, (name, columns), (0, ""), given)?;
    let readings = given.ctx.kept.readings.borrow();
    // What is asked of the rows of each SELECT, alike ones once, and the last name on the way to
    // it that is read more than once. A name is read by what is bound, and noted, after it.
    let mut around = BTreeMap::<usize, (&str, Vec<Vec<_>>)>::new();
    for reading in readings.iter().rev().chain([&own]) {
        let theirs = around.get(&reading.by).cloned();
        let (twice, theirs) = theirs.unwrap_or(("", vec![Vec::new()]));
        let known = around.entry(reading.of).or_insert((twice, Vec::new()));
        if !known.1.is_empty() {
            known.0 = &reading.name;
        }
        for asked in theirs.iter().map(|theirs| reading.within(theirs)) {
            if !known.1.contains(&asked) {
                known.1.push(asked);
            }
        }
    }
    let (twice, asked) = around.remove(&0).unwrap_or_default();
    Ok((twice.to_owned(), asked))
}

/// The state column of `table`, and the states whose rows are left out by what is `asked` of its
/// columns, as [`asked_of`] tells it: when one is searched, those declared `EXCLUDE VECTOR` that are
/// not named. Refused when the readings of a WITH name, whose rows are read once, do not all leave
/// out the same.
pub(super) fn states_a_search_leaves_out(
    table: &Table,
    (twice, asked): (&str, impl Iterator<Item = AskedOf>),
) -> Result<Option<(usize, Vec<String>)>> {
    let declared = &table.rules.exclude_vector_states;
    let Some(machine) = &table.meta.state_machine else {
        return Ok(None);
    };
    let state = table.column(&machine.column)?;
    let left_out = asked.map(|asked: AskedOf| {
        let named = |one: &String| {
            asked.contains(&(state, Asked::AnyState))
                || asked.contains(&(state, Asked::State(Value::Text(one.clone()))))
        };
        let searched = asked.iter().any(|(_, asked)| *asked == Asked::Searched);
        let states = declared.iter().filter(|one| searched && !named(one));
        states.cloned().collect::<Vec<_>>()
    });
    let mut left_out: Vec<_> = left_out.collect();
    left_out.dedup();
    if left_out.len() > 1 {
        return Err(Error::StatesExcludedFromSearch {
            table: excerpt(&table.name),
            name: excerpt(twice),
        });
    }
    let states = left_out.pop().filter(|states| !states.is_empty());
    Ok(states.map(|states| (state, states)))
}

impl<'a> Named<'a> {
    /// The WITH name a FROM item names, if it is one.
    pub(super) fn find(given: &Given<'a>, name: &str) -> Option<&'a Named<'a>> {
        let mut next = given.named;
        while let Some(named) = next {
            if named.name == name {
                return Some(named);
            }
            next = named.before;
        }
        None
    }

    /// Hands on the rows of the name: the kept rows, each copied and asked for again, or the
    /// rows of its SELECT as they are read, `depth` statements deep, with the names written
    /// before it in reach and `bound`, the WHERE of the statement that reads nothing but this name.
    pub(super) fn rows(
        &self,
        given: &Given<'_>,
        bound: Option<&Expr>,
        depth: usize,
        lease: &mut Lease,
        each: &mut Each<'_>,
    ) -> Result<()> {
        let Some(kept) = &self.kept else {
            let given = Given {
                named: self.before,
                bound,
                ..*given
            };
            let whole = Whole {
                select: self.plan,
                given: &given,
                depth,
            };
            return whole.rows(lease, each);
        };
        kept.scan(0, lease, &mut |row, bytes, lease| {
            lease.grow(bytes)?;
            each(row.clone(), bytes, lease)
        })
    }
}

/// Puts `select` together from its WITH name at `at` on and hands it to `then`: each name in
/// written order, the SELECTs of its UNION, the values of its subqueries and its own source
/// over them; what names and values hold goes back when `then` is done. `depth` statements and
/// joins hold it; one more for it and each of its joins past the limit of nesting is refused.
fn frame<R>(
    select: &SelectPlan,
    at: usize,
    depth: usize,
    given: &Given<'_>,
    pass: &mut Pass<'_>,
    keys: Option<&mut union::Agreement>,
    then: &mut Then<'_, R>,
) -> Result<R> {
    let depth = depth + 1;
    if depth + select.joins.len() > MAX_EXPR_NESTING {
        return Err(depth_error(depth + select.joins.len()));
    }
    // The bound is for this SELECT alone, never for one inside it.
    let bound = given.bound;
    let given = &Given {
        bound: None,
        ..*given
    };
    let start = pass.lease.bytes();
    if let Some((name, plan)) = select.with.get(at) {
        let noted = given.ctx.kept.readings.borrow().len();
        let mut columns = Whole {
            select: plan,
            given,
            depth,
        }
        .bound(None)?;
        let times = times_read(select, at);
        if times == 0 {
            // How a name that nothing reads reads another asks nothing of it.
            given.ctx.kept.readings.borrow_mut().truncate(noted);
        }
        if plan.column_aliases.len() > columns.len() {
            return Err(Error::TooManyColumnAliases);
        }
        for (column, alias) in columns.iter_mut().zip(&plan.column_aliases) {
            column.name = alias.clone();
        }
        let mut named = Named {
            name,
            plan,
            columns,
            kept: None,
            before: given.named,
        };
        // A name the rest of the statement reads once is read in place; read more, its rows
        // are read once and kept.
        if pass.run && times > 1 {
            let mut rows = Rows::new(pass.lease, given.ctx.disk, (&[], "with"));
            let done = frame(plan, 0, depth, given, pass, None, &mut |_, source, pass| {
                source.rows(pass.lease, &mut |row, bytes, lease| {
                    rows.push(lease, row, bytes).map(|()| true)
                })
            });
            rows.prefer_disk_refusal(done)?;
            named.kept = Some(rows.finished()?);
        }
        let given = Given {
            named: Some(&named),
            bound,
            ..*given
        };
        let taken = pass.lease.bytes() - start;
        let framed = frame(select, at + 1, depth, &given, pass, keys, then);
        pass.lease.shrink(taken);
        return framed;
    }
    if !select.union.is_empty() {
        return union::after(select, depth, given, pass, then);
    }
    if !pass.run {
        note_readings(select, given)?;
    }
    let around = given.ctx.outer.iter().copied();
    let outer: Vec<_> = tables(select)
        .map(|(qualifier, _)| qualifier)
        .chain(around)
        .collect();
    let values = values(&subqueries(select), &outer, depth, given, pass, false)?;
    let taken = pass.lease.bytes() - start;
    let given = Given {
        ctx: given.ctx.over(&values),
        ..*given
    };
    let mut filter_lease = given.quota.lease(0, "query")?;
    let mut graph_columns = Vec::new();
    let mut firsts = match bound {
        Some(bound) => join::firsts(select, bound, &given)?,
        None => None,
    };
    let first = match &mut firsts {
        Some(firsts) => join::first(firsts, &given, pass.run)?,
        None => None,
    };
    let mut held = match first {
        Some(_) => None,
        None => join::held(select, &given)?,
    };
    let from = match (first, &mut held) {
        (Some(first), _) => Some(first),
        (None, Some(held)) => Some(join::from(select, &given, held, depth)?),
        (None, None) => None,
    };
    let (columns, source) = select::prepare_single(
        select,
        &given,
        &mut graph_columns,
        &mut filter_lease,
        from,
        pass.run,
        keys,
    )?;
    let framed = then(&columns, &*source, pass);
    drop(source);
    drop(values);
    pass.lease.shrink(taken);
    framed
}

/// Only the projection determines the type. A refusal in a WHERE or in an
/// argument to a typed expression leaves the projected type intact.
fn raises_instead(query: &Select) -> bool {
    let [column] = query.columns.as_slice() else {
        return false;
    };
    query.union.is_empty()
        && match &column.expr {
            Expr::Raise { .. } => true,
            Expr::Subquery(inner) => raises_instead(inner),
            _ => false,
        }
}

/// Works out each SELECT of `found`, written inside statements whose relations FROM names
/// `outer`, `depth` statements deep: its values, under the place its text begins.
pub(super) fn values(
    found: &[(&Select, Purpose)],
    outer: &[&String],
    depth: usize,
    given: &Given<'_>,
    pass: &mut Pass<'_>,
    capped: bool,
) -> Result<Values> {
    let mut values = Vec::new();
    for &(query, purpose) in found {
        let one = std::cell::Cell::new(None);
        let mut column_type = None;
        let single = &mut |columns: &[ColumnDef], source: &dyn Source, pass: &mut Pass<'_>| {
            let [column] = columns else {
                return Err(Error::SubqueryColumnCount);
            };
            // A scalar RAISE never returns a value. Do not adopt the TEXT default
            // required by a relation's ColumnDef, even through another scalar SELECT.
            column_type = (!raises_instead(query)).then_some(column.column_type);
            let mut found = List::Memory(Vec::new());
            let mut disk = (
                given.ctx.disk.filter(|_| purpose == Purpose::Membership),
                None,
            );
            let mut capped = capped;
            if pass.run {
                // What the row holds stays held for its value.
                let rows = &mut |mut row: Vec<Value>, bytes, lease: &mut Lease| {
                    if purpose == Purpose::Scalar && !found.small().is_empty() {
                        return Err(Error::SubqueryRowCount);
                    }
                    let value = row.swap_remove(0);
                    lease.shrink(bytes - heap_bytes(&value));
                    found.push(
                        value,
                        (&mut disk, one.get() == Some(true), &mut capped),
                        lease,
                    )?;
                    Ok(true)
                };
                let done = source.rows(pass.lease, rows);
                super::spill::prefer_disk_refusal(done, disk.1)?;
                found.finish()?;
            }
            Ok(found)
        };
        let mut given = Given { ..*given };
        given.ctx.outer = outer;
        given.ctx.membership = (purpose == Purpose::Membership && given.ctx.disk.is_some())
            .then_some((query.at.0, &one));
        let result = {
            // Keep earlier charges in view of the early spill threshold. On failure,
            // return just those charges and drop the rest with the partial list.
            let before = pass.lease.bytes();
            let mut held = pass.lease.split(before);
            let mut inner = Pass {
                lease: &mut held,
                run: pass.run,
            };
            let result = frame(query, 0, depth, &given, &mut inner, None, single);
            let kept = if result.is_ok() { held.bytes() } else { before };
            held.give(pass.lease, kept);
            result
        };
        let found = match result {
            Ok(found) => SubqueryResult::Values(found),
            Err(Error::Raised { message }) => SubqueryResult::Raised { message },
            Err(refused) => return Err(refused),
        };
        pass.lease.reserve(&mut values)?;
        values.push(Subquery {
            at: query.at.0,
            column_type,
            result: found,
        });
    }
    Ok(values)
}

/// What a write reads the SELECTs inside its statement with.
#[derive(Clone, Copy)]
pub(crate) struct Writing<'a> {
    pub params: &'a HashMap<String, Value>,
    pub gateway: Gateway<'a>,
    pub quota: &'a Quota,
    pub kept: &'a Kept,
    pub now: i64,
}

impl Writing<'_> {
    /// The values of the SELECTs inside the INSERT, UPDATE or DELETE `plan` that these are
    /// given for, as `run` would read them from `read`, each read once before the write changes a row
    /// and held in `held`.
    pub(crate) fn written(self, plan: &Plan, read: &dyn Read, held: &mut Lease) -> Result<Values> {
        let mut ctx = EvalContext::new(self.params, self.now, self.kept, self.gateway.breaker());
        let room = StatementSpill::of(Kind::Write, read.committed());
        ctx.disk = Some(&room);
        let given = Given {
            params: self.params,
            gateway: self.gateway,
            read,
            quota: self.quota,
            ctx,
            named: None,
            bound: None,
        };
        written(plan, &given, held)
    }
}

/// The values of the SELECTs inside the INSERT, UPDATE or DELETE `plan`, each worked out once
/// before the write changes a row (when it is explained, bound and no row read); then every
/// expression of it bound, those of VALUES with no column in reach.
pub(super) fn written(plan: &Plan, given: &Given, held: &mut Lease) -> Result<Values> {
    let Some((name, exprs)) = plan.written() else {
        return Ok(Vec::new());
    };
    // A reader the written table refuses is refused before any SELECT of the statement.
    let table = given.gateway.policy().require_table(name)?;
    let mut filter_lease = given
        .quota
        .lease(table.heap + 32 * table.meta.columns.len() as u64, "query")?;
    Visible::new(table, given.gateway, &mut filter_lease)?;
    let mut selects = Vec::new();
    exprs.iter().for_each(|expr| gather(expr, &mut selects));
    let mut pass = Pass {
        lease: held,
        run: false,
    };
    // All of them are bound before a row is read, as those of a SELECT are.
    let mut found = values(&selects, &[name], 0, given, &mut pass, true)?;
    if given.ctx.said.is_none() {
        pass.run = true;
        found = values(&selects, &[name], 0, given, &mut pass, true)?;
    }
    let plain = match plan {
        Plan::Insert(insert) => insert.values.iter().map(Vec::len).sum(),
        _ => 0,
    };
    let (none, scope) = (Scope::of(name, &[]), crate::query::scope(table));
    let ctx = given.ctx.over(&found);
    let bindings = (&ctx).into();
    for (at, expr) in exprs.into_iter().enumerate() {
        bind(expr, if at < plain { &none } else { &scope }, bindings)?;
    }
    Ok(found)
}

/// Consumer-data tables read by a statement; visibility filters remain internal.
pub(crate) fn tables_read(
    plan: &Plan,
    catalog: Option<&Catalog>,
    allowed: Option<&BTreeSet<String>>,
) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    match plan {
        Plan::Select(select) => {
            select_tables(select, &BTreeSet::new(), catalog, allowed, &mut found)
        }
        Plan::Explain(inner) => return tables_read(inner, catalog, allowed),
        Plan::ShowReport(crate::sql::ast::Show {
            report: crate::sql::ast::Report::VectorPartitions,
            column: Some((table, _)),
            ..
        }) => {
            found.insert(table.clone());
        }
        _ => {
            let (table, exprs) = match plan {
                Plan::ShowReport(show) => (None, Some(show.filter.iter().collect())),
                _ => plan.written().unzip(),
            };
            found.extend(table.cloned());
            let mut inner = Vec::new();
            for expr in exprs.into_iter().flatten() {
                gather(expr, &mut inner);
            }
            for (select, _) in inner {
                select_tables(select, &BTreeSet::new(), catalog, allowed, &mut found);
            }
        }
    }
    if let Some(catalog) = catalog {
        for name in found
            .iter()
            .filter(|name| allowed.is_none_or(|names| names.contains(*name)))
        {
            catalog.require_table(name)?;
        }
    }
    Ok(found)
}

fn select_tables(
    select: &SelectPlan,
    scope: &BTreeSet<String>,
    catalog: Option<&Catalog>,
    allowed: Option<&BTreeSet<String>>,
    found: &mut BTreeSet<String>,
) {
    let mut scope = scope.clone();
    for (name, inner) in &select.with {
        select_tables(inner, &scope, catalog, allowed, found);
        scope.insert(name.clone());
    }
    for item in select
        .from
        .iter()
        .chain(select.joins.iter().map(|join| &join.item))
    {
        match item {
            FromItem::Table { name, .. } if !scope.contains(name) => {
                found.insert(name.clone());
            }
            FromItem::Graph(pattern) => {
                found.insert(pattern.edge_table.clone());
                // A node's column COLUMNS names is read from each table that can carry the node.
                let named = (pattern.columns.iter()).filter_map(|column| match &column.expr {
                    Expr::Column(c) if c.table.is_some() && c.column != "id" => Some(&c.column),
                    _ => None,
                });
                let tables = catalog.into_iter().flat_map(Catalog::tables);
                let carry = tables.filter(|t| allowed.is_none_or(|names| names.contains(&t.name)));
                let carry = carry.filter(|t| super::graph::node_id(t).is_some_and(|id| id.1));
                let carry = carry.filter(|t| named.clone().any(|name| t.column(name).is_ok()));
                found.extend(carry.map(|t| t.name.clone()));
            }
            _ => {}
        }
    }
    if let Some(key) = &select.use_rank
        && let Ok((name, column, _)) = find_vector_search(select)
        && !scope.contains(name)
        && allowed.is_none_or(|names| names.contains(name))
        && let Some(table) = catalog.and_then(|catalog| catalog.table(name))
        && let Ok(at) = table.column(&column.column)
        && let Some(rank) = table
            .rules
            .rank_policies
            .iter()
            .find(|rank| rank.column == at && rank.policy.sort_key == *key)
    {
        found.insert(rank.policy.table.clone());
    }
    let arms = select.union.iter().map(|(_, inner)| inner);
    let expressions = subqueries(select);
    for inner in arms.chain(expressions.into_iter().map(|(inner, _)| inner)) {
        select_tables(inner, &scope, catalog, allowed, found);
    }
}

/// The SELECTs written inside the expressions of `select` itself, each once, with whether it
/// stands for one value or the list after IN. An ORDER BY alias can copy an occurrence.
fn subqueries(select: &SelectPlan) -> Vec<(&Select, Purpose)> {
    let mut found = Vec::new();
    for SelectExpression { expr, in_graph } in expressions(select) {
        let held = found.len();
        gather(expr, &mut found);
        if in_graph {
            for (_, purpose) in &mut found[held..] {
                if *purpose == Purpose::Membership {
                    *purpose = Purpose::Held;
                }
            }
        }
    }
    let mut seen = BTreeSet::new();
    found.retain(|&(query, _)| seen.insert(query.at.0));
    found
}

pub(super) struct SelectExpression<'a> {
    pub(super) expr: &'a Expr,
    pub(super) in_graph: bool,
}

/// Each expression of this SELECT and whether it belongs to a graph pattern.
pub(super) fn expressions(select: &SelectPlan) -> impl Iterator<Item = SelectExpression<'_>> {
    let columns = select.columns.iter().map(|c| &c.expr);
    let joins = select.joins.iter().filter_map(|j| j.on.as_ref());
    let order = select.order_by.iter().map(|k| &k.expr);
    let rest = select
        .filter
        .iter()
        .chain(&select.group_by)
        .chain(&select.having);
    columns
        .chain(joins)
        .chain(rest)
        .chain(order)
        .map(|expr| SelectExpression {
            expr,
            in_graph: false,
        })
        .chain(graph_expressions(select).map(|expr| SelectExpression {
            expr,
            in_graph: true,
        }))
}

/// Visits expression parameters in a function statement, including nested
/// SELECTs. LIMIT and OFFSET are counts with their own binding rules.
pub(super) fn parameters(plan: &mut Plan, visit: &dyn Fn(&mut String)) {
    fn expression(expr: &mut Expr, visit: &dyn Fn(&mut String)) {
        match expr {
            Expr::Parameter(name) => visit(name),
            Expr::Subquery(query) | Expr::InSubquery { query, .. } => select(query, visit),
            _ => {}
        }
        crate::sql::inside_mut(expr, |inner| expression(inner, visit));
    }

    fn select(query: &mut Select, visit: &dyn Fn(&mut String)) {
        for (_, inner) in &mut query.with {
            select(inner, visit);
        }
        for (_, inner) in &mut query.union {
            select(inner, visit);
        }
        let joined = query.joins.iter_mut().map(|join| &mut join.item);
        for item in query.from.iter_mut().chain(joined) {
            if let FromItem::Graph(graph) = item {
                let columns = graph.columns.iter_mut().map(|c| &mut c.expr);
                for expr in columns.chain(&mut graph.filter) {
                    expression(expr, visit);
                }
            }
        }
        let columns = query.columns.iter_mut().map(|c| &mut c.expr);
        let joins = query.joins.iter_mut().filter_map(|join| join.on.as_mut());
        let order = query.order_by.iter_mut().map(|key| &mut key.expr);
        let rest = query
            .filter
            .iter_mut()
            .chain(&mut query.group_by)
            .chain(&mut query.having);
        for expr in columns.chain(joins).chain(rest).chain(order) {
            expression(expr, visit);
        }
    }

    let apply = |expr: &mut Expr| expression(expr, visit);
    match plan {
        Plan::Select(query) => select(query, visit),
        Plan::Insert(insert) => {
            insert.values.iter_mut().flatten().for_each(apply);
            if let Some(OnConflict::DoUpdate { assignments, .. }) = &mut insert.on_conflict {
                for (_, value) in assignments {
                    apply(value);
                }
            }
        }
        Plan::Update(update) => {
            for (_, value) in &mut update.assignments {
                apply(value);
            }
            update.where_clause.iter_mut().for_each(apply);
        }
        Plan::Delete(delete) => delete.where_clause.iter_mut().for_each(apply),
        _ => {}
    }
}

/// Adds the SELECTs written in `expr`, at any depth, to `found`.
pub(super) fn gather<'s>(expr: &'s Expr, found: &mut Vec<(&'s Select, Purpose)>) {
    match expr {
        Expr::Subquery(query) => found.push((query, Purpose::Scalar)),
        Expr::InSubquery { query, .. } => found.push((query, Purpose::Membership)),
        _ => {}
    }
    inside(expr, |inner| gather(inner, found));
}

/// How often the rest of `select` reads its WITH name at `at`. What a name that nothing reads would
/// read does not count.
fn times_read(select: &SelectPlan, at: usize) -> usize {
    let (mut read, mut times) = (Vec::<&_>::new(), 0);
    for (name, plan) in select.with.iter().skip(at).rev() {
        let inner = read.iter().map(|plan| reads(plan, 0, name)).sum::<usize>();
        times = inner + reads(select, select.with.len(), name);
        read.extend((times > 0).then_some(plan));
    }
    times
}

/// How many FROM items and joins name `name` in the WITH SELECTs of `select` from `from` on, in
/// `select` itself, and in the SELECTs of its UNION and inside its expressions, at any depth.
fn reads(select: &SelectPlan, from: usize, name: &str) -> usize {
    let own = tables(select).filter(|(_, read)| *read == name);
    let with = select.with.iter().skip(from).map(|(_, select)| select);
    let inner = with.chain(select.union.iter().map(|(_, select)| select));
    let expressions = subqueries(select);
    let inner = inner.chain(expressions.into_iter().map(|(select, _)| select));
    own.count() + inner.map(|select| reads(select, 0, name)).sum::<usize>()
}

/// The tables and WITH names of FROM and its joins, in written order: what each is called in the
/// SELECT, and its own name.
fn tables(select: &SelectPlan) -> impl Iterator<Item = (&String, &String)> {
    let joined = select.joins.iter().map(|join| &join.item);
    let items = select.from.iter().chain(joined);
    items.filter_map(|item| match item {
        FromItem::Table { name, alias } => Some((alias.as_ref().unwrap_or(name), name)),
        FromItem::Graph(_) => None,
    })
}

/// The columns a SELECT gives a statement that reads it, for the select list `list` over
/// `scope`: each one's name, and its type, which is TEXT for a value whose type no row is
/// needed to know only because it is NULL.
pub(super) fn columns(
    scope: &Scope,
    list: Option<&[ProjectColumn]>,
    ctx: &super::EvalContext,
) -> Result<Vec<ColumnDef>> {
    let Some(list) = list else {
        return Ok(scope.columns().cloned().collect());
    };
    let names = select::names(scope, Some(list));
    let typed = names.into_iter().zip(list).map(|(name, column)| {
        // An aggregate is typed by what it answers: binding, which has passed, knows none.
        let mut expr = column.expr.clone();
        aggregate::typed(&mut expr);
        let column_type = kind(&expr, scope, ctx.into()).ok().flatten();
        Ok(ColumnDef {
            name,
            column_type: column_type.unwrap_or(ColumnType::Text),
            nullable: true,
            primary_key: false,
            unique: false,
            default: None,
            word_search: scope.word_search(&expr),
        })
    });
    typed.collect()
}
