//! The shape of a statement: the row sources that answer one SELECT, each above the one below.
//! At the bottom is what FROM names; above it the rows are aggregated, or sorted unless they
//! arrive in order and the select list worked out, rows that are the same are given once for
//! DISTINCT, and OFFSET and LIMIT leave rows out and stop the read. Every stage takes a source
//! of rows and the scope of its columns, never a table.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use super::aggregate::{Grouped, Groups, spelled};
use super::explain::explain;
use super::expression::{EvalContext, Kept, Scope, eval, most_bytes, numbers, reads, unbound};
use super::graph::Graph;
use super::result::{columns_bytes, row_bytes, row_overhead};
use super::row_visibility::{Gateway, Visible};
use super::show::show;
use super::sort::{Key, Sort, infallible, infallible_predicate, on_disk, proven};
use super::spill::Keyed;
use super::table::{self, Path};
use super::vector_search::{self, Search};
use super::window::{Numbered, Window};
use super::{QueryResult, Reports, join, maintained_count, subquery, union};
use crate::memory::{Lease, Quota};
use crate::schema::Table;
use crate::sql::plan::{FromItem, ProjectColumn, SelectPlan, SortKey};
use crate::sql::{Expr, Plan, find_asked_vector, find_vector_search, holds, only_in_a_search};
use crate::store::{Read, Working};
use crate::types::{
    ColumnDef, ColumnType, Error, Result, Value, VectorIndexRef, excerpt, heap_bytes,
};
use crate::user_texts::NotASearch;

/// Answers one planned SELECT from one store, for the reader of `gateway`.
///
/// The statement is answered by the row sources `prepare` puts one above the other. At
/// the bottom is what FROM names: the table source, which picks an index when the filter can
/// use one and scans otherwise, hands on only the rows that reader may see, and loads a value kept
/// beside its row only when a selected or filtered column needs it. Above it the rows are
/// aggregated, or sorted when the path does not give the order and the select list worked
/// out; then DISTINCT, OFFSET and LIMIT. A `COUNT(*)` is answered with no row read when a kept
/// number or the entries of one index range give it. The result, and whatever a source keeps
/// on the way to it, grows through leases on `quota` and refuses with
/// `MemoryLimitExceeded` before it grows.
///
/// A similarity search, `ORDER BY column <=> vector LIMIT k`, is the table source of its
/// statement: the vector part finds the nearest of the rows this part lets it see.
pub(crate) fn run(
    plan: &Plan,
    params: &HashMap<String, Value>,
    gateway: Gateway<'_>,
    read: &dyn Read,
    quota: &Quota,
    reports: &Reports<'_>,
    (now, (parsing, parse_bytes)): (i64, (u64, u64)),
) -> Result<QueryResult> {
    read.valid()?;
    quota.reset_peak(parsing);
    if let (Plan::ResetStatements, Some(statements)) = (plan, reports.statements) {
        statements.reset();
        return Ok(QueryResult::affected(0));
    }
    if let Some(shown) = show(
        plan,
        gateway,
        read,
        (reports, true),
        (quota, parsing),
        (params, now),
    )? {
        return Ok(shown);
    }
    if let Plan::Explain(plan) = plan {
        let lines = explain(plan, params, gateway, read, quota, (now, parse_bytes))?;
        let mut held = quota.lease(0, "materialize_answer")?;
        let mut rows = Vec::new();
        for line in lines.lines() {
            let row = vec![Value::Text(line.to_owned())];
            let bytes = row_bytes(&row);
            held.grow(bytes)?;
            gateway.count_result_row(bytes)?;
            held.room(&mut rows, usize::MAX)?;
            rows.push(row);
        }
        return Ok(QueryResult::answer(
            vec!["QUERY PLAN".to_owned()],
            rows,
            held,
        ));
    }
    let Plan::Select(select) = plan else {
        return Err(Error::StatementGivesNoRows);
    };
    let kept = Kept::new(quota.peak_lease("expression evaluation")?);
    let room = Working::new(read.committed());
    let mut ctx = EvalContext::new(params, now, &kept);
    ctx.disk = Some(&room);
    let given = Given {
        params,
        gateway,
        read,
        quota,
        ctx,
        named: None,
        bound: None,
    };
    // What the reader's filter holds is given back with the statement.
    let mut filter_lease = quota.lease(0, "query")?;
    let mut graph_columns = Vec::new();
    let (columns, source) = prepare(select, &given, &mut graph_columns, &mut filter_lease)?;
    let result = collect(columns, &*source, quota, gateway)?;
    gateway.breaker().last_look()?;
    Ok(result)
}

fn collect(
    columns: Vec<String>,
    source: &dyn Source,
    quota: &Quota,
    gateway: Gateway<'_>,
) -> Result<QueryResult> {
    let bytes = columns_bytes(columns.capacity(), columns.iter().map(String::capacity));
    let mut held = quota.lease(bytes, "materialize_answer")?;
    let mut rows = Vec::new();
    source.rows(&mut held, &mut |row, bytes, held| {
        gateway.count_result_row(bytes)?;
        held.room(&mut rows, usize::MAX)?;
        rows.push(row);
        Ok(true)
    })?;
    Ok(QueryResult::answer(columns, rows, held))
}

/// What takes the rows of a source: one row, and the bytes of the statement's lease the
/// row holds, which are the taker's from then on to pass on or give back. Answers false when
/// it wants no more rows.
pub(super) type Each<'e> = To<'e, Vec<Value>>;
pub(super) type To<'e, E> = dyn FnMut(E, u64, &mut Lease) -> Result<bool> + 'e;

/// Something that gives rows, one at a time and in its own order. What its columns are is
/// the `Scope` that is made with it and handed to every stage that reads its rows.
pub(super) trait Source {
    /// Hands `each` every row until it answers false. What the source keeps on the way is
    /// asked of `lease` before it is kept.
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()>;
    fn streaming(&self) -> bool {
        false
    }
    fn page(&self, _walk: &Walk, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.rows(lease, each)
    }
}

/// The state carried through the existing table, cut and projection stages.
#[derive(Default)]
pub(super) struct Walk {
    pub(super) after: RefCell<Option<table::Place>>,
    /// The rows of a run the last page stopped inside, in their order and still charged, and
    /// how many of them were handed on.
    pub(super) run: RefCell<Option<(super::spill::Rows<'static>, usize)>>,
    /// The last row a walk in order handed on, as a debug build checks the next against it.
    pub(super) last: RefCell<Option<Vec<Value>>>,
    pub(super) offset: Cell<usize>,
    pub(super) left: Cell<usize>,
    pub(super) more: Cell<bool>,
}

/// What one statement is answered with, the same for every source of it.
pub(super) struct Given<'a> {
    pub(super) params: &'a HashMap<String, Value>,
    pub(super) gateway: Gateway<'a>,
    pub(super) read: &'a dyn Read,
    /// What a source asks for the memory of a reader's filter it makes for itself.
    pub(super) quota: &'a Quota,
    /// What every expression of the statement is worked out with beside its row.
    pub(super) ctx: EvalContext<'a>,
    /// The last WITH name in reach, which leads to the ones before it.
    pub(super) named: Option<&'a subquery::Named<'a>>,
    /// For the SELECT of a WITH name read in place: the WHERE of the statement that reads it,
    /// which says how much of each partition of a window it asks for.
    pub(super) bound: Option<&'a Expr>,
}

/// One SELECT ready to give its rows: what its columns are called, and the source of them.
/// A statement that reads more than one table of its own is bound here and put together
/// when its rows are asked for.
pub(super) fn prepare<'a>(
    select: &'a SelectPlan,
    given: &'a Given<'a>,
    graph_columns: &'a mut Vec<ColumnDef>,
    filter_lease: &'a mut Lease,
) -> Result<(Vec<String>, Box<dyn Source + 'a>)> {
    let (columns, source) = match subquery::Whole::of(select, given) {
        Some(whole) => (whole.bound(None)?, Box::new(whole) as Box<dyn Source + 'a>),
        None => prepare_single(select, given, graph_columns, filter_lease, None, true, None)?,
    };
    Ok((
        columns.into_iter().map(|column| column.name).collect(),
        source,
    ))
}

/// The SELECT itself, without its WITH names, the SELECTs a UNION puts after it and the
/// values of its subqueries: its columns, and the source of its rows over `from`, or over
/// the one table FROM names when `from` is `None`.
///
/// A form whose source is not built in this version is refused here by its name, before any
/// table is looked up; then every name is bound against the scope of what FROM names, so no
/// refusal depends on the rows. `filter_lease` accounts for the reader's filter of the table
/// or the output column definitions of a graph query.
pub(super) fn prepare_single<'a>(
    select: &'a SelectPlan,
    given: &'a Given<'a>,
    graph_columns: &'a mut Vec<ColumnDef>,
    filter_lease: &'a mut Lease,
    from: Option<join::From<'a>>,
    run: bool,
    keys: Option<&mut union::Agreement>,
) -> Result<(Vec<ColumnDef>, Box<dyn Source + 'a>)> {
    let table = match (select.from.as_slice(), &from) {
        ([], _) | (_, Some(_)) => None,
        ([FromItem::Table { name, alias }], None) => {
            let table = given.gateway.policy().require_table(name)?;
            filter_lease.grow(table.heap + 32 * table.meta.columns.len() as u64)?;
            Some((table, alias.as_ref().unwrap_or(name).as_str()))
        }
        ([FromItem::Graph(_)], None) => None,
        _ => return Err(Error::TableListNotSupported),
    };
    // A graph pattern is a source of its own, whose columns are what its COLUMNS gives.
    let (graph, mut scope) = match (select.from.as_slice(), &from, table) {
        (_, Some(from), _) => (None, from.scope.clone()),
        ([FromItem::Graph(pattern)], None, _) => {
            let (graph, scope) = Graph::new(pattern, given, filter_lease, graph_columns)?;
            (Some(graph), scope)
        }
        (_, None, Some((table, qualifier))) => (None, Scope::of(qualifier, &table.meta.columns)),
        (_, None, None) => (None, Scope::default()),
    };
    // A SELECT of the nearest rows names a VECTOR column of its table and a vector of its length,
    // or NULL, and under USE RANK a policy of that column: all settled before any row, whatever
    // the LIMIT.
    let asked = match (table, find_asked_vector(select)) {
        (Some((table, qualifier)), Ok((_, column, near))) => {
            let (at, _) = scope.find(column)?;
            let Some(vector) = table.vector(&column.column) else {
                let (table, column) = (table.name.clone(), column.column.clone());
                let index = VectorIndexRef { table, column };
                return Err(Error::UnknownVectorIndex { index });
            };
            let (index, expected) = (table.vector_ref(vector), table.dimension(vector).get());
            // Explained, a `$name` with no value as the vector, taken as NULL, or beside a key
            // column is left open: neither changes what the search says.
            let explained = given.ctx.said.is_some();
            if explained {
                let keys = vector_search::Scope::new(table, qualifier, vector, given);
                keys.keys(select.filter.as_ref())?;
                scope.open = keys.unbound.take();
            }
            let near = match near {
                Expr::Parameter(name) if explained && !given.params.contains_key(name) => {
                    scope.open.push(name.clone());
                    None
                }
                near => numbers(&*eval(near, &crate::query::scope(table), &[], &given.ctx)?)?
                    .map(Iterator::collect),
            };
            let actual = near.as_ref().map_or(expected, Vec::len);
            if actual != expected {
                return Err(Error::VectorIndexDimensionMismatch {
                    index,
                    expected,
                    actual,
                });
            }
            if let Some(position) = near.iter().flatten().position(|n| !n.is_finite()) {
                return Err(Error::InvalidVectorValue { index, position });
            }
            let mut declared = table.rules.rank_policies.iter();
            let rank = select.use_rank.as_ref().map(|sort_key| {
                let at = declared
                    .position(|ranked| ranked.column == at && ranked.policy.sort_key == *sort_key);
                at.ok_or_else(|| Error::RankPolicyNotFound {
                    index,
                    sort_key: excerpt(sort_key),
                })
            });
            // A reader the table its rank joins or this one refuses is refused, whatever follows.
            let rank = rank.transpose()?;
            let joined = rank.map(|at| &table.rules.rank_policies[at].policy.table);
            let joined = joined.and_then(|name| given.gateway.policy().table(name));
            for table in joined.into_iter().chain([table]) {
                let mut held = given.quota.lease(0, "query")?;
                Visible::new(table, given.gateway, &mut held)?;
            }
            Some((vector, at, near, rank))
        }
        _ => None,
    };
    let search = asked.filter(|_| find_vector_search(select).is_ok());
    let (params, ctx) = (given.params, &given.ctx);

    // Everything the statement names is looked up before a row is read.
    let width = scope.columns().count();
    let (mut filtered, mut wanted) = (vec![false; width], vec![false; width]);
    let filter = match &from {
        Some(from) => from.filter,
        None => select.filter.as_ref(),
    };
    if let Some(filter) = filter {
        reads(filter, &scope, ctx, &mut filtered)?;
    }
    let (limit, offset) = limits(select, params)?;
    let list = list(select);
    // A SELECT's values have one order on disk when every FROM item is a stored table and every
    // listed expression has a single proven storage type.
    let listed_exprs = list.map(|list| list.iter().map(|column| &column.expr));
    let keyed = |list| on_disk(list, &scope, ctx);
    let joined = select.joins.iter().map(|join| &join.item);
    let stored_item = |item: &FromItem| match item {
        FromItem::Table { name, .. } => subquery::Named::find(given, name).is_none(),
        FromItem::Graph(_) => false,
    };
    let stored_tables = select.from.iter().chain(joined).all(stored_item);
    let one_type = stored_tables && listed_exprs.clone().is_none_or(keyed);
    // Inside IN/NOT IN, DISTINCT and ORDER BY are skipped only for a single stored table (or a
    // constant SELECT with no FROM, at most one row) with no JOIN, GROUP BY, HAVING, or
    // LIMIT/OFFSET where the WHERE filter, projected column, and sort keys are all infallible and
    // every emitted value has one proven storage type. In that shape, no row can raise an error
    // and order/duplicates cannot change any observable answer.
    let safe_membership_shape = given
        .ctx
        .membership
        .is_some_and(|(at, _)| at == select.at.0)
        && one_type
        && select.joins.is_empty()
        && select.group_by.is_empty()
        && select.having.is_none()
        && select
            .filter
            .as_ref()
            .is_none_or(|f| infallible_predicate(f, &scope, ctx))
        && listed_exprs
            .clone()
            .is_none_or(|mut exprs| exprs.all(infallible))
        && select.order_by.iter().all(|key| infallible(&key.expr))
        && select.limit.is_none()
        && select.offset.is_none()
        && select.limit_name.is_none()
        && select.offset_name.is_none();
    let distinct = select.distinct && !safe_membership_shape;
    let stored = table.map(|(table, _)| table);
    let groups = Groups::of(select, &scope, stored, ctx, &mut wanted)?;
    let (mut window, mut carried) = (None, None);
    if groups.is_none() {
        window = Window::of(select)?;
        // A search's one sort key is the order its rows arrive in: no stage works it out. A
        // select item written as that key takes the true distance the search has for each row.
        let ordered = search.is_some() && select.order_by.len() == 1;
        let own = |column: &ProjectColumn| column.expr == select.order_by[0].expr;
        let unranked = list.filter(|_| ordered && select.use_rank.is_none());
        carried = unranked.and_then(|list| list.iter().position(own));
        let order = select.order_by.iter().map(|key| &key.expr);
        let order = order.skip(usize::from(ordered));
        let listed = list.unwrap_or_default().iter().enumerate();
        let listed = listed.filter(|(at, _)| Some(*at) != carried);
        for expr in order.chain(listed.map(|(_, column)| &column.expr)) {
            reads(expr, &scope, ctx, &mut wanted)?;
        }
    }
    if list.is_none() && groups.is_none() {
        wanted.fill(true);
    }
    // A SELECT DISTINCT sorts only by what it lists, as Postgres has it.
    let listed = list.unwrap_or_default().iter();
    let listed: Vec<_> = listed.map(|item| spelled(&item.expr, &scope)).collect();
    let unlisted = |key: &SortKey| match list {
        Some(_) => !listed.contains(&spelled(&key.expr, &scope)),
        None => !matches!(key.expr, Expr::Column(_)),
    };
    if select.distinct && select.order_by.iter().any(unlisted) {
        return Err(Error::DistinctOrderByNotSelected);
    }
    let columns = subquery::columns(&scope, list, ctx)?;
    if let Some(keys) = keys {
        let types = columns.iter().enumerate().map(|(at, column)| match list {
            _ if !stored_tables => None,
            Some(list) => proven(&list[at].expr, &scope, ctx),
            None => Some(match column.column_type {
                ColumnType::Integer => ColumnType::Real,
                of => of,
            }),
        });
        union::agree(keys, types)?;
    }
    // Planning refused every other part that no search has: here the name in FROM is one that a
    // WITH gave, whose rows have no index.
    if search.is_none()
        && let Some(clause) = only_in_a_search(select)
    {
        let because = NotASearch::From;
        return Err(Error::NotAVectorSearch { clause, because });
    }
    let order = select.order_by.iter().map(|key| &key.expr);
    let listed = list.unwrap_or_default().iter().map(|column| &column.expr);
    let mut written = order.chain(listed).chain(filter).chain(&select.having);
    if let (Some(Table { name, rules, .. }), None) = (stored, &search)
        && !rules.exclude_vector_states.is_empty()
        && written.any(|expr| holds(expr, |expr| matches!(expr, Expr::Distance { .. })))
    {
        return Err(Error::StatesExcludedFromSearch {
            table: excerpt(name),
        });
    }

    // A query may be answered by one kept count or by one count per group.
    let (mut counted, kept) = match (table, &groups) {
        (Some((table, _)), Some(groups)) if groups.counts_every_row() => {
            let reader = given.gateway.identity();
            let count = maintained_count::count_without_rows(
                table, &scope, filter, reader, ctx, given.read,
            )?;
            (count, None)
        }
        (Some((table, _)), Some(groups)) => (
            None,
            groups.kept(table, &scope, filter, given.gateway.identity(), ctx)?,
        ),
        _ => (None, None),
    };
    let cut = |input| -> Box<dyn Source + 'a> {
        Box::new(Cut {
            input,
            offset,
            limit,
        })
    };
    // Only the rows that can leave are kept, unless which rows leave is settled later.
    let most = match distinct {
        true => usize::MAX,
        false => limit.saturating_add(offset),
    };
    // An IN subquery's values are of one type when they would be one order on disk, as a
    // UNION's are when each of its SELECTs' are.
    if let Some((at, one)) = ctx.membership
        && at == select.at.0
    {
        one.set(Some(one.get() != Some(false) && one_type));
    }
    let disk = ctx.disk.filter(|_| distinct && one_type);
    let leave = |input: Box<dyn Source + 'a>| match distinct {
        true => cut(Box::new(Distinct { input, disk })),
        false => cut(input),
    };

    // What FROM names, and whether its rows arrive in the order asked for: the order of the
    // window when there is one, and none for rows that are grouped.
    let order = match groups {
        Some(_) => &[],
        None if safe_membership_shape => &[],
        None => select.order_by.as_slice(),
    };
    let reached = window.as_ref().map_or(order, Window::keys);
    let (mut rows, in_order): (Box<dyn Source + 'a>, bool) = match (table, search, graph, from) {
        (Some(_), ..) if counted.is_some() || kept.is_some() => (Box::new(One(Vec::new())), true),
        // The distance is the one sort key, or a rank orders the rows.
        (Some((table, qualifier)), Some((vector, at, near, rank)), ..) => {
            let search = Search {
                table,
                qualifier,
                vector,
                at,
                near,
                rank,
                select,
                filtered,
                wanted,
                most,
                given,
            };
            // Every search says itself. That of the SELECT explained does so in place of what the
            // statements inside it said, but for the searches and the sorts they make.
            if let (Some(said), Some(explained)) = (ctx.said, ctx.explained) {
                let mut inner = said.take();
                if matches!(explained, Plan::Select(top) if std::ptr::eq(top, select)) {
                    inner.retain(|line| line == "Sort" || line.starts_with("search: "));
                }
                inner.push(super::explain::searched(&search)?);
                said.replace(inner);
            }
            (Box::new(search), select.order_by.len() == 1)
        }
        (Some((table, qualifier)), None, ..) => {
            let visible = Visible::new(table, given.gateway, filter_lease)?;
            let rows = table::Source::new(filter, ctx, given.read, visible)
                .named(qualifier)
                .reading(filtered, &wanted);
            let path = rows.choose(reached, &[])?;
            rows.say(&[], reached, &[])?;
            // A count of every row for a whole-store reader, on a path that asks nothing of a
            // row, is the number of the path's keys or entries, read not at all under LIMIT 0.
            let every = groups.as_ref().is_some_and(Groups::counts_every_row) && limit > 0 && run;
            if every
                && given.gateway.identity().is_admin()
                && path.checks.as_ref().is_some_and(Vec::is_empty)
            {
                counted = Some(match ctx.said {
                    Some(_) => 0,
                    None => rows.counted(&path)?,
                });
            }
            let in_order = path.in_order;
            (Box::new(Rows { table: rows, path }), in_order)
        }
        // With no table: the matches of a pattern or the rows of a join or of a WITH name, in
        // no order, or the one row of no FROM, each through the statement's filter.
        (None, _, Some(graph), _) => (Box::new(graph), reached.is_empty()),
        (None, _, None, Some(from)) => (from.rows, reached.is_empty()),
        (None, _, None, None) => (Box::new(One(Vec::new())), true),
    };
    if let (None, Some(filter)) = (table, filter) {
        rows = Box::new(Filter {
            input: rows,
            scope: scope.clone(),
            filter,
            ctx,
        });
    }
    let say_sort = || ctx.say(|| "Sort".into());
    if let Some(groups) = groups {
        if !select.order_by.is_empty() {
            say_sort();
        }
        let grouped = Grouped {
            input: rows,
            scope,
            groups,
            ctx,
            read: given.read,
            breaker: given.gateway.breaker(),
            counted,
            kept,
            most,
        };
        return Ok((columns, leave(Box::new(grouped))));
    }
    if !in_order {
        say_sort();
    }
    if let Some(window) = window {
        if !select.order_by.is_empty() {
            say_sort();
        }
        let numbered = Numbered {
            input: rows,
            scope,
            window,
            ctx,
            in_order,
            most,
        };
        return Ok((columns, leave(Box::new(numbered))));
    }
    if !in_order {
        rows = Box::new(Sort {
            input: rows,
            scope: scope.clone(),
            order,
            ctx,
            most,
        });
    }
    let mut moved = moved(list, &scope);
    carried.into_iter().for_each(|at| moved[at] = Some(width));
    let listed = |input| -> Box<dyn Source + 'a> {
        Box::new(Project {
            input,
            scope,
            columns: list,
            moved,
            ctx,
        })
    };
    let rows = match distinct {
        true => cut(Box::new(Distinct {
            input: listed(rows),
            disk,
        })),
        false => listed(cut(rows)),
    };
    Ok((columns, rows))
}

/// The select list of a SELECT unless it is `*`, which is `None`.
pub(super) fn list(select: &SelectPlan) -> Option<&[ProjectColumn]> {
    let star = matches!(
        select.columns.as_slice(),
        [ProjectColumn { expr: Expr::Column(column), alias: None }]
            if column.table.is_none() && column.column == "*"
    );
    (!star).then_some(select.columns.as_slice())
}

/// What a result calls its columns: the names of the scope's columns for `SELECT *` (`None`),
/// otherwise each item's `AS` name, or without one the name the expression gives it.
pub(super) fn names(scope: &Scope, columns: Option<&[ProjectColumn]>) -> Vec<String> {
    let Some(columns) = columns else {
        return scope.columns().map(|column| column.name.clone()).collect();
    };
    columns.iter().map(ProjectColumn::name).collect()
}

/// How many rows LIMIT lets through and how many OFFSET leaves out first: the number written,
/// or the value bound to the `$name` written in its place, which is refused unless it is a
/// whole number that is not negative. No LIMIT is every row, and no OFFSET is none left out.
pub(super) fn limits(
    select: &SelectPlan,
    params: &HashMap<String, Value>,
) -> Result<(usize, usize)> {
    let count = |written: Option<u64>, name: &Option<String>, clause| {
        let count = match name {
            None => written,
            Some(name) => match params.get(name).ok_or_else(|| unbound(name))? {
                Value::Int64(count) if *count >= 0 => Some(*count as u64),
                _ => {
                    return Err(Error::CountParameterInvalid {
                        clause,
                        name: excerpt(name),
                    });
                }
            },
        };
        Ok(count.map(|count| usize::try_from(count).unwrap_or(usize::MAX)))
    };
    let limit = count(select.limit, &select.limit_name, "LIMIT")?;
    let offset = count(select.offset, &select.offset_name, "OFFSET")?;
    Ok((limit.unwrap_or(usize::MAX), offset.unwrap_or(0)))
}

/// Hands on the rows a source kept, each with the bytes it holds and the bytes that were held
/// beside it, which are given back. Once `each` answers false the rest give back theirs too.
pub(super) fn hand_on<E>(
    kept: impl Iterator<Item = (E, u64, u64)>,
    lease: &mut Lease,
    each: &mut To<'_, E>,
) -> Result<()> {
    let mut more = true;
    for (row, bytes, beside) in kept {
        lease.shrink(beside);
        match more {
            true => more = each(row, bytes, lease)?,
            false => lease.shrink(bytes),
        }
    }
    Ok(())
}

/// The rows of one table that a path reaches, in the path's order: those the reader may see
/// and the statement's filter passes. Holds the row it is handing on and nothing else.
pub(super) struct Rows<'a> {
    pub(super) table: table::Source<'a>,
    pub(super) path: Path,
}

impl Rows<'_> {
    /// In a debug build, checks that `row` comes no earlier in the order the path gives than
    /// the row `last` holds, and makes it `last`.
    fn checked(&self, last: &RefCell<Option<Vec<Value>>>, row: &[Value]) {
        if cfg!(debug_assertions) && !self.path.asked.is_empty() {
            let before = last.replace(Some(row.to_vec()));
            let after =
                |before: Vec<Value>| table::ordering(&self.path.asked, &before, row).is_le();
            assert!(
                before.is_none_or(after),
                "a walk in order handed on a row out of it"
            );
        }
    }
}

impl Source for Rows<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let last = RefCell::default();
        let each = |_, row: Vec<Value>, bytes, lease: &mut Lease| {
            self.checked(&last, &row);
            each(row, bytes, lease)
        };
        self.table.walk(&self.path, lease, each)
    }
    fn streaming(&self) -> bool {
        true
    }
    fn page(&self, walk: &Walk, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (mut after, mut run) = (walk.after.borrow_mut(), walk.run.take());
        walk.more.set(false);
        let give = &mut |(_, row, _, bytes): table::Held, held: &mut Lease| {
            self.checked(&walk.last, &row);
            let more = each(row, bytes, held)?;
            walk.more.set(!more);
            Ok(more)
        };
        // The rows of a run the last page stopped inside go first.
        let mut more = true;
        if let Some((rows, from)) = &mut run {
            rows.take(*from, lease, &mut |row, bytes, lease| {
                *from += 1;
                let row = (crate::store::Key::from_bytes(&[]), std::mem::take(row));
                more = give((row.0, row.1, Vec::new(), bytes), lease)?;
                Ok((true, more))
            })?;
        }
        if more {
            run = (self.table.cells(
                &self.path,
                (Some(&mut after), &|| walk.left.get()),
                lease,
                give,
            )?)
            .map(|rows| (rows, 0));
        }
        walk.run.replace(run);
        Ok(())
    }
}

/// One row that is known before any is read: the row of no columns that a SELECT without FROM
/// works its select list out over, and a count that needed no row. Its values are numbers.
struct One(Vec<Value>);

impl Source for One {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let bytes = row_overhead(self.0.len());
        lease.grow(bytes)?;
        each(self.0.clone(), bytes, lease)?;
        Ok(())
    }
}

/// The rows of its input that a filter passes; the others give their bytes back. For rows
/// that are not the rows of one table, whose source applies the statement's filter itself.
pub(super) struct Filter<'a> {
    pub(super) input: Box<dyn Source + 'a>,
    pub(super) scope: Scope<'a>,
    pub(super) filter: &'a Expr,
    pub(super) ctx: &'a EvalContext<'a>,
}

impl Source for Filter<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.input.rows(lease, &mut |row, bytes, lease| {
            if *eval(self.filter, &self.scope, &row, self.ctx)? == Value::Bool(true) {
                return each(row, bytes, lease);
            }
            lease.shrink(bytes);
            Ok(true)
        })
    }
}

/// For each item of a select list, the column whose value it moves out of a row of `scope`:
/// the column it names, when no other item of the list reads that column. Any other item
/// copies what it reads. Empty for `SELECT *`, which hands the row over as it is.
pub(super) fn moved(columns: Option<&[ProjectColumn]>, scope: &Scope) -> Vec<Option<usize>> {
    let columns = columns.unwrap_or_default();
    let mut readers = vec![0; scope.columns().count()];
    for column in columns {
        let mut read = vec![false; readers.len()];
        super::expression::mark(&column.expr, scope, &mut read);
        for (readers, read) in readers.iter_mut().zip(read) {
            *readers += usize::from(read);
        }
    }
    let alone = |column: &ProjectColumn| match &column.expr {
        Expr::Column(named) => scope.find(named).ok().map(|(at, _)| at),
        _ => None,
    };
    let moved = columns.iter().map(alone);
    moved.map(|at| at.filter(|at| readers[*at] == 1)).collect()
}

/// A select list over the rows of one scope: `moved` is [`moved`] of the list.
pub(super) struct List<'s, 'a> {
    /// `None` for `SELECT *`.
    pub(super) columns: Option<&'s [ProjectColumn]>,
    pub(super) moved: &'s [Option<usize>],
    pub(super) scope: &'s Scope<'a>,
    pub(super) ctx: &'s EvalContext<'a>,
}

impl List<'_, '_> {
    /// The select list worked out for one row that holds `bytes` of `lease`, or the row
    /// itself for `SELECT *`. The memory of the values is asked for before they are made, and
    /// the row's bytes are given back once they are. A value that is moved is held once: what
    /// it takes passes from the row to the result and is not asked for again.
    pub(super) fn of(
        &self,
        mut row: Vec<Value>,
        bytes: u64,
        lease: &mut Lease,
    ) -> Result<Vec<Value>> {
        let Some(columns) = self.columns else {
            return Ok(row);
        };
        let most = columns
            .iter()
            .map(|column| most_bytes(&column.expr, self.scope, &row, self.ctx));
        let passed = self.moved.iter().flatten().map(|at| heap_bytes(&row[*at]));
        let passed = passed.sum::<u64>().min(bytes);
        lease.grow(row_overhead(columns.len()) + most.sum::<u64>() - passed)?;
        // Made at its length, which is what `row_overhead` charges for.
        let mut values = Vec::with_capacity(columns.len());
        for (column, moved) in columns.iter().zip(self.moved) {
            values.push(match moved {
                Some(at) => std::mem::replace(&mut row[*at], Value::Null),
                None => eval(&column.expr, self.scope, &row, self.ctx)?.into_owned(),
            });
        }
        lease.shrink(bytes - passed);
        Ok(values)
    }
}

/// The rows of `input`, whose columns are `scope`, in `order` when it says one, with the select
/// list `columns` worked out over each: what is written over the groups or a window.
pub(super) fn listed<'a>(
    mut input: Box<dyn Source + 'a>,
    scope: Scope<'a>,
    (order, columns): (&'a [SortKey], &'a [ProjectColumn]),
    ctx: &'a EvalContext<'a>,
    most: usize,
) -> Box<dyn Source + 'a> {
    if !order.is_empty() {
        let scope = scope.clone();
        input = Box::new(Sort {
            input,
            scope,
            order,
            ctx,
            most,
        });
    }
    let moved = vec![None; columns.len()];
    let columns = Some(columns);
    Box::new(Project {
        input,
        scope,
        columns,
        moved,
        ctx,
    })
}

/// The select list worked out for each row of its input, whose columns are `scope`.
struct Project<'a> {
    input: Box<dyn Source + 'a>,
    scope: Scope<'a>,
    /// `None` for `SELECT *`.
    columns: Option<&'a [ProjectColumn]>,
    moved: Vec<Option<usize>>,
    ctx: &'a EvalContext<'a>,
}

impl Source for Project<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.give(None, lease, each)
    }
    fn streaming(&self) -> bool {
        self.input.streaming()
    }
    fn page(&self, walk: &Walk, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.give(Some(walk), lease, each)
    }
}
impl Project<'_> {
    fn give(&self, walk: Option<&Walk>, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let list = List {
            columns: self.columns,
            moved: &self.moved,
            scope: &self.scope,
            ctx: self.ctx,
        };
        let mut each = |row, bytes, lease: &mut Lease| {
            let before = lease.bytes();
            let row = list.of(row, bytes, lease)?;
            // What the row held has become what the worked-out values hold.
            each(row, lease.bytes() + bytes - before, lease)
        };
        match walk {
            Some(walk) => self.input.page(walk, lease, &mut each),
            None => self.input.rows(lease, &mut each),
        }
    }
}

/// OFFSET and LIMIT: the first `offset` rows are given back, the next `limit` are handed on,
/// and then the input is asked for no more. Holds nothing.
pub(super) struct Cut<'s> {
    pub(super) input: Box<dyn Source + 's>,
    pub(super) offset: usize,
    pub(super) limit: usize,
}

impl Source for Cut<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.give(None, lease, each)
    }
    fn streaming(&self) -> bool {
        self.input.streaming()
    }
    fn page(&self, walk: &Walk, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.give(Some(walk), lease, each)
    }
}
impl Cut<'_> {
    fn give(&self, walk: Option<&Walk>, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (offset, left) = (Cell::new(self.offset), Cell::new(self.limit));
        let (offset, left) = walk.map_or((&offset, &left), |walk| (&walk.offset, &walk.left));
        if left.get() == 0 {
            return Ok(());
        }
        let mut each = |row, bytes, lease: &mut Lease| {
            if offset.get() > 0 {
                offset.set(offset.get() - 1);
                lease.shrink(bytes);
                return Ok(true);
            }
            left.set(left.get() - 1);
            Ok(each(row, bytes, lease)? && left.get() > 0)
        };
        match walk {
            Some(walk) => self.input.page(walk, lease, &mut each),
            None => self.input.rows(lease, &mut each),
        }
    }
}

/// DISTINCT: each different row of its input once, in the order the first of each arrived.
/// Reads every row of its input and holds one entry for each different row.
pub(super) struct Distinct<'s> {
    pub(super) input: Box<dyn Source + 's>,
    /// The view whose folder the rows seen go to when memory is short, if they have one order.
    pub(super) disk: Option<&'s crate::store::Working<'s>>,
}

impl Source for Distinct<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        // A row is handed on when it is first seen; the copy kept to know it again is charged
        // with its entry until the rows end.
        let beside = crate::memory::node::<Key<'_, ()>>();
        let mut seen = Keyed::new(lease, self.disk, (&[], "distinct"));
        let more = self.input.rows(lease, &mut |row, bytes, lease| {
            let kept = bytes + beside * if seen.len() == 0 { 4 } else { 1 };
            match seen.insert_if_absent(lease, Key(row, &[], ()), (), kept)? {
                Some(Key(row, ..)) => each(row, bytes, lease),
                None => {
                    lease.shrink(bytes);
                    Ok(true)
                }
            }
        });
        seen.prefer_disk_refusal(more)
    }
}
