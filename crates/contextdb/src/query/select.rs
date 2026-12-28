//! The shape of a statement: the row sources that answer one SELECT, each above the one below.
//! At the bottom is what FROM names; above it the rows are aggregated, or sorted unless they
//! arrive in order and the select list worked out, rows that are the same are given once for
//! DISTINCT, and OFFSET and LIMIT leave rows out and stop the read. Every stage takes a source
//! of rows and the scope of its columns, never a table.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use super::aggregate::{Grouped, Groups, spelled};
use super::best_match::{self, Clue, Scored};
use super::explain::explain;
use super::expression::{EvalContext, Kept, Scope, eval, most_bytes, reads, unbound};
use super::graph::Graph;
use super::result::{columns_bytes, row_bytes, row_overhead};
use super::row_visibility::{Gateway, Visible};
use super::shortlist::{Shortlist, why_every_row};
use super::show::show;
use super::sort::{Key, Sort, infallible, infallible_predicate, leaves_rows_out, made, proven};
use super::spill::Keyed;
use super::table::{self, Path};
use super::vector_search::{self, Search};
use super::window::{Numbered, Window};
use super::{QueryResult, Reports, join, maintained_count, question, subquery, union};
use crate::memory::{Lease, Quota};
use crate::policy::search::VECTOR_CLUE_ROWS;
use crate::sql::plan::{FromItem, ProjectColumn, SelectPlan, SortKey};
use crate::sql::{Expr, Plan, holds, only_in_a_search};
use crate::store::{Read, StatementSpill};
use crate::types::{
    ColumnDef, ColumnType, Error, Result, Value, VectorSearchMode, WordSearch, excerpt, heap_bytes,
};
use crate::user_texts::{NotASearch, WhyUnused};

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
            held.reserve(&mut rows)?;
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
    let room = StatementSpill::new(read.committed());
    let mut ctx = EvalContext::new(params, now, &kept, gateway.breaker());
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
        held.reserve(&mut rows)?;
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
    // What FROM names: a table, a graph pattern, or the rows of a JOIN or WITH given as `from`.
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
            let (graph, scope) = Graph::new(pattern, select, given, filter_lease, graph_columns)?;
            (Some(graph), scope)
        }
        (_, None, Some((table, qualifier))) => (None, Scope::of(qualifier, &table.meta.columns)),
        (_, None, None) => (None, Scope::default()),
    };
    scope.stored = table.map(|(table, _)| table.name.as_str());
    // Whether it is a search for the nearest rows, and of what.
    let mut search = None;
    if let Some(table) = table {
        search = vector_search::target(select, table, &mut scope, given)?;
    }
    let mut clues = best_match::clues(select, table, &mut scope, given)?;
    let written = clues.len();
    let first = select.order_by.first().map(|key| &key.expr);
    if let (0, Some(first @ Expr::Fit { .. })) = (written, first) {
        clues.push(Clue::of(first, &mut scope, table, given)?);
    }
    let (params, ctx) = (given.params, &given.ctx);

    // Everything the statement names is looked up before a row is read: WHERE first, then LIMIT,
    // GROUP BY and HAVING, or the window, ORDER BY and the select list.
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
    // A SELECT's values are found on disk as SQL's `=` finds them when every FROM item is a stored
    // table and every listed expression has a single proven storage type.
    let joined = select.joins.iter().map(|join| &join.item);
    let stored_item = |item: &FromItem| match item {
        FromItem::Table { name, .. } => subquery::Named::find(given, name).is_none(),
        FromItem::Graph(_) => false,
    };
    let stored_tables = select.from.iter().chain(joined).all(stored_item);
    let one_type = stored_tables
        && list.is_none_or(|list| {
            list.iter()
                .all(|column| proven(&column.expr, &scope, ctx).is_some())
        });
    let unseen = one_type && safe_membership_shape(select, &scope, ctx);
    let distinct = select.distinct && !unseen;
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
    if select.distinct {
        check_distinct_order(select, &scope)?;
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
    // What only a search answers is refused in any other SELECT. Planning refused every other
    // part that no search has: here the name in FROM is one that a
    // WITH gave, whose rows have no index.
    if search.is_none()
        && let Some(clause) = only_in_a_search(select)
    {
        let because = NotASearch::From;
        return Err(Error::NotAVectorSearch { clause, because });
    }
    let excluded_states = match table {
        Some((table, qualifier)) => subquery::excluded_states(table, qualifier, select, given)?,
        None => None,
    };

    // Without a word index nothing is asked of one, and looking for a `<@>` costs a kept count 1 %.
    let indexed = |column: &ColumnDef| matches!(column.word_search, WordSearch::Indexed(_));
    let by_words = run && ctx.said.is_none() && scope.columns().any(indexed);
    if by_words {
        question::prepare(select, &scope, given)?;
    }

    // A count the store keeps may answer it with no row read: one count, or one per group.
    // It knows of no state, so it answers for no statement that leaves some out.
    let every_state = excluded_states.is_none();
    let (mut counted, kept) = match (table.filter(|_| every_state), &groups) {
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
    // An IN subquery's values are of one type when each listed expression's are, as a UNION's
    // are when each of its SELECTs' are.
    if let Some((at, one)) = ctx.membership
        && at == select.at.0
    {
        one.set(Some(one.get() != Some(false) && one_type));
    }
    let disk = ctx.disk;
    // Where the rows come from: a kept count, the nearest rows, a table, a graph pattern, a JOIN or
    // WITH, or no FROM. `in_order` says whether they arrive in the order asked for: the order of
    // the window when there is one, and none for rows that are grouped.
    let order = match groups {
        Some(_) => &[],
        None if unseen => &[],
        None => select.order_by.as_slice(),
    };
    let reached = window.as_ref().map_or(order, Window::keys);
    // A walk of an index in an order hands on rows without their keys, which best_match needs.
    let reached = if written == 0 { reached } else { &[] };
    // Rows that fit the words alike or are equally near stand by their stored key, with a LIMIT
    // and without: the rows of an OFFSET alone go on where a page of a search ended.
    let fits = |key: &SortKey| holds(&key.expr, |expr| matches!(expr, Expr::Fit { .. }));
    let keyed = written > 0 || leaves_rows_out(order) || order.iter().any(fits);
    let other = window.is_some().then_some(NotASearch::RowNumber);
    let other = other.or(table.is_none().then_some(NotASearch::From));
    let mut why_every = why_every_row(select, &clues, other, &scope, ctx);
    let mut shortlist = None;
    let search_of = |(table, qualifier), target, wanted, most| Search {
        table,
        qualifier,
        target,
        select,
        filtered: filtered.clone(),
        wanted,
        most,
        given,
        excluded_states: excluded_states.clone(),
    };
    let (mut rows, in_order): (Box<dyn Source + 'a>, bool) = match (table, search, graph, from) {
        (Some(_), ..) if counted.is_some() || kept.is_some() => (Box::new(One(Vec::new())), true),
        // The distance is the one sort key, or a rank orders the rows.
        (Some(table), Some(target), ..) => {
            let search = search_of(table, target, wanted, most);
            if select.use_vector == Some(VectorSearchMode::Indexed) && search.names_a_state() {
                let (clause, because) = ("USE VECTOR INDEXED", NotASearch::ExcludedState);
                return Err(Error::NotAVectorSearch { clause, because });
            }
            // Every search says itself. That of the SELECT explained does so in place of what the
            // statements inside it said, but for the searches and the sorts they make.
            if let (Some(said), Some(explained)) = (ctx.said, ctx.explained) {
                let mut inner = said.take();
                if matches!(explained, Plan::Select(top) if std::ptr::eq(top, select)) {
                    inner.retain(|line| line == "Sort" || line.starts_with("search: "));
                }
                inner.push(super::explain::searched(&search)?.0);
                said.replace(inner);
            }
            (Box::new(search), select.order_by.len() == 1)
        }
        (Some((table, qualifier)), None, ..) => {
            let targets = clues.iter_mut().map(|clue| clue.target.take());
            let near = |target| search_of((table, qualifier), target, Vec::new(), VECTOR_CLUE_ROWS);
            let searches: Vec<_> = targets.map(|target| target.map(near)).collect();
            let visible = Visible::new(table, given.gateway, filter_lease)?;
            let rows = table::Source::new(filter, ctx, given.read, visible, excluded_states)
                .named(qualifier)
                .reading(filtered, &wanted);
            let mut path = rows.choose(reached, &[])?;
            if by_words {
                path = rows.by_words(path)?;
            }
            rows.say(&[], reached, &[])?;
            // A count of every row for a whole-store reader, on a path that asks nothing of a
            // row, is the number of the path's keys or entries, read not at all under LIMIT 0.
            let every = groups.as_ref().is_some_and(Groups::counts_every_row) && limit > 0 && run;
            // For another reader too when a word index answers the whole filter: it knows whose the
            // rows are.
            let known = match path.words {
                Some(_) => rows.facts()?.parts.len() == 1,
                None => given.gateway.identity().is_admin(),
            };
            if every && every_state && known && path.checks.as_ref().is_some_and(Vec::is_empty) {
                counted = Some(match ctx.said {
                    Some(_) => 0,
                    None => rows.counted(&path)?,
                });
            }
            let in_order = path.in_order;
            let narrowed = !rows.contexts_alone();
            why_every = why_every.or(narrowed.then_some(WhyUnused::NarrowedReader));
            let rows = Rows {
                table: rows,
                path,
                keyed: keyed && window.is_none(),
            };
            match why_every {
                Some(_) => (Box::new(rows), in_order),
                None => {
                    shortlist = Some(Shortlist {
                        rows,
                        searches,
                        by_words_alone: written == 0 && order.len() == 1,
                        page: most,
                    });
                    (Box::new(One(Vec::new())), false)
                }
            }
        }
        // With no table: the matches of a pattern or the rows of a join or of a WITH name, in
        // no order, or the one row of no FROM, each through the statement's filter.
        (None, _, Some(graph), _) => (Box::new(graph), reached.is_empty()),
        (None, _, None, Some(from)) => (from.rows, reached.is_empty()),
        (None, _, None, None) => (Box::new(One(Vec::new())), true),
    };
    // WHERE: a table and a search ask it of each row themselves, any other source here.
    if let (None, Some(filter)) = (table, filter) {
        rows = Box::new(Filter {
            input: rows,
            scope: scope.clone(),
            filter,
            ctx,
        });
    }
    if !clues.is_empty() {
        super::explain::say_clues(written, shortlist.as_ref(), why_every, ctx)?;
    }
    let say_sort = || ctx.say(|| "Sort".into());
    // What is made of the rows: grouped, numbered by a window, or sorted if they do not arrive in
    // order. Each works out ORDER BY and the select list.
    rows = match (groups, window) {
        (Some(groups), _) => {
            if !select.order_by.is_empty() {
                say_sort();
            }
            Box::new(Grouped {
                input: rows,
                scope,
                groups,
                ctx,
                read: given.read,
                breaker: given.gateway.breaker(),
                counted,
                kept,
                most,
            })
        }
        (None, Some(window)) => {
            if !in_order {
                say_sort();
            }
            if !select.order_by.is_empty() {
                say_sort();
            }
            Box::new(Numbered {
                input: rows,
                scope,
                window,
                ctx,
                in_order,
                most,
            })
        }
        (None, None) => {
            let mut moved = moved(list, &scope);
            let scored = written > 0 || shortlist.is_some();
            if !in_order || scored {
                say_sort();
                let made = made(list.unwrap_or_default(), width, &mut moved);
                if scored {
                    rows = Box::new(Scored {
                        input: rows,
                        shortlist,
                        scope: scope.clone(),
                        clues,
                        order,
                        ctx,
                    });
                }
                // Behind what is made stands a best_match, and behind that what it is sorted by.
                let mut sorted = scope.clone();
                sorted.best_match = Some(width + made.len() + 1);
                scope.best_match = Some(width + made.len());
                rows = Box::new(Sort {
                    input: rows,
                    scope: sorted,
                    order,
                    ctx,
                    most,
                    made,
                });
            }
            // Without DISTINCT the list is worked out for the rows that leave, and for no other.
            if !distinct {
                rows = cut(rows);
            }
            carried.into_iter().for_each(|at| moved[at] = Some(width));
            let listed = Box::new(Project {
                input: rows,
                scope,
                columns: list,
                moved,
                ctx,
            });
            if !distinct {
                return Ok((columns, listed));
            }
            listed
        }
    };
    // Which rows leave: each once under DISTINCT, then OFFSET and LIMIT.
    if distinct {
        rows = Box::new(Distinct { input: rows, disk });
    }
    Ok((columns, cut(rows)))
}

/// Whether `select` is the one inside IN or NOT IN whose DISTINCT and ORDER BY no answer can show:
/// it reads a single stored table, or none and so at most one row, with no JOIN, GROUP BY, HAVING
/// or LIMIT/OFFSET, and its WHERE filter, projected column and sort keys are all infallible, so no
/// row can raise an error, and its first sort key leaves none out. The caller has proven that every
/// value it gives has one storage type.
fn safe_membership_shape(select: &SelectPlan, scope: &Scope, ctx: &EvalContext) -> bool {
    let mut listed = list(select).into_iter().flatten();
    ctx.membership.is_some_and(|(at, _)| at == select.at.0)
        && select.joins.is_empty()
        && select.group_by.is_empty()
        && select.having.is_none()
        && (select.filter.iter()).all(|filter| infallible_predicate(filter, scope, ctx))
        && listed.all(|column| infallible(&column.expr, scope, ctx))
        && (select.order_by.iter()).all(|key| infallible(&key.expr, scope, ctx))
        && !leaves_rows_out(&select.order_by)
        && select.limit.is_none()
        && select.offset.is_none()
        && select.limit_name.is_none()
        && select.offset_name.is_none()
}

/// A SELECT DISTINCT sorts only by what it lists, as Postgres has it.
fn check_distinct_order(select: &SelectPlan, scope: &Scope) -> Result<()> {
    let list = list(select);
    let listed = list.unwrap_or_default().iter();
    let listed: Vec<_> = listed.map(|item| spelled(&item.expr, scope)).collect();
    let unlisted = |key: &SortKey| match list {
        Some(_) => !listed.contains(&spelled(&key.expr, scope)),
        None => !matches!(key.expr, Expr::Column(_)),
    };
    match select.order_by.iter().any(unlisted) {
        true => Err(Error::DistinctOrderByNotSelected),
        false => Ok(()),
    }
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
    /// Whether the stored key of a row goes behind its values, for a [`Sort`] above.
    pub(super) keyed: bool,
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

    /// The rows that the path `by` reaches, or its own.
    pub(super) fn read(&self, by: Option<&Path>, lease: &mut Lease, each: &mut Each) -> Result<()> {
        let last = RefCell::default();
        let each = |key: crate::store::Key, mut row: Vec<Value>, mut bytes, lease: &mut Lease| {
            self.checked(&last, &row);
            if self.keyed {
                bytes += super::sort::put_key(&mut row, key.as_bytes(), lease)?;
            }
            each(row, bytes, lease)
        };
        (self.table).walk(by.unwrap_or(&self.path), lease, each)
    }
}

impl Source for Rows<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        self.read(None, lease, each)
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
            row.truncate(self.scope.columns().count());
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
    let mut moved = vec![None; columns.len()];
    if !order.is_empty() {
        let made = made(columns, scope.columns().count(), &mut moved);
        let scope = scope.clone();
        input = Box::new(Sort {
            input,
            scope,
            order,
            ctx,
            most,
            made,
        });
    }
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
    /// The view whose folder the rows seen go to when memory is short.
    pub(super) disk: Option<&'s crate::store::StatementSpill<'s>>,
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
