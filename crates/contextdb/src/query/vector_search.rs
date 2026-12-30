//! A similarity search, one source of a statement's rows: the rows of a table that pass the
//! statement's filter and lie nearest a vector, or under `USE RANK` rank best among those the
//! search compares. This part settles what is searched for, which partitions the filter selects
//! and which rows may be seen, and works out each row's distance from its stored vector; the
//! vector part finds the rows.

use std::cell::{Cell, RefCell};

use super::aggregate::made;
use super::expression::{
    EvalContext, Scope as Names, contains_raise, eval, numbers, scope as scope_of, sort_order,
};
use super::filter::{self, Columns, Fact, MOST_CASES};
use super::gateway::Reader;
use super::rank::Rank;
use super::row_visibility::{Visible, sees_context};
use super::select::{self, Each, Given, Source};
use super::table;
use crate::memory::Lease;
use crate::policy::search::{Cheaper, SortedBy, read_rows};
use crate::schema::{Table, VectorColumn};
use crate::sql::ast::{BinOp, ColumnRef};
use crate::sql::plan::SelectPlan;
use crate::sql::{Expr, balanced, find_asked_vector, find_vector_search};
use crate::store::Key;
use crate::types::{
    ColumnType, ContextId, Error, Result, Value, VectorIndexRef, VectorSearchMode, excerpt,
    heap_bytes,
};
use crate::vector::{self, Nearest, Planned, Route};

/// The bound a filter sets on the distance when it is the one sort key: of the parts at its top
/// level that compare the distance with a value, `<` or `<=` either way about, the tightest, as
/// the most distance and whether a row may have it (at one value, the strict one); and the filter
/// without those parts. A value not worked out to a finite number before any row leaves its part
/// a row condition.
pub(super) fn bound(select: &SelectPlan, ctx: &EvalContext) -> (Option<(f64, bool)>, Option<Expr>) {
    if select.filter.as_ref().is_some_and(contains_raise) {
        return (None, select.filter.clone());
    }
    let searched = find_vector_search(select).ok();
    let searched = searched.filter(|_| select.order_by.len() == 1);
    let distance = |side: &Expr| match (side, searched) {
        (Expr::Distance { left, right }, Some((_, column, near))) => {
            matches!(&**left, Expr::Column(c) if c.column == column.column) && **right == *near
        }
        _ => false,
    };
    let (mut top, mut rest, mut bound) = (Vec::from_iter(&select.filter), Vec::new(), None);
    while let Some(expr) = top.pop() {
        let Expr::BinaryOp { left, op, right } = expr else {
            rest.push(expr);
            continue;
        };
        let value = match op {
            BinOp::And => {
                top.extend([&**right, &**left]);
                continue;
            }
            BinOp::Lt | BinOp::Lte if distance(left) => Some(right),
            BinOp::Gt | BinOp::Gte if distance(right) => Some(left),
            _ => None,
        };
        let most = value.and_then(|value| eval(value, &Names::default(), &[], ctx).ok());
        match most.and_then(|most| table::as_key(ColumnType::Real, most.into_owned())) {
            Some(Value::Float64(most)) if most.is_finite() => {
                let new = (most, matches!(op, BinOp::Lte | BinOp::Gte));
                bound = bound.filter(|old| *old < new).or(Some(new));
            }
            // NaN sorts above every number, so the bound holds for every row.
            Some(Value::Float64(most)) if most.is_nan() => {}
            _ => rest.push(expr),
        }
    }
    let rest: Vec<Expr> = rest.into_iter().cloned().collect();
    (
        bound,
        (!rest.is_empty()).then(|| balanced(rest, BinOp::And)),
    )
}

/// What a search looks for: the vector `near` in a VECTOR column of its table.
pub(super) struct Target<'a> {
    /// The VECTOR column, and where it is in a row.
    pub(super) vector: &'a VectorColumn,
    pub(super) at: usize,
    /// The vector searched for; `None` for NULL, which is near no row.
    pub(super) near: Option<Vec<f32>>,
    /// Under `USE RANK`, where its policy is among the table's.
    pub(super) rank: Option<usize>,
}

/// What `select` searches `table` for, `None` when it is no search. A SELECT of the nearest rows
/// names a VECTOR column of its table and a vector of its length, or NULL, and under USE RANK a
/// policy of that column: all settled before any row, whatever the LIMIT.
pub(super) fn target<'a>(
    select: &SelectPlan,
    on: (&'a Table, &'a str),
    scope: &mut Names<'_>,
    given: &Given<'_>,
) -> Result<Option<Target<'a>>> {
    let Ok((_, column, near)) = find_asked_vector(select) else {
        return Ok(None);
    };
    let (table, filter) = (on.0, select.filter.as_ref());
    let mut target = column_and_vector(on, (column, near), filter, scope, given)?;
    let (at, index) = (target.at, table.vector_ref(target.vector));
    let mut declared = table.rules.rank_policies.iter();
    let rank = select.use_rank.as_ref().map(|sort_key| {
        let at =
            declared.position(|ranked| ranked.column == at && ranked.policy.sort_key == *sort_key);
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
    target.rank = rank;
    Ok(find_vector_search(select).is_ok().then_some(target))
}

/// The VECTOR column of its table that a distance reads and the vector it is measured from: of the
/// length of the column and of finite numbers, also when the table holds no row.
pub(super) fn column_and_vector<'a>(
    (table, qualifier): (&'a Table, &'a str),
    (column, near): (&ColumnRef, &Expr),
    filter: Option<&Expr>,
    scope: &mut Names<'_>,
    given: &Given<'_>,
) -> Result<Target<'a>> {
    let (at, _) = scope.one(column, given.ctx.outer)?;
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
        let keys = Scope::new(table, qualifier, vector, given);
        keys.keys(filter)?;
        scope.open.extend(keys.unbound.take());
    }
    let near = match near {
        Expr::Parameter(name) if explained && !given.params.contains_key(name) => {
            scope.open.push(name.clone());
            None
        }
        near => numbers(&*eval(near, &scope_of(table), &[], &given.ctx)?)?.map(Iterator::collect),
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
    Ok(Target {
        vector,
        at,
        near,
        rank: None,
    })
}

/// A similarity search as the source of a statement's rows: the `most` rows of the table nearest
/// the vector `near`, nearest first and rows at one distance in key order, or under `USE RANK`
/// the `most` the column's rank policy puts first among the rows the search compares. A row in
/// a state its table leaves out of searches (`EXCLUDE VECTOR`) is in an answer only when the
/// statement names the state.
///
/// Each selected partition is read as [`decide`] says: directly through its countable path, or in
/// the vector part's one walk over the partitions the filter selects, which asks, row by row, for
/// the distance. A row it asks about is read for the filter, its vector, its state and what its
/// rank reads; a row of the answer once more, for what the statement reads, its distance last
/// unless it reads `*`, or its stored key when there are further sort keys. With those one row
/// more is asked for: when it is at the distance of the last, and the search was exact, every row
/// no farther is handed on, for the sort above to choose among the rows at one distance. A
/// [`bound`] on the distance turns a row past it away and ends the vector part's search early.
pub(super) struct Search<'a> {
    pub(super) table: &'a Table,
    /// The name the statement gives the table.
    pub(super) qualifier: &'a str,
    pub(super) target: Target<'a>,
    pub(super) select: &'a SelectPlan,
    /// The columns the filter reads, and those the statement reads of a row of the answer.
    pub(super) filtered: Vec<bool>,
    pub(super) wanted: Vec<bool>,
    pub(super) most: usize,
    pub(super) given: &'a Given<'a>,
    /// The states it leaves out, of those whose vectors are in no partition.
    pub(super) excluded_states: Option<(usize, Vec<String>)>,
}

impl Search<'_> {
    /// How it is answered: as the statement says, else as its column does.
    pub(super) fn mode(&self) -> VectorSearchMode {
        let declared = || self.target.vector.effective_search_mode();
        self.select.use_vector.unwrap_or_else(declared)
    }

    /// Whether it may find a row whose vector is in no partition, by its state.
    pub(super) fn names_a_state(&self) -> bool {
        let left_out = self.excluded_states.as_ref();
        left_out.map_or(0, |(_, states)| states.len())
            < self.table.rules.exclude_vector_states.len()
    }

    /// Finds the `most` rows nearest the vector or best by rank, best first, and hands on the key
    /// of each with its distance or rank. With `further` sort keys, also every row that ties with
    /// the last of them, and in no order.
    pub(super) fn row_keys(
        &self,
        (most, further): (usize, bool),
        lease: &mut Lease,
        each: &mut dyn FnMut(&Key, &Value, &mut Lease) -> Result<bool>,
    ) -> Result<()> {
        let (table, vector, select, given) =
            (self.table, self.target.vector, self.select, self.given);
        let (ctx, at) = (&given.ctx, self.target.at);
        let (bound, rest) = bound(select, ctx);
        let filter = rest.as_ref();
        // A NULL vector is near no row: no row has a distance from it.
        let Some(near) = &self.target.near else {
            return Ok(());
        };
        let reserve = || given.quota.lease(0, "query");
        // The vector searched for is the plan's copy of the one bound or written, held as it runs.
        let _near = given
            .quota
            .lease(size_of_val(near.as_slice()) as u64, "query")?;
        let (mut seeing, mut looking, mut kept) = (reserve()?, reserve()?, reserve()?);
        // A row is read for the filter, its vector and what its rank reads.
        let columns = table.meta.columns.len();
        let mut its: Vec<bool> = (0..columns).map(|c| c == at).collect();
        let measured = |row: &[Value]| match &row[at] {
            Value::Vector(stored) => Some(vector::distance(stored, near)),
            _ => None,
        };
        let (rank, score) = (self.target.rank, [made(None, "vector_score").0]);
        let rank = rank.map(|at| Rank::of(table, at, &score, given, &mut looking, &mut its));
        let rank = rank.transpose()?;
        let order = |a: &Value, b: &Value| match (a, b) {
            (Value::Null, _) | (_, Value::Null) => sort_order(a, b),
            _ if rank.is_some() => sort_order(b, a),
            _ => sort_order(a, b),
        };
        let visible = Visible::new(table, given.gateway, &mut seeing)?;
        let left_out = self.excluded_states.clone();
        let asked = table::Source::new(filter, ctx, given.read, visible, left_out);
        let asked = asked.named(self.qualifier);
        let asked = asked.reading(self.filtered.clone(), &its);
        let path = &asked.by_words(asked.choose(&[], &[])?)?;

        let want = most.saturating_add(usize::from(further));
        let mut best = Vec::new();

        let scope = Scope::new(table, self.qualifier, vector, given);
        let owned = asked.screen_owned(scope.context_leads());
        let mode = self.mode();
        check_reader_sees_partitions(mode, owned, table.vector_ref(vector))?;
        let count = |amount| given.gateway.compared(amount);
        let (Some(keys), on_rows) = scope.keys(filter)? else {
            return Ok(());
        };
        let matching = |tuple: &Key| scope.matches(tuple);
        let mut nearest = Nearest {
            count: Some(&count),
            table: table.id,
            vector: vector.id,
            column: vector,
            mode,
            scope: &keys,
            matching: Some(&matching),
            query: near,
            k: want,
            ranked: rank.is_some(),
            bound: bound.map(|(most, _)| 1.0 - most),
            filtered: on_rows || !table.rules.exclude_vector_states.is_empty(),
        };
        // A reader that does not own its partitions has the rows it may see read directly, and so
        // has a statement that names a state whose vectors are in none.
        let walks = owned
            && !self.names_a_state()
            && !reads_named_keys(path, 0, mode, sorted_by(rank.is_some()));
        let mut searching = given.quota.lease(0, "query")?;
        let mut planned = Vec::new();
        if walks {
            planned = vector::plan(&nearest, given.read, &mut searching)?;
        }
        let on = (table, &scope.key[..], filter.filter(|_| on_rows));
        let how = (mode, want, sorted_by(rank.is_some()));
        let mut decided = decide(&asked, path, on, &planned, how)?;
        if let Some(refused) = refusal(mode, &planned, &decided, table.vector_ref(vector)) {
            return Err(refused);
        }
        let every = decided.iter().map(|decided| decided.crossing);
        let every = every.fold(0, u64::saturating_add);
        let walks = walks && !reads_named_keys(path, every, mode, how.2);
        // Rows tied at the LIMIT's cutoff are held only while a partition is walked through its
        // index: a walk of every row reads them again, streamed, when the lookahead pair ties.
        // Set once the partitions read directly are known, and unset when the walk turns direct.
        let ties = Cell::new(None);
        // Works a row's distance out from its stored vector and offers the row to the answer
        // by that distance, or by its rank; the vector part keeps the nearest itself.
        let offer = |key: &Key, row: &[Value], kept: &mut Lease, best: &mut Vec<_>| {
            let Some(distance) = measured(row) else {
                return Ok(None);
            };
            count(1)?;
            // A row past the bound goes to the vector part as infinitely far: the bound cut it.
            if bound.is_some_and(|(most, equal)| distance > most || distance == most && !equal) {
                return Ok(Some(f64::INFINITY));
            }
            let by = match &rank {
                None => Value::Float64(distance),
                Some(rank) => rank.score(row, distance, given, kept)?,
            };
            keep(best, (want, ties.get()), (by, key), kept, order)?;
            Ok::<_, Error>(Some(distance))
        };
        // The countable paths read directly: the partitions decided so, and the walked ones
        // when the rows the walk read reached at a doubling the entries their paths reach.
        let mut paths = Vec::new();
        if walks {
            loop {
                let mut direct = decided.iter().map(|decided| decided.direct);
                planned.retain(|_| !direct.next().unwrap_or(false));
                let indexed = planned.iter().any(|planned| planned.route != Route::Exact);
                ties.set((further && indexed).then_some(most));
                if ties.get().is_none() {
                    let_go(&mut best, want, &mut kept)?;
                }
                let (now, walked): (Vec<_>, Vec<_>) = decided.drain(..).partition(|d| d.direct);
                paths.extend(now.into_iter().filter_map(|decided| decided.path));
                // Where the cost says how a partition is read, it is asked again as it is walked.
                let doubling = read_rows(mode, how.2, Cheaper::ReadingRows)
                    && !read_rows(mode, how.2, Cheaper::Searching)
                    && walked.iter().all(|decided| decided.path.is_some());
                let crossed = walked
                    .iter()
                    .fold(0_u64, |sum, d| sum.saturating_add(d.crossing));
                let next = Cell::new(if doubling {
                    crossed.max(1).saturating_mul(2)
                } else {
                    u64::MAX
                });
                let (read, doubled) = (Cell::new(0_u64), Cell::new(false));
                let mut distance_of = |key: &Key| -> Result<Option<f64>> {
                    read.set(read.get() + 1);
                    if read.get() == next.get() {
                        let mut reached = 0_u64;
                        for path in walked.iter().filter_map(|decided| decided.path.as_ref()) {
                            let most = next.get().saturating_add(1);
                            reached = reached.saturating_add(asked.entries(path, most)?);
                        }
                        if reached <= next.get() {
                            doubled.set(true);
                            return Ok(None);
                        }
                        next.set(next.get().saturating_mul(2));
                    }
                    let Some((row, bytes)) = asked.row(key, &mut kept)? else {
                        return Ok(None);
                    };
                    let distance = offer(key, &row, &mut kept, &mut best)?;
                    kept.shrink(bytes);
                    Ok(distance)
                };
                let read = given.read;
                let found = vector::search(
                    &nearest,
                    read,
                    &mut searching,
                    &planned,
                    &mut distance_of,
                    &doubled,
                );
                if !matches!(found, Err(Error::StoreCorrupted { .. }))
                    || nearest.mode != VectorSearchMode::Auto
                {
                    found?;
                    // At a doubling every walked partition is read directly: none is walked.
                    if doubled.get() {
                        ties.set(None);
                        let_go(&mut best, want, &mut kept)?;
                        paths.extend(walked.into_iter().filter_map(|decided| decided.path));
                    }
                    break;
                }
                nearest.mode = VectorSearchMode::Exact;
                planned.clear();
                paths.clear();
                searching.shrink(searching.bytes());
                planned = vector::plan(&nearest, read, &mut searching)?;
                decided = decide(
                    &asked,
                    path,
                    on,
                    &planned,
                    (VectorSearchMode::Exact, want, how.2),
                )?;
            }
        }
        let statement = Some(path).filter(|_| !walks);
        for path in statement.into_iter().chain(&paths) {
            asked.walk(path, &mut kept, |key, row, bytes, kept| {
                offer(&key, &row, kept, &mut best)?;
                kept.shrink(bytes);
                Ok(true)
            })?;
        }
        // When no index walk held the ties, stream the rows again for the remaining sort keys.
        if let Some([.., (last, _), (after, _)]) = best.get(..want)
            && further
            && ties.get().is_none()
            && order(last, after).is_eq()
        {
            asked.walk(path, &mut kept, |key, row, bytes, kept| {
                kept.shrink(bytes);
                let Some(distance) = measured(&row) else {
                    return Ok(true);
                };
                count(1)?;
                let by = Value::Float64(distance);
                // A row farther than the last can stand on no page.
                Ok(order(&by, last).is_gt() || each(&key, &by, lease)?)
            })?;
            return Ok(());
        }
        // The lookahead pair, or a pair after it, is answered only when it ties the LIMIT's
        // cutoff: one farther is past the LIMIT whatever the later ORDER BY keys say.
        let cut = most.checked_sub(1).and_then(|at| best.get(at));
        let within = |(by, _): &&(Value, Key)| cut.is_none_or(|(cut, _)| order(cut, by).is_ge());
        for (by, key) in best.iter().take_while(within) {
            if !each(key, by, lease)? {
                break;
            }
        }
        Ok(())
    }

    /// Hands on each row found with its key and its distance or rank.
    pub(super) fn rows_with_distance(
        &self,
        lease: &mut Lease,
        mut each: impl FnMut(&Key, &Value, Vec<Value>, u64, &mut Lease) -> Result<bool>,
    ) -> Result<()> {
        let (table, select, given) = (self.table, self.select, self.given);
        // A row of the answer passed both filters when it was asked about: now only what is read.
        let mut shown = given.quota.lease(0, "query")?;
        let shown = Visible::new(table, given.gateway, &mut shown)?;
        let shown = table::Source::new(None, &given.ctx, given.read, shown, None);
        let shown = shown.reading(vec![false; self.wanted.len()], &self.wanted);
        let further = select.order_by.len() > 1;
        self.row_keys((self.most, further), lease, &mut |key, by, lease| {
            let Some((row, bytes)) = shown.row(key, lease)? else {
                return Ok(true);
            };
            each(key, by, row, bytes, lease)
        })
    }
}

impl Source for Search<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let listed = select::list(self.select).is_some();
        self.rows_with_distance(lease, |_, by, mut row, bytes, lease| {
            row.extend(listed.then(|| by.clone()));
            each(row, bytes, lease)
        })
    }
}

/// Whether the rows are read by the keys that the filter names: however many, it costs less. Those
/// that a word index found only up to `crossing`.
fn reads_named_keys(
    path: &table::Path,
    crossing: u64,
    mode: VectorSearchMode,
    by: SortedBy,
) -> bool {
    let few = |keys: &Vec<Key>| path.words.is_none() || keys.len() as u64 <= crossing;
    matches!(&path.reach, table::Reach::Keys(keys) if few(keys))
        && read_rows(mode, by, Cheaper::ReadingRows)
}

/// What a search orders its rows by, `ranked` under `USE RANK`.
pub(super) fn sorted_by(ranked: bool) -> SortedBy {
    if ranked {
        SortedBy::Rank
    } else {
        SortedBy::Distance
    }
}

/// What one selected partition of a find does, the one decision execution and EXPLAIN read:
/// whether its filter on rows is served, its countable path, the entries that path reaches
/// counted no further than one past the crossing, the walk's expected cost in units, each row
/// read one and each vector compared a sixteenth, and whether it is read directly through its
/// path.
pub(super) struct Decided {
    pub(super) served: bool,
    pub(super) path: Option<table::Path>,
    pub(super) m: u64,
    pub(super) crossing: u64,
    pub(super) walk: u64,
    pub(super) direct: bool,
}

/// The decision for each of `planned`, from the statement's filter on rows `rest` with the
/// partition's tuple met last as equalities on the key columns at `key`. With no filter on
/// rows a partition is walked and decides nothing. A countable filter is direct as [`read_rows`]
/// says, reading its rows being cheaper while its path reaches no more than the crossing. Rows
/// named by their keys, by which `whole`, the path of the whole filter, reads them, are read
/// directly whatever the partition's own path costs.
pub(super) fn decide(
    asked: &table::Source,
    whole: &table::Path,
    (table, key, rest): (&Table, &[usize], Option<&Expr>),
    planned: &[Planned],
    (mode, k, by): (VectorSearchMode, usize, SortedBy),
) -> Result<Vec<Decided>> {
    let and = |left, right| Expr::BinaryOp {
        left: Box::new(left),
        op: BinOp::And,
        right: Box::new(right),
    };
    let named = reads_named_keys(whole, 0, mode, by);
    let decided = |p: &Planned| {
        let (k, groups) = (k as u64, u64::from(p.groups));
        let compared = match p.route {
            // Each centroid, and each slot of the groups its build's questions needed.
            Route::Indexed if groups > 1 => {
                groups + per(p.probes.into(), p.live, groups).min(p.live)
            }
            _ => p.live,
        };
        let fixed = compared / 16;
        let crossing = crossing(fixed, p.live, k);
        let Some(rest) = rest else {
            let (path, m, walk, direct) = (None, 0, 0, named);
            return Ok(Decided {
                served: true,
                path,
                m,
                crossing,
                walk,
                direct,
            });
        };
        let tuple = key
            .iter()
            .zip(p.tuple.values().unwrap_or_default())
            .map(|(at, value)| {
                let column = table.meta.columns[*at].name.clone();
                let column = Box::new(Expr::Column(ColumnRef {
                    table: None,
                    column,
                }));
                match value {
                    Value::Null => Expr::IsNull {
                        expr: column,
                        negated: false,
                    },
                    value => Expr::BinaryOp {
                        left: column,
                        op: BinOp::Eq,
                        right: Box::new(Expr::Literal(value)),
                    },
                }
            });
        let (served, path) = asked.partition(&tuple.fold(rest.clone(), and), key)?;
        let m = match &path {
            Some(path) => asked.entries(path, crossing.saturating_add(1))?,
            None => 0,
        };
        let walk = fixed.saturating_add(per(3 * u128::from(k), p.live, m.max(1)));
        let cheaper = if m <= crossing {
            Cheaper::ReadingRows
        } else {
            Cheaper::Searching
        };
        let direct = named || path.is_some() && read_rows(mode, by, cheaper);
        Ok(Decided {
            served,
            path,
            m,
            crossing,
            walk,
            direct,
        })
    };
    planned.iter().map(decided).collect()
}

/// `a * b / c`, worked in 128 bits and at most `u64::MAX`, so no LIMIT or size overflows it.
fn per(a: u128, b: u64, c: u64) -> u64 {
    u64::try_from(a.saturating_mul(u128::from(b)) / u128::from(c)).unwrap_or(u64::MAX)
}

/// The most entries a partition's path may reach and be read directly: the largest `m` with
/// `m * m <= fixed * m + 3 * k * live`, the walk's expected cost being its fixed part and three
/// rows read for each of `k` rows asked where one row in `live / m` passes. Compared without
/// dividing.
fn crossing(fixed: u64, live: u64, k: u64) -> u64 {
    let cost = (u128::from(k) * u128::from(live)).saturating_mul(3);
    let fits = |m: u64| u128::from(m) * u128::from(m.saturating_sub(fixed)) <= cost;
    let (f, c) = (fixed as f64, 3.0 * k as f64 * live as f64);
    let mut m = ((f + (f * f + 4.0 * c).sqrt()) / 2.0) as u64;
    while !fits(m) {
        m -= 1;
    }
    while m < u64::MAX && fits(m + 1) {
        m += 1;
    }
    m
}

/// Refuses an INDEXED search to a reader that may see only a part of the partitions' rows.
pub(super) fn check_reader_sees_partitions(
    mode: VectorSearchMode,
    owned: bool,
    index: VectorIndexRef,
) -> Result<()> {
    match mode {
        VectorSearchMode::Indexed if !owned => Err(Error::VectorIndexedNarrowed { index }),
        _ => Ok(()),
    }
}

/// Whether a find under INDEXED is refused before anything is read, and by which kind: a
/// selected partition whose index cannot answer now, or one whose filter on rows nothing serves.
pub(super) fn refusal(
    mode: VectorSearchMode,
    planned: &[Planned],
    decided: &[Decided],
    index: VectorIndexRef,
) -> Option<Error> {
    if let Some(reason) = planned.iter().find_map(|planned| planned.refused_for) {
        return Some(Error::VectorIndexedRouteUnavailable { index, reason });
    }
    let unserved =
        mode == VectorSearchMode::Indexed && decided.iter().any(|decided| !decided.served);
    unserved.then_some(Error::VectorIndexedFilterUnserved { index })
}

/// Keeps the best `most` pairs in distance or rank order, breaking ties by key. With `ties`,
/// keep every pair tied at the cutoff so a later sort can apply its remaining keys.
/// A repeated row has the same value and key, so checking the insertion point suffices.
/// Dropping a pair releases its key immediately. The list keeps its capacity until [`let_go`]
/// replaces it with a smaller list once the extra ties are no longer needed.
pub(super) fn keep<T>(
    best: &mut Vec<(T, Key)>,
    (most, ties): (usize, Option<usize>),
    (value, key): (T, &Key),
    lease: &mut Lease,
    order: impl Fn(&T, &T) -> std::cmp::Ordering,
) -> Result<()> {
    let bytes = |key: &Key| key.as_bytes().len() as u64;
    let before = |(held, by): &(_, Key)| order(held, &value).then(by.cmp(key)).is_lt();
    let beyond = |best: &[(T, Key)], value: &T| {
        let cutoff = ties.and_then(|ties| best.get(ties.checked_sub(1)?));
        cutoff.is_none_or(|(held, _)| order(held, value).is_lt())
    };
    let trim = |best: &mut Vec<(T, Key)>, lease: &mut Lease| {
        while best.len() > most
            && beyond(best, &best[best.len() - 1].0)
            && let Some((_, out)) = best.pop()
        {
            lease.shrink(bytes(&out));
        }
    };
    let at = best.partition_point(before);
    if at >= most && beyond(best, &value) || best.get(at).is_some_and(|(_, held)| held == key) {
        return Ok(());
    }
    lease.reserve(best)?;
    lease.grow(bytes(key))?;
    best.insert(at, (value, key.clone()));
    trim(best, lease);
    Ok(())
}

/// Lets go, at once, of the pairs `best` holds past its `most` when ties stop being held, and of
/// the room they grew it to: a list just large enough for what is left, taken first, replaces
/// it, so that nothing read after is charged beside room no pair uses.
pub(super) fn let_go(best: &mut Vec<(Value, Key)>, most: usize, lease: &mut Lease) -> Result<()> {
    let past = most.min(best.len());
    for (_, out) in best.drain(past..) {
        lease.shrink(out.as_bytes().len() as u64);
    }
    if best.capacity() > best.len() {
        let slot = size_of::<(Value, Key)>();
        lease.grow((best.len() * slot) as u64)?;
        let mut fresh = Vec::with_capacity(best.len());
        fresh.append(best);
        let large = std::mem::replace(best, fresh).capacity();
        lease.shrink((large * slot) as u64);
    }
    Ok(())
}

/// Reads a filter for the partitions it selects.
pub(super) struct Scope<'a> {
    pub(super) table: &'a Table,
    /// The name the statement gives the table, which its filter may qualify a column with.
    qualifier: &'a str,
    /// Where each PARTITION_KEY column is in a row, in declared order.
    pub(super) key: Vec<usize>,
    pub(super) ctx: EvalContext<'a>,
    reader: &'a Reader,
    /// What the keys of the partitions the filter names hold.
    held: RefCell<Lease>,
    /// Each `$name` beside a key column that nothing is bound to, as it is met; its column is
    /// left open. A search refuses such a name before it asks; `explain` binds nothing, lists
    /// every partition and names the last.
    pub(super) unbound: RefCell<Vec<String>>,
    /// Past the most tuples, each case's values for each key column it lists, sorted.
    lists: RefCell<Vec<Listed>>,
}

/// One case's values for each key column it lists, sorted.
type Listed = Vec<(usize, Vec<Value>)>;

impl<'a> Scope<'a> {
    /// The scope of the partitions of `vector`, a VECTOR column of `table`.
    pub(super) fn new(
        table: &'a Table,
        qualifier: &'a str,
        vector: &VectorColumn,
        given: &Given<'a>,
    ) -> Self {
        let key = vector.partition_key.iter();
        let key = key.filter_map(|name| table.meta.columns.iter().position(|c| c.name == *name));
        Scope {
            table,
            qualifier,
            key: key.collect(),
            ctx: given.ctx,
            reader: given.gateway.identity(),
            held: RefCell::new(given.quota.lease(0, "partition tuples").unwrap()),
            unbound: RefCell::default(),
            lists: RefCell::default(),
        }
    }

    /// Whether a partition's key tuple can pass some case of the filter: one binary search for
    /// each listed key column of each case. Every tuple can below the most tuples.
    pub(super) fn matches(&self, tuple: &Key) -> bool {
        let (lists, values) = (self.lists.borrow(), tuple.values().unwrap_or_default());
        let holds = |(at, list): &(usize, Vec<Value>)| {
            let value = values.get(*at);
            value.is_some_and(|value| list.binary_search_by(|v| sort_order(v, value)).is_ok())
        };
        lists.is_empty() || lists.iter().any(|case| case.iter().all(holds))
    }

    pub(super) fn context_leads(&self) -> bool {
        let context = self.table.rules.context_column;
        context.is_some() && context == self.key.first().copied()
    }

    /// The partitions to search, and whether `filter` does more than select them, so that some
    /// row of them may not pass it: a filter on rows, which fills `Nearest::filtered`.
    ///
    /// The partitions are, for each case of the filter, the key of the values it gives the
    /// leading key columns, which every partition with those values begins with; every one for
    /// no filter, more than 4,096 keys, or a case that gives the first key column no value or
    /// gives one through a `$name` with no value. It may select too much and never too little:
    /// the filter is still applied to every row. When the reader's Context is the leading key
    /// column they are narrowed first to its own Contexts, so that nothing of another is read
    /// or counted: `None` when none is left.
    pub(super) fn keys(&self, filter: Option<&Expr>) -> Result<(Option<Vec<Key>>, bool)> {
        let scope = Names::of(self.qualifier, &self.table.meta.columns);
        let reading = filter::read(
            filter,
            &Columns {
                scope: &scope,
                table: None,
            },
            &self.ctx,
        )?;
        if reading.cases.is_empty() {
            return Ok((None, false));
        }
        // A case searches the reader's Contexts, those it names among them when it names some:
        // none in every case leaves nothing to search, however the table is partitioned.
        let context = self.table.rules.context_column;
        if let (Some(own), Some(context)) = (&self.reader.contexts, context) {
            let mine = |v: &Value| matches!(v, Value::Uuid(id) if sees_context(self.reader, Some(ContextId(*id))));
            let none = |case: &Vec<_>| match case.iter().find(|(at, _)| *at == context) {
                Some((_, Fact::Among { values, .. })) => !values.iter().any(mine),
                _ => own.is_empty(),
            };
            if reading.cases.iter().all(none) {
                return Ok((None, false));
            }
        }
        let open = reading
            .unbound
            .iter()
            .filter(|(at, _)| self.key.contains(at));
        self.unbound
            .borrow_mut()
            .extend(open.map(|(_, name)| name.clone()));
        let (mut tuples, mut every, mut on_rows) = (Vec::new(), false, false);
        for case in &reading.cases {
            let mut each = vec![Vec::new()];
            for at in &self.key {
                let Some((_, Fact::Among { values, .. })) = case.iter().find(|(c, _)| c == at)
                else {
                    break;
                };
                // Past the most keys a case names its partitions by the values before.
                if each.len() * values.len() > MOST_CASES {
                    break;
                }
                let more = each.iter().flat_map(|tuple: &Vec<Value>| {
                    values
                        .iter()
                        .map(|value| [tuple, std::slice::from_ref(value)].concat())
                });
                each = more.collect();
            }
            every |= each[0].is_empty();
            on_rows |= each[0].is_empty() || case.len() > each[0].len();
            tuples.extend(each);
            every |= tuples.len() > MOST_CASES;
            on_rows |= tuples.len() > MOST_CASES;
        }
        let every = every || !self.unbound.borrow().is_empty();
        let mut held = self.held.borrow_mut();
        for case in reading.cases.iter().filter(|_| every) {
            let mut lists = Vec::new();
            for (place, at) in self.key.iter().enumerate() {
                if let Some((_, Fact::Among { values, .. })) = case.iter().find(|(c, _)| c == at) {
                    let bytes = values
                        .iter()
                        .map(|v| size_of::<Value>() as u64 + heap_bytes(v));
                    held.grow(bytes.sum::<u64>() + 64)?;
                    let mut values = values.clone();
                    values.sort_by(sort_order);
                    lists.push((place, values));
                }
            }
            self.lists.borrow_mut().push(lists);
        }
        let on_rows = filter.is_some() && on_rows || reading.parts.iter().any(|p| p.kept.is_some());
        let mut keys = Vec::new();
        for leading in tuples.iter().filter(|_| !every) {
            held.grow(crate::store::encoded_len(leading) as u64)?;
            held.reserve(&mut keys)?;
            keys.push(Key::from_values(leading, &[])?);
        }
        // A partition is named once, and not again under a key that begins as another does.
        keys.sort();
        keys.dedup_by(|later, kept| later.starts_with(kept));
        let Some(own) = self
            .reader
            .contexts
            .as_ref()
            .filter(|_| self.context_leads())
        else {
            return Ok((Some(keys), on_rows));
        };
        held.grow((own.len() * (17 + size_of::<Key>())) as u64)?;
        let own = (own.iter()).map(|context| Key::from_values(&[Value::Uuid(context.0)], &[]));
        let own = own.collect::<Result<Vec<_>>>()?;
        let named = if keys.is_empty() { &own } else { &keys };
        let mine = |key: &&Key| own.iter().any(|own| key.starts_with(own));
        let bytes = |k: &Key| k.as_bytes().len() + size_of::<Key>();
        held.grow(named.iter().filter(mine).map(bytes).sum::<usize>() as u64)?;
        let named: Vec<Key> = named.iter().filter(mine).cloned().collect();
        Ok(((!named.is_empty()).then_some(named), on_rows))
    }
}
