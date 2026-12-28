//! What a statement would do, told by EXPLAIN with no row read; the same checks are made of a
//! function's statement when it is declared.

use std::cell::RefCell;
use std::collections::HashMap;

use super::expression::EvalContext;
use super::select::{self, Given};
use super::shortlist::Shortlist;
use super::show::{key_columns, key_object, mode_name};
use super::vector_search::{self, Scope, Search};
use super::{Gateway, Visible};
use super::{filter, subquery, table};
use crate::memory::{Lease, Quota};
use crate::policy::search::{Size, resolved};
use crate::schema::{Function, RowRead, render};
use crate::sql::{Expr, Plan};
use crate::store::{Key, Read};
use crate::types::{ColumnType, Error, Result, Value, VectorSearchMode, excerpt};
use crate::user_texts::{PlanLine, WhyUnused};
use crate::vector::{self, Nearest, Route};

/// What a statement would do, as text of one `name: value` to a line, made ready as running
/// it makes it with `params` and no row read. For a similarity search: its table and column, the mode asked for and
/// the one in force, the column's `INDEXING_THRESHOLD`, how many partitions the filter selects, and
/// for each of them how it is searched; the path of the filter; then what refuses the search,
/// or `none`. A partition named through a `$name` with no value is not known: every partition
/// is then listed, and the line of their count says so. A narrowed handle is told no count.
/// For any other statement: the path each table is read by, and each count read from a kept
/// number.
pub(crate) fn explain(
    plan: &Plan,
    params: &HashMap<String, Value>,
    gateway: Gateway<'_>,
    read: &dyn Read,
    quota: &Quota,
    (now, parsing): (i64, u64),
) -> Result<crate::Owned<String>> {
    let given = (gateway, read, quota);
    let (said, mut held) = check_and_explain(plan, params, given, (now, Some(parsing)))?;
    if said.is_empty() {
        return Err(Error::ExplainNotSupported);
    }
    let text = said.join("\n");
    drop(said);
    held.shrink(held.bytes().saturating_sub(text.capacity() as u64));
    Ok(crate::Owned::charged(text, held))
}

/// Checks a function's plan without running it. Refuses built-in names and
/// resolves statement references. RAISE is checked without raising its message.
/// Bind each reference with its declared type. Actual values are checked
/// when the trigger or sink runs the plan.
pub(crate) fn check_function(
    function: &Function,
    gateway: Gateway<'_>,
    read: &dyn Read,
    quota: &Quota,
) -> Result<()> {
    let name = &function.declared.name;
    let built_in = crate::sql::AGGREGATES
        .iter()
        .chain(&[
            "raise",
            "row_number",
            "best_match",
            "plainto_tsquery",
            "phraseto_tsquery",
        ])
        .any(|a| a.eq_ignore_ascii_case(name));
    if built_in || super::expression::scalar(name).is_some() {
        return Err(Error::FunctionBuiltIn {
            name: excerpt(name),
        });
    }
    let mut held = quota.lease(0, "query")?;
    let mut params = HashMap::new();
    let mut has_text = false;
    // SQL requires an identifier after $. In a private copy, a name that begins with a dot marks
    // unknown TEXT without making distinct names equal. LIMIT and OFFSET still use the original
    // names, as does the plan kept for firing.
    let unknown_text = |name: &str| match name.find('.') {
        Some(dot) => name[dot..].to_owned(),
        None => format!("..{name}"),
    };
    let mut bind = |name: String, column_type| -> Result<()> {
        held.grow(crate::memory::node::<(String, Value)>() + name.len() as u64)?;
        // A vector search checks dimension, and LIMIT and OFFSET require a
        // nonnegative integer. No spelling of TEXT represents every possible
        // conversion, so leave the value absent until the row is available.
        let value = match column_type {
            ColumnType::Integer => Value::Int64(0),
            ColumnType::Real => Value::Float64(0.0),
            ColumnType::Boolean => Value::Bool(false),
            ColumnType::Text => {
                has_text = true;
                let unknown = unknown_text(&name);
                held.grow(crate::memory::node::<(String, Value)>() + unknown.len() as u64)?;
                params.insert(unknown, Value::Null);
                Value::Null
            }
            ColumnType::Json => Value::Json(serde_json::Value::Null),
            ColumnType::Timestamp => Value::Timestamp(0),
            ColumnType::TxId => Value::TxId(Default::default()),
            ColumnType::Uuid => Value::Uuid(Default::default()),
            ColumnType::Vector(n) => {
                held.grow((n * size_of::<f32>()) as u64)?;
                Value::Vector(vec![0.0; n])
            }
        };
        params.insert(name, value);
        Ok(())
    };
    if let RowRead::Columns { table, columns } = &function.reads {
        let firing = gateway.policy().require_table(table)?;
        for column in columns {
            let column_type = firing.meta.columns[firing.column(column)?].column_type;
            bind(crate::schema::param_name(table, column), column_type)?;
        }
    }
    for &(name, column_type) in &function.event_values {
        bind(name.to_owned(), column_type)?;
    }
    let mut plan = std::borrow::Cow::Borrowed(&function.plan);
    if has_text {
        held.grow(crate::sql::planning(&function.declared.text))?;
        subquery::parameters(plan.to_mut(), &|name| {
            let unknown = unknown_text(name);
            if params.contains_key(&unknown) {
                *name = unknown;
            }
        });
    }
    check_and_explain(&plan, &params, (gateway, read, quota), (0, None)).map(drop)
}

/// Runs the checks EXPLAIN runs on `plan`, with `params` bound and no row read, and returns the
/// lines EXPLAIN prints for it, with the lease that holds their memory. With no `parsing`, the
/// size of an EXPLAIN's own text, it checks and plans no search.
fn check_and_explain(
    plan: &Plan,
    params: &HashMap<String, Value>,
    (gateway, read, quota): (Gateway<'_>, &dyn Read, &Quota),
    (now, parsing): (i64, Option<u64>),
) -> Result<(Vec<String>, Lease)> {
    let catalog = gateway.policy();
    let named = subquery::tables_read(plan, Some(catalog), None)?;
    let bytes: u64 = named
        .iter()
        .filter_map(|n| catalog.table(n))
        .map(|t| t.heap)
        .sum();
    let held = RefCell::new(quota.lease(3 * (parsing.unwrap_or(0) + bytes), "explanation")?);
    let said = RefCell::new(Vec::new());
    let kept = super::Kept::new(quota.peak_lease("expression evaluation")?);
    let mut ctx = EvalContext::new(params, now, &kept, gateway.breaker());
    (ctx.said, ctx.explained, ctx.held) = (Some(&said), parsing.map(|_| plan), Some(&held));
    let given = Given {
        params,
        gateway,
        read,
        quota,
        ctx,
        named: None,
        bound: None,
    };
    let own = held.borrow().bytes();
    say_statement(plan, &given)?;
    // How a WITH name is read is known once all is bound. A run binds, and then reads the name.
    if !kept.readings.borrow().is_empty() {
        said.take();
        let grown = held.borrow().bytes() - own;
        held.borrow_mut().shrink(grown);
        say_statement(plan, &given)?;
    }
    Ok((said.take(), held.into_inner()))
}

/// Binds `plan` with no row read, and says what a run of it would do.
fn say_statement(plan: &Plan, given: &Given) -> Result<()> {
    let mut filter_lease = given.quota.lease(0, "query")?;
    match plan {
        Plan::Select(select) => {
            select::prepare(select, given, &mut Vec::new(), &mut filter_lease).map(drop)?;
        }
        Plan::Insert(insert) => {
            let table = given.gateway.policy().require_table(&insert.table)?;
            table.insert(insert)?;
            given.ctx.say(|| format!("Insert(table={})", table.name));
        }
        Plan::Delete(delete) => path(given, &delete.table, delete.where_clause.as_ref(), &[])?,
        Plan::Update(update) => {
            let filter = update.where_clause.as_ref();
            path(given, &update.table, filter, &update.assignments)?;
        }
        _ => {}
    }
    subquery::written(plan, given, &mut filter_lease).map(drop)
}

/// Says the path the rows of the table `name` that pass `filter` are read by, with no index
/// over a column `set` assigns walked.
fn path(given: &Given, name: &str, filter: Option<&Expr>, set: &[(String, Expr)]) -> Result<()> {
    let table = given.gateway.policy().require_table(name)?;
    let set = table.targets(set.iter().map(|(name, _)| name))?;
    let mut filter_lease = given.quota.lease(0, "query")?;
    let visible = Visible::new(table, given.gateway, &mut filter_lease)?;
    let source = table::Source::new(filter, &given.ctx, given.read, visible, None);
    source.say(&[], &[], &set)
}

/// Says of an order by clues which rows are read for it and what they can miss.
pub(super) fn say_clues(
    written: usize,
    shortlist: Option<&Shortlist>,
    every: Option<WhyUnused>,
    ctx: &EvalContext,
) -> Result<()> {
    let Some(said) = ctx.said else { return Ok(()) };
    let mut lines = said.take();
    lines.extend((written > 0).then(|| PlanLine::BestMatch { clues: written }.to_string()));
    let rows = every.map_or(PlanLine::LikelyRows, |why| PlanLine::EveryRow { why });
    lines.push(rows.to_string());
    let mut passing = Vec::new();
    for search in shortlist.iter().flat_map(|list| &list.searches).flatten() {
        let (told, may_miss) = searched(search)?;
        lines.push(told);
        if may_miss {
            passing.push(search.table.vector_ref(search.target.vector).to_string());
        }
    }
    let columns = passing.join(" or ");
    lines.push(match columns.is_empty() {
        true => PlanLine::MissesNothing.to_string(),
        false => PlanLine::MayMiss { columns }.to_string(),
    });
    said.replace(lines);
    Ok(())
}

/// The explanation of a similarity search, as it is planned, and whether it can miss a row: whether
/// a partition of it goes by the index.
pub(super) fn searched(search: &Search) -> Result<(String, bool)> {
    let (table, vector, select, given) = (
        search.table,
        search.target.vector,
        search.select,
        search.given,
    );
    let further = usize::from(select.order_by.len() > 1);
    let k = search.most.saturating_add(further);
    let (mode, reader) = (search.mode(), given.gateway.identity());
    let (bound, filter) = vector_search::bound(select, &given.ctx);
    let scope = Scope::new(table, search.qualifier, vector, given);
    // A narrowed handle is told nothing the state of the index decides: no partition is planned.
    let narrowed = !reader.is_admin();
    // It is told by the mode it asks for. Rows in a state the index leaves out are all compared.
    let mut may_miss = narrowed && !search.names_a_state() && mode != VectorSearchMode::Exact;
    let mut lines = vec![
        format!("search: {}", table.vector_ref(vector)),
        format!("requested_mode: {}", mode_name(mode)),
        format!(
            "effective_indexing_threshold: {}",
            vector.effective_indexing_threshold()
        ),
        format!("partition_key_columns: {}", key_columns(vector)),
    ];
    if let Some(n) = vector.probes {
        lines.push(format!("effective_probes: {n} (declared)"));
    }
    if let Some((most, equal)) = bound {
        let op = if equal { "<=" } else { "<" };
        lines.push(format!("distance_bound: {op} {most}"));
    }
    let (keys, on_rows) = scope.keys(filter.as_ref())?;
    let matching = |tuple: &Key| scope.matches(tuple);
    let every = scope.unbound.take().pop();
    // The list is let go with the text made from it; a reader with no partition plans none.
    let mut lease = given.quota.lease(0, "query")?;
    let planned = match &keys {
        Some(scope) if !narrowed && !search.names_a_state() => {
            let nearest = Nearest {
                count: None,
                table: table.id,
                vector: vector.id,
                column: vector,
                mode,
                scope,
                matching: Some(&matching),
                query: &[],
                k,
                ranked: false,
                bound: None,
                filtered: on_rows,
            };
            vector::plan(&nearest, given.read, &mut lease)?
        }
        _ => Vec::new(),
    };

    let names = vector.partition_key.iter().map(String::len).sum::<usize>();
    let fixed = 128 * vector.partition_key.len() + 6 * (64 + size_of::<String>());
    let bytes = planned
        .iter()
        .map(|p| 3 * (6 * (p.tuple.as_bytes().len() + names) + fixed) as u64)
        .sum();
    let held = given.ctx.held.expect("explanation lease");
    held.borrow_mut().grow(bytes)?;
    let allowed: u64 = planned.iter().map(|partition| partition.live).sum();
    // AUTO over fewer vectors than the column's size is EXACT, as the search settles it.
    let size = Size::of(allowed, vector.effective_indexing_threshold());
    let resolved = resolved(mode, size);
    // A narrowed handle is told no count of vectors or partitions.
    if !narrowed {
        lines.insert(2, format!("resolved_mode: {}", mode_name(resolved)));
        lines.insert(4, format!("aggregate_allowed_vectors: {allowed}"));
        lines.push(match &every {
            None => format!("partitions: {}", planned.len()),
            Some(name) => {
                let parameter = name.to_string();
                PlanLine::EveryPartition { parameter }.to_string()
            }
        });
    }
    let mut filter_lease = given.quota.lease(0, "query")?;
    let visible = Visible::new(table, given.gateway, &mut filter_lease)?;
    let left_out = search.excluded_states.clone();
    let source = table::Source::new(filter.as_ref(), &given.ctx, given.read, visible, left_out);
    let source = source.named(search.qualifier);
    let rest = filter.as_ref().filter(|_| on_rows);
    let how = (
        mode,
        k,
        vector_search::sorted_by(search.target.rank.is_some()),
    );
    let whole = source.choose(&[], &[])?;
    let on = (table, &scope.key[..], rest);
    let decided = vector_search::decide(&source, &whole, on, &planned, how)?;
    let refused = vector_search::refusal(mode, &planned, &decided, table.vector_ref(vector));
    for (partition, decided) in planned.iter().zip(&decided) {
        // A direct read goes past the index.
        let route = match partition.route {
            Route::Indexed if partition.groups > 1 && !decided.direct => "indexed",
            _ => "exact",
        };
        may_miss |= route == "indexed";
        let ivf = |number: u32| match partition.groups {
            0 => "none".to_owned(),
            _ => number.to_string(),
        };
        let key = key_object(vector, &partition.tuple);
        lines.extend([
            format!("partition: {key}"),
            format!("  route: {route}"),
            format!("  lists: {}", ivf(partition.groups)),
            format!("  probes: {}", ivf(partition.probes)),
            format!("  live_rows: {}", partition.live),
            format!(
                "  vectors_since_build: {}",
                partition.ungrouped + partition.pending
            ),
        ]);
        // A refusal made when planning has no walk and no cost to print.
        if rest.is_none() || refused.is_some() {
            continue;
        }
        let way = if decided.direct { "direct" } else { "walk" };
        lines.push(format!("  filter_route: {way}"));
        if decided.path.is_some() {
            let (m, crossing) = (decided.m, decided.crossing);
            let m = if m > crossing {
                format!("more than {crossing}")
            } else {
                m.to_string()
            };
            lines.push(format!("  direct_cost: {m}"));
            lines.push(format!("  walk_cost: {}", decided.walk));
        }
    }
    // The path the filter is read by, as its table source says it, when every name has a value.
    if filter.is_some() && every.is_none() {
        source.say(&[], &[], &[])?;
        let said = given.ctx.said.map(|said| said.take()).unwrap_or_default();
        let mut said = said.iter().map(|line| line.trim_start());
        let path = said.next().filter(|path| *path != "Scan");
        lines.push(format!("filter_path: {}", path.unwrap_or("none")));
        lines.extend(said.map(str::to_owned));
        // For a filter of one case that is not countable for a selected partition: the index
        // that would be, by the partition's columns, the columns the case gives values, then
        // one it gives a range.
        let (columns, cases) = (&table.meta.columns, &source.facts()?.cases);
        let case = cases.iter().flatten().filter(|_| cases.len() == 1);
        let (values, ranges): (Vec<_>, Vec<_>) = case
            .filter(|(at, _)| *at < columns.len() && !scope.key.contains(at))
            .partition(|(_, fact)| matches!(fact, filter::Fact::Among { .. }));
        let wanted = values.iter().chain(ranges.first()).map(|(at, _)| at);
        let wanted: Vec<usize> = scope.key.iter().chain(wanted).copied().collect();
        let named: Vec<&str> = wanted.iter().map(|at| &*columns[*at].name).collect();
        let uncountable = rest.is_some() && decided.iter().any(|d| d.path.is_none());
        if (uncountable || planned.is_empty() && path.is_none()) && !wanted.is_empty() {
            let missing = PlanLine::IndexMissing {
                index: render::name(&format!("{}_{}_idx", table.name, named.join("_"))),
                table: render::name(&table.name),
                columns: super::maintained_count::names(table, wanted.into_iter()),
            };
            lines.push(missing.to_string());
        }
    }
    // A narrowed handle is told the refusal that what it may see decides, and no other.
    let owned = source.screen_owned(scope.context_leads());
    let index = table.vector_ref(vector);
    let unseen = vector_search::check_reader_sees_partitions(mode, owned, index).err();
    if unseen.is_some() || !narrowed && keys.is_some() {
        match unseen.or(refused).map(|refused| refused.diagnostic()) {
            Some(told) => {
                lines.push(format!("refusal: {}", told.message));
                lines.extend(told.note.map(|note| format!("note: {note}")));
                lines.extend(told.help.iter().map(|help| format!("help: {help}")));
            }
            None => lines.push("refusal: none".into()),
        }
    }
    Ok((lines.join("\n"), may_miss))
}
