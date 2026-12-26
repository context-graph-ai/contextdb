//! query: answers a SELECT from one table or from none: which rows to read and through which
//! index, the filter, the select list, GROUP BY with COUNT, SUM, MIN, MAX and AVG, HAVING,
//! ROW_NUMBER, DISTINCT, ORDER BY, LIMIT and OFFSET, and a similarity search, whose rows the
//! vector part finds. It holds the one expression evaluator, and counts exactly the rows it
//! reads.
//!
//! It never changes anything.

mod aggregate;
mod cursor_rows;
mod expression_check;
mod maintained_count;
pub(crate) use cursor_rows::CursorRows;
mod explain;
mod expression;
mod filter;
mod graph;
mod rows_for_write;
mod show;
pub(crate) use show::Push;
mod join;
mod rank;
mod read_limits;
mod result;
mod select;
mod show_events;
mod sort;
mod spill;
mod statement_statistics;
mod subquery_values;
mod vector_search;
pub(crate) use statement_statistics::Statements;
mod row_visibility;
mod subquery;
mod table;
mod union;
mod window;

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::path::Path;
use std::time::Duration;

pub(crate) use expression::{EvalContext, Kept, eval, most_bytes, reads, scope, sort_order};
/// Lets writer admission reject an invalid grant table before removing old events.
pub(crate) use row_visibility::check_write_grant_table;
pub(crate) use row_visibility::{Gateway, Reader, Visible};
pub(crate) use rows_for_write::{Asked, Found, named_keys, rows_for_write, walk_for_write};
pub(crate) use explain::{check_function, explain};
pub(crate) use show::{MEMORY_FIELDS, disk_row};
pub(crate) use subquery::tables_read;
pub(crate) use table::equal;
pub(crate) use table::{Place, index_place, resumed};

use crate::memory::Owned;
use crate::memory::{Lease, Quota};
use crate::schema::Catalog;
use crate::sql::Plan;
use crate::store::{Read, View, Working};
use crate::system::{Clock, MachineClock, Signal};
use crate::types::{ColumnType, Error, MemoryLimit, Result, Value, VerifyReport};
use crate::user_texts::{OpenOption, WhyUnused};
use select::Given;
use std::sync::atomic::{AtomicU64, Ordering};

/// Answers one planned SELECT from one store, for the reader of `gateway`.
///
/// The statement is answered by the row sources `select::select` puts one above the other. At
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
    if let Some(shown) = show::show(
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
            result_row(&row, Some(&mut held), Some(gateway))?;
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
    let (columns, source) = select::select(select, &given, &mut graph_columns, &mut filter_lease)?;
    let result = collect(columns, &*source, quota, gateway)?;
    gateway.breaker().last_look()?;
    Ok(result)
}

fn collect(
    columns: Vec<String>,
    source: &dyn select::Source,
    quota: &Quota,
    gateway: Gateway<'_>,
) -> Result<QueryResult> {
    let bytes = columns_bytes(columns.capacity(), columns.iter().map(String::capacity));
    let mut held = quota.lease(bytes, "materialize_answer")?;
    let mut rows = Vec::new();
    source.rows(&mut held, &mut |row, bytes, held| {
        gateway.result_row(bytes)?;
        held.room(&mut rows, usize::MAX)?;
        rows.push(row);
        Ok(true)
    })?;
    Ok(QueryResult::answer(columns, rows, held))
}

/// A prepared subquery's values or a refusal deferred until it is reached.
pub(crate) enum SubqueryResult {
    /// The completed scalar or membership values.
    Values(subquery_values::List),
    /// A user refusal held until the outer expression reaches this result.
    Raised {
        /// The shared decoded message, allocated during parsing and planning.
        message: std::sync::Arc<str>,
    },
}

/// A subquery keyed by its starting position, with the type known before its rows are read.
pub(crate) struct Subquery {
    at: usize,
    column_type: Option<ColumnType>,
    result: SubqueryResult,
}

pub(crate) type Values = Vec<Subquery>;

/// Refuses `statement`, by its name, to a handle that declared a narrowing.
pub(crate) fn admin(reader: &Reader, statement: Option<&str>) -> Result<()> {
    let statement = statement.filter(|_| !reader.is_admin()).map(str::to_owned);
    statement.map_or(Ok(()), |statement| Err(Error::AdminRequired { statement }))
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

/// The values of the SELECTs inside the INSERT, UPDATE or DELETE `plan` that `write` is run
/// with, as [`run`] would read them from `read`, each read once before the write changes a row
/// and held in `held`.
pub(crate) fn written(
    plan: &Plan,
    write: Writing<'_>,
    read: &dyn Read,
    held: &mut Lease,
) -> Result<Values> {
    let mut ctx = EvalContext::new(write.params, write.now, write.kept);
    let room = Working::new(read.committed());
    ctx.disk = Some(&room);
    let given = Given {
        params: write.params,
        gateway: write.gateway,
        read,
        quota: write.quota,
        ctx,
        named: None,
        bound: None,
    };
    subquery::written(plan, &given, held)
}

