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

pub(crate) fn result_row(
    row: &[Value],
    held: Option<&mut Lease>,
    gateway: Option<Gateway<'_>>,
) -> Result<()> {
    let bytes = row_overhead(row.len()) + row.iter().map(crate::types::heap_bytes).sum::<u64>();
    if let Some(held) = held {
        held.grow(bytes)?;
    }
    gateway.map_or(Ok(()), |gateway| gateway.result_row(bytes))
}
/// What a statement returned: the column names and rows of a SELECT, or the number of rows a
/// write affected. Its rows stay counted against the memory limit until it is dropped.
pub struct QueryResult {
    report: bool,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    rows_affected: u64,
    rows_examined: u64,
    pages: Option<(u64, u64)>,
    distance_evaluations: u64,
    peak_bytes: Option<u64>,
    /// Never read: held so that the memory the rows take stays counted against the limit, and
    /// dropping it with the result gives that memory back.
    _lease: Option<Lease>,
}

impl fmt::Debug for QueryResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResult")
            .field("columns", &self.columns)
            .field("rows", &self.rows)
            .field("rows_affected", &self.rows_affected)
            .field("rows_examined", &self.rows_examined)
            .field("distance_evaluations", &self.distance_evaluations)
            .field("peak_bytes", &self.peak_bytes)
            .finish_non_exhaustive()
    }
}

impl QueryResult {
    /// Whether this report is rendered one field per line.
    pub fn is_report(&self) -> bool {
        self.report
    }
    /// The column names of a SELECT, in order; empty for a write.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The rows of a SELECT, each a list of values in column order; empty for a write.
    pub fn rows(&self) -> &[Vec<Value>] {
        &self.rows
    }

    /// How many rows a write changed; zero for a SELECT.
    pub fn rows_affected(&self) -> u64 {
        self.rows_affected
    }

    /// How many stored rows the statement read that you may know of, including reads for
    /// writes. For a narrowed handle those are the rows it asked for and may see; any other
    /// handle is given every row read, those read for the table's rules among them. The same
    /// on every run over the same store: a whole-table `COUNT(*)` reads none, a lookup by key
    /// reads one. Speed is guarded in tests by this number, never by a time.
    pub fn rows_examined(&self) -> u64 {
        self.rows_examined
    }

    /// The pages a read session found in its cache and the pages it read from the file, as
    /// Postgres counts hits and reads; the counts are per statement, not summed over the session.
    /// `None` where no read session counted them, and on a handle [`QueryResult::peak_bytes`] is
    /// withheld from: both move with rows it may not see.
    pub fn pages(&self) -> Option<(u64, u64)> {
        self.pages
    }

    /// How many distance evaluations a similarity search made to produce this result: the
    /// group centroids it compared with the vector searched for, the binary codes it estimated, the
    /// stored vectors it screened through their one-byte copies, and the rows whose distance
    /// it worked out. An exact count, the same on every run over the same store, and zero for
    /// any other statement. A narrowed reader counts only visible rows compared. A search that
    /// used the index usually made fewer than the same search under `USE VECTOR EXACT`, and can
    /// make more: where it leaves few groups out, or
    /// goes over its binary codes again because rows were turned away, the binary codes it estimates
    /// come to more than the stored vectors EXACT screens.
    pub fn distance_evaluations(&self) -> u64 {
        self.distance_evaluations
    }

    /// The highest charged bytes while this statement ran; withheld on a narrowed handle.
    /// Reads measure their statement leases; writes measure the handle's total.
    pub fn peak_bytes(&self) -> Option<u64> {
        self.peak_bytes
    }

    /// This result with the peak of `quota`, which only an administrator is given, as the pages.
    pub(crate) fn measured(mut self, quota: &Quota, reader: &Reader) -> Self {
        let peak = Some(quota.peak_bytes());
        (self.peak_bytes, self.pages) = match reader.is_admin() {
            true => (peak, self.pages),
            false => (None, None),
        };
        self
    }

    pub(crate) fn answer(columns: Vec<String>, rows: Vec<Vec<Value>>, held: Lease) -> Self {
        QueryResult {
            columns,
            rows,
            _lease: Some(held),
            ..Self::affected(0)
        }
    }

    /// The result of a write that changed `rows` rows.
    pub(crate) fn affected(rows: u64) -> QueryResult {
        QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: rows,
            rows_examined: 0,
            pages: None,
            distance_evaluations: 0,
            peak_bytes: Some(0),
            report: false,
            _lease: None,
        }
    }
}

/// What a read hands out once all its work is done, unless an erasure cut its view off first.
pub(crate) fn handed<T>(result: Result<T>, view: Option<&crate::store::View>) -> Result<T> {
    view.map_or(Ok(()), Read::valid)?;
    result
}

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

fn columns_bytes(slots: usize, strings: impl Iterator<Item = usize>) -> u64 {
    (slots * size_of::<String>() + strings.sum::<usize>()) as u64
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

/// The memory a row of this many values takes before any text, JSON or vector in it.
pub(crate) fn row_overhead(values: usize) -> u64 {
    (size_of::<Vec<Value>>() + values * size_of::<Value>()) as u64
}
