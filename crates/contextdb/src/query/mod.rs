//! query: answers a SELECT from one table or from none: which rows to read and through which
//! index, the filter, the select list, GROUP BY with COUNT, SUM, MIN, MAX and AVG, HAVING,
//! ROW_NUMBER, DISTINCT, ORDER BY, LIMIT and OFFSET, and a similarity search, whose rows the
//! vector part finds. It holds the one expression evaluator, and counts exactly the rows it
//! reads.
//!
//! It never changes anything.

mod aggregate;
mod cursor_rows;
mod explain;
mod expression;
mod expression_check;
mod filter;
mod graph;
mod join;
mod maintained_count;
mod rank;
mod read_limits;
mod result;
mod row_visibility;
mod rows_for_write;
mod select;
mod show;
mod show_events;
mod sort;
mod spill;
mod statement_statistics;
mod subquery;
mod subquery_values;
mod table;
mod union;
mod vector_search;
mod window;

pub(crate) use cursor_rows::CursorRows;
pub(crate) use explain::{check_function, explain};
pub(crate) use expression::{EvalContext, Kept, eval, most_bytes, reads, scope, sort_order};
pub(crate) use read_limits::{
    Breaker, Connected, Measurements, Reports, Stop, Verify, Work, limit,
};
pub use read_limits::{ReadLimits, ReadPhase, ReadProgress, ReadProgressObserver};
pub use result::QueryResult;
pub(crate) use result::{handed, result_row, row_overhead};
/// Lets writer admission reject an invalid grant table before removing old events.
pub(crate) use row_visibility::check_write_grant_table;
pub(crate) use row_visibility::{Gateway, Reader, Visible};
pub(crate) use rows_for_write::{Asked, Found, named_keys, rows_for_write, walk_for_write};
pub(crate) use select::run;
pub(crate) use show::{MEMORY_FIELDS, Push, disk_row};
pub(crate) use statement_statistics::Statements;
pub(crate) use subquery::{Subquery, SubqueryResult, Values, tables_read};
pub(crate) use table::{Place, equal, index_place, resumed};

use std::collections::HashMap;

use crate::memory::{Lease, Quota};
use crate::sql::Plan;
use crate::store::{Read, Working};
use crate::types::{Error, Result, Value};
use select::Given;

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
