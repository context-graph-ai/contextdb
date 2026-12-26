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

