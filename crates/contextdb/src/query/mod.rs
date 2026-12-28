//! query: answers a SELECT from one table or from none: which rows to read and through which
//! index, the filter, the select list, GROUP BY with COUNT, SUM, MIN, MAX and AVG, HAVING,
//! ROW_NUMBER, DISTINCT, ORDER BY, LIMIT and OFFSET, and a similarity search, whose rows the
//! vector part finds. It holds the one expression evaluator, and counts exactly the rows it
//! reads.
//!
//! It never changes anything.

mod aggregate;
mod best_match;
mod cursor_rows;
mod explain;
mod expression;
mod expression_check;
mod filter;
mod graph;
mod join;
mod maintained_count;
mod question;
mod rank;
mod read_limits;
mod result;
mod row_visibility;
mod rows_for_write;
mod select;
mod shortlist;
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
pub(crate) use expression::{EvalContext, Kept, eval, most_bytes, reads, scope, sort_order, takes};
pub(crate) use expression_check::check_route_condition;
pub(crate) use filter::names_one_row;
pub(crate) use join::split_into_terms;
pub(crate) use read_limits::{
    Breaker, Connected, Measurements, Reports, Stop, Verify, Work, check_read_limit,
};
pub use read_limits::{ReadLimits, ReadPhase, ReadProgress, ReadProgressObserver};
pub use result::QueryResult;
pub(crate) use result::{row_bytes, row_overhead};
/// Lets writer admission reject an invalid grant table before removing old events.
pub(crate) use row_visibility::check_write_grant_table;
pub(crate) use row_visibility::{Gateway, Reader, Visible, admin};
pub(crate) use rows_for_write::{
    Asked, FindBy, Found, batch_for_write, named_keys, path_by_words, walk_for_write,
};
pub(crate) use select::run;
pub(crate) use show::{DISK_LIMIT_FIELDS, Push, disk_row};
pub(crate) use statement_statistics::Statements;
pub(crate) use subquery::{Subquery, SubqueryResult, Values, Writing, tables_read};
pub(crate) use table::{Place, equal, index_place, resumed};
