//! Shared by `behaviour/kept_counts.rs` and `operation_counts/kept_counts.rs`.

use crate::support;
use contextdb::{QueryResult, Value};
use std::collections::HashMap;
use support::Run;

/// Counts the rows of `table` that pass `filter`, with `given` bound, and asserts that the count
/// is the number of rows the same filter returns; gives the count's answer and that number.
pub fn count_of_rows(
    on: &impl Run,
    (table, filter): (&str, &str),
    given: &HashMap<String, Value>,
    when: &str,
) -> (QueryResult, u64) {
    let found = on.run(&format!("SELECT id FROM {table} WHERE {filter}"), given);
    let rows = found.expect("the rows of a filter").rows().len();
    let count = on.run(
        &format!("SELECT COUNT(*) FROM {table} WHERE {filter}"),
        given,
    );
    let count = count.expect("the count of a filter");
    assert_eq!(
        count.rows(),
        [[Value::Int64(rows as i64)]],
        "{when}: COUNT(*) WHERE {filter}, beside the {rows} rows the filter returns"
    );
    (count, rows as u64)
}
