//! Shared by `behaviour/propagation.rs` and `operation_counts/propagation.rs`.

use crate::support;
use contextdb::Value;
use support::Run;

/// The status of every row of a table, in key order.
pub fn statuses(on: &impl Run, table: &str) -> Vec<String> {
    support::rows(on, &format!("SELECT status FROM {table} ORDER BY id"))
        .into_iter()
        .map(|row| match row.as_slice() {
            [Value::Text(status)] => status.clone(),
            other => panic!("a status of {table} came back as {other:?}"),
        })
        .collect()
}

/// `count` times one status.
pub fn all(status: &str, count: usize) -> Vec<String> {
    vec![status.to_owned(); count]
}
