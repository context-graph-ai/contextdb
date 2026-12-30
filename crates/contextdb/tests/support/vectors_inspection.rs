//! Shared by `behaviour/vectors/inspection.rs` and `operation_counts/vectors/inspection.rs`.

use crate::support;
use contextdb::Value;

pub fn int(number: i64) -> Value {
    Value::Int64(number)
}

/// A search of `docs` with this filter and mode, with nothing bound.
pub fn searched(filter: Option<&str>, mode: &str) -> String {
    support::by_mode(filter, mode, 10)
}
