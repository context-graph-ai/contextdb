//! Shared by `behaviour/vectors/index.rs` and `operation_counts/vectors/index.rs` and `limits/vectors/index.rs`.

use crate::support;
use contextdb::{QueryResult, Value};

pub const DIMENSION: usize = 16;

/// The clause under which a partition of 2,000 rows is cut into groups.
pub const GROUPED: &str = "INDEXING_THRESHOLD 1000";

/// Question `j`: a vector near one of the eight directions the rows are scattered around.
pub fn question(j: i64) -> Vec<f32> {
    support::gathered(50_000 + j, DIMENSION)
}

pub fn all(_: &[Value]) -> bool {
    true
}

pub fn gathered(n: i64) -> Vec<f32> {
    support::gathered(n, DIMENSION)
}

pub fn lists(partition: &support::Shown) -> Value {
    support::field(partition, "lists").clone()
}

/// The bytes the first vector index holds on disk.
pub fn index_bytes(db: &contextdb::Database) -> i64 {
    let index = support::shown(db, "SHOW VECTOR_INDEXES").remove(0);
    support::whole(&index, "durable_index_bytes")
}

/// The test of a stored row that `tag = 7 AND id <= upto` makes.
pub fn tagged(upto: i64) -> impl Fn(&[Value]) -> bool + Copy {
    move |row: &[Value]| matches!((&row[0], &row[2]), (Value::Int64(id), Value::Int64(7)) if *id <= upto)
}

/// The answers and the counted work of one statement under AUTO and under EXACT.
pub fn auto_and_exact(
    db: &contextdb::Database,
    filter: Option<&str>,
    query: &[f32],
) -> [QueryResult; 2] {
    ["AUTO", "EXACT"].map(|mode| support::answer(db, &support::by_mode(filter, mode, 10), query))
}

/// A vector a thousandth of the way from the question `q` to row `n`'s: nearer it than any row.
pub fn nearer(q: &[f32], n: i64) -> Vec<f32> {
    let moved = support::vector(n, DIMENSION);
    q.iter().zip(moved).map(|(q, m)| q + 0.001 * m).collect()
}

/// The answer rows and both work counters.
pub fn answer_with_work(result: &QueryResult) -> (&[Vec<Value>], u64, u64) {
    (
        result.rows(),
        result.rows_examined(),
        result.distance_evaluations(),
    )
}

/// A find's units: rows read and distances evaluated.
pub fn work(found: &QueryResult) -> u64 {
    found.rows_examined() + found.distance_evaluations()
}
