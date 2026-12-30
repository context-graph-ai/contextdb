//! Shared by `behaviour/vectors/search.rs` and `operation_counts/vectors/search.rs`.

use crate::support;
use contextdb::Database;

/// Inserts these rows of `docs` in one transaction: row `n` with its scattered vector, under
/// the context `ctx(n)`.
pub fn insert_committed(
    db: &Database,
    numbers: impl IntoIterator<Item = i64>,
    dimension: usize,
    ctx: impl Fn(i64) -> String,
) {
    let tx = db.transaction().expect("begin");
    support::insert_docs(&tx, numbers, dimension, ctx);
    tx.commit().expect("commit");
}
