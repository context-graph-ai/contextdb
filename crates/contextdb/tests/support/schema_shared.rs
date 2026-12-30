//! Shared by `behaviour/schema_shared.rs` and `crash/schema_shared.rs`.

use crate::support;

pub fn count(db: &contextdb::Database, table: &str) -> i64 {
    support::int(db, &format!("SELECT COUNT(*) FROM {table}"))
}

/// What `SHOW VECTOR_INDEXES` says of the table's one column: its vectors and its index bytes.
pub fn indexes(db: &contextdb::Database, table: &str) -> (i64, i64) {
    let shown = support::shown(db, "SHOW VECTOR_INDEXES");
    let row = shown
        .iter()
        .find(|r| support::word(r, "table") == table)
        .unwrap();
    (
        support::whole(row, "vector_count"),
        support::whole(row, "durable_index_bytes"),
    )
}
