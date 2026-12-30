//! Shared by `behaviour/history.rs` and `limits/history.rs`.

use crate::support;
use contextdb::{Database, params};

/// A table with the clause given and row 1 written, then updated `updates` times.
pub fn updated(db: &Database, table: &str, clause: &str, updates: i64) {
    let create =
        format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, n INTEGER, body TEXT) {clause}");
    support::run(db, &create);
    let body = support::large_text(support::Kind::Scattered, 1, 20_000);
    let insert = format!("INSERT INTO {table} VALUES (1, 0, $body)");
    db.execute(&insert, &params! { "body" => body }).unwrap();
    for n in 1..=updates {
        support::run(db, &format!("UPDATE {table} SET n = {n} WHERE id = 1"));
    }
}
