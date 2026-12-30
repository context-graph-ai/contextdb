//! Shared by `behaviour/vectors/statements.rs` and `operation_counts/vectors/statements.rs`.

use crate::support;
use contextdb::{Database, params};
use support::Run;

pub const DIMENSION: usize = 8;

/// Declares a table like `docs` under another name, with these clauses after `VECTOR(8)`.
pub fn declare(db: &Database, table: &str, clauses: &str) {
    support::run(
        db,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, \
             tag INTEGER NOT NULL, v VECTOR({DIMENSION}) {clauses})"
        ),
    );
}

/// Inserts rows with these numbers: row `n` under the context `c<n % 3>`.
pub fn fill(on: &impl Run, table: &str, numbers: std::ops::RangeInclusive<i64>) {
    for n in numbers {
        let inserted = on.run(
            &format!("INSERT INTO {table} (id, ctx, tag, v) VALUES ($id, $ctx, $tag, $v)"),
            &params! {
                "id" => n, "ctx" => format!("c{}", n % 3), "tag" => n % 50,
                "v" => support::vector(n, DIMENSION),
            },
        );
        if let Err(error) = inserted {
            panic!("row {n} of {table} was refused: {error:?}");
        }
    }
}
