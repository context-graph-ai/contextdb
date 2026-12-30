//! Shared by `behaviour/explain.rs` and `operation_counts/explain.rs`.

use contextdb::Database;

/// What `explain` says of a statement. It must answer.
pub fn explained<A>(db: &Database<A>, sql: &str) -> String {
    db.explain(sql)
        .unwrap_or_else(|error| panic!("{sql}\nwas not explained: {error:?}"))
        .to_string()
}
