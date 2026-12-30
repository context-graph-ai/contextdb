//! Shared by `behaviour/spilled_sorts.rs` and `limits/memory.rs`.

use crate::support;
use contextdb::{Database, params};

pub const MIB: usize = 1 << 20;

/// 36 notes of 512 KB, so that a reader of 16 MiB cannot hold them all. The body of
/// each has two words, and the last alone the word `blue`.
pub fn notes_past_the_memory(name: &str) -> (std::path::PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::open(&folder);
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, page TEXT, v VECTOR(2))";
    support::run(&db, table);
    for id in 1..=36_i64 {
        let colour = if id == 36 { "blue" } else { "grey" };
        let note = params! { "id" => id, "body" => format!("red {colour}"), "page" => ".".repeat(512 << 10) };
        db.execute(
            "INSERT INTO notes VALUES ($id, $body, $page, [1.0, 0.0])",
            &note,
        )
        .unwrap();
    }
    (folder, db)
}
