//! Shared by `behaviour/alter.rs` and `operation_counts/alter.rs` and `limits/alter.rs`.

use crate::support;
use contextdb::{Database, params};
use support::words;

/// Whether a printed declaration says this clause: the clause's words, one after the other.
pub fn says(declaration: &str, clause: &str) -> bool {
    let (text, clause) = (words(declaration), words(clause));
    text.windows(clause.len()).any(|window| window == clause)
}

/// How many rows the stores of the two tests below hold, and how many letters each row's
/// large value has: 3,200,000 bytes that do not shrink when stored.
pub const ROWS: i64 = 400;

pub const LETTERS: usize = 8_000;

pub const PUT_IN: u64 = ROWS as u64 * LETTERS as u64;

/// Writes a large text into `column` of rows 1 to 400 of `table`, a hundred rows to a commit.
/// The rows are inserted when `insert` says so, and updated otherwise. The text of a row is a
/// function of its number and `seed`.
pub fn fill(db: &Database, table: &str, column: &str, insert: bool, seed: i64) {
    let sql = if insert {
        format!("INSERT INTO {table} (id, {column}) VALUES ($id, $text)")
    } else {
        format!("UPDATE {table} SET {column} = $text WHERE id = $id")
    };
    for first in (1..=ROWS).step_by(100) {
        let tx = db.transaction().expect("begin");
        for id in first..first + 100 {
            let text = support::letters(seed + id, LETTERS);
            tx.execute(&sql, &params! { "id" => id, "text" => text })
                .unwrap_or_else(|error| panic!("{sql}\nwas refused for row {id}: {error:?}"));
        }
        tx.commit().expect("commit a hundred rows");
    }
}
