//! Shared by `behaviour/statement_record.rs` and `operation_counts/counted_work.rs` and `limits/statement_limits.rs`.

use crate::support;
use contextdb::{Database, QueryResult};
use support::Run;

pub fn membership_rows(db: &contextdb::Database, into: &str, suffix: &str, count: i64) {
    for first in (0..count).step_by(1000) {
        let rows = (first..first + 1000)
            .map(|n| format!("({n}{suffix})"))
            .collect::<Vec<_>>()
            .join(",");
        support::run(db, &format!("INSERT INTO {into} VALUES {rows}"));
    }
}

/// The timestamp text of row `id`: one second a row.
pub fn at(id: i64) -> String {
    format!(
        "2026-01-01T{:02}:{:02}:{:02}Z",
        id / 3600,
        id / 60 % 60,
        id % 60
    )
}

/// How often a statement of the record of statements ran, and the rows it read.
pub fn recorded(db: &Database, form: &str) -> Vec<(i64, i64)> {
    let lines = support::shown(db, "SHOW STATEMENT_STATISTICS");
    let of_form = lines
        .iter()
        .filter(|line| support::word(line, "statement") == form);
    of_form
        .map(|line| {
            (
                support::whole(line, "calls"),
                support::whole(line, "rows_examined"),
            )
        })
        .collect()
}

pub fn counted(db: &Database, run: impl FnOnce() -> QueryResult) -> (usize, u64, u64) {
    let before = db.work_done().unwrap().rows_read;
    let found = run();
    let read = db.work_done().unwrap().rows_read - before;
    (found.rows().len(), found.rows_examined(), read)
}

/// Stores these rows of `notes`, a thousand to a statement, each as `row` writes it.
pub fn insert_notes(
    db: &Database,
    rows: std::ops::RangeInclusive<i64>,
    row: impl Fn(i64) -> String,
) {
    for some in rows.map(row).collect::<Vec<_>>().chunks(1000) {
        support::run(db, &format!("INSERT INTO notes VALUES {}", some.join(",")));
    }
}

/// The first two notes of `acme` with the word, by time. An index gives them in that order, which
/// runs against their keys. Of its 1,000 notes the three with the word come last.
pub fn first_two_of_a_partition(name: &str) -> QueryResult {
    let db = support::open(&support::folder(name));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, customer TEXT, at INTEGER, body TEXT)",
        "CREATE INDEX notes_customer ON notes (customer, at)",
    ]);
    insert_notes(&db, 1..=2_000, |n| {
        let customer = ["other", "acme"][n as usize % 2];
        let gate = [1, 201, 401].contains(&n) || n % 200 == 0;
        let word = if gate { "gate" } else { "refund" };
        format!("({n}, '{customer}', {}, '{word}')", 5_000 - n)
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    support::run(
        &db,
        "WITH n AS (SELECT id, customer, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY at) \
         AS k FROM notes WHERE body @@ 'gate') \
         SELECT id, k FROM n WHERE customer = 'acme' AND k <= 2",
    )
}
