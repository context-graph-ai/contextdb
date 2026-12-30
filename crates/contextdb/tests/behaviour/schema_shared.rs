//! A change to one table is seen by every check that reads it from another. A declaration whose
//! commit fails is in `crash/schema_shared.rs`.

use crate::support;
use crate::support::schema_shared::*;
use contextdb::{Error, Value, params};

#[test]
fn a_check_on_a_child_sees_its_parent_after_the_parent_was_altered() {
    let db = support::open(&support::folder("parent-altered"));
    support::run(
        &db,
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE)",
    );
    support::run(
        &db,
        "CREATE TABLE kids (id INTEGER PRIMARY KEY, code TEXT REFERENCES parents(code))",
    );
    support::run(&db, "INSERT INTO parents VALUES (1, 'a'), (2, 'b')");
    support::run(&db, "INSERT INTO kids VALUES (10, 'a')");
    support::run(&db, "ALTER TABLE parents ADD COLUMN note TEXT");
    support::run(&db, "ALTER TABLE parents RENAME COLUMN code TO label");
    support::run(&db, "INSERT INTO kids VALUES (11, 'b')");
    let missing = support::refusal(&db, "INSERT INTO kids VALUES (12, 'zzz')");
    assert!(
        matches!(missing, Error::ParentRowMissing { .. }),
        "a child whose parent value does not exist is refused after the parent's ALTER: {missing:?}"
    );
    let held = support::refusal(&db, "DELETE FROM parents WHERE id = 1");
    assert!(
        matches!(held, Error::RowStillReferenced { .. }),
        "a parent row a child refers to is not deleted after the parent's ALTER: {held:?}"
    );
    let dropped = support::refusal(&db, "DROP TABLE parents");
    assert!(
        matches!(dropped, Error::TableStillReferenced { .. }),
        "a table a child refers to is not dropped after its ALTER: {dropped:?}"
    );
    assert_eq!(count(&db, "kids"), 2, "the child rows are untouched");
    support::run(&db, "DROP TABLE kids");
    support::run(&db, "DROP TABLE parents");
    assert!(support::names(&db).is_empty(), "both tables are dropped");
}

/// Runs `sql` for each row 1 to 60, with `$id` and the vector `$v` of that row.
fn fill(db: &contextdb::Database, sql: &str) {
    for n in 1..=60 {
        let args = params! {"id" => n, "v" => Value::Vector(support::gathered(n, 8))};
        db.execute(sql, &args).unwrap();
    }
}

#[test]
fn vector_counts_after_a_vector_column_is_dropped_no_longer_count_it() {
    let folder = support::folder("vector-column-dropped");
    let db = support::open(&folder);
    support::declare_docs(&db, 8, "INDEXING_THRESHOLD 100");
    support::run(
        &db,
        "CREATE TABLE late (id INTEGER PRIMARY KEY, w VECTOR(8) INDEXING_THRESHOLD 100)",
    );
    support::load_docs(&db, 1..=60, "a", |n| support::gathered(n, 8));
    fill(&db, "INSERT INTO late VALUES ($id, $v)");
    support::maintenance(&db);
    // `late.w` has the highest VECTOR number; once dropped and reopened, `x` takes it.
    support::run(&db, "ALTER TABLE late DROP COLUMN w");
    let db = support::reopen(db, &folder);
    support::run(
        &db,
        "ALTER TABLE late ADD COLUMN x VECTOR(8) INDEXING_THRESHOLD 100",
    );
    assert_eq!(
        indexes(&db, "late"),
        (0, 0),
        "the column that took the dropped one's number holds none of its vectors"
    );
    assert_eq!(
        indexes(&db, "docs").0,
        60,
        "the other column keeps its own count"
    );
    // Its own 60 rows are under its threshold of 100.
    fill(&db, "UPDATE late SET x = $v WHERE id = $id");
    support::maintenance(&db);
    assert_eq!(
        indexes(&db, "late"),
        (60, 0),
        "60 vectors are under the threshold of 100"
    );
    assert_eq!(indexes(&db, "docs").0, 60, "the other column is unchanged");
}
