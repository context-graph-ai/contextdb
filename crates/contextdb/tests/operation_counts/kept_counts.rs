//! The operations counted for the subject of `behaviour/kept_counts.rs`.

use crate::support;
use crate::support::kept_counts::*;
use contextdb::{Database, Error, params};
use support::Run;

/// The filters every check asks: each `ctx`, and each `ctx` with each `conn`, values that no
/// row has among them.
fn filters() -> Vec<String> {
    let mut filters = Vec::new();
    for ctx in 0..=4_i64 {
        filters.push(format!("ctx = {ctx}"));
        for conn in ["a", "b", "zz"] {
            filters.push(format!("ctx = {ctx} AND conn = '{conn}'"));
        }
    }
    filters
}

/// Asserts that every count of `events` equals the number of rows its filter returns, and
/// returns the rows each count read, in the order of [`filters`]. The whole table's count is
/// checked the same way.
fn counts_agree(on: &impl Run, when: &str) -> Vec<(u64, u64)> {
    let mut read = Vec::new();
    for filter in filters() {
        let (count, rows) = count_of_rows(on, ("events", &filter), &params! {}, when);
        read.push((count.rows_examined(), rows));
    }
    let rows = support::rows(on, "SELECT id FROM events");
    assert_eq!(
        support::int(on, "SELECT COUNT(*) FROM events"),
        rows.len() as i64,
        "{when}: the count of the whole table"
    );
    read
}

/// Asserts the same, and what each count read: a kept count is one stored number and reads
/// nothing (`kept`); a count over an index range of a table that keeps none reads the entries it
/// counts, one for each row it returns, and no row (section 12 item 9).
fn counts_agree_and_read(on: &impl Run, when: &str, kept: bool) {
    let read = counts_agree(on, when);
    for (filter, (read, rows)) in filters().iter().zip(read) {
        let wanted = if kept { 0 } else { rows };
        assert_eq!(
            read,
            wanted,
            "{when}: work of COUNT(*) WHERE {filter}: {} counts {rows} entries and reads no row",
            if kept {
                "a kept count reads none of them: it is one stored number, and it"
            } else {
                "the index range"
            }
        );
    }
}

/// Event `n`: its `ctx` is `n % 4` and its `conn` is `a` or `b`.
fn insert_events(on: &impl Run, numbers: impl IntoIterator<Item = i64>) {
    for n in numbers {
        on.run(
            "INSERT INTO events (id, ctx, conn, note) VALUES ($id, $ctx, $conn, $note)",
            &params! {
                "id" => n, "ctx" => n % 4, "conn" => if n % 3 == 0 { "a" } else { "b" },
                "note" => format!("note-{n}"),
            },
        )
        .expect("insert an event");
    }
}

/// Puts `events` through inserts, updates that move rows between counted groups and updates
/// that do not, deletes, a refused statement, a rolled-back transaction and a transaction that
/// another commit overtook, and asserts after each that every count is the number of rows and
/// read none.
fn counts_follow_every_write(db: &Database, kept: bool) {
    counts_agree_and_read(db, "on the empty table", kept);
    let tx = db.transaction().expect("begin");
    insert_events(&tx, 1..=600);
    // Inside the transaction that wrote the rows the counts are theirs already.
    counts_agree_and_read(&tx, "inside the transaction that inserted", kept);
    tx.commit().expect("commit the events");
    counts_agree_and_read(db, "after inserts", kept);

    // Rows move from one counted group to another, by either counted column and by both.
    support::run(db, "UPDATE events SET ctx = 0 WHERE id <= 50");
    support::run(
        db,
        "UPDATE events SET conn = 'a' WHERE ctx = 2 AND id > 500",
    );
    support::run(db, "UPDATE events SET ctx = 3, conn = 'b' WHERE id > 550");
    counts_agree_and_read(db, "after updates of counted columns", kept);
    // A change to a column no count is over, and rows put under other keys.
    support::run(db, "UPDATE events SET note = 'seen' WHERE ctx = 1");
    support::run(db, "DELETE FROM events WHERE id <= 20");
    insert_events(db, 1001..=1020);
    counts_agree_and_read(db, "after updates of other columns", kept);

    support::run(db, "DELETE FROM events WHERE ctx = 3 AND conn = 'a'");
    support::run(db, "DELETE FROM events WHERE id > 100 AND id <= 130");
    counts_agree_and_read(db, "after deletes", kept);

    // A statement that is refused at its last row counted none of its rows.
    let refusal = support::refusal(
        db,
        "INSERT INTO events (id, ctx, conn) VALUES (2001, 1, 'a'), (2002, 1, 'a'), (200, 1, 'a')",
    );
    assert!(
        matches!(refusal, Error::UniqueViolation { .. }),
        "{refusal:?}"
    );
    let refusal = support::refusal(db, "UPDATE events SET ctx = NULL WHERE ctx = 1");
    assert!(
        matches!(refusal, Error::ColumnNotNullable { .. }),
        "{refusal:?}"
    );
    counts_agree_and_read(db, "after refused statements", kept);

    // A transaction that is rolled back counted nothing, whatever it had staged.
    let tx = db.transaction().expect("begin");
    insert_events(&tx, 3001..=3050);
    support::run(&tx, "DELETE FROM events WHERE ctx = 0");
    support::run(&tx, "UPDATE events SET ctx = 0 WHERE ctx = 2");
    counts_agree_and_read(&tx, "inside the transaction that is rolled back", kept);
    tx.rollback();
    counts_agree_and_read(db, "after a rollback", kept);

    // Two transactions add to one group side by side: the group counts both.
    let tx = db.transaction().expect("begin");
    insert_events(&tx, [4001, 4005]);
    support::run(&tx, "DELETE FROM events WHERE id = 201");
    insert_events(db, [4009, 4013]);
    support::run(db, "DELETE FROM events WHERE id = 205");
    tx.commit().expect("commit beside another commit");
    counts_agree_and_read(db, "after two commits side by side", kept);
}

#[test]
fn a_kept_count_is_the_number_of_rows_after_every_kind_of_write_and_reads_no_row() {
    let folder = support::folder("kept-counts");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, conn TEXT NOT NULL, \
         note TEXT, UNIQUE (ctx, id), UNIQUE (ctx, conn, id)) \
         MAINTAIN COUNT (ctx), (ctx, conn)",
    );
    counts_follow_every_write(&db, true);

    // The counts are in the store: they are the same after reopening, and still read no row.
    support::close(db);
    let db = support::open(&folder);
    counts_agree_and_read(&db, "after reopening", true);
    // The filter that finds the rows reads them; the count beside it does not.
    let rows = support::run(&db, "SELECT id FROM events WHERE ctx = 1");
    assert!(rows.rows().len() > 100);
    assert_eq!(rows.rows_examined(), rows.rows().len() as u64);
}

#[test]
fn a_table_that_declares_no_count_counts_an_index_range_and_reads_no_row() {
    let db = support::open(&support::folder("counted-index-range"));
    support::run(
        &db,
        "CREATE TABLE events (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, conn TEXT NOT NULL, \
         note TEXT)",
    );
    support::run(&db, "CREATE INDEX events_ctx_conn ON events (ctx, conn)");
    counts_follow_every_write(&db, false);

    // A count whose filter the index does not pin has to read rows: by the index's second
    // column alone, and with a term over a column the index does not have.
    for filter in ["conn = 'a'", "ctx = 1 AND note = 'seen'"] {
        let (count, rows) = count_of_rows(&db, ("events", filter), &params! {}, "unpinned");
        assert!(rows > 0, "{filter} returns no row");
        assert!(
            count.rows_examined() >= rows,
            "COUNT(*) WHERE {filter} read {} rows and counted {rows}",
            count.rows_examined(),
        );
    }
}
