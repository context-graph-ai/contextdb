//! The operations counted for the subject of `behaviour/alter.rs`.

use crate::support;
use contextdb::{DatabaseOpenOptions, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use support::Call;

#[test]
fn adding_a_column_writes_no_row_again() {
    // 2,000 rows of 500 letters: a million bytes of rows.
    const ROWS: i64 = 2_000;
    const LETTERS: usize = 500;
    let folder = support::folder("added-column-writes");
    let (written, counting) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let mut options = DatabaseOpenOptions::default();
    let (bytes, on) = (written.clone(), counting.clone());
    options.storage = Some(support::storage(move |call| {
        if let (Call::Write(_, data), true) = (call, on.load(Ordering::SeqCst)) {
            bytes.fetch_add(data.len() as u64, Ordering::SeqCst);
        }
    }));
    let db = support::open_with(&folder, options).expect("open the store through a door");
    support::run(
        &db,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
    );
    for first in (1..=ROWS).step_by(500) {
        let tx = db.transaction().expect("begin");
        for id in first..first + 500 {
            let body = support::letters(id, LETTERS);
            tx.execute(
                "INSERT INTO t (id, body) VALUES ($id, $body)",
                &params! { "id" => id, "body" => body },
            )
            .unwrap_or_else(|error| panic!("row {id} was refused: {error:?}"));
        }
        tx.commit().expect("commit five hundred rows");
    }

    counting.store(true, Ordering::SeqCst);
    support::run(
        &db,
        "ALTER TABLE t ADD COLUMN tag TEXT NOT NULL DEFAULT 'new'",
    );
    counting.store(false, Ordering::SeqCst);
    let written = written.load(Ordering::SeqCst);
    let rows = ROWS as u64 * LETTERS as u64;
    assert!(
        written > 0 && written < rows / 4,
        "adding a column wrote {written} bytes to the data file of a table whose rows hold \
         {rows} bytes"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t WHERE tag = 'new'"),
        ROWS
    );
    assert_eq!(
        support::rows(&db, "SELECT body, tag FROM t WHERE id = 1234"),
        [[
            support::text(&support::letters(1234, LETTERS)),
            support::text("new")
        ]]
    );
}
