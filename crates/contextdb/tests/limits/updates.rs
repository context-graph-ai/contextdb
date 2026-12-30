//! The memory and disk limits for the subject of `behaviour/updates.rs`.

use crate::support;
use crate::support::updates::*;
use contextdb::{Database, DatabaseOpenOptions, Error, params};

/// Asserts that a statement over many rows was not refused, and gives its result. A refusal by
/// the memory limit says who asked and for how much: that is what holding the rows twice
/// looks like.
fn fits(outcome: contextdb::Result<contextdb::QueryResult>, what: &str) -> contextdb::QueryResult {
    match outcome {
        Ok(result) => result,
        Err(Error::MemoryLimitExceeded {
            operation,
            requested_bytes,
            available_bytes,
            ..
        }) => panic!(
            "{what} did not fit a limit with room for what it stages and an eighth more: \
             `{operation}` asked for {requested_bytes} bytes with {available_bytes} left"
        ),
        Err(other) => panic!("{what} was refused: {other:?}"),
    }
}

#[test]
fn an_update_and_a_delete_hold_one_batch_beside_what_they_stage() {
    // Sixteen batches of a thousand rows: an eighth of what the statement stages is room for
    // two batches and for no more than an eighth of a second copy of the matched rows.
    const ROWS: i64 = 16_000;
    const ROOMY: usize = 512 * MIB;
    let folder = support::folder("many-rows-one-batch");
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes(ROOMY as u64);
    let db = support::open_with(&folder, options).expect("open the store under a limit");
    support::run(
        &db,
        "CREATE TABLE small (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, tag TEXT NOT NULL)",
    );
    // Row `id` holds `n = id % 1000`.
    for from in (0..ROWS).step_by(1000) {
        let rows: Vec<String> = (from..from + 1000)
            .map(|id| format!("({id}, {}, 'tag-{}')", id % 1000, id % 7))
            .collect();
        let tx = db.transaction().expect("begin");
        support::run(
            &tx,
            &format!("INSERT INTO small (id, n, tag) VALUES {}", rows.join(", ")),
        );
        tx.commit().expect("commit a thousand rows");
    }
    let sum = |on: &Database| support::int(on, "SELECT SUM(n) FROM small");
    let before = sum(&db);
    assert_eq!(before, ROWS / 1000 * (999 * 1000 / 2));

    // What a statement stages is held by its transaction until the commit. This runs the
    // statement in a transaction under the roomy limit, reads what the transaction holds once
    // the statement has returned, and rolls back.
    let staged_by = |sql: &str| -> usize {
        let tx = db.transaction().expect("begin");
        let idle = support::used(&db);
        let changed = fits(tx.execute(sql, &params! {}), sql);
        assert_eq!(changed.rows_affected(), ROWS as u64, "{sql}");
        // Separate the fixed transaction workspace from the staged row data.
        let staged = support::used(&db) - idle - support::raw::DRAIN_BYTES;
        tx.rollback();
        staged
    };
    // Sets a limit with room for what the statement stages and an eighth of that again: one
    // batch of a thousand rows is a sixteenth of the rows and fits in the eighth, and a second
    // copy of the 16,000 matched rows does not fit at all.
    let limit_for = |staged: usize| {
        assert!(
            staged > ROWS as usize * 8,
            "a statement over {ROWS} rows staged {staged} bytes"
        );
        let limit = support::used(&db) + support::limit_commit_bytes() + staged + staged / 8;
        db.set_memory_limit(limit as u64).expect("set the limit");
    };

    let saved = support::rows(&db, "SELECT * FROM small ORDER BY id");
    db.set_memory_limit((support::used(&db) + support::limit_work_bytes() + (32 << 10)) as u64)
        .unwrap();
    assert!(matches!(
        db.execute("UPDATE small SET n = n + 1", &params! {}),
        Err(contextdb::Error::MemoryLimitExceeded { .. })
    ));
    db.set_memory_limit(ROOMY as u64).unwrap();
    assert_eq!(support::rows(&db, "SELECT * FROM small ORDER BY id"), saved);
    let update = "UPDATE small SET n = n + 1 WHERE tag <> 'none'";
    limit_for(staged_by(update));
    let changed = fits(db.execute(update, &params! {}), update);
    assert_eq!(changed.rows_affected(), ROWS as u64);
    // Each row was changed, and changed once.
    assert_eq!(sum(&db), before + ROWS);
    assert_eq!(support::int(&db, "SELECT MIN(n) FROM small"), 1);
    assert_eq!(support::int(&db, "SELECT MAX(n) FROM small"), 1000);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM small"), ROWS);

    db.set_memory_limit(ROOMY as u64).expect("lift the limit");
    let delete = "DELETE FROM small WHERE n > 0";
    limit_for(staged_by(delete));
    let removed = fits(db.execute(delete, &params! {}), delete);
    assert_eq!(removed.rows_affected(), ROWS as u64);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM small"), 0);
    assert!(support::rows(&db, "SELECT id FROM small LIMIT 1").is_empty());
}
