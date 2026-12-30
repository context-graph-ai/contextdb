//! The rules of writing rows: a row a statement has changed is not met by it again, a long indexed
//! value stays findable beside an assigned one, and no statement changes a key. What an UPDATE and
//! a DELETE write is in `operation_counts/updates.rs`, and the memory they hold in
//! `limits/updates.rs`.

use crate::support;
use contextdb::{Error, InSave, KeyHelp, Value, params};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use support::Run;

#[test]
fn an_update_or_delete_over_more_than_a_batch_changes_each_row_once_and_keeps_every_count() {
    // 1,200 rows are two batches (the first reads 1,024): a row the first batch changes lands
    // where the second still has to read, and a statement that met it again would move it again.
    const ROWS: i64 = 1200;
    let db = support::open(&support::folder("update-along-what-it-finds-by"));
    support::run(
        &db,
        "CREATE TABLE moves (k INTEGER PRIMARY KEY, \
         place INTEGER NOT NULL, g INTEGER NOT NULL, UNIQUE (g, k)) MAINTAIN COUNT (g)",
    );
    support::run(&db, "CREATE INDEX moves_place ON moves (place)");
    let tx = db.transaction().expect("begin");
    for n in 1..=ROWS {
        tx.execute(
            "INSERT INTO moves (k, place, g) VALUES ($n, $n, $g)",
            &params! { "n" => n, "g" => n % 7 },
        )
        .expect("insert a row");
    }
    tx.commit().expect("commit");
    // The rows the store should hold, as (k, place, g).
    let mut model: Vec<[i64; 3]> = (1..=ROWS).map(|n| [n, n, n % 7]).collect();
    // Asserts the rows, and that each count of `g` is the rows of that `g` and read none.
    let agree = |model: &[[i64; 3]], when: &str| {
        let wanted: Vec<Vec<Value>> = model
            .iter()
            .map(|r| vec![Value::Int64(r[0]), Value::Int64(r[1])])
            .collect();
        let found = support::rows(&db, "SELECT k, place FROM moves ORDER BY k");
        support::assert_same_rows(&found, &wanted, when);
        for g in 0..7_i64 {
            let count = support::run(&db, &format!("SELECT COUNT(*) FROM moves WHERE g = {g}"));
            let rows = model.iter().filter(|r| r[2] == g).count() as i64;
            assert_eq!(
                count.rows(),
                [[Value::Int64(rows)]],
                "{when}: count of g = {g}"
            );
            assert_eq!(
                count.rows_examined(),
                0,
                "{when}: rows read to count g = {g}"
            );
        }
    };

    // Each statement finds its rows by the index it assigns, and moves them inside the range it
    // reads; `Some(n)` is the delta to `place`, `None` a DELETE.
    type Statement = (&'static str, fn(&[i64; 3]) -> bool, Option<i64>);
    let statements: [Statement; 5] = [
        (
            "UPDATE moves SET place = place + 1000 WHERE place >= 1 AND place <= 1200",
            |_| true,
            Some(1000),
        ),
        (
            "UPDATE moves SET place = place + 100 WHERE place > 0",
            |_| true,
            Some(100),
        ),
        (
            "UPDATE moves SET place = place + 300 WHERE place >= 1400 AND place < 2000",
            |r| (1400..2000).contains(&r[1]),
            Some(300),
        ),
        (
            "UPDATE moves SET place = place - 50 WHERE place > 50",
            |_| true,
            Some(-50),
        ),
        (
            "DELETE FROM moves WHERE place >= 2100",
            |r| r[1] >= 2100,
            None,
        ),
    ];
    for (sql, matches, delta) in statements {
        let hit = model.iter().filter(|r| matches(r)).count() as u64;
        let done = support::run(&db, sql);
        assert_eq!(done.rows_affected(), hit, "rows changed by {sql}");
        match delta {
            Some(place) => {
                for r in model.iter_mut().filter(|r| matches(r)) {
                    r[1] += place;
                }
            }
            None => model.retain(|r| !matches(r)),
        }
        assert!(hit > 0, "{sql} matched no row");
        agree(&model, sql);
        assert_eq!(
            support::int(&db, "SELECT COUNT(*) FROM moves"),
            model.len() as i64
        );
    }
    // Two statements in one transaction, downwards.
    let tx = db.transaction().expect("begin");
    for _ in 0..2 {
        let done = support::run(&tx, "UPDATE moves SET place = place - 50 WHERE place > 50");
        assert_eq!(done.rows_affected(), model.len() as u64);
        model.iter_mut().for_each(|r| r[1] -= 50);
    }
    tx.commit().expect("commit");
    agree(&model, "after two moves down in a transaction");
}

#[test]
fn an_update_of_one_indexed_column_leaves_a_long_value_of_another_found_by_equality() {
    // Values of 3,000 bytes that differ only in their last ten.
    let long = |id: i64| format!("{}{id:010}", "v".repeat(2990));
    let db = support::open(&support::folder("update-beside-a-long-indexed-value"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT NOT NULL, body TEXT NOT NULL)",
    );
    support::run(&db, "CREATE INDEX notes_label ON notes (label)");
    support::run(&db, "CREATE INDEX notes_body ON notes (body)");
    for id in 1..=3_i64 {
        db.execute(
            "INSERT INTO notes (id, label, body) VALUES ($id, $label, $body)",
            &params! { "id" => id, "label" => format!("label-{id}"), "body" => long(id) },
        )
        .expect("insert a note with a long indexed value");
    }
    // The ids and labels of the notes whose body equals the long value of `id`.
    let by_body = |id: i64| {
        db.execute(
            "SELECT id, label FROM notes WHERE body = $body",
            &params! { "body" => long(id) },
        )
        .expect("read by the long value")
        .rows()
        .to_vec()
    };
    let note = |id: i64, label: &str| vec![vec![Value::Int64(id), support::text(label)]];
    for id in 1..=3 {
        support::assert_same_rows(
            &by_body(id),
            &note(id, &format!("label-{id}")),
            "as inserted",
        );
    }

    let changed = support::run(&db, "UPDATE notes SET label = 'moved' WHERE id = 2");
    assert_eq!(changed.rows_affected(), 1);
    let changed = support::run(
        &db,
        "UPDATE notes SET label = 'found' WHERE label = 'label-3'",
    );
    assert_eq!(changed.rows_affected(), 1);

    support::assert_same_rows(&by_body(1), &note(1, "label-1"), "the note left alone");
    support::assert_same_rows(&by_body(2), &note(2, "moved"), "the note changed by key");
    support::assert_same_rows(&by_body(3), &note(3, "found"), "the note changed by index");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 3);
    assert_eq!(
        support::int(&db, "SELECT id FROM notes WHERE label = 'moved'"),
        2
    );
    assert!(support::rows(&db, "SELECT id FROM notes WHERE label = 'label-2'").is_empty());
    let body = support::rows(&db, "SELECT body FROM notes WHERE id = 2");
    assert_eq!(body, vec![vec![support::text(&long(2))]]);
}

/// Asserts that a statement was refused because a row would get another primary key: of which
/// table and column, and with which help. `row` is the key of the row and the value refused,
/// where one row can be named.
fn assert_key_refused(
    refused: &Error,
    (table, column, help): (&str, &str, KeyHelp),
    row: Option<(&str, &str)>,
    what: &str,
) {
    match refused {
        Error::ImmutablePrimaryKey {
            table: of,
            column: at,
            key,
            new_value,
            help: way,
        } => {
            assert_eq!(
                (of.as_str(), at.as_str(), *way),
                (table, column, help),
                "{what}: the refusal names the column of the key and what to write instead"
            );
            if let Some(row) = row {
                assert_eq!(
                    (key.as_str(), &**new_value),
                    row,
                    "{what}: the refusal names the row and the value"
                );
            }
        }
        other => panic!("{what}: a statement that changes a key was refused as {other:?}"),
    }
}

#[test]
fn an_update_that_would_change_a_key_is_refused_and_changes_nothing() {
    use KeyHelp::{DeleteAndInsert as Update, LeaveOutOfSet as Upsert};
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    // The code of a trigger and of a schedule: each writes a row, then changes a key.
    let heard: Arc<Mutex<Vec<bool>>> = Arc::default();
    let code = |id: i64| {
        let heard = heard.clone();
        move |save: &InSave<'_>| -> contextdb::Result<()> {
            save.execute("INSERT INTO log VALUES ($id)", &params! { "id" => id })?;
            let changed = save.execute("UPDATE t SET k = 9 WHERE k = 1", &params! {});
            heard
                .lock()
                .unwrap()
                .push(matches!(changed, Err(Error::ImmutablePrimaryKey { .. })));
            changed.map(drop)
        }
    };
    let (in_trigger, in_schedule) = (code(100), code(200));
    options.trigger("rekey", move |save, _| in_trigger(save));
    options.schedule("rekey_later", in_schedule);
    let db = support::open_with(&support::folder("key-never-changes"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE t (k INTEGER PRIMARY KEY, code INTEGER UNIQUE, v TEXT NOT NULL)",
        "INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three')",
        "CREATE TABLE pairs (a TEXT, b INTEGER, v TEXT, PRIMARY KEY (a, b))",
        "INSERT INTO pairs VALUES ('x', 1, 'x1'), ('x', 2, 'x2'), ('y', 1, 'y1')",
        "CREATE TABLE log (id INTEGER PRIMARY KEY)",
        "CREATE TABLE by_code (id INTEGER PRIMARY KEY)",
        "CREATE TABLE by_sql (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER rekey ON by_code WHEN INSERT",
        "CREATE FUNCTION rekey_sql AS 'UPDATE t SET k = 9 WHERE k = 1'",
        "CREATE TRIGGER rekey_by_sql AFTER INSERT ON by_sql FOR EACH ROW EXECUTE FUNCTION rekey_sql()",
        "CREATE SCHEDULE later EVERY 10 SECONDS EXECUTE CALLBACK rekey_later",
    ]);
    let stored = |on: &dyn Fn(&str) -> Vec<Vec<Value>>| {
        [
            "SELECT k, code, v FROM t ORDER BY k",
            "SELECT a, b, v FROM pairs ORDER BY a, b",
            "SELECT id FROM log ORDER BY id",
            "SELECT id FROM by_code ORDER BY id",
            "SELECT id FROM by_sql ORDER BY id",
        ]
        .map(on)
    };
    let all = || stored(&|sql| support::rows(&db, sql));
    let before = all();

    type Case = (
        &'static str,
        (&'static str, &'static str, KeyHelp),
        Option<(&'static str, &'static str)>,
    );
    let cases: [Case; 13] = [
        (
            "UPDATE t SET k = 7 WHERE k = 1",
            ("t", "k", Update),
            Some(("1", "7")),
        ),
        (
            "UPDATE t SET v = 'moved', k = 2 WHERE k = 1",
            ("t", "k", Update),
            Some(("1", "2")),
        ),
        (
            "UPDATE t SET k = 7 WHERE code = 20",
            ("t", "k", Update),
            Some(("2", "7")),
        ),
        ("UPDATE t SET k = k + 1", ("t", "k", Update), None),
        (
            "UPDATE t SET k = 3 - k WHERE k IN (1, 2)",
            ("t", "k", Update),
            None,
        ),
        (
            "UPDATE t SET k = 7 WHERE k IN (1, 2)",
            ("t", "k", Update),
            None,
        ),
        // Row 1 keeps its key, and the others would not.
        ("UPDATE t SET k = 1", ("t", "k", Update), None),
        (
            "UPDATE pairs SET b = 3 WHERE a = 'x' AND b = 2",
            ("pairs", "b", Update),
            Some(("x, 2", "3")),
        ),
        (
            "UPDATE pairs SET a = 'z', v = 'moved' WHERE a = 'y'",
            ("pairs", "a", Update),
            Some(("y, 1", "z")),
        ),
        (
            "INSERT INTO t VALUES (1, 11, 'new') ON CONFLICT (k) DO UPDATE SET k = 7",
            ("t", "k", Upsert),
            Some(("1", "7")),
        ),
        (
            "INSERT INTO t VALUES (8, 20, 'new') ON CONFLICT (code) DO UPDATE SET k = 8, v = 'new'",
            ("t", "k", Upsert),
            Some(("2", "8")),
        ),
        // The first row is inserted before the second meets its row.
        (
            "INSERT INTO t VALUES (8, 80, 'new'), (3, 31, 'new') ON CONFLICT (k) DO UPDATE SET k = k + 1",
            ("t", "k", Upsert),
            Some(("3", "4")),
        ),
        (
            "INSERT INTO pairs VALUES ('x', 1, 'new') ON CONFLICT (a, b) DO UPDATE SET b = 5",
            ("pairs", "b", Upsert),
            Some(("x, 1", "5")),
        ),
    ];
    for (sql, names, row) in &cases {
        let commit = support::watermark(&db);
        assert_key_refused(&support::refusal(&db, sql), *names, *row, sql);
        assert_eq!(all(), before, "{sql}: a refused statement changes no row");
        assert_eq!(
            support::watermark(&db),
            commit,
            "{sql}: and commits nothing"
        );
    }

    // In a transaction each is refused by the statement, and what the others wrote is committed.
    let tx = db.transaction().unwrap();
    support::run(&tx, "UPDATE t SET v = 'ONE' WHERE k = 1");
    let staged = stored(&|sql| support::rows(&tx, sql));
    for (sql, names, row) in &cases {
        assert_key_refused(&support::refusal(&tx, sql), *names, *row, sql);
        let now = stored(&|sql| support::rows(&tx, sql));
        assert_eq!(now, staged, "{sql}: the transaction is as it was before");
    }
    // A row the transaction itself inserted has its key from then on.
    support::run(&tx, "INSERT INTO t VALUES (4, 40, 'four')");
    let sql = "UPDATE t SET k = 5 WHERE k = 4";
    assert_key_refused(
        &support::refusal(&tx, sql),
        ("t", "k", Update),
        Some(("4", "5")),
        sql,
    );
    support::run(&tx, "DELETE FROM t WHERE k = 4");
    support::run(&tx, "UPDATE t SET v = 'one' WHERE k = 1");
    support::run(&tx, "INSERT INTO log VALUES (1)");
    tx.commit().unwrap();
    let mut wanted = before;
    wanted[2] = vec![vec![Value::Int64(1)]];
    assert_eq!(
        all(),
        wanted,
        "the statements that were not refused are committed"
    );

    // A trigger's code or function that changes a key refuses the commit that fired it.
    for table in ["by_code", "by_sql"] {
        let sql = format!("INSERT INTO {table} VALUES (1)");
        let refused = match support::refusal(&db, &sql) {
            Error::TriggerFunctionFailed { error, .. } if table == "by_sql" => *error,
            refused => refused,
        };
        assert_key_refused(&refused, ("t", "k", Update), Some(("1", "9")), &sql);
        assert_eq!(
            all(),
            wanted,
            "{sql}: neither the row nor what the trigger wrote is there"
        );
    }
    // A schedule's run is refused as a whole, and SHOW SCHEDULES says that its code failed.
    now.store(110, Ordering::SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(
        all(),
        wanted,
        "a refused run of a schedule leaves nothing it wrote"
    );
    assert_eq!(
        *heard.lock().unwrap(),
        [true; 2],
        "the trigger's code and the schedule's were each refused by the UPDATE, once"
    );
    let schedules = support::run(&db, "SHOW SCHEDULES");
    let failure = schedules
        .columns()
        .iter()
        .position(|c| c.as_str() == "last_failure");
    assert_eq!(
        schedules.rows()[0][failure.unwrap()],
        support::text("code failed"),
        "SHOW SCHEDULES says why the run is still due"
    );

    // An assignment that leaves every key as it is goes through.
    for (sql, changed) in [
        ("UPDATE t SET k = k, v = 'same'", 3),
        ("UPDATE t SET k = 2, v = 'same' WHERE code = 20", 1),
        (
            "UPDATE pairs SET a = 'x', b = b + 0, v = 'same' WHERE a = 'x'",
            2,
        ),
        (
            "INSERT INTO t VALUES (3, 3, 'new') ON CONFLICT (k) DO UPDATE SET k = 3, v = 'met'",
            1,
        ),
        (
            "INSERT INTO t VALUES (9, 10, 'new') ON CONFLICT (code) DO UPDATE SET k = 1, v = 'met'",
            1,
        ),
    ] {
        assert_eq!(
            support::run(&db, sql).rows_affected(),
            changed,
            "{sql}: no key changes"
        );
    }
    let values = |sql: &str| {
        support::rows(&db, sql)
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        values("SELECT v FROM t ORDER BY k"),
        ["met", "same", "met"].map(support::text)
    );
    assert_eq!(
        support::ids(&db, "SELECT k FROM t ORDER BY k"),
        [1, 2, 3],
        "each row is under the key it had"
    );
    assert_eq!(
        values("SELECT v FROM pairs ORDER BY a, b"),
        ["same", "same", "y1"].map(support::text)
    );
}
