//! Transactions: a transaction reads its own writes, leaves nothing when it does not commit,
//! survives a refused statement, and loses cleanly to a transaction that committed first.

mod support;
use support::count;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use contextdb::{Database, DatabaseOpenOptions, Error, Value};

use support::Call;

#[test]
fn a_transaction_sees_its_own_writes_and_a_dropped_or_rolled_back_one_leaves_nothing() {
    let folder = support::folder("transaction-leaves-nothing");
    // Counts what reaches the data file, so that "leaves nothing" is a number.
    let written = Arc::new(AtomicU64::new(0));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let written = written.clone();
        move |call| {
            if matches!(call, Call::Write(..) | Call::Sync) {
                written.fetch_add(1, Ordering::SeqCst);
            }
        }
    }));
    let db = support::open_with(&folder, options).expect("open");
    support::declare(&db);
    support::insert(&db, 1..=1);
    // Asserts that what was done reached neither the file nor the newest commit.
    let unchanged = |db: &Database, before: u64, newest, what: &str| {
        let wrote = written.load(Ordering::SeqCst);
        assert_eq!(wrote, before, "{what} wrote to the file");
        assert_eq!(
            support::watermark(db),
            newest,
            "{what} moved the newest commit"
        );
    };
    let before = written.load(Ordering::SeqCst);
    let newest = support::watermark(&db);

    // Dropped: it saw its own rows, nobody else did, and nothing reached the file.
    {
        let tx = db.transaction().expect("begin");
        support::insert(&tx, 2..=3);
        support::assert_rows_are(&tx, 1..=3);
        support::assert_rows_are(&db, 1..=1);
        // The transaction is dropped here, uncommitted.
    }
    support::assert_rows_are(&db, 1..=1);
    unchanged(&db, before, newest, "a dropped transaction");

    // Rolled back: the same.
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 2..=3);
    support::run(&tx, "DELETE FROM t WHERE id = 1");
    support::assert_rows_are(&tx, 2..=3);
    tx.rollback();
    support::assert_rows_are(&db, 1..=1);
    unchanged(&db, before, newest, "a rollback");

    // Committed with nothing in it: the same.
    db.transaction()
        .expect("begin")
        .commit()
        .expect("commit an empty transaction");
    unchanged(&db, before, newest, "an empty commit");

    // A transaction that commits something does reach the file, so the count above means it.
    support::insert_together(&db, 2..=3);
    assert!(
        written.load(Ordering::SeqCst) > before,
        "a commit did not reach the file"
    );
    assert!(
        support::watermark(&db) > newest,
        "a commit of rows did not move the newest commit"
    );

    // A statement that finds nothing to change is the same as no statement: run on its own, and
    // as the whole of a transaction that commits.
    let before = written.load(Ordering::SeqCst);
    let newest = support::watermark(&db);
    let nothing = support::run(&db, "DELETE FROM t WHERE id = 404");
    assert_eq!(nothing.rows_affected(), 0);
    unchanged(&db, before, newest, "a DELETE that matched no row");
    let tx = db.transaction().expect("begin");
    support::run(&tx, "DELETE FROM t WHERE id = 404");
    tx.commit()
        .expect("commit a transaction that changed nothing");
    unchanged(
        &db,
        before,
        newest,
        "a transaction whose DELETE matched no row",
    );
    support::assert_rows_are(&support::reopen(db, &folder), 1..=3);
}

#[test]
fn of_two_transactions_inserting_one_key_exactly_one_commits() {
    let folder = support::folder("two-transactions-one-key");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE people (id INTEGER PRIMARY KEY, email TEXT UNIQUE)",
    );
    let people = |id: i64, name: &str| {
        format!("INSERT INTO people (id, email) VALUES ({id}, '{name}@example.org')")
    };

    // Both begin at the same moment and take the same key. The first to commit has it.
    match race(&db, &people(1, "first"), &[&people(1, "second")]) {
        Err(Error::UniqueViolation { table, column, .. }) => {
            assert_eq!((table.as_str(), column.as_str()), ("people", "id"));
        }
        other => panic!("the second transaction to take key 1 got {other:?}"),
    }

    // The same for a value of a unique column under two different keys.
    match race(&db, &people(2, "shared"), &[&people(3, "shared")]) {
        Err(Error::UniqueViolation { table, column, .. }) => {
            assert_eq!((table.as_str(), column.as_str()), ("people", "email"));
        }
        other => panic!("the second transaction to take the email got {other:?}"),
    }

    // Two that take nothing from each other both commit, though each began before the other
    // committed.
    race(&db, &people(4, "four"), &[&people(5, "five")])
        .expect("a transaction that conflicts with nothing commits");

    // A table with no primary key has no key for rows to collide on: both commit, as in
    // Postgres, and both rows are there.
    support::run(&db, "CREATE TABLE notes (body TEXT)");
    let (one, two) = (
        "INSERT INTO notes (body) VALUES ('one')",
        "INSERT INTO notes (body) VALUES ('two')",
    );
    race(&db, one, &[two])
        .unwrap_or_else(|error| panic!("the second insert into a table with no key: {error:?}"));
    assert_eq!(
        support::rows(&db, "SELECT body FROM notes ORDER BY body"),
        [
            [Value::Text("one".to_owned())],
            [Value::Text("two".to_owned())]
        ]
    );

    // A transaction that inserts a key and deletes it again leaves the key empty, but another
    // handle took the key meanwhile: its commit is refused as a conflict, and the other handle's
    // row stands among the winners below.
    let tx = db.transaction().expect("begin");
    support::run(&tx, "INSERT INTO people VALUES (6, 'six@example.org')");
    support::run(&tx, "DELETE FROM people WHERE id = 6");
    support::run(&db, "INSERT INTO people VALUES (6, 'six@example.org')");
    match tx.commit() {
        Err(Error::ConditionalUpdateConflict { count }) => assert_eq!(count, 1),
        other => panic!("a transaction whose key was taken meanwhile: {other:?}"),
    }

    // The stored rows are exactly the winners'.
    let text = |s: &str| Value::Text(s.to_owned());
    assert_eq!(
        support::rows(&db, "SELECT id, email FROM people ORDER BY id"),
        [
            [Value::Int64(1), text("first@example.org")],
            [Value::Int64(2), text("shared@example.org")],
            [Value::Int64(4), text("four@example.org")],
            [Value::Int64(5), text("five@example.org")],
            [Value::Int64(6), text("six@example.org")],
        ]
    );
}

/// Each trigger would take the conflict away before the last check of the commit could meet it.
#[test]
fn a_lost_key_unique_value_or_edge_is_refused_before_a_trigger_can_delete_the_first_row() {
    let node = |n: u128| uuid::Uuid::from_u128(n);
    let edge = |id, from, to| format!("({id}, 'edge {id}', '{}', '{}', 'E')", node(from), node(to));
    let by_key = [edge(1, 1, 2), edge(1, 3, 4), "id = 1".into()];
    let named = |id, from| edge(id, from, 9).replace(&format!("edge {id}"), "shared");
    let by_unique_value = [named(1, 1), named(2, 2), "name = 'shared'".into()];
    let by_cycle = [edge(1, 1, 2), edge(2, 2, 1), "id = 1".into()];
    for [first, second, deleted] in [by_key, by_unique_value, by_cycle] {
        let db = support::open(&support::folder("a-trigger-would-delete-the-first-row"));
        let columns = "id INTEGER PRIMARY KEY, name TEXT UNIQUE, source_id UUID NOT NULL,
             target_id UUID NOT NULL, edge_type TEXT NOT NULL";
        // Made first, so that its row is checked first, by the rules of its own table.
        support::run(&db, "CREATE TABLE log (id INTEGER PRIMARY KEY)");
        support::run(&db, &format!("CREATE TABLE edges ({columns}) DAG('E')"));
        let delete = format!("DELETE FROM edges WHERE {deleted}").replace('\'', "''");
        support::run(&db, &format!("CREATE FUNCTION forget AS '{delete}'"));
        let trigger =
            "CREATE TRIGGER logged AFTER INSERT ON log FOR EACH ROW EXECUTE FUNCTION forget()";
        support::run(&db, trigger);
        let insert = |row| format!("INSERT INTO edges VALUES {row}");
        let slower = [&insert(second), "INSERT INTO log VALUES (1)"];
        let refused = race(&db, &insert(first), &slower);
        assert!(
            matches!(
                refused,
                Err(Error::UniqueViolation { .. } | Error::CycleDetected { .. })
            ),
            "{deleted}: {refused:?}"
        );
        assert_eq!(support::int(&db, "SELECT id FROM edges"), 1);
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM edges"), 1);
    }
}

#[test]
fn a_trigger_that_writes_a_key_or_unique_value_another_commit_took_refuses_the_commit() {
    for (written, column) in [("(1, ''second'')", "id"), ("(2, ''first'')", "name")] {
        let db = support::open(&support::folder("a-trigger-writes-what-was-taken"));
        support::run(
            &db,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
        );
        support::run(&db, "CREATE TABLE log (id INTEGER PRIMARY KEY)");
        let function = format!("CREATE FUNCTION note AS 'INSERT INTO t VALUES {written}'");
        support::run(&db, &function);
        let trigger =
            "CREATE TRIGGER logged AFTER INSERT ON log FOR EACH ROW EXECUTE FUNCTION note()";
        support::run(&db, trigger);
        let first = "INSERT INTO t VALUES (1, 'first')";
        match race(&db, first, &["INSERT INTO log VALUES (1)"]) {
            Err(Error::TriggerFunctionFailed { error, .. }) => assert!(
                matches!(&*error, Error::UniqueViolation { column: c, .. } if c == column),
                "{error:?}"
            ),
            other => panic!("{column}: {other:?}"),
        }
        assert_eq!(
            support::int(&db, "SELECT id FROM t WHERE name = 'first'"),
            1
        );
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 1);
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM log"), 0);
    }
}

#[test]
fn of_two_transactions_changing_one_row_the_first_commits_and_the_second_is_refused() {
    let folder = support::folder("two-transactions-one-row");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);

    // Losing the update also rolls back the unrelated insert. Retrying both after the
    // winner commits saves both. In the last case the retry finds no row left to update.
    let cases = [
        (
            "UPDATE t SET tag = 7 WHERE id = 1",
            &[
                UPDATE_1,
                "INSERT INTO t (id, name, tag) VALUES (4, 'row-0000004', 4)",
            ][..],
            &[(1, 7), (2, 2), (3, 3)][..],
            &[(1, 8), (2, 2), (3, 3), (4, 4)][..],
            &[1, 1][..],
        ),
        (
            "UPDATE t SET tag = 9 WHERE id = 2",
            &["DELETE FROM t WHERE id = 2"][..],
            &[(1, 8), (2, 9), (3, 3), (4, 4)][..],
            &[(1, 8), (3, 3), (4, 4)][..],
            &[1][..],
        ),
        (
            "DELETE FROM t WHERE id = 3",
            &["UPDATE t SET tag = 5 WHERE id = 3"][..],
            &[(1, 8), (4, 4)][..],
            &[(1, 8), (4, 4)][..],
            &[0][..],
        ),
    ];
    for (winner, loser, committed, retried, counts) in cases {
        assert_overtaken(race(&db, winner, loser), loser[0]);
        assert_tags(&db, committed, winner);
        let retry = db.transaction().expect("begin");
        for (sql, count) in loser.iter().zip(counts) {
            assert_eq!(support::run(&retry, sql).rows_affected(), *count, "{sql}");
        }
        retry
            .commit()
            .expect("the refused transaction commits on retry");
        assert_tags(&db, retried, loser[0]);
    }

    support::run(
        &db,
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, j JSON, tag INTEGER, at TXID NOT NULL, v VECTOR(1) PARTITION_KEY (at))",
    );
    let mut partitions = Vec::new();
    for id in 1..=2_i64 {
        let tx = db.transaction().unwrap();
        let at = tx.id();
        tx.execute(
            "INSERT INTO guarded VALUES ($id, '1', 0, $at, [1])",
            &contextdb::params! { "id" => id, "at" => Value::TxId(at) },
        )
        .unwrap();
        tx.commit().unwrap();
        partitions.push(Value::Text(format!("{{\"at\":{}}}", at.get())));
    }
    let actual = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR guarded.v");
    assert_eq!(
        actual
            .iter()
            .map(|row| &row["partition_key"])
            .collect::<Vec<_>>(),
        partitions.iter().collect::<Vec<_>>()
    );

    let guard = |tx: &contextdb::Transaction<'_>, value| {
        tx.guard_row_conditions("guarded", "id", &Value::Int64(1), &[("j".into(), value)])
            .unwrap()
    };
    let tx = db.transaction().unwrap();
    assert!(guard(&tx, Value::Json(contextdb::serde_json::json!(1))));
    assert!(guard(&tx, Value::from("1.0")));
    support::run(&db, "UPDATE guarded SET j = '1.0', tag = 1 WHERE id = 1");
    tx.commit()
        .expect("both guards still hold after a separate column changes");
    let tx = db.transaction().unwrap();
    assert!(guard(&tx, Value::from("1")));
    support::run(&db, "UPDATE guarded SET j = '2' WHERE id = 1");
    assert_overtaken(tx.commit(), "a guarded value changed");
}

/// The statement that the second of the two updates of row 1 runs.
const UPDATE_1: &str = "UPDATE t SET tag = 8 WHERE id = 1";

/// Begins two transactions from the same commit, runs `first` in one and `second` in the
/// other, commits the first, and gives what the commit of the second does.
fn race(db: &Database, first: &str, second: &[&str]) -> contextdb::Result<()> {
    let (one, two) = (
        db.transaction().expect("begin"),
        db.transaction().expect("begin"),
    );
    support::run(&one, first);
    for sql in second {
        support::run(&two, sql);
    }
    one.commit().expect("the first of two transactions commits");
    two.commit()
}

/// Asserts that a commit was refused because one row it changed was changed by a commit that
/// came first.
fn assert_overtaken(commit: contextdb::Result<()>, what: &str) {
    match commit {
        Err(error @ Error::ConditionalUpdateConflict { count: 1 }) => {
            let words = "1 row(s) that this transaction had checked were changed by another one before it committed, so nothing was committed; read the rows again and retry";
            assert_eq!(error.to_string(), words, "{what}");
        }
        other => panic!("{what} got {other:?}"),
    }
}

/// Asserts that `t` holds exactly the rows with these ids, each with this tag in place of the
/// one it was inserted with: by its rows, by its kept count, and by its index on `tag`.
fn assert_tags(db: &Database, wanted: &[(i64, i64)], when: &str) {
    let rows: Vec<Vec<Value>> = wanted
        .iter()
        .map(|&(id, tag)| {
            let mut row = support::row(id);
            row[2] = Value::Int64(tag);
            row
        })
        .collect();
    support::assert_same_rows(&support::rows(db, support::SCAN), &rows, when);
    assert_eq!(
        support::int(db, "SELECT COUNT(*) FROM t"),
        wanted.len() as i64,
        "the kept count of t {when}"
    );
    for tag in 0..10 {
        let ids: Vec<[Value; 1]> = wanted
            .iter()
            .filter(|row| row.1 == tag)
            .map(|row| [Value::Int64(row.0)])
            .collect();
        let sql = format!("SELECT id FROM t WHERE tag = {tag} ORDER BY id");
        support::assert_same_rows(&support::rows(db, &sql), &ids, &format!("{sql} {when}"));
    }
}

#[test]
fn a_refused_statement_changes_nothing_and_leaves_the_transaction_usable() {
    let folder = support::folder("refused-statement");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=1);

    let tx = db.transaction().expect("begin");
    support::insert(&tx, 2..=2);

    // Erasure never stages in somebody else's transaction, including an empty selection.
    for sql in ["PURGE FROM t WHERE id = 1", "PURGE FROM t WHERE id = 99"] {
        let error = support::refusal(&tx, sql);
        assert!(
            matches!(
                error,
                Error::RequiresStandaloneExecution { statement: "PURGE" }
            ),
            "{error:?}"
        );
        let words = "PURGE cannot run in a transaction with other statements; run it alone: not in a transaction, nor in a callback";
        assert_eq!(error.to_string(), words);
        support::assert_rows_are(&tx, 1..=2);
        support::assert_rows_are(&db, 1..=1);
    }

    // A key that is taken, by a committed row and by a row of this transaction.
    for taken in [1, 2] {
        let sql = format!("INSERT INTO t (id, name, tag) VALUES ({taken}, 'again', 0)");
        let error = support::refusal(&tx, &sql);
        assert!(
            matches!(&error, Error::UniqueViolation { table, column, .. } if table == "t" && column == "id"),
            "{error:?}"
        );
    }
    // No value where one is required, on the way in and in a change to a stored row.
    for sql in [
        "INSERT INTO t (id, name, tag) VALUES (3, NULL, 3)",
        "UPDATE t SET name = NULL WHERE id = 1",
    ] {
        let error = support::refusal(&tx, sql);
        assert!(
            matches!(&error, Error::ColumnNotNullable { table, column } if table == "t" && column == "name"),
            "{error:?}"
        );
    }
    let error = support::refusal(&tx, "INSERT INTO t VALUES (3, 'row-0000003', 'three')");
    assert!(
        matches!(&error, Error::ColumnTypeMismatch { table, column, .. } if table == "t" && column == "tag"),
        "{error:?}"
    );
    // One bad row refuses the whole statement: its good first row is not kept.
    let sql = "INSERT INTO t (id, name, tag) VALUES (3, 'row-0000003', 3), (1, 'again', 0)";
    assert!(matches!(
        support::refusal(&tx, sql),
        Error::UniqueViolation { .. }
    ));

    for part in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let params = contextdb::params! { "v" => vec![part, 1.0] };
        let refusal = tx.execute("SELECT [0, 0] <=> $v", &params);
        let reason = "<=> needs finite vector components";
        assert!(
            matches!(refusal, Err(error @ Error::VectorNotFinite) if error.message() == reason)
        );
    }
    let parts =
        "WITH parts AS (SELECT 1 AS id, $a AS v UNION ALL SELECT 2, $b UNION ALL SELECT 3, $c)";
    let vectors = contextdb::params! { "a" => vec![-0.0_f32, 1.0], "b" => vec![0.0_f32, 0.0], "c" => vec![-0.0_f32, f32::NAN] };
    let expected = [2, 1, 3].map(|id| vec![Value::Int64(id)]);
    for (order, n) in [("v", 3), ("COALESCE(v, '') LIMIT 1", 1)] {
        let sql = format!("{parts} SELECT id FROM parts ORDER BY {order}");
        let rows = tx.execute(&sql, &vectors).unwrap();
        assert_eq!(rows.rows(), &expected[..n]);
    }

    for value in [Value::from(1.0), Value::from(1_i64)] {
        let sql = "SELECT COALESCE(1, (SELECT $v)) AS k ORDER BY k";
        let params = contextdb::params! { "v" => value.clone() };
        let rows = tx.execute(sql, &params).unwrap();
        assert_eq!(rows.rows(), &[[value]]);
    }

    // All refusals leave the transaction able to keep its rows and commit another.
    support::assert_rows_are(&tx, 1..=2);
    support::insert(&tx, 3..=3);
    tx.commit().expect("commit after refused statements");
    support::assert_rows_are(&db, 1..=3);

    // The same refusals outside a transaction leave the committed rows as they were.
    support::refusal(&db, "INSERT INTO t (id, name, tag) VALUES (1, 'again', 0)");
    support::refusal(&db, "UPDATE t SET name = NULL WHERE id = 1");
    support::assert_rows_are(&db, 1..=3);
}

#[test]
fn a_transaction_that_declares_a_table_may_not_also_write_rows() {
    let folder = support::folder("declare-and-write");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=1);

    let tx = db.transaction().expect("begin");
    support::run(&tx, "CREATE TABLE made (id INTEGER PRIMARY KEY, body TEXT)");
    // Rows are refused, in the table it declared and in one that was there before.
    for sql in [
        "INSERT INTO made (id, body) VALUES (1, 'x')",
        "INSERT INTO t (id, name, tag) VALUES (2, 'row-0000002', 2)",
        "DELETE FROM t WHERE id = 1",
    ] {
        let refusal = support::refusal(&tx, sql);
        assert!(
            matches!(refusal, Error::MixedSchemaAndRowWrite),
            "{sql}\nwas refused as {refusal:?}"
        );
    }
    // It may go on declaring, and its declarations commit together.
    support::run(&tx, "CREATE TABLE made_too (id INTEGER PRIMARY KEY)");
    tx.commit().expect("commit the declarations");

    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM made"), 0);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM made_too"), 0);
    support::assert_rows_are(&db, 1..=1);
    // Once the declaration is committed, rows are written in the ordinary way.
    support::run(&db, "INSERT INTO made (id, body) VALUES (1, 'x')");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM made"), 1);

    // The other way round: a transaction that has written a row may not then declare a table.
    // A refused declaration declared nothing, so the row may follow it.
    let tx = db.transaction().expect("begin");
    support::refusal(&tx, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    support::insert(&tx, 2..=2);
    let refusal = support::refusal(&tx, "CREATE TABLE late (id INTEGER PRIMARY KEY)");
    assert!(
        matches!(refusal, Error::MixedSchemaAndRowWrite),
        "a declaration after a row was refused as {refusal:?}"
    );
    tx.commit().expect("commit the row");
    support::assert_rows_are(&db, 1..=2);
    // A row write that failed or matched nothing wrote no row: a declaration may follow.
    let tx = db.transaction().expect("begin");
    support::refusal(&tx, "INSERT INTO t (id, name, tag) VALUES (1, 'again', 0)");
    support::run(&tx, "UPDATE t SET name = 'x' WHERE id = 999");
    support::run(&tx, "CREATE TABLE early (id INTEGER PRIMARY KEY)");
    tx.commit().expect("commit the declaration");
    assert!(matches!(
        support::refusal(&db, "SELECT * FROM late"),
        Error::TableNotFound { .. }
    ));

    // The same for a change and a drop of the table: after a row, each is refused and the row
    // commits with the table as it was; before a row, the drop of the column commits.
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 3..=3);
    for sql in ["ALTER TABLE t DROP COLUMN tag CASCADE", "DROP TABLE t"] {
        let refusal = support::refusal(&tx, sql);
        assert!(
            matches!(refusal, Error::MixedSchemaAndRowWrite),
            "{sql}\nafter a row was refused as {refusal:?}"
        );
    }
    tx.commit().expect("commit the row");
    support::assert_rows_are(&db, 1..=3);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "ALTER TABLE t DROP COLUMN tag CASCADE");
    let refusal = support::refusal(&tx, "UPDATE t SET name = 'x' WHERE id = 1");
    assert!(
        matches!(refusal, Error::MixedSchemaAndRowWrite),
        "a row change after a dropped column was refused as {refusal:?}"
    );
    tx.commit().expect("commit the drop");
    assert!(matches!(
        support::refusal(&db, "SELECT tag FROM t"),
        Error::ColumnNotFound { .. }
    ));

    // Declarations overtaken by another commit: of three transactions begun from the same
    // tables, two that declare different tables commit and one that declares a name taken
    // meanwhile is refused; a row staged before an index was declared is refused, not
    // committed without its entry; an index declared while a row commits has that row.
    let mut options = contextdb::DatabaseOpenOptions::default();
    for name in ["a", "b"] {
        options.trigger(name, |_, _| Ok(()));
    }
    let db = support::open_with(&support::folder("declarations-overtaken"), options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=1);
    let declaring = [
        "CREATE TABLE a (id INTEGER PRIMARY KEY)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY)",
        "CREATE TABLE a (id INTEGER PRIMARY KEY, more TEXT)",
    ];
    let [first, second, third] = declaring.map(|sql| {
        let tx = db.transaction().expect("begin");
        support::run(&tx, sql);
        tx
    });
    first.commit().expect("the first declaration commits");
    second.commit().expect("a table of another name commits");
    assert!(matches!(third.commit(), Err(Error::TableExists { .. })));
    assert_eq!(support::names(&db), ["a", "b", "t"]);
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 2..=2);
    support::run(&db, "CREATE INDEX t_early ON t (name)");
    assert!(matches!(tx.commit(), Err(Error::SchemaChanged)));
    support::assert_rows_are(&db, 1..=1);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "CREATE INDEX t_by_name ON t (name)");
    support::insert(&db, 2..=2);
    tx.commit().expect("commit the index");
    let named = "SELECT id FROM t WHERE name = 'row-0000002'";
    assert_eq!(support::rows(&db, named), [[Value::Int64(2)]]);
    // A DROP ... IF EXISTS of a name that is not there declares nothing, so a row staged
    // beside it is not overtaken.
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 3..=3);
    support::run(&db, "DROP ROUTE IF EXISTS gone");
    tx.commit().expect("a drop of nothing overtakes no row");
    support::assert_rows_are(&db, 1..=3);
    support::run(&db, "CREATE TABLE u (id INTEGER PRIMARY KEY)");
    let kinds = [
        "EVENT TYPE {} WHEN INSERT ON u",
        "TRIGGER {} ON u WHEN INSERT",
    ]
    .into_iter()
    .chain(["SINK {} TYPE callback", "ROUTE {} EVENT a TO a"]);
    for (n, kind) in (4..).zip(kinds) {
        let ddl = |name: &str| format!("CREATE {}", kind.replace("{}", name));
        let row = format!("INSERT INTO t (id, name, tag) VALUES ({n}, 'row-{n:07}', {n})");
        for (first, second) in [(ddl("a"), row.clone()), (row, ddl("b"))] {
            let tx = db.transaction().expect("begin");
            support::run(&tx, &first);
            let refused = support::refusal(&tx, &second);
            assert!(matches!(refused, Error::MixedSchemaAndRowWrite), "{second}");
            tx.commit().expect("the first statement commits alone");
        }
    }
    support::assert_rows_are(&db, 1..=7);

    // A table, its trigger and its event type with a sink, a route and a schedule are one
    // declaration sequence, committed in either order the author writes them and kept after a
    // reopen. All share one quoted name: a table and a declaration of each kind do not collide.
    let folder = support::folder("declarations-with-events");
    let open = || {
        let mut options = contextdb::DatabaseOpenOptions::default();
        for n in [1, 2] {
            options.trigger(&format!("{n} Kind;/'"), |_, _| Ok(()));
        }
        options.schedule("tidy", |_| Ok(()));
        support::open_with(&folder, options).expect("open the store for writing")
    };
    let db = open();
    let q = |n: usize| format!("\"{n} Kind;/'\"");
    let sequence = |n: usize| {
        let q = q(n);
        [
            format!("CREATE TABLE {q} (id INTEGER PRIMARY KEY)"),
            format!("CREATE SINK {q} TYPE callback"),
            format!("CREATE TRIGGER {q} ON {q} WHEN INSERT"),
            format!("CREATE EVENT TYPE {q} WHEN INSERT ON {q}"),
            format!("CREATE ROUTE {q} EVENT {q} TO {q}"),
            format!("CREATE SCHEDULE {q} EVERY '1 hour' EXECUTE CALLBACK tidy"),
        ]
    };
    for (n, order) in [(1, [0, 1, 2, 3, 4, 5]), (2, [1, 5, 0, 3, 4, 2])] {
        let tx = db.transaction().expect("begin");
        for i in order {
            support::run(&tx, &sequence(n)[i]);
        }
        tx.commit()
            .expect("the declarations commit together, in the author's order");
    }
    support::close(db);
    let db = open();
    // Each is still declared: another definition under its name is refused.
    for n in [1, 2] {
        let (q, other) = (q(n), q(3 - n));
        for sql in [
            format!("CREATE TABLE {q} (id TEXT PRIMARY KEY)"),
            format!("CREATE SINK {q}"),
            format!("CREATE TRIGGER {q} ON {q} WHEN UPDATE"),
            format!("CREATE EVENT TYPE {q} WHEN UPDATE ON {q}"),
            format!("CREATE ROUTE {q} EVENT {other} TO {q}"),
        ] {
            let refusal = support::refusal(&db, &sql);
            assert!(
                matches!(
                    refusal,
                    Error::TableExists { .. } | Error::DeclarationExists { .. }
                ),
                "after a reopen `{sql}` met no declaration of that name: {refusal:?}"
            );
        }
    }
}

#[test]
fn a_delete_of_thousands_of_rows_fits_the_default_limit() {
    let db = support::open_with_rows(&support::folder("big-delete"), 1..=4096);
    support::run(&db, &format!("UPDATE t SET name = '{}'", "x".repeat(544)));
    assert_eq!(support::run(&db, "DELETE FROM t").rows_affected(), 4096);
}

#[test]
fn two_transactions_committed_at_once_each_commit_or_are_overtaken() {
    let db = support::open(&support::folder("commit-at-once"));
    support::declare(&db);
    support::insert(&db, 1..=2);
    let (db, start) = (&db, &std::sync::Barrier::new(2));
    let commit = |id: i64| {
        let tx = db.transaction().expect("begin");
        support::run(&tx, &format!("UPDATE t SET tag = 7 WHERE id = {id}"));
        start.wait();
        tx.commit()
    };
    let outcomes = std::thread::scope(|scope| {
        let spawned = [1, 2].map(|id| scope.spawn(move || commit(id)));
        spawned.map(|thread| thread.join().unwrap())
    });
    let won = outcomes.iter().filter(|o| o.is_ok()).count() as i64;
    let typed = |o: &Result<(), Error>| matches!(o, Err(Error::ConditionalUpdateConflict { .. }));
    let all_typed = outcomes.iter().all(|o| o.is_ok() || typed(o));
    assert!(all_typed, "each is a commit or a typed conflict");
    assert!(won >= 1, "one writer wins");
    let tagged = support::int(db, "SELECT COUNT(*) FROM t WHERE tag = 7");
    assert_eq!(tagged, won, "an overtaken update is not kept");
}

#[test]
fn a_statement_commits_while_a_cycle_works_out_a_step() {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;

    // 2,000 vectors of 256 numbers in three blocks, sealed by their commit and the one cycle
    // that also begins their build.
    const DIMENSION: usize = 256;
    let folder = support::folder("commit-beside-a-step");
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "INDEXING_THRESHOLD 1000");
    support::load_docs(&db, 1..=2000, "a", |n| support::gathered(n, DIMENSION));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let report = support::cycle(&db);
    let partition = support::the_partition(&db);
    assert_eq!(
        support::whole(&partition, "unindexed_vectors"),
        0,
        "all sealed"
    );
    assert_eq!(count(report.remaining_partitions), 1, "a build to step");
    support::close(db);

    // The storage door holds the first read of 64 KiB or more made once it is armed: a block
    // read by the step the cycle works out. It says so, and waits to be let go. The cycle and
    // the INSERT say when they finish, so each wait below is answered by what happened first.
    let armed = Arc::new(AtomicBool::new(false));
    let (said, heard) = mpsc::channel::<&str>();
    let (let_go, go) = mpsc::channel::<()>();
    let go = Mutex::new(go);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let (armed, said) = (armed.clone(), said.clone());
        move |call| {
            let large = matches!(&call, Call::Read(_, bytes) if bytes.len() >= 64 << 10);
            if large && armed.swap(false, Ordering::SeqCst) {
                said.send("held").expect("the test listens");
                let go = go.lock().expect("one read is held");
                go.recv().expect("the test lets the read go");
            }
        }
    }));
    let db = support::open_with(&folder, options).expect("open");
    let before = support::watermark(&db);
    armed.store(true, Ordering::SeqCst);

    let db = &db;
    let (inserted, cycled) = std::thread::scope(|scope| {
        let cycle = scope.spawn({
            let said = said.clone();
            move || {
                let cycled = db.finish_background_work();
                said.send("cycle").expect("the test listens");
                cycled
            }
        });
        assert_eq!(
            heard.recv(),
            Ok("held"),
            "a step of the build reads a block"
        );
        // The cycle is inside its step. An INSERT on another thread returns while it is.
        let insert = scope.spawn(move || {
            let row = support::gathered(9001, DIMENSION);
            let outcome = support::insert_doc(db, 9001, "a", Some(row));
            said.send("insert").expect("the test listens");
            outcome.map(|_| support::watermark(db))
        });
        assert_eq!(
            heard.recv(),
            Ok("insert"),
            "the INSERT returned while the step was held"
        );
        for sql in [
            "SELECT COUNT(*) FROM docs",
            "SHOW VECTOR_INDEXES",
            "SHOW VECTOR_PARTITIONS",
        ] {
            assert!(
                !support::rows(db, sql).is_empty(),
                "{sql} answers beside the held step"
            );
        }
        let_go.send(()).expect("the held read listens");
        let inserted = insert.join().expect("the thread of the INSERT");
        (inserted, cycle.join().expect("the cycle's thread"))
    });
    let after = inserted.expect("an INSERT beside a cycle");
    assert!(after > before, "the INSERT committed");
    cycled.expect("the cycle whose read was held");
    assert_eq!(support::int(db, "SELECT COUNT(*) FROM docs"), 2001);
}

/// Asserts that each scan of `s`, by its key and by its index on `tag`, whole and over a range,
/// returns the rows of `model` that pass, in order, and that the same scan backward returns
/// them in reverse.
fn scans_agree(on: &impl support::Run, model: &std::collections::BTreeMap<i64, i64>, when: &str) {
    type Passes = fn(i64, i64) -> bool;
    let scans: [(&str, Passes, bool); 4] = [
        ("", |_, _| true, false),
        (
            "WHERE id >= 15 AND id < 30",
            |id, _| (15..30).contains(&id),
            false,
        ),
        ("", |_, _| true, true),
        (
            "WHERE tag BETWEEN 1 AND 2",
            |_, tag| (1..=2).contains(&tag),
            true,
        ),
    ];
    for (filter, passes, by_tag) in scans {
        let mut wanted: Vec<_> = model.iter().map(|(&id, &tag)| (id, tag)).collect();
        wanted.retain(|&(id, tag)| passes(id, tag));
        if by_tag {
            wanted.sort_by_key(|&(id, tag)| (tag, id));
        }
        let wanted: Vec<_> = (wanted.iter())
            .map(|&(id, tag)| vec![Value::Int64(id), Value::Int64(tag)])
            .collect();
        let (up, down) = match by_tag {
            true => ("tag, id", "tag DESC, id DESC"),
            false => ("id", "id DESC"),
        };
        let sql = |order: &str| format!("SELECT id, tag FROM s {filter} ORDER BY {order}");
        assert_eq!(support::rows(on, &sql(up)), wanted, "{when}: {}", sql(up));
        let mut back = support::rows(on, &sql(down));
        back.reverse();
        assert_eq!(back, wanted, "{when}: {}, reversed", sql(down));
    }
}

#[test]
fn a_scan_forward_is_the_same_scan_backward_reversed_with_staged_rows_on_every_side() {
    let db = support::open(&support::folder("scans-both-ways"));
    support::run(
        &db,
        "CREATE TABLE s (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX s_tag ON s (tag)");
    let mut model: std::collections::BTreeMap<i64, i64> =
        (10..=40).step_by(2).map(|id| (id, id % 5)).collect();
    let values: Vec<_> = model
        .iter()
        .map(|(id, tag)| format!("({id}, {tag})"))
        .collect();
    support::run(&db, &format!("INSERT INTO s VALUES {}", values.join(", ")));
    scans_agree(&db, &model, "committed");

    // Staged rows before, inside and after the key range, deletes on each side of it, and
    // updates that move a row into and out of the tag range.
    let tx = db.transaction().expect("begin");
    support::run(
        &tx,
        "INSERT INTO s VALUES (5, 1), (21, 2), (23, 0), (45, 1)",
    );
    support::run(&tx, "DELETE FROM s WHERE id IN (12, 20, 36)");
    support::run(&tx, "UPDATE s SET tag = 2 WHERE id = 24");
    support::run(&tx, "UPDATE s SET tag = 4 WHERE id = 16");
    model.extend([(5, 1), (21, 2), (23, 0), (45, 1), (24, 2), (16, 4)]);
    for id in [12, 20, 36] {
        model.remove(&id);
    }
    scans_agree(&tx, &model, "inside a transaction with staged rows");
    tx.commit().expect("commit");
    scans_agree(&db, &model, "after the commit");
}

#[test]
fn mixing_a_declaration_with_rows_is_refused_before_missing_code_is_named() {
    let folder = support::folder("mixing-before-missing-code");
    let mut options = DatabaseOpenOptions::default();
    options.trigger("on_t", |_, _| Ok(()));
    let db = support::open_with(&folder, options).expect("open with the code");
    support::declare(&db);
    support::run(&db, "CREATE TRIGGER on_t ON t WHEN INSERT");
    support::close(db);
    let mut without = DatabaseOpenOptions::default();
    without.without_code();
    let db = support::open_with(&folder, without).expect("open without the code");
    let tx = db.transaction().expect("begin");
    support::run(&tx, "CREATE TABLE more (id INTEGER PRIMARY KEY)");
    let error = support::refusal(&tx, "DELETE FROM t WHERE id = 1");
    assert!(matches!(error, Error::MixedSchemaAndRowWrite), "{error}");
}
