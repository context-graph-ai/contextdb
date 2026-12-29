//! The memory limit: the host declares it for a writer and for a reader, a statement that would
//! cross it is refused by name with committed work intact, memory in use goes back when it is
//! released, and the store remembers a declared limit.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use contextdb::serde_json::{self, json};
use contextdb::{
    Database, DatabaseOpenOptions, Error, MemoryLimit, ReadLimits, ReadSession, Value, params,
};

use support::Run;

const MIB: usize = 1 << 20;

#[test]
fn a_standalone_sql_memory_limit_counts_only_the_memory_its_setter_needs() {
    let db = support::open(&support::folder("sql-set-limit-room"));
    let needed = |error| match error {
        Error::MemoryLimitExceeded {
            operation: "set_limit",
            requested_bytes,
            ..
        } => requested_bytes,
        other => panic!("expected the minimum writable limit: {other:?}"),
    };
    let minimum = needed(db.set_memory_limit(1024).unwrap_err());
    assert_eq!(
        needed(db.execute("SET MEMORY_LIMIT 1K", &params! {}).unwrap_err()),
        minimum
    );
    let kib = minimum.div_ceil(1024);
    support::run(&db, &format!("SET MEMORY_LIMIT {kib}K"));
    assert_eq!(db.memory_limit().unwrap(), MemoryLimit::Bytes(kib * 1024));
}

#[test]
fn a_statement_that_would_cross_the_limit_is_refused_by_name_and_committed_rows_stay() {
    let folder = support::folder("memory-limit-refuses");
    let limit = 16 * MIB;
    let db = support::open_limited(&folder, limit);
    assert_eq!(support::limit_bytes(&db), limit);
    support::declare(&db);
    support::insert(&db, 1..=10);
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    let insert = "INSERT INTO big (id, body) VALUES ($id, $body)";

    // One statement that needs more than the whole limit.
    let refusal = db
        .execute(
            insert,
            &params! { "id" => 0_i64, "body" => "x".repeat(limit + MIB) },
        )
        .expect_err("a value larger than the limit was taken");
    over_the_limit(refusal, limit);

    // A transaction holds its rows in memory until it commits. At one megabyte a statement, one
    // of the first sixteen would cross a limit of sixteen megabytes.
    let megabyte = "x".repeat(MIB);
    let tx = db.transaction().expect("begin");
    let mut taken = 0_i64;
    let refusal = loop {
        assert!(
            taken < 16,
            "sixteen rows of 1 MiB were taken under a limit of 16 MiB"
        );
        match tx.execute(
            insert,
            &params! { "id" => taken + 1, "body" => megabyte.as_str() },
        ) {
            Ok(_) => taken += 1,
            Err(refusal) => break refusal,
        }
    };
    over_the_limit(refusal, limit);
    // The refused statement left the transaction as it was.
    assert_eq!(support::int(&tx, "SELECT COUNT(*) FROM big"), taken);
    tx.rollback();

    // What was committed is intact, and the store takes the next write without being reopened.
    support::assert_rows_are(&db, 1..=10);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM big"), 0);
    support::insert(&db, 11..=11);
    support::assert_rows_are(&support::reopen(db, &folder), 1..=11);
}

/// What a trigger runs counts beside the statement that fired it until that statement's commit is
/// over. The limit has room for one and a half of the two long texts: a DELETE with a long text
/// passes, so does one whose trigger runs a long text, and one with both is refused.
#[test]
fn a_delete_and_its_trigger_that_together_cross_the_limit_are_refused_and_the_row_stays() {
    let folder = support::folder("memory-limit-delete-and-trigger");
    let padded = |sql: &str| format!("{sql}{}", " ".repeat(MIB));
    let long_text = Arc::new(AtomicBool::new(false));
    let (long, read) = (long_text.clone(), padded("SELECT 1"));
    let mut options = DatabaseOpenOptions::default();
    options.trigger("gone", move |save, _| {
        let sql = if long.load(SeqCst) { &read } else { "SELECT 1" };
        save.execute(sql, &params! {}).map(drop)
    });
    let db = support::open_with(&folder, options).expect("open");
    support::run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    support::run(&db, "INSERT INTO t VALUES (1), (2), (3)");
    support::run(&db, "CREATE TRIGGER gone ON t WHEN DELETE");

    let text = support::statement_text_bytes(&padded("DELETE FROM t WHERE id = 1"));
    let limit = support::used(&db) + text + text / 2;
    db.set_memory_limit(limit as u64).unwrap();
    support::run(&db, &padded("DELETE FROM t WHERE id = 1"));
    long_text.store(true, SeqCst);
    support::run(&db, "DELETE FROM t WHERE id = 2");
    assert_eq!(
        support::ids(&db, "SELECT id FROM t"),
        [3],
        "the limit has room for either long text alone"
    );

    let both = db.execute(&padded("DELETE FROM t WHERE id = 3"), &params! {});
    assert!(
        matches!(both, Err(Error::MemoryLimitExceeded { .. })),
        "the DELETE and what its trigger runs need more together than the limit leaves, so the \
         DELETE is refused: {both:?}"
    );
    assert_eq!(
        support::ids(&db, "SELECT id FROM t"),
        [3],
        "a refused DELETE leaves its row"
    );
    support::close(db);
}

#[test]
fn a_reader_has_its_own_limit() {
    let folder = support::folder("reader-limit");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    let megabyte = "x".repeat(MIB);
    for id in 1..=40_i64 {
        db.execute(
            "INSERT INTO big (id, body) VALUES ($id, $body)",
            &params! { "id" => id, "body" => megabyte.as_str() },
        )
        .expect("insert under no limit");
    }
    // Forty megabytes in one answer.
    let all = "SELECT id, body FROM big ORDER BY id";

    // A reader with a limit of 16 MiB is refused, and the refusal names the reader's limit.
    let narrow = support::open_reader(&folder, Some(16 * MIB));
    over_the_limit(support::refusal(&narrow, all), 16 * MIB);
    // The session is as good as before: it reads what fits.
    assert_eq!(support::int(&narrow, "SELECT COUNT(*) FROM big"), 40);
    assert_eq!(
        support::rows(&narrow, "SELECT id, body FROM big WHERE id = 7"),
        [[Value::Int64(7), Value::Text(megabyte.clone())]]
    );

    // A reader under 512 MiB, and the writer under the default, answer the same statement.
    let wide = support::open_reader(&folder, None);
    assert_eq!(support::rows(&wide, all).len(), 40);
    assert_eq!(support::rows(&db, all).len(), 40);

    // A writer with a limit of 32 MiB is refused by its own limit, while the two readers go on
    // by theirs.
    support::close(db);
    let db = support::open_limited(&folder, 32 * MIB);
    over_the_limit(support::refusal(&db, all), 32 * MIB);
    over_the_limit(support::refusal(&narrow, all), 16 * MIB);
    assert_eq!(support::rows(&wide, all).len(), 40);

    // A reader under 16 MiB answers a find on Context Graph's schema: its cache and its
    // catalog of 87 tables and 25 indexes fit.
    let folder = support::folder("reader-limit-consumer-schema");
    let db = support::open(&folder);
    let schema = include_str!("fixtures/consumer_schema.sql").split_once("\n-- Second texts");
    for sql in schema.expect("the first part").0.split(";\n") {
        let sql: Vec<&str> = sql.lines().filter(|line| !line.starts_with("--")).collect();
        if !sql.concat().trim().is_empty() {
            support::run(&db, &sql.join("\n"));
        }
    }
    support::close(db);
    let (context, near) = (support::context(1), vec!["0.5"; 768].join(","));
    let find = format!(
        "SELECT id FROM event_search_passages WHERE context_id = '{context}' AND \
         generation_id = '{context}' ORDER BY vector_text <=> '[{near}]' LIMIT 5"
    );
    let reader = support::open_reader(&folder, Some(16 * MIB));
    assert_eq!(support::rows(&reader, &find), Vec::<Vec<Value>>::new());
}

#[test]
fn a_deferred_subquery_refusal_releases_its_partial_values() {
    let folder = support::folder("subquery-refusal-releases-values");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE documents (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let body = "x".repeat(64 << 10);
    for id in 1..=16_i64 {
        db.execute(
            "INSERT INTO documents VALUES ($id, $body)",
            &params! { "id" => id, "body" => body.as_str() },
        )
        .unwrap();
    }
    let reader = support::open_reader(&folder, Some(64 * MIB));
    let deferred = "TRUE OR '' IN (SELECT body FROM documents UNION ALL SELECT RAISE('late'))";
    let membership = "'' IN (SELECT body FROM documents)";
    let deferred_only = support::run(&reader, &format!("SELECT {deferred}"));
    let successful = support::run(&reader, &format!("SELECT {membership}"));
    let both = support::run(&reader, &format!("SELECT {deferred}, {membership}"));
    assert_eq!(both.rows(), [[Value::Bool(true), Value::Bool(false)]]);
    assert_eq!(deferred_only.rows_examined(), 16);
    let individual = deferred_only
        .peak_bytes()
        .unwrap()
        .max(successful.peak_bytes().unwrap());
    let combined = both.peak_bytes().unwrap();
    // The first list collects 1 MiB before RAISE. The second can reuse that room.
    assert!(
        combined <= individual + (MIB / 4) as u64,
        "combined peak {combined} exceeded individual peak {individual} by more than 256 KiB"
    );
}

#[test]
fn a_value_too_large_for_the_limit_is_refused_while_its_row_is_still_counted() {
    let folder = support::folder("value-over-limit");
    let limit = 16 * MIB;
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, doc JSON)",
    );
    let large = serde_json::Value::String("x".repeat(limit));
    for (id, doc) in [
        (1_i64, json!({ "k": 1 })),
        (2, large),
        (3, json!({ "k": 3 })),
    ] {
        db.execute(
            "INSERT INTO docs (id, title, doc) VALUES ($id, $title, $doc)",
            &params! { "id" => id, "title" => format!("doc-{id}"), "doc" => doc },
        )
        .expect("insert under no limit");
    }
    support::close(db);

    // Through a reader with the limit, then through a writer with it. Neither open is refused:
    // nothing of the large value is read until a statement selects it.
    the_large_value_is_refused_and_its_row_counted(
        &support::open_reader(&folder, Some(limit)),
        limit,
    );
    the_large_value_is_refused_and_its_row_counted(&support::open_limited(&folder, limit), limit);

    // Projection already admits a field's figure: evaluation must not admit it again.
    let folder = support::folder("json-field-one-cover");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE fields(id INTEGER PRIMARY KEY, d JSON)");
    let field = "x".repeat(64 << 10);
    // The second row's field is as long as all the room there will be.
    for (id, times) in [(1_i64, 1), (2, 8)] {
        db.execute(
            "INSERT INTO fields VALUES ($id, $d)",
            &params! { "id" => id, "d" => json!({"k": field.repeat(times)}) },
        )
        .unwrap();
    }
    let sql = "SELECT d ->> 'k' FROM fields WHERE id = 1";
    drop(support::run(&db, sql));
    // A field that is a text needs its own length beside its row, and not the eighteenfold that
    // the text of any other JSON value may need.
    let room = 8 * field.len() + support::statement_text_bytes(sql);
    let limit = support::used(&db) + room;
    db.set_memory_limit(limit as u64).unwrap();
    let answer = db.execute(sql, &params! {}).expect("one field figure fits");
    eprintln!(
        "field bytes={}, spare={room}, peak={:?}",
        field.len(),
        answer.peak_bytes()
    );
    assert_eq!(answer.rows(), [[Value::Text(field)]]);
    drop(answer);
    assert!(
        matches!(
            db.execute("SELECT d ->> 'k' FROM fields WHERE id = 2", &params! {}),
            Err(Error::MemoryLimitExceeded { .. })
        ),
        "the larger field must exceed the same limit"
    );
}

#[test]
fn a_json_field_needs_memory_for_itself_alone() {
    let db = support::open(&support::folder("json-field-alone"));
    support::run(&db, "CREATE TABLE fields (id INTEGER PRIMARY KEY, d JSON)");
    let note = "x".repeat(64 << 10);
    db.execute(
        "INSERT INTO fields VALUES (1, $d)",
        &params! { "d" => json!({ "note": note, "zone": "garden" }) },
    )
    .unwrap();
    for (sql, expected) in [
        ("SELECT d ->> 'zone' FROM fields", Value::from("garden")),
        (
            "SELECT id FROM fields WHERE d ->> 'zone' = 'garden'",
            Value::Int64(1),
        ),
    ] {
        drop(support::run(&db, sql));
        let room = 8 * note.len() + support::statement_text_bytes(sql);
        db.set_memory_limit((support::used(&db) + room) as u64)
            .unwrap();
        let answer = db.execute(sql, &params! {}).unwrap_or_else(|error| {
            panic!("a field of six letters needs no memory for the note beside it: {sql}: {error}")
        });
        assert_eq!(answer.rows(), [[expected]], "{sql}");
        drop(answer);
        db.set_memory_limit(MemoryLimit::Unlimited).unwrap();
    }
}

fn the_large_value_is_refused_and_its_row_counted(on: &impl Run, limit: usize) {
    let title = |id: i64| [Value::Int64(id), Value::Text(format!("doc-{id}"))];
    let select_large = "SELECT doc FROM docs WHERE id = 2";

    // Statements that do not select the large value count and list its row.
    assert_eq!(support::int(on, "SELECT COUNT(id) FROM docs"), 3);
    assert_eq!(
        support::rows(on, "SELECT id, title FROM docs ORDER BY id"),
        [title(1), title(2), title(3)]
    );

    // The statement that selects it is refused for the bytes the value needs. Asked twice, the
    // refusal is the same to the byte: the first one left nothing charged.
    // The first run of the form adds its line to the record, once; the refusals compared are after it.
    let _ = support::refusal(on, select_large);
    let first = over_the_limit(support::refusal(on, select_large), limit);
    assert!(
        first.0 >= limit as u64,
        "the refusal asked for {} bytes for a 16 MiB value",
        first.0
    );
    let second = over_the_limit(support::refusal(on, select_large), limit);
    assert_eq!(first, second, "a refused read left memory charged");

    // Everything else is as readable as before.
    assert_eq!(
        support::rows(on, "SELECT doc FROM docs WHERE id = 1"),
        [[Value::Json(json!({ "k": 1 }))]]
    );
    assert_eq!(support::int(on, "SELECT COUNT(id) FROM docs"), 3);
    let join = "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id \
                WHERE a.id IN (SELECT id FROM docs WHERE id = 2) LIMIT 1";
    assert_eq!(support::rows(on, join), [[Value::Int64(2)]]);
    // A window reads only the columns it names: the value no column of it names is never loaded.
    let window = "WITH r AS (SELECT id, title, ROW_NUMBER() OVER (PARTITION BY title ORDER BY id) \
                  AS n FROM docs) SELECT id FROM r WHERE title = 'doc-2' AND n <= 3";
    assert_eq!(support::rows(on, window), [[Value::Int64(2)]]);
}

#[test]
fn memory_in_use_goes_back_when_a_result_is_dropped() {
    let folder = support::folder("memory-goes-back");
    let db = support::open_with_rows(&folder, 1..=1000);
    // Run the scan once before measuring, so that anything the first statement sets up for good
    // is already there.
    let _ = support::run(&db, support::SCAN);
    let baseline = support::used(&db);

    // A result is counted for as long as it is held, at least for the text it holds.
    {
        let result = support::run(&db, support::SCAN);
        let text: usize = result
            .rows()
            .iter()
            .map(|row| {
                if let Value::Text(name) = &row[1] {
                    name.len()
                } else {
                    0
                }
            })
            .sum();
        let held = support::used(&db);
        assert!(
            held >= baseline + text,
            "a held result with {text} bytes of text: {baseline} bytes in use before it, {held} with it"
        );
        // The result is dropped here.
    }
    assert_eq!(
        support::used(&db),
        baseline,
        "memory in use after the result was dropped"
    );

    // What a subquery's list took goes back when the part reading it is done.
    let held = |filter: &str| {
        let arm = format!("SELECT COUNT(*) FROM t WHERE {filter}");
        let _result = support::run(&db, &format!("{arm} UNION ALL {arm}"));
        support::used(&db)
    };
    let _ = held("id >= 1");
    // Each form's first run adds its line to the record, once.
    let _ = held("id IN (SELECT id FROM t)");
    let plain = held("id >= 1");
    assert_eq!(held("id IN (SELECT id FROM t)"), plain, "with a subquery");
    // The record holds a line for each form run since the baseline; the rows are what is judged.
    let baseline = support::used(&db);
    // The same for the rows a transaction holds, when it is rolled back.
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 1001..=1100);
    assert!(
        support::used(&db) > baseline,
        "the rows a transaction holds are not counted"
    );
    tx.rollback();
    assert_eq!(
        support::used(&db),
        baseline,
        "memory in use after the transaction was rolled back"
    );

    // And a refused statement leaves nothing counted.
    support::refusal(&db, "INSERT INTO t (id, name, tag) VALUES (1, 'again', 0)");
    assert_eq!(
        support::used(&db),
        baseline + support::form_charge("INSERT INTO t (id, name, tag) VALUES (?, ?, ?)"),
        "memory in use after a refused statement: the record's line for its form, and no more"
    );
    support::run(&db, "ALTER TABLE t SET RETAIN 10 SECONDS");
    support::run(&db, "ALTER TABLE t ADD COLUMN expires TIMESTAMP EXPIRES");
    db.execute(
        "UPDATE t SET expires = $due",
        &params! { "due" => Value::Timestamp(-1) },
    )
    .unwrap();
    let before_expiry = support::used(&db);
    assert_eq!(
        db.finish_background_work().unwrap().expired_rows,
        Some(1000)
    );
    assert_eq!(
        support::used(&db),
        before_expiry,
        "expiry releases its charge exactly once"
    );
    assert_eq!(db.finish_background_work().unwrap().expired_rows, Some(0));
    assert_eq!(
        support::used(&db),
        before_expiry,
        "empty expiry credits nothing again"
    );

    support::run(
        &db,
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL) DAG('E')",
    );
    support::run(
        &db,
        "INSERT INTO edges VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'E')",
    );
    let before_delete = support::used(&db);
    let tx = db.transaction().unwrap();
    support::run(&tx, "DELETE FROM edges WHERE id = 1");
    assert!(
        support::used(&db) > before_delete,
        "the staged edge deletion is charged"
    );
    tx.commit().unwrap();
    assert_eq!(
        support::used(&db),
        before_delete + support::form_charge("DELETE FROM edges WHERE id = ?"),
        "the deleted edge leaves no resident charge but the record's line for its form"
    );
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM edges"), 0);
}

/// A read that keeps nothing per row needs no more room over a join than over a table. A list
/// of 10,000 values from a join of four ten-row tables is answered under the smallest room the
/// same list from a table is answered in, plus a thousand rows: room for what a cross join
/// keeps of its right sides, thirty rows, and a tenth of the 10,000 joined rows.
#[test]
fn an_in_list_over_a_join_needs_the_room_of_the_same_list_over_a_table() {
    let db = support::open_with_rows(&support::folder("in-list-over-a-join"), 1..=10_000);
    support::run(&db, "CREATE TABLE d (n INTEGER PRIMARY KEY)");
    support::run(
        &db,
        "INSERT INTO d (n) VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
    );
    let used = support::used(&db);
    let answered = |sql: &str, room: usize| {
        db.set_memory_limit((used + support::limit_work_bytes() + room) as u64)
            .expect("a limit above what is in use");
        match db.execute(sql, &params! {}) {
            Ok(_) => true,
            Err(Error::MemoryLimitExceeded { .. }) => false,
            Err(other) => panic!("{sql}\nwith {room} bytes of room was refused as {other:?}"),
        }
    };
    let over_a_table = "SELECT 3 IN (SELECT id FROM t) AS found";
    let over_a_join = "SELECT 3 IN (SELECT a.n * 1000 + b.n * 100 + c.n * 10 + e.n \
                       FROM d a CROSS JOIN d b CROSS JOIN d c CROSS JOIN d e) AS found";
    // The smallest room the list over a table is answered in, to the byte.
    let (mut refused, mut enough) = (0, 8 * MIB);
    assert!(answered(over_a_table, enough), "{over_a_table}\nin 8 MiB");
    while enough - refused > 1 {
        let room = (refused + enough) / 2;
        if answered(over_a_table, room) {
            enough = room;
        } else {
            refused = room;
        }
    }
    // A joined row of four values takes at least its four values and their vector.
    let row = size_of::<Vec<Value>>() + 4 * size_of::<Value>();
    assert!(
        answered(over_a_join, enough + 1000 * row),
        "{over_a_join}\nwas refused with {} bytes of room, a thousand rows of four values more \
         than the {enough} the same list over a table needs: the join's rows were held",
        enough + 1000 * row
    );
}

/// A list is charged as it grows and gives its bytes back when its SELECT is done. One MiB
/// beyond what an open holds takes a list of 10,000 values, one at a time, so each SELECT of
/// the UNION builds one, and not a list of 20,000; 15,000 rows of a WITH name read twice would
/// fit, but not with their list.
#[test]
fn a_list_is_charged_as_it_grows_and_given_back_when_its_select_is_done() {
    let folder = support::folder("memory-lists");
    let db = support::open_with_rows(&folder, 1..=20_000);
    let limit = support::used(&db) + MIB;
    db.set_memory_limit(limit as u64)
        .expect("1 MiB above what is in use");
    let list = |most: i64| format!("SELECT 3 IN (SELECT id FROM t WHERE id <= {most}) AS found");
    let kept = "WITH w AS (SELECT id FROM t WHERE id <= 15000) SELECT COUNT(*) FROM w";
    for (sql, answers) in [
        (format!("{} UNION ALL {}", list(10_000), list(10_000)), true),
        (list(20_000), false),
        (kept.to_owned(), true),
        (format!("{kept} UNION ALL SELECT COUNT(*) FROM w"), false),
    ] {
        match db.execute(&sql, &params! {}) {
            Ok(_) if answers => {}
            Err(refusal) if !answers => {
                over_the_limit(refusal, limit);
            }
            outcome => panic!("{sql}\nunder a limit of {limit} bytes gave {outcome:?}"),
        }
    }
    // Three MiB above what is in use, past the room a store on disk needs, the name read twice
    // and the list of 20,000 values go to disk and answer, and give back all they held.
    db.set_memory_limit((support::used(&db) + 2 * MIB) as u64)
        .unwrap();
    for sql in [
        list(20_000),
        format!("{kept} UNION ALL SELECT COUNT(*) FROM w"),
    ] {
        // The first run adds the form's line to the statement record.
        let answered = db.execute(&sql, &params! {});
        assert!(answered.is_ok(), "{sql}\ngave {answered:?}");
        let before = support::used(&db);
        db.execute(&sql, &params! {}).unwrap();
        assert_eq!(support::used(&db), before, "{sql}\ngave back what it held");
    }

    // Under the default limit a list of 40,000 values is read whole.
    db.set_memory_limit(MemoryLimit::Unlimited)
        .expect("UNLIMITED is accepted where the store was opened with no limit (README:182)");
    support::insert_together(&db, 20_001..=40_000);
    db.set_memory_limit((16 * MIB) as u64).unwrap();
    let wide = db.execute(&list(40_000), &params! {});
    assert!(wide.is_ok(), "a 40,000-value list fits 16 MiB: {wide:?}");
    // The script's list/CTE/join cases use the same dynamically measured opening charge.
    db.set_memory_limit((256 * MIB) as u64).unwrap();
    support::run(&db, "CREATE TABLE digits(n INTEGER PRIMARY KEY)");
    support::run(
        &db,
        "INSERT INTO digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)",
    );
    // The first run of each form adds its line to the statement record, once: they run here
    // first so that the figures below are of the work, not of the record's lines.
    for sql in [
        "SELECT COUNT(*) FROM digits WHERE n IN (SELECT a.n FROM digits a CROSS JOIN digits b)",
        "WITH w AS (SELECT a.n FROM digits a CROSS JOIN digits b) SELECT COUNT(*) FROM w",
        "SELECT COUNT(*) FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e",
        "SELECT COUNT(*) FROM digits WHERE n IN (SELECT a.n FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e)",
    ] {
        let _ = db.execute(sql, &params! {});
    }
    let baseline = support::used(&db);
    db.set_memory_limit((baseline + MIB) as u64).unwrap();
    for (sql, count) in [
        (
            "SELECT COUNT(*) FROM digits WHERE n IN (SELECT a.n FROM digits a CROSS JOIN digits b)",
            10,
        ),
        (
            "WITH w AS (SELECT a.n FROM digits a CROSS JOIN digits b) SELECT COUNT(*) FROM w",
            100,
        ),
        (
            "SELECT COUNT(*) FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e",
            100000,
        ),
    ] {
        assert_eq!(support::int(&db, sql), count);
        assert_eq!(
            support::used(&db),
            baseline,
            "statement scratch was released"
        );
    }
    assert!(matches!(db.execute("SELECT COUNT(*) FROM digits WHERE n IN (SELECT a.n FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e)", &params! {}), Err(Error::MemoryLimitExceeded { .. })));
    assert_eq!(
        support::used(&db),
        baseline,
        "refused list scratch was released"
    );
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Int64((baseline + MIB) as i64)
    );
    assert_eq!(
        support::memory_shown(&db, "available"),
        Value::Int64(MIB as i64)
    );

    // Fund parsing and planning, but leave the subquery no room for its own list.
    db.set_memory_limit((256 * MIB) as u64)
        .expect("room to declare the empty table");
    support::run(&db, "CREATE TABLE nothing (n INTEGER PRIMARY KEY)");
    let plain = "SELECT n FROM nothing";
    let nested = "SELECT n FROM nothing WHERE n IN (SELECT n FROM nothing)";
    let text = [plain, nested]
        .map(support::statement_text_bytes)
        .into_iter()
        .max()
        .unwrap();
    // Opening under the cap needs no limit-setting commit or its freed-page workspace.
    support::close(db);
    let db = support::open_limited(
        &folder,
        support::opening::opening_charge(&folder, None) + text,
    );
    assert!(support::run(&db, plain).rows().is_empty());
    assert!(matches!(
        db.execute(nested, &params! {}),
        Err(Error::MemoryLimitExceeded { .. })
    ));
}

#[test]
fn a_declared_limit_survives_reopen_however_it_was_set() {
    let folder = support::folder("limit-survives-reopen");
    let db = support::open(&folder);
    support::assert_default_limit(support::limit(&db), "a fresh store");
    let settings = [
        ("STORAGE_COMPACTION START_RATIO", "0.2"),
        ("STORAGE_COMPACTION STOP_RATIO", "0.1"),
        ("MAINTENANCE_POLL_INTERVAL", "2 SECONDS"),
        ("UNINDEXED_VECTOR_LIMIT", "400"),
    ];
    let mut kept = Vec::new();
    for (name, value) in settings {
        let sql = format!("SHOW {name}");
        let before = support::rows(&db, &sql);
        let tx = db.transaction().expect("begin setting declaration");
        support::run(&tx, &format!("SET {name} {value}"));
        let rows = support::rows(&db, &sql);
        assert_ne!(rows, before, "{name} did not change");
        assert_eq!(rows.len(), 1, "{name}");
        assert_eq!(support::rows(&tx, &sql), rows, "{name} holds at once");
        tx.rollback();
        kept.push((sql, rows));
    }
    let db = support::reopen(db, &folder);
    for (sql, rows) in kept {
        assert_eq!(support::rows(&db, &sql), rows);
    }
    support::assert_default_limit(support::limit(&db), "a store never given a limit, reopened");

    // Declared through the library.
    db.set_memory_limit((512 * MIB) as u64)
        .expect("declare a limit");
    assert_eq!(support::limit_bytes(&db), 512 * MIB);
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Int64(536_870_912)
    );
    let db = support::reopen(db, &folder);
    assert_eq!(support::limit_bytes(&db), 512 * MIB);

    // Declared in SQL, in the sizes SQL takes.
    support::run(&db, "SET MEMORY_LIMIT 1G");
    assert_eq!(support::limit_bytes(&db), 1_073_741_824);
    let db = support::reopen(db, &folder);
    assert_eq!(support::limit_bytes(&db), 1_073_741_824);
    support::run(&db, "SET MEMORY_LIMIT DEFAULT");
    support::assert_default_limit(support::limit(&db), "after SET MEMORY_LIMIT DEFAULT");
    // Declared through the library as the default: the same as SET MEMORY_LIMIT DEFAULT.
    support::run(&db, "SET MEMORY_LIMIT 1G");
    db.set_memory_limit(MemoryLimit::Default).unwrap();
    support::assert_default_limit(support::limit(&db), "after set_memory_limit(Default)");
    let db = support::reopen(db, &folder);
    support::assert_default_limit(support::limit(&db), "set_memory_limit(Default), reopened");
    // A limit above i64::MAX is shown as its exact number.
    support::run(&db, "SET MEMORY_LIMIT 10000000000G");
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Text("10737418240000000000".into())
    );
    support::run(&db, "SET MEMORY_LIMIT 1G");

    // An open that names a limit has that limit for as long as it is open. The store goes on
    // remembering the one that was declared.
    support::close(db);
    let db = support::open_limited(&folder, 64 * MIB);
    assert_eq!(support::limit_bytes(&db), 64 * MIB);
    let db = support::reopen(db, &folder);
    assert_eq!(support::limit_bytes(&db), 1_073_741_824);

    // M4: with no opening option the session takes UNLIMITED and any size at or above its floor,
    // and UNLIMITED survives reopen.
    support::run(&db, "SET MEMORY_LIMIT 4096G");
    assert_eq!(
        support::limit_bytes(&db),
        1 << 42,
        "a limit above the machine's memory"
    );
    support::run(&db, "SET MEMORY_LIMIT UNLIMITED");
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Text("unlimited".into())
    );
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::limit(&db),
        MemoryLimit::Unlimited,
        "UNLIMITED survives reopen"
    );
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Text("unlimited".into())
    );
    // Explicit Unlimited at open uses the 8 MiB cache rather than a remembered 512 MiB limit's
    // 128 MiB cache, and u64::MAX - 1 is rejected rather than stored as the RESET sentinel.
    db.set_memory_limit((512 * MIB) as u64).unwrap();
    assert!(matches!(
        db.set_memory_limit(u64::MAX - 1),
        Err(Error::InvalidValue { .. })
    ));
    assert_eq!(support::limit_bytes(&db), 512 * MIB);
    support::close(db);
    // u64::MAX is no size: an open that names it is refused before anything is sized.
    let mut max_open = contextdb::DatabaseOpenOptions::default();
    max_open.memory_limit = MemoryLimit::Bytes(u64::MAX);
    assert!(matches!(
        contextdb::Database::open_with_options(&folder, max_open),
        Err(Error::InvalidValue { .. })
    ));
    let mut unlimited_open = contextdb::DatabaseOpenOptions::default();
    unlimited_open.memory_limit = MemoryLimit::Unlimited;
    let db = contextdb::Database::open_with_options(&folder, unlimited_open).unwrap();
    assert_eq!(support::limit(&db), MemoryLimit::Unlimited);
    assert!(
        support::used(&db) < 32 * MIB,
        "explicit Unlimited must not inherit remembered 128 MiB cache: used={}",
        support::used(&db)
    );
    db.set_memory_limit(MemoryLimit::Unlimited).unwrap();
    let db = support::reopen(db, &folder);
    // An opening option is the ceiling: a value above it is refused naming it.
    let opened = support::open_limited(&support::folder("limit-above-option"), 64 * MIB);
    for past in ["SET MEMORY_LIMIT 65M", "SET MEMORY_LIMIT UNLIMITED"] {
        let refused = support::refusal(&opened, past).to_string();
        assert!(
            refused.contains("67108864") && refused.contains("DatabaseOpenOptions::memory_limit"),
            "{past} names the option: {refused}"
        );
    }
    // The default declared through the library has the outcome SET MEMORY_LIMIT DEFAULT has.
    let by_sql = opened.execute("SET MEMORY_LIMIT DEFAULT", &params! {});
    let by_call = opened.set_memory_limit(MemoryLimit::Default);
    assert_eq!(
        by_call.map_err(|error| error.to_string()),
        by_sql.map(drop).map_err(|error| error.to_string()),
        "set_memory_limit(Default) is SET MEMORY_LIMIT DEFAULT"
    );

    // A reader reports a limit too, and it is the reader's own, not the one the store keeps.
    support::run(&db, "SET MEMORY_LIMIT 1G");
    let columns = ["limit", "used", "available"];
    let reader = support::open_reader(&folder, Some(64 * MIB));
    assert_eq!(
        support::run(&reader, "SHOW MEMORY_LIMIT").columns(),
        columns
    );
    assert_eq!(
        support::memory_shown(&reader, "limit"),
        Value::Int64(64 * MIB as i64)
    );
    match (
        support::memory_shown(&reader, "used"),
        support::memory_shown(&reader, "available"),
    ) {
        (Value::Int64(used), Value::Int64(available)) => {
            assert_eq!(
                used + available,
                64 * MIB as i64,
                "what a reader has used and has left"
            );
        }
        other => panic!("a reader with a limit reports used and available as {other:?}"),
    }
    // A default reader has its own 16 MiB limit, whatever the store keeps for its writer.
    let reader = ReadSession::open(&folder, ReadLimits::default()).expect("default reader");
    assert_eq!(
        support::run(&reader, "SHOW MEMORY_LIMIT").columns(),
        columns
    );
    assert_eq!(
        support::memory_shown(&reader, "limit"),
        Value::Int64(16 * MIB as i64)
    );
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Int64(1_073_741_824)
    );
}

#[test]
fn a_limit_set_inside_a_transaction_holds_at_once_and_a_rollback_does_not_undo_it() {
    let folder = support::folder("limit-set-in-transaction");
    let db = support::open(&folder);
    support::declare(&db);
    support::assert_default_limit(support::limit(&db), "a fresh store");

    // Set inside a transaction that also writes a row, the limit holds at once: the
    // transaction and the handle both report it.
    let tx = db.transaction().expect("begin");
    support::insert(&tx, 1..=1);
    support::run(&tx, "SET MEMORY_LIMIT 512M");
    let limit = Value::Int64(536_870_912);
    assert_eq!(support::memory_shown(&tx, "limit"), limit);
    assert_eq!(support::memory_shown(&db, "limit"), limit);
    assert_eq!(support::limit_bytes(&db), 512 * MIB);

    // The rollback takes the row back and leaves the limit, in this open and in the store.
    tx.rollback();
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 0);
    assert_eq!(support::memory_shown(&db, "limit"), limit);
    assert_eq!(support::limit_bytes(&db), 512 * MIB);
    let db = support::reopen(db, &folder);
    assert_eq!(support::memory_shown(&db, "limit"), limit);
    assert_eq!(support::limit_bytes(&db), 512 * MIB);

    // The same when the transaction is dropped instead.
    {
        let tx = db.transaction().expect("begin");
        support::run(&tx, "SET MEMORY_LIMIT 1G");
        // The transaction is dropped here, uncommitted.
    }
    assert_eq!(support::limit_bytes(&db), 1_073_741_824);
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::memory_shown(&db, "limit"),
        Value::Int64(1_073_741_824)
    );
    assert_eq!(support::limit_bytes(&db), 1_073_741_824);
}

#[test]
fn a_compaction_step_with_too_little_memory_is_refused_before_it_reads_a_page() {
    use std::sync::atomic::{AtomicU64, Ordering};
    // The step reserves one fixed workspace, whatever the size of the file: at 2,000 and at
    // 6,000 notes the refusal asks for the same bytes.
    let mut requested = Vec::new();
    for notes in [2000_i64, 6000] {
        // Deleting the first 1,000 of 2,000 notes of 1,700 letters frees far more than a tenth of
        // the file, so a compaction step is due.
        let folder = support::folder(&format!("compaction-under-a-small-limit-{notes}"));
        let reads = std::sync::Arc::new(AtomicU64::new(0));
        let opened = |limit: contextdb::MemoryLimit| {
            let mut options = contextdb::DatabaseOpenOptions::default();
            options.memory_limit = limit;
            options.storage = Some(support::storage({
                let reads = reads.clone();
                move |call| {
                    if matches!(call, support::Call::Read(..)) {
                        reads.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }));
            support::open_with(&folder, options).expect("open through the counting door")
        };
        let db = opened(MemoryLimit::Default);
        support::run(
            &db,
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT) \
             HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST",
        );
        // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
        support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
        let tx = db.transaction().expect("begin");
        for id in 1..=notes {
            let body = support::letters(id, 1700);
            let insert = "INSERT INTO notes (id, body) VALUES ($id, $body)";
            tx.execute(insert, &params! { "id" => id, "body" => body })
                .expect("insert a note");
        }
        tx.commit().expect("commit the notes");
        support::run(&db, &format!("DELETE FROM notes WHERE id <= {}", notes / 2));
        support::close(db);
        // What a fresh open uses, and 32 KiB of room over it: less than the step's allowance of
        // 256 pages, the pages it may read and write, which it reserves before reading one.
        let db = opened(MemoryLimit::Default);
        let limit = support::used(&db) + 32 * 1024;
        support::close(db);
        let db = opened(MemoryLimit::Bytes(limit as u64));
        let before = (
            reads.load(Ordering::SeqCst),
            support::data_file(&folder),
            support::watermark(&db),
        );
        let report = db.step_background_work().unwrap();
        assert_eq!(report.memory_refused, Some(true));
        let jobs = db.maintenance_jobs().unwrap();
        let job = jobs
            .iter()
            .find(|j| matches!(j.job, contextdb::JobName::Compaction))
            .unwrap();
        let contextdb::JobState::Waits(waits) = &job.state else {
            panic!("{job:?}")
        };
        let [contextdb::WaitsFor::Memory { bytes }] = waits.as_slice() else {
            panic!("{job:?}")
        };
        requested.push(*bytes as usize);
        let after = (
            reads.load(Ordering::SeqCst),
            support::data_file(&folder),
            support::watermark(&db),
        );
        assert_eq!(
            after, before,
            "a refused step read no page and changed no commit or file"
        );
        support::close(db);
        // With the memory the pass goes on a step a cycle, and a step moves a page.
        let db = opened(MemoryLimit::Default);
        let moved = (0..16).any(|_| {
            let report = db.finish_background_work().expect("a cycle with memory");
            support::count(report.compacted_pages) > 0
        });
        assert!(moved, "the refused step was due: with memory it moves");
        // A window's sort reserves its whole input: refused with room for little more than a
        // limit's change, memory given back; under the ordinary limit it answered.
        let window = "WITH r AS (SELECT ROW_NUMBER() OVER (ORDER BY body) AS n FROM notes) SELECT COUNT(*) FROM r WHERE n = 1";
        assert_eq!(support::int(&db, window), 1);
        let used = support::used(&db);
        db.set_memory_limit((used + support::limit_work_bytes() + 64 * 1024) as u64)
            .unwrap();
        assert!(matches!(
            support::refusal(&db, window),
            Error::MemoryLimitExceeded { .. }
        ));
        assert_eq!(
            support::used(&db),
            used,
            "memory in use after the refused window"
        );
    }
    assert_eq!(
        requested[0], requested[1],
        "the step's workspace does not grow with the file"
    );
}

// ---- shared by the tests of this file ----

/// Asserts that a refusal is the memory limit's and names this limit. Returns the bytes that
/// were asked for and the bytes that were left.
fn over_the_limit(refusal: Error, limit: usize) -> (u64, u64) {
    match refusal {
        Error::MemoryLimitExceeded {
            requested_bytes,
            available_bytes,
            limit_bytes,
            ..
        } => {
            assert_eq!(
                limit_bytes, limit as u64,
                "the refusal names the limit it reached"
            );
            assert!(
                requested_bytes > available_bytes,
                "refused {requested_bytes} bytes with {available_bytes} left"
            );
            (requested_bytes, available_bytes)
        }
        other => panic!("crossing the memory limit was refused as {other:?}"),
    }
}

#[test]
fn only_two_methods_change_the_limits() {
    let source = include_str!("../src/database/mod.rs");
    let set = |l: &&str| l.trim().starts_with("pub fn set_") && l.contains("limit");
    assert_eq!(
        source.lines().filter(set).count(),
        2,
        "set_memory_limit, set_disk_limit"
    );
}

/// Runs a statement on a second store when a read session's statement on the first completes,
/// and keeps how much the second store's memory in use rose.
struct OnSecondStore {
    db: contextdb::Database,
    rise: std::sync::Mutex<Option<usize>>,
}
const ON_SECOND: &str = "SELECT id, tag FROM second WHERE id = 1";
impl contextdb::ReadProgressObserver for OnSecondStore {
    fn progress(&self, _: contextdb::ReadProgress) {}
    fn completed(&self, _: contextdb::ReadProgress) {
        let before = support::used(&self.db);
        drop(support::run(&self.db, ON_SECOND));
        *self.rise.lock().unwrap() = Some(support::used(&self.db) - before);
    }
}

#[test]
fn a_statement_run_from_a_read_sessions_callback_is_charged_to_its_own_store() {
    let first = support::open(&support::folder("statement-line-first-store"));
    support::run(&first, "CREATE TABLE first (id INTEGER PRIMARY KEY)");
    let second = support::open(&support::folder("statement-line-second-store"));
    support::run(
        &second,
        "CREATE TABLE second (id INTEGER PRIMARY KEY, tag TEXT)",
    );
    let observer = std::sync::Arc::new(OnSecondStore {
        db: second,
        rise: Default::default(),
    });
    let reader = first
        .read_session_with_progress(ReadLimits::default(), observer.clone())
        .unwrap();
    drop(support::run(&reader, "SELECT id FROM first"));
    let line = support::form_charge(&support::form_of(ON_SECOND));
    assert_eq!(*observer.rise.lock().unwrap(), Some(line));
}

#[test]
fn a_read_sessions_statement_lines_are_charged_to_the_writer_and_survive_closing_the_reader() {
    let db = support::open(&support::folder("statement-lines-writer-pays"));
    support::run(
        &db,
        "CREATE TABLE lines (id INTEGER PRIMARY KEY, tag TEXT, note TEXT)",
    );
    let reader = db.read_session(ReadLimits::default()).unwrap();
    let reader_before = support::memory_shown(&reader, "used");
    let writer_before = support::used(&db);
    let statements = [
        "SELECT id FROM lines",
        "SELECT tag FROM lines WHERE id = 1",
        "SELECT note, tag FROM lines ORDER BY id",
    ];
    for sql in statements {
        drop(support::run(&reader, sql));
    }
    let charged: usize = statements
        .iter()
        .map(|sql| support::form_charge(&support::form_of(sql)))
        .sum();
    assert_eq!(support::used(&db) - writer_before, charged);
    assert_eq!(support::memory_shown(&reader, "used"), reader_before);
    drop(reader);
    assert_eq!(support::used(&db) - writer_before, charged);
    let forms: Vec<Value> = support::rows(&db, "SHOW STATEMENT_STATISTICS")
        .into_iter()
        .map(|line| line[0].clone())
        .collect();
    for sql in statements {
        assert!(forms.contains(&Value::Text(support::form_of(sql))), "{sql}");
    }
}

#[test]
fn the_words_of_a_long_text_are_read_within_the_memory_limit() {
    let db = support::open(&support::folder("memory-one-long-word"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let values = params! { "body" => support::letters(1, MIB) };
    db.execute("INSERT INTO notes VALUES (1, $body)", &values)
        .unwrap();
    let limited = |condition: &str, lengths: f64| {
        let sql = format!("SELECT id FROM notes WHERE body {condition}");
        // The first time, the statement record takes its line for the form.
        db.set_memory_limit(MemoryLimit::Unlimited).unwrap();
        drop(support::run(&db, &sql));
        let room = (lengths * MIB as f64) as usize + support::statement_text_bytes(&sql);
        let limit = support::used(&db) + room;
        db.set_memory_limit(limit as u64).unwrap();
        (db.execute(&sql, &params! {}), limit)
    };
    let (compared, _) = limited("= 'x'", 2.5);
    assert!(
        compared.is_ok_and(|answer| answer.rows().is_empty()),
        "two and a half lengths of the text are enough to read it"
    );
    let (searched, limit) = limited("@@ 'x'", 2.5);
    over_the_limit(
        searched.expect_err("one word may need three more lengths"),
        limit,
    );
    let (searched, _) = limited("@@ 'x'", 5.0);
    assert!(
        searched.is_ok_and(|answer| answer.rows().is_empty()),
        "the text and three lengths beside it are enough to read its words"
    );
}

/// A page by words that does not fit in memory is asked again with every row read. When that does
/// not fit either, there is nothing left to try.
#[test]
fn a_page_by_words_that_cannot_fit_is_refused_for_its_memory() {
    let db = support::open(&support::folder("memory-page-by-words"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    // 8 MiB: a session has 16, and the half of them is for pages of the file.
    let values = params! { "body" => "refund, ".repeat(MIB) };
    db.execute("INSERT INTO notes VALUES (1, $body)", &values)
        .unwrap();
    // Made after the row, the index has its words, and no question reads the text for them.
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    // A page that is asked again and again meets this limit instead.
    let limits = ReadLimits {
        work: Some(100),
        ..ReadLimits::default()
    };
    let session = db.read_session(limits).unwrap();
    let sql = "SELECT id FROM notes ORDER BY body <@> 'refund' LIMIT 1";
    let refused = session.execute(sql, &params! {}).map(drop);
    assert_eq!(
        refused.map_err(|error| error.name()),
        Err("MemoryLimitExceeded"),
        "the text alone is larger than what the session has for a statement"
    );
}

/// 5,000 rows have the word, and a ticket names 5 or 500 of them. The keys of all take 2 MB.
#[test]
fn what_a_word_index_finds_is_held_once_and_only_while_the_statement_runs() {
    let folder = support::folder("memory-found-by-words");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE notes (id TEXT PRIMARY KEY, ticket INTEGER, body TEXT)",
        "CREATE INDEX notes_ticket ON notes (ticket)",
        "CREATE TABLE sites (id INTEGER PRIMARY KEY)",
        "INSERT INTO sites VALUES (1), (2)",
    ]);
    let tx = db.transaction().unwrap();
    for n in 1..=5_000_i64 {
        let ticket = match n {
            _ if n % 1_000 == 0 => 7,
            _ if n % 10 == 1 => 8,
            _ => 0,
        };
        let note = params! { "id" => format!("{n:0>400}"), "ticket" => ticket };
        tx.execute("INSERT INTO notes VALUES ($id, $ticket, 'rare')", &note)
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    let reader = support::open_reader(&folder, Some(16 * MIB));
    for (sql, count) in [
        (
            "SELECT id FROM notes WHERE ticket = 7 AND {rare} ORDER BY id",
            5,
        ),
        (
            "SELECT id FROM notes WHERE ticket = 8 AND {rare} ORDER BY id",
            500,
        ),
        ("SELECT id FROM notes WHERE {rare} LIMIT 5", 5),
        (
            "SELECT s.id, n.id FROM sites s JOIN notes n ON n.ticket = 7 AND s.id = 1 WHERE n.{rare}",
            5,
        ),
        (
            "SELECT s.id, n.id FROM sites s JOIN notes n ON n.ticket = 8 AND s.id = 1 WHERE n.{rare}",
            500,
        ),
    ] {
        let [with, without] = ["body @@ 'rare'", "body LIKE '%rare%'"].map(|rare| {
            let sql = sql.replace("{rare}", rare);
            let rows = support::rows(&reader, &sql);
            assert_eq!(rows.len(), count, "{sql}, within 16 MB");
            let before = support::used(&db);
            let answer = support::run(&db, &sql);
            let held = support::used(&db) - before;
            drop(answer);
            (rows, held)
        });
        assert_eq!(with.0, without.0, "{sql}: the same rows");
        assert!(
            with.1 < without.1 + 100_000,
            "{sql}: its answer holds {} bytes, and {} without the word index",
            with.1,
            without.1
        );
    }
}

#[test]
fn rows_that_wait_on_disk_for_their_order_keep_every_clue() {
    let folder = support::folder("memory-best-match-disk");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=5_000_i64 {
        let note = params! { "id" => id, "body" => format!("red {}", "x".repeat(1_900)) };
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &note)
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    // All fit equally well, so the 2,000 lowest keys are lifted: 100 is the nearest of them and 2,000
    // the farthest. The others have the whole fit and nothing of the nearness.
    let far = |id: i64| match id {
        ..=2_000 => (id - 100).abs() as f64 / 1_900.0,
        _ => 1.0,
    };
    let mut wanted: Vec<_> = (1..=5_000).map(|id| (id, Some(far(id)))).collect();
    wanted.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let clues = "best_match(body <@> 'red', id <-> 100)";
    let sql = format!("SELECT id, {clues}, body FROM notes ORDER BY {clues}");
    let mut cursor = reader.open_cursor(&sql, &params! {}).unwrap();
    let mut rows = Vec::new();
    loop {
        let page = cursor.fetch(None).unwrap().rows().to_vec();
        if page.is_empty() {
            break;
        }
        if rows.is_empty() {
            let kept = support::listing(&folder.join("spill"));
            assert!(!kept.is_empty(), "10 MB of texts wait in `spill/`");
        }
        rows.extend(page.into_iter().map(|row| row[..2].to_vec()));
    }
    support::assert_numbers(&rows, &wanted, "by nearness, then by key");
}

/// 36 notes of 512 KB, so that a reader of 16 MiB cannot hold them all. The body of
/// each has two words, and the last alone the word `blue`.
fn notes_past_the_memory(name: &str) -> (std::path::PathBuf, Database) {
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

#[test]
fn rows_that_wait_on_disk_count_for_each_of_two_questions_of_one_text() {
    let (folder, db) = notes_past_the_memory("memory-two-questions-disk");
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let clues = "best_match(body <@> 'red', body <@> 'blue')";
    let sql = format!("SELECT id, {clues}, page FROM notes ORDER BY {clues}");
    let mut cursor = reader.open_cursor(&sql, &params! {}).unwrap();
    let mut rows = Vec::new();
    loop {
        let page = cursor.fetch(None).unwrap().rows().to_vec();
        if page.is_empty() {
            break;
        }
        if rows.is_empty() {
            let kept = support::listing(&folder.join("spill"));
            assert!(!kept.is_empty(), "18 MB of pages wait in `spill/`");
        }
        rows.extend(page.into_iter().map(|row| row[..2].to_vec()));
    }
    // All fit `red` equally well, which is 0 off the best. The last is the best for `blue` too, and
    // the others lack that word, which is a whole 1.
    let mut wanted = vec![(36, Some(0.0))];
    wanted.extend((1..=35).map(|id| (id, Some(1.0))));
    support::assert_numbers(&rows, &wanted, "both words, then by key");
}

#[test]
fn an_order_of_clues_that_the_disk_has_no_room_for_is_refused_for_the_disk_at_every_size() {
    let (folder, db) = notes_past_the_memory("memory-best-match-no-disk");
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let order = "ORDER BY best_match(v <=> [1.0, 0.0]), page";
    let told: Vec<_> = (1..=36)
        .map(|most| {
            let sql = format!("SELECT id FROM notes WHERE id <= {most} {order}");
            match reader.execute(&sql, &params! {}) {
                Ok(found) if found.rows().len() == most => "answered".to_owned(),
                Err(Error::DiskLimitExceeded { operation, .. }) => {
                    format!("no disk to {operation}")
                }
                other => format!("{:?}", other.map(|found| found.rows().len())),
            }
        })
        .collect();
    let answered = told.iter().take_while(|told| *told == "answered").count();
    assert!(
        (1..36).contains(&answered)
            && told[answered..]
                .iter()
                .all(|told| told == "no disk to sort"),
        "a few notes are ordered in memory, and more are refused for the disk alone: {told:#?}"
    );
}

#[test]
fn an_answer_in_the_order_of_clues_is_counted_for_all_the_memory_it_keeps() {
    let db = support::open(&support::folder("memory-answer-of-clues"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let rows: Vec<_> = (1..=512).map(|id| format!("({id}, 'red')")).collect();
    support::run(
        &db,
        &format!("INSERT INTO notes VALUES {}", rows.join(", ")),
    );
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    for clues in [1, 16] {
        let asked = vec!["body <@> 'red'"; clues].join(", ");
        let sql = format!("SELECT * FROM notes ORDER BY best_match({asked})");
        // What the first run of a statement sets up for good is there before the measure.
        drop(support::run(&db, &sql));
        let before = support::used(&db);
        let answer = support::run(&db, &sql);
        let counted = support::used(&db) - before;
        let slots: usize = answer.rows().iter().map(Vec::capacity).sum();
        let kept = slots * size_of::<Value>();
        assert!(
            counted >= kept,
            "an answer in the order of {clues} clues keeps {kept} bytes for the values of its rows, \
             and {counted} are counted"
        );
    }
}

#[test]
fn an_order_of_clues_fits_a_reader_of_16_mb_however_many_rows_have_the_word() {
    let folder = support::folder("memory-best-match");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (name TEXT PRIMARY KEY, body TEXT, alike TEXT, ok BOOLEAN, v VECTOR(2))",
    );
    // The names of all rows take 18 MB, those of the 2,000 a fact can lift 3.6 MB. As `alike` all
    // fit equally well, so no list of the best fits shows that the next row fits worse.
    let tx = db.transaction().unwrap();
    for id in 1..=10_000_usize {
        let row = params! {
            "name" => format!("{id:0>1800}"),
            "body" => format!("refund{}", " x".repeat(id % 20)),
            "ok" => id % 2 == 0,
            "v" => Value::Vector(vec![1.0, id as f32]),
        };
        let sql = "INSERT INTO notes VALUES ($name, $body, 'red', $ok, $v)";
        tx.execute(sql, &row).unwrap();
    }
    tx.commit().unwrap();
    db.run_all(&[
        "CREATE INDEX notes_words ON notes USING words (body)",
        "CREATE INDEX notes_alike ON notes USING words (alike)",
    ]);
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let near = "body <@> 'refund', v <=> [1.0, 0.0]";
    let fact = format!("{near}, ok");
    let cases: [(&str, &[usize]); 3] = [
        ("alike <@> 'red'", &[1, 2, 3, 4, 5]),
        (near, &[1]),
        (&fact, &[2]),
    ];
    for (clues, first) in cases {
        let sql = format!("SELECT name FROM notes ORDER BY best_match({clues}) LIMIT 5");
        let rows = support::rows(&reader, &sql);
        let names = first.iter().map(|id| format!("{id:0>1800}"));
        let first: Vec<_> = names.map(|name| vec![support::text(&name)]).collect();
        assert!(
            rows.len() == 5 && rows.starts_with(&first),
            "{clues}: the best row is near and its text short, and of equal rows the lowest names \
             come first: {rows:?}"
        );
    }
}

/// A search first reads the rows on its lists, and every row where that runs out of memory. Here
/// the lists hold two times the keys of 2,900 rows, 1,600 bytes each, and leave 1.5 MB for the first
/// row, which has four pages of 1 MB: the first try has loaded one of them when it is refused.
#[test]
fn a_search_that_starts_again_for_want_of_memory_gives_back_what_it_had_taken() {
    const NOTES: usize = 2900;
    const KEY: usize = 1600;
    let folder = support::folder("memory-search-starts-again");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id TEXT PRIMARY KEY, n INTEGER, body TEXT, \
         a TEXT NOT NULL, b TEXT NOT NULL, c TEXT NOT NULL, d TEXT NOT NULL)",
    );
    let tx = db.transaction().unwrap();
    for n in 1..=NOTES {
        let page = ".".repeat(if n == 1 { MIB } else { 0 });
        let note = params! { "id" => format!("{n:0>KEY$}"), "n" => n as i64, "page" => page };
        tx.execute(
            "INSERT INTO notes VALUES ($id, $n, 'red', $page, $page, $page, $page)",
            &note,
        )
        .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    support::close(db);
    let sql = format!(
        "SELECT n FROM notes WHERE a <> 'x' AND b <> 'x' AND c <> 'x' AND d = '' \
         ORDER BY best_match(body <@> 'red', body <@> 'red') LIMIT {NOTES}"
    );
    let lists = 2 * NOTES * KEY;
    let short = support::opening::opening_charge(&folder, None) + lists + 3 * MIB / 2;
    // What an answer holds, and how many rows were read for it.
    let ask = |limit| {
        let reader = support::open_reader(&folder, Some(limit));
        let answer = reader.execute(&sql, &params! {}).unwrap_or_else(|refused| {
            panic!("under {limit} bytes, enough to read every row: {refused:?}")
        });
        assert_eq!(answer.rows().len(), NOTES - 1, "every note but the first");
        let (with, read) = (support::memory_used(&reader), answer.rows_examined());
        drop(answer);
        (with - support::memory_used(&reader), read)
    };
    let ((held, _), (held_again, read_again)) = (ask(short + 64 * MIB), ask(short));
    assert_eq!(
        read_again,
        NOTES as u64 + 1,
        "the case is set up so that the first try is refused at its first row, and then every row is \
         read"
    );
    assert!(
        held_again <= held,
        "the same answer holds {held} bytes, and {held_again} where the search had to start again: \
         what its first try had taken was not given back"
    );
}
