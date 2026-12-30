//! The right answers and refusals for the subject of `operation_counts/counted_work.rs`.

use crate::support;
use crate::support::counted_work::*;
use contextdb::params;
use support::Run;

#[test]
fn removal_membership_agrees_with_the_in_memory_evaluator_for_every_kind() {
    use contextdb::{Uuid, Value};
    use std::mem::discriminant;
    let db = support::open(&support::folder("removal-membership-kinds"));
    let run = |sql: &str| support::run(&db, sql);
    run("CREATE TABLE choices(id INTEGER PRIMARY KEY, missing INTEGER)");
    run(
        "CREATE TABLE victim(id INTEGER PRIMARY KEY, missing INTEGER, b BOOLEAN, n INTEGER, r REAL, u UUID, stamp TIMESTAMP, tx TXID, s TEXT, j JSON, v VECTOR(1))",
    );
    membership_rows(&db, "choices(id)", "", 40_000);
    let uuid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440001").unwrap();
    let values = [
        ("missing", Value::Null),
        ("b", Value::Bool(true)),
        ("n", Value::Int64(1)),
        ("n", Value::Int64(i64::MIN)),
        ("n", Value::Int64(i64::MAX)),
        ("n", Value::Int64(9_007_199_254_740_993)),
        ("r", Value::Float64(1.0)),
        ("r", Value::Float64(1.5)),
        ("r", Value::Float64(0.0)),
        ("r", Value::Float64(-0.0)),
        ("r", Value::Float64(f64::NAN)),
        ("r", Value::Float64(9_223_372_036_854_775_808.0)),
        ("u", Value::Uuid(uuid)),
        ("stamp", Value::Timestamp(0)),
        ("tx", Value::TxId(support::watermark(&db))),
        ("s", Value::Text(uuid.to_string())),
        ("s", Value::Text(uuid.to_string().to_uppercase())),
        ("s", Value::Text("1970-01-01T00:00:00Z".into())),
        ("s", Value::Text("bad UUID/time".into())),
        ("j", Value::Json(serde_json::json!([1]))),
        ("s", Value::Text("[1]".into())),
        ("v", Value::Vector(vec![1.0])),
    ];
    let lhs = "COALESCE(missing,b,n,r,u,stamp,tx,s,j,v)";
    for (_, right) in &values {
        for negated in ["", "NOT "] {
            let tx = db.transaction().unwrap();
            for (id, (column, left)) in values.iter().enumerate() {
                tx.execute(
                    &format!("INSERT INTO victim(id,{column}) VALUES($id,$left)"),
                    &params! {"id"=>id as i64,"left"=>left.clone()},
                )
                .unwrap();
            }
            tx.commit().unwrap();
            let args = params! {"right"=>right.clone()};
            let rhs = "COALESCE(missing,$right)";
            let oracle = format!(
                "SELECT id FROM victim WHERE COALESCE({lhs} {negated}IN ({rhs}),FALSE)=FALSE ORDER BY id"
            );
            let oracle = db.execute(&oracle, &args);
            let condition = format!("{lhs} {negated}IN (SELECT {rhs} FROM choices)");
            let all_rows = "SELECT * FROM victim ORDER BY id";
            // Debug snapshots compare the fixture's NaN and distinguish signed zero.
            let before = format!("{:?}", support::rows(&db, all_rows));
            let delete = db.execute(&format!("DELETE FROM victim WHERE {condition}"), &args);
            match (oracle, delete) {
                (Ok(remain), Ok(_)) => {
                    let rows = support::rows(&db, "SELECT id FROM victim ORDER BY id");
                    assert_eq!(rows, remain.rows(), "{negated}IN {right:?}");
                }
                (Err(oracle), Err(delete)) if discriminant(&oracle) == discriminant(&delete) => {
                    let after = support::rows(&db, all_rows);
                    assert_eq!(format!("{after:?}"), before, "{negated}IN {right:?}");
                }
                mismatch => panic!("{negated}IN {right:?}: SELECT and DELETE differ: {mismatch:?}"),
            }
            run("DELETE FROM victim");
        }
    }
    run("INSERT INTO victim(id) VALUES(1)");
    for suffix in ["IN", "NOT IN"] {
        let sql =
            format!("DELETE FROM victim WHERE NULL {suffix} (SELECT id FROM choices WHERE id<0)");
        assert_eq!(run(&sql).rows_affected(), u64::from(suffix == "NOT IN"));
    }
}

/// The record of statements: runs of one statement with other constants are one line (constants,
/// `LIMIT` numbers and vector literals are `?`), counts add up the runs', a session records to it,
/// a narrowed handle is refused, and a reset empties it.
#[test]
fn the_statement_record_has_one_line_per_form_and_adds_up_its_runs() {
    use contextdb::Value;
    let (_, db) = support::built("statement-record", 3, "", 20);
    let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
    let narrowed = db.scoped_with_contexts(support::context_set(&[1]));
    let (show, reset) = ("SHOW STATEMENT_STATISTICS", "RESET STATEMENT_STATISTICS");
    support::run(&db, reset);
    let mut ran = [0u64; 4];
    let mut note = |f: contextdb::QueryResult| {
        ran[0] += 1;
        ran[1] += f.rows().len() as u64;
        ran[2] += f.rows_examined();
        ran[3] += f.distance_evaluations();
    };
    for sql in [
        "SELECT id FROM docs WHERE tag = 3 LIMIT 4",
        "SELECT id FROM docs WHERE tag = 4 LIMIT 2",
        "SELECT id FROM docs ORDER BY v <=> [0.1, 0.2, 0.3] LIMIT 2",
        "SELECT id FROM docs ORDER BY v <=> [0.4, 0.5, 0.6] LIMIT 2",
    ] {
        note(support::run(&db, sql));
    }
    let by_session = "SELECT id FROM docs WHERE tag = 5 LIMIT 3";
    note(support::run(&session, by_session));
    let listing = support::run(&db, show);
    let has = |r: &&Vec<Value>| format!("{r:?}").contains("docs");
    let lines: Vec<_> = listing.rows().iter().filter(has).collect();
    assert_eq!(
        lines.len(),
        2,
        "one line for a form, whatever its constants"
    );
    let at = |n: &str| listing.columns().iter().position(|c| c == n).unwrap();
    let sum = |n: &str| {
        lines
            .iter()
            .map(|r| if let Value::Int64(x) = r[at(n)] { x } else { 0 })
            .sum::<i64>()
    };
    let kept = ["calls", "rows", "rows_examined", "distance_evaluations"].map(|n| sum(n) as u64);
    assert_eq!(
        kept, ran,
        "calls, rows, rows examined and vectors compared add up"
    );
    let text = |r: &&Vec<Value>| format!("{:?}", r[at("statement")]);
    let words = lines.iter().map(text).collect::<String>();
    let clean = words.contains('?') && !words.contains(['3', '4', '5']);
    assert!(clean, "constants are `?`: {words}");
    let unused = listing.columns().iter().any(|c| c == "unused_index");
    assert!(
        unused,
        "each line says which index its last call left unused"
    );
    for r in &lines {
        assert!(
            matches!(r[at("unused_index")], Value::Null | Value::Text(_)),
            "{r:?}"
        );
    }
    // An index the last call could have used and did not is named, with its reason.
    support::run(&db, "CREATE TABLE ix (id INTEGER PRIMARY KEY, tag INTEGER)");
    support::run(&db, "CREATE INDEX ix_tag ON ix (tag)");
    support::run(&db, "SELECT id FROM ix WHERE tag = 1 OR id = 2");
    let rows = support::rows(&db, show);
    let line = rows.iter().find(|r| format!("{r:?}").contains("FROM ix"));
    match &line.expect("the form over ix")[at("unused_index")] {
        Value::Text(named) => {
            let (index, why) = named.split_once(": ").expect("the index, then its reason");
            assert!(
                ["ix_tag", "__pk_id"].contains(&index) && !why.is_empty(),
                "{named}"
            );
        }
        other => panic!("the OR's index is not named as unused: {other:?}"),
    }
    for sql in [show, reset] {
        drop(support::refusal(&narrowed, sql));
    }
    support::run(&db, reset);
    let after = format!("{:?}", support::run(&db, show).rows());
    assert!(!after.contains("docs"), "a reset empties the record");
    support::run(&db, "SELECT id FROM docs");
    support::run(&db, "SELECT tag FROM docs");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 1");
    let kept = support::rows(&db, show).len();
    assert!(kept <= 1, "LIMIT 1 keeps {kept} forms");
}

#[test]
fn the_statement_record_lists_what_a_trigger_runs() {
    let db = support::open(&support::folder("record-of-a-trigger"));
    db.run_all(&[
        "CREATE TABLE a (id INTEGER PRIMARY KEY)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO b VALUES (1, 0), (2, 0), (3, 0)",
        "CREATE FUNCTION bump AS 'UPDATE b SET n = 7'",
        "CREATE TRIGGER bumps AFTER INSERT ON a FOR EACH ROW EXECUTE FUNCTION bump()",
        "INSERT INTO a VALUES (1)",
    ]);
    assert_eq!(recorded(&db, "UPDATE b SET n = ?"), [(1, 3)]);
}

#[test]
fn the_statement_record_lists_what_a_sink_runs() {
    let db = support::open(&support::folder("record-of-a-sink"));
    db.run_all(&[
        "CREATE TABLE a (id INTEGER PRIMARY KEY)",
        "CREATE TABLE b (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO b VALUES (1, 7), (2, 7), (3, 7)",
        "CREATE FUNCTION wipe AS 'DELETE FROM b WHERE n = 7'",
        "CREATE EVENT TYPE made WHEN INSERT ON a",
        "CREATE SINK wipes FUNCTION wipe",
        "CREATE ROUTE r EVENT made TO wipes",
        "INSERT INTO a VALUES (1)",
    ]);
    db.finish_background_work().unwrap();
    assert_eq!(recorded(&db, "DELETE FROM b WHERE n = ?"), [(1, 3)]);
}

#[test]
fn the_statement_record_lists_a_create_index() {
    let db = support::open_with_rows(&support::folder("record-of-an-index"), 1..=3);
    support::run(&db, "CREATE INDEX by_id ON t (id)");
    assert_eq!(recorded(&db, "CREATE INDEX by_id ON t (id)"), [(1, 3)]);
}

/// A JSON value is worked out when the statement runs and no sooner: a bound text that is not
/// a JSON value answers no row and no error, and a value the statement works out itself answers
/// as the table without the index does.
#[test]
fn a_bound_value_compared_with_a_json_field_is_worked_out_as_the_row_does() {
    let db = support::open(&support::folder("json-bound"));
    for t in ["jt", "jx"] {
        support::run(
            &db,
            &format!("CREATE TABLE {t} (id INTEGER PRIMARY KEY, doc JSON)"),
        );
        support::run(
            &db,
            &format!("INSERT INTO {t} VALUES (1, '{{\"a\": 1}}'), (2, '{{\"k\": 1}}')"),
        );
    }
    support::run(&db, "CREATE INDEX jx_k ON jx ((doc -> 'k'))");
    // A text that is not JSON fails beside a JSON value on the table without an index; the table
    // with one fails with the same error, no earlier and no differently.
    let by = |t: &str, p: &str| {
        db.execute(
            &format!("SELECT id FROM {t} WHERE doc -> 'k' = $p"),
            &params! { "p" => p },
        )
    };
    let (plain, indexed) = (by("jt", "abc"), by("jx", "abc"));
    assert_eq!(
        format!("{:?}", indexed.as_ref().map(|r| r.rows().to_vec())),
        format!("{:?}", plain.as_ref().map(|r| r.rows().to_vec())),
        "the index fails where the table without it fails, with its error"
    );
    for t in ["jt", "jx"] {
        let none =
            by(t, "\"abc\"").unwrap_or_else(|e| panic!("{t}: a JSON text is no error: {e:?}"));
        assert!(none.rows().is_empty(), "{t}: no row holds that value");
    }
    let sql = |t: &str| format!("SELECT id FROM {t} WHERE doc -> 'k' = COALESCE(NULL, '1')");
    let shown = |t: &str| {
        format!(
            "{:?}",
            db.execute(&sql(t), &params! {}).map(|r| r.rows().to_vec())
        )
    };
    assert_eq!(
        shown("jx"),
        shown("jt"),
        "a value the statement works out answers, or fails, as the table without the index does"
    );
}

/// A join feeding a window's partition gives the first rows of its order as the same statement
/// without the join does: the oldest row of a Context, not the first by key.
#[test]
fn a_window_over_a_join_gives_the_first_rows_of_its_order() {
    let db = support::open(&support::folder("window-join"));
    db.run_all(&[
        "CREATE TABLE s (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, at INTEGER NOT NULL)",
        "CREATE INDEX s_ctx_at ON s (ctx, at DESC, id)",
        "CREATE TABLE k (ctx TEXT PRIMARY KEY)",
        "INSERT INTO k VALUES ('a'), ('b')",
        "INSERT INTO s (id, ctx, at) VALUES (1, 'a', 30), (2, 'a', 10), (3, 'a', 20), (4, 'b', 5)",
    ]);
    let ranked = |from: &str| {
        format!(
            "WITH ranked AS (SELECT s.ctx, s.id, ROW_NUMBER() OVER (PARTITION BY s.ctx ORDER BY s.at ASC, s.id ASC) AS r FROM {from}) \
             SELECT ctx, id, r FROM ranked WHERE ctx = 'a' AND r <= 1 ORDER BY r"
        )
    };
    let joined = support::rows(&db, &ranked("s JOIN k ON k.ctx = s.ctx"));
    assert_eq!(
        joined,
        [[
            contextdb::Value::Text("a".into()),
            contextdb::Value::Int64(2),
            contextdb::Value::Int64(1)
        ]],
        "the oldest row of the Context, which is id 2 and not the first by key"
    );
    assert_eq!(
        joined,
        support::rows(&db, &ranked("s")),
        "as the statement without the join"
    );
}

/// The line of a statement keeps the name of the index its last call left unused, and
/// `SHOW MEMORY_LIMIT` counts that name: two stores that differ in it alone differ by its length.
#[test]
fn the_name_of_an_unused_index_is_counted() {
    let grew = [1, 63].map(|letters| {
        let db = support::open(&support::folder(&format!("unused-index-{letters}")));
        let name = "i".repeat(letters);
        // No key, whose own index would be the one named.
        support::run(&db, "CREATE TABLE ix (id INTEGER, tag INTEGER)");
        support::run(&db, &format!("CREATE INDEX {name} ON ix (tag)"));
        let before = support::used(&db);
        support::run(&db, "SELECT id FROM ix WHERE tag = 1 OR id = 2");
        let grew = support::used(&db) - before;
        let kept = format!("{:?}", support::rows(&db, "SHOW STATEMENT_STATISTICS"));
        assert!(
            kept.contains(&format!("{name}: ")),
            "the line names it: {kept}"
        );
        grew
    });
    assert_eq!(
        grew[1] - grew[0],
        62,
        "a name of 63 letters takes 62 bytes more than one of a single letter: {grew:?}"
    );
}

#[test]
fn the_first_rows_of_a_partition_with_a_word_come_in_the_order_of_the_partition() {
    let found = first_two_of_a_partition("ordered-partition-words");
    let wanted = [[401, 1], [201, 2]].map(|row| row.map(contextdb::Value::Int64));
    assert_eq!(found.rows(), wanted, "the oldest first, not the lowest key");
}

#[test]
fn a_page_by_words_beside_a_condition_that_can_fail_is_refused_for_a_row_that_fits_worst() {
    let db = support::open(&support::folder("refused-page-beside-a-condition"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, author TEXT, told TEXT, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let author = support::context(1);
    // Note 2,999 is among the longest, which fit worst. Its author is no UUID, and it told nothing.
    insert_notes(&db, 1..=3_000, |id| {
        let more = " x".repeat(id as usize % 50);
        let (author, told) = match id {
            2_999 => ("nobody".to_owned(), "NULL"),
            _ => (author.to_string(), "'all'"),
        };
        format!("({id}, '{author}', {told}, 'refund all{more}')")
    });
    let author = format!("'{author}'::uuid");
    for (condition, refusal) in [
        (format!("author::uuid IN ({author})"), "InvalidUuid"),
        (
            format!("author::uuid BETWEEN {author} AND {author}"),
            "InvalidUuid",
        ),
        (
            "COALESCE(told, RAISE('untold')) LIKE 'a%'".to_owned(),
            "Raised",
        ),
        // One bound can fail, and the other cannot. Every row that does not fail meets both.
        (
            "author BETWEEN '0' AND COALESCE(told, RAISE('untold'))".to_owned(),
            "Raised",
        ),
        (
            "body BETWEEN COALESCE(told, RAISE('untold')) AND 's'".to_owned(),
            "Raised",
        ),
        // The same of the two sides of AND, of OR and of `@@`.
        (
            "id > 0 AND COALESCE(told, RAISE('untold')) LIKE 'a%'".to_owned(),
            "Raised",
        ),
        (
            "COALESCE(told, RAISE('untold')) LIKE 'a%' OR id = 0".to_owned(),
            "Raised",
        ),
        (
            "body @@ COALESCE(told, RAISE('untold'))".to_owned(),
            "Raised",
        ),
        (
            "COALESCE(told, RAISE('untold')) @@ 'all'".to_owned(),
            "Raised",
        ),
    ] {
        for order in ["body <@> 'refund'", "best_match(body <@> 'refund')"] {
            let sql = format!("SELECT id FROM notes WHERE {condition} ORDER BY {order} LIMIT 5");
            assert_eq!(support::refusal(&db, &sql).name(), refusal, "{sql}");
        }
    }
}
