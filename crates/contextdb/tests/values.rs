//! Values: what is stored in a column of each type comes back equal, before and after the store
//! is closed and reopened; a text is cast to a UUID or refused; and an id that contextdb makes.

mod support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use contextdb::serde_json::json;
use contextdb::{ReadLimits, Uuid, Value, params};
use support::Run;

#[test]
fn every_column_type_comes_back_as_it_went_in_after_reopen() {
    let folder = support::folder("values-come-back");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE v (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, b BOOLEAN, u UUID, \
         ts TIMESTAMP, j JSON, e VECTOR(3))",
    );

    let text = |s: &str| Value::Text(s.to_owned());
    // Long enough to be kept beside its row rather than in it.
    let long = "long text, ".repeat(400);
    let stored: Vec<[Value; 8]> = vec![
        [
            Value::Int64(0),
            Value::Float64(0.0),
            text(""),
            Value::Bool(false),
            Value::Uuid(Uuid::from_u128(0)),
            Value::Timestamp(0),
            Value::Json(json!({})),
            Value::Vector(vec![0.0, 0.0, 0.0]),
        ],
        [
            Value::Int64(i64::MIN),
            Value::Float64(f64::MIN_POSITIVE),
            text("plain"),
            Value::Bool(true),
            Value::Uuid(Uuid::from_u128(1)),
            Value::Timestamp(1_700_000_000),
            Value::Json(json!({ "k": [1, 2.5, "x", null, true], "nested": { "a": {} } })),
            Value::Vector(vec![0.1, -0.2, 0.3]),
        ],
        [
            Value::Int64(i64::MAX),
            Value::Float64(f64::MAX),
            text("it's \"quoted\"; na\u{ef}ve \u{65e5}\u{672c}\u{8a9e} \u{1f642}\nsecond line"),
            Value::Bool(true),
            Value::Uuid(Uuid::from_u128(u128::MAX)),
            Value::Timestamp(253_402_300_799),
            Value::Json(json!([long.as_str(), 42, -1.5])),
            Value::Vector(vec![f32::MAX, f32::MIN_POSITIVE, -1.0]),
        ],
        [
            Value::Int64(-1),
            Value::Float64(-1.5),
            text(&long),
            Value::Bool(false),
            Value::Uuid(Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef)),
            Value::Timestamp(1),
            Value::Json(json!("text")),
            Value::Vector(vec![1.0, 2.0, 3.0]),
        ],
        // No value in any column.
        [const { Value::Null }; 8],
    ];
    for (id, [i, r, s, b, u, ts, j, e]) in (1_i64..).zip(stored.iter().cloned()) {
        db.execute(
            "INSERT INTO v (id, i, r, s, b, u, ts, j, e) \
             VALUES ($id, $i, $r, $s, $b, $u, $ts, $j, $e)",
            &params! {
                "id" => id, "i" => i, "r" => r, "s" => s, "b" => b, "u" => u, "ts" => ts,
                "j" => j, "e" => e,
            },
        )
        .unwrap_or_else(|error| panic!("row {id} was refused: {error:?}"));
    }

    let select = "SELECT i, r, s, b, u, ts, j, e FROM v ORDER BY id";
    assert_eq!(
        support::rows(&db, select),
        stored,
        "read back from the open store"
    );
    support::close(db);
    assert_eq!(
        support::rows(&support::open(&folder), select),
        stored,
        "read back after reopening"
    );
}

#[test]
fn bound_values_insert_a_row_and_a_bound_boolean_filters() {
    let folder = support::folder("bound-values");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE pairs (a INTEGER PRIMARY KEY, b TEXT)");
    for (a, b) in [(1_i64, "one"), (2, "two")] {
        let stored = db
            .execute(
                "INSERT INTO pairs (a, b) VALUES ($a, $b)",
                &params! { "a" => a, "b" => b },
            )
            .expect("insert bound values");
        assert_eq!(stored.rows_affected(), 1);
    }
    let pair = |a: i64, b: &str| [Value::Int64(a), Value::Text(b.to_owned())];
    assert_eq!(
        support::rows(&db, "SELECT a, b FROM pairs ORDER BY a"),
        [pair(1, "one"), pair(2, "two")]
    );

    // A bound boolean is the whole filter: true keeps every row, false keeps none.
    let filtered = "SELECT a, b FROM pairs WHERE $flag ORDER BY a";
    let kept = db
        .execute(filtered, &params! { "flag" => true })
        .expect("filter by a bound true");
    assert_eq!(kept.rows(), [pair(1, "one"), pair(2, "two")]);
    let kept = db
        .execute(filtered, &params! { "flag" => false })
        .expect("filter by a bound false");
    assert!(
        kept.rows().is_empty(),
        "a bound false kept {:?}",
        kept.rows()
    );
}

#[test]
fn nan_sorts_above_every_finite_real() {
    let folder = support::folder("nan-order");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE reals (id INTEGER PRIMARY KEY, r REAL)");
    support::run(&db, "CREATE INDEX reals_r ON reals (r)");
    let stored = [
        (1_i64, Value::Float64(2.5)),
        (2, Value::Float64(f64::NAN)),
        (3, Value::Float64(-1.5)),
        (4, Value::Null),
        (5, Value::Float64(f64::MAX)),
        (6, Value::Float64(0.0)),
        (7, Value::Float64(f64::MIN)),
    ];
    for (id, r) in stored {
        db.execute(
            "INSERT INTO reals (id, r) VALUES ($id, $r)",
            &params! { "id" => id, "r" => r },
        )
        .unwrap_or_else(|error| panic!("row {id} was refused: {error:?}"));
    }
    let ids = |sql: &str| -> Vec<i64> {
        support::rows(&db, sql)
            .iter()
            .map(|row| match row.as_slice() {
                // The value that is not a number comes back as one that is not a number.
                [Value::Int64(2), Value::Float64(r)] if r.is_nan() => 2,
                [Value::Int64(id), _] if *id != 2 => *id,
                other => panic!("{sql}\nreturned the row {other:?}"),
            })
            .collect()
    };

    // Going up: the finite values in order, then the one that is not a number, then no value.
    assert_eq!(
        ids("SELECT id, r FROM reals ORDER BY r"),
        [7, 3, 6, 1, 5, 2, 4]
    );
    // Going down: the reverse.
    assert_eq!(
        ids("SELECT id, r FROM reals ORDER BY r DESC"),
        [4, 2, 5, 1, 6, 3, 7]
    );
}

#[test]
fn a_text_that_is_no_uuid_is_refused_with_its_text() {
    let db = support::open(&support::folder("no-uuid"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, txt TEXT, ref UUID)",
    );
    let refused = |sql: &str, why: &str| {
        assert_eq!(
            support::refusal(&db, sql).message(),
            "invalid input syntax for type uuid: \"abc\"",
            "{why}, and the refusal shows the text: {sql}"
        );
    };
    let constants = [
        "SELECT id FROM notes WHERE ref = 'abc'::uuid",
        "SELECT CAST('abc' AS UUID) FROM notes",
        "SELECT CAST(COALESCE('abc', 'other') AS UUID) FROM notes",
        "EXPLAIN SELECT id FROM notes WHERE ref = 'abc'::uuid",
        "EXPLAIN SELECT COALESCE('abc', 'other')::uuid FROM notes",
        "SELECT id FROM notes WHERE id = 99 AND ref = 'abc'::uuid",
        "UPDATE notes SET ref = 'abc'::uuid",
    ];
    for sql in constants {
        refused(
            sql,
            "a constant is read before any row, of which there is none",
        );
    }
    let stored = "SELECT id FROM notes WHERE txt::uuid = ref ORDER BY id";
    assert!(
        support::ids(&db, stored).is_empty(),
        "a stored text is read when its row is reached, and there is no row"
    );

    let id = support::context(1);
    db.execute(
        "INSERT INTO notes (id, txt, ref) VALUES (1, $txt, $id), (2, 'abc', $id)",
        &params! { "txt" => id.to_string(), "id" => id },
    )
    .expect("insert a text that is a UUID and one that is not");
    for sql in constants {
        refused(sql, "a constant is refused whatever rows there are");
    }
    refused(stored, "the row whose text is no UUID is reached");
}

/// The one UUID column a statement returns, row by row.
fn uuids(on: &impl Run, sql: &str) -> Vec<Uuid> {
    let one = |row: &Vec<Value>| match row.as_slice() {
        [Value::Uuid(id)] => *id,
        other => panic!("{sql}\nreturned {other:?} where one UUID was wanted"),
    };
    support::rows(on, sql).iter().map(one).collect()
}

/// Inserts rows `n` of `numbers` into `made` by one statement that leaves `ref` out.
fn insert_without_ref(on: &impl Run, numbers: std::ops::RangeInclusive<i64>) {
    let rows: Vec<String> = numbers.map(|n| format!("({n})")).collect();
    support::run(
        on,
        &format!("INSERT INTO made (n) VALUES {}", rows.join(", ")),
    );
}

#[test]
fn each_row_gets_an_id_of_its_own() {
    let db = support::open(&support::folder("made-ids"));
    // The column is under no UNIQUE rule, so two rows with one id would be stored and seen.
    support::run(
        &db,
        "CREATE TABLE made (n INTEGER PRIMARY KEY, ref UUID DEFAULT uuidv7())",
    );
    insert_without_ref(&db, 1..=1000);
    let made = uuids(&db, "SELECT ref FROM made");
    let own: BTreeSet<Uuid> = made.iter().copied().collect();
    assert_eq!(
        (made.len(), own.len()),
        (1000, 1000),
        "each of the 1,000 rows of one statement has an id that no other row has"
    );
    assert!(
        made.iter().all(|id| id.get_version_num() == 7),
        "uuidv7() makes a UUID of version 7"
    );
}

#[test]
fn ids_rise_in_the_order_of_the_rows() {
    // In the year 2100: ids rise through the whole process, so a test beside this one that makes
    // ids by the machine's clock must not be ahead of this one's.
    const START: u64 = 4_102_444_800_123;
    let now = Arc::new(AtomicU64::new(START));
    let options = support::clock_options(Arc::new(support::Millis(now.clone())));
    let db = support::open_with(&support::folder("rising-ids"), options).expect("open the store");
    support::run(
        &db,
        "CREATE TABLE made (n INTEGER PRIMARY KEY, ref UUID DEFAULT uuidv7())",
    );
    let time = |n: i64| {
        let made = uuids(&db, &format!("SELECT ref FROM made WHERE n = {n}"));
        (made[0].as_u128() >> 80) as u64
    };
    // More rows in one millisecond than twelve bits can count.
    insert_without_ref(&db, 1..=5000);
    assert_eq!(time(1), START, "the first 48 bits are the time of the row");
    insert_without_ref(&db, 5001..=5010);
    now.store(START - 10_000, SeqCst);
    insert_without_ref(&db, 5011..=5020);
    now.store(START + 5000, SeqCst);
    insert_without_ref(&db, 5021..=5030);
    assert_eq!(
        time(5021),
        START + 5000,
        "once the clock has gone on, the first 48 bits are its time again"
    );

    let made = uuids(&db, "SELECT ref FROM made ORDER BY n");
    assert_eq!(made.len(), 5030);
    let falls = made.windows(2).position(|pair| pair[0] >= pair[1]);
    assert_eq!(
        falls.map(|at| at + 1),
        None,
        "each id is above that of the row written before it, with a clock that stood through \
         5,010 rows, went back ten seconds and went on; this is the first row followed by a \
         lower or an equal id"
    );
}

#[test]
fn a_made_id_stays_with_its_row() {
    let folder = support::folder("made-id-stays");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE cases (id UUID PRIMARY KEY DEFAULT uuidv7(), title TEXT)",
        "CREATE EVENT TYPE opened WHEN INSERT ON cases",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE r EVENT opened TO out",
    ]);
    let heard = support::connect(&db, "out");
    support::run(&db, "INSERT INTO cases (title) VALUES ('Leak')");
    let select = "SELECT id FROM cases";
    let made = uuids(&db, select);
    assert_eq!(made.len(), 1);

    db.finish_background_work().expect("deliver the event");
    let told: Vec<Value> = {
        let events = heard.events.lock().unwrap();
        let id = |event: &contextdb::SinkEvent| support::RowDelivery::values(event)["id"].clone();
        events.iter().map(id).collect()
    };
    assert_eq!(
        told,
        [Value::Uuid(made[0])],
        "the event of the INSERT carries the id the row has"
    );
    let session = support::read_session(&db, &folder, false, ReadLimits::default())
        .expect("open a read session");
    let mut cursor = session.open_cursor(select, &params! {}).expect("a cursor");
    assert_eq!(
        cursor.fetch(None).expect("the first page").rows(),
        [[Value::Uuid(made[0])]],
        "a cursor reads the id the row has"
    );
    drop((cursor, session, heard));
    let db = support::reopen(db, &folder);
    assert_eq!(
        uuids(&db, select),
        made,
        "the id was saved with its row and is not made again"
    );
}

#[test]
fn rows_are_sorted_by_the_made_ids_they_show() {
    let db = support::open(&support::folder("sorted-made-ids"));
    support::run(&db, "CREATE TABLE made (n INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO made (n) VALUES (1), (2), (3), (4), (5)");
    // Ids rise as they are made, so an id made anew for the sort shows in a falling order.
    for (sql, count) in [
        ("SELECT uuidv7() AS u FROM made ORDER BY u DESC", 5),
        ("SELECT uuidv7() AS u FROM made ORDER BY u DESC LIMIT 3", 3),
        ("SELECT DISTINCT uuidv7() AS u FROM made ORDER BY u DESC", 5),
    ] {
        let shown = uuids(&db, sql);
        assert_eq!(shown.len(), count, "{sql}");
        assert!(
            shown.windows(2).all(|pair| pair[0] > pair[1]),
            "the rows are in the order of the ids they show: {sql}\nshowed {shown:?}"
        );
    }
}
