//! `SHOW EVENTS` prints the events the store's commits saved, newest first. Its `WHERE` is the
//! condition a `SELECT` takes, evaluated newest first until the rows asked for are found, and
//! without `LIMIT` it prints the newest hundred.
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use contextdb::{Error, ReadLimits, Value, params};
use support::{Run, Shown};

/// Every event a statement's condition keeps, newest first.
fn events(on: &impl Run, filter: &str, params: &HashMap<String, Value>) -> Vec<Shown> {
    let sql = format!("SHOW EVENTS WHERE {filter} LIMIT 100000");
    let result = on
        .run(&sql, params)
        .unwrap_or_else(|error| panic!("{sql}\nwas refused: {error:?}"));
    let names = result.columns();
    let named = |row: &Vec<Value>| names.iter().cloned().zip(row.iter().cloned()).collect();
    result.rows().iter().map(named).collect()
}

#[test]
fn without_limit_the_newest_hundred_and_limit_one_stops_before_an_older_failing_condition() {
    let db = support::open(&support::folder("show-events-limits"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    for id in 1..=120 {
        support::run(&db, &format!("INSERT INTO t VALUES ({id})"));
    }
    let all = support::rows(&db, "SHOW EVENTS LIMIT 100000");
    assert_eq!(
        all.len(),
        122,
        "a CREATE TABLE's two events and 120 commits"
    );
    let shown = support::rows(&db, "SHOW EVENTS");
    assert_eq!(shown.len(), 100, "without LIMIT, the newest 100");
    assert_eq!(shown[..], all[..100], "the newest 100 in the one order");
    let ids: Vec<_> = all.iter().map(|row| row[0].clone()).collect();
    let numbers = (1..=122).rev().map(|n| Value::Text(n.to_string()));
    assert_eq!(
        ids,
        numbers.collect::<Vec<_>>(),
        "numbered 1 up, newest first"
    );

    // Every event but the setting's fails the condition when it is evaluated. Newest first, the
    // setting's is the first row, and LIMIT 1 stops there.
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 777");
    let condition = "kind = 'setting' OR 1 / depth = 1";
    let first = support::rows(&db, &format!("SHOW EVENTS WHERE {condition} LIMIT 1"));
    assert_eq!(first.len(), 1, "the newest row qualifies");
    assert_eq!(first[0][3], support::text("setting"));
    let whole = db.execute(
        &format!("SHOW EVENTS WHERE {condition} LIMIT 2"),
        &params! {},
    );
    assert!(
        matches!(whole, Err(Error::PlanError(_))),
        "an older row's condition raises once it is evaluated: {whole:?}"
    );
}

#[test]
fn where_is_the_condition_a_select_takes() {
    let folder = support::folder("show-events-where");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO t VALUES (1)");
    // A comparison with NULL is unknown: no row, and no error.
    assert!(support::rows(&db, "SHOW EVENTS WHERE name = NULL").is_empty());
    assert!(support::rows(&db, "SHOW EVENTS WHERE origin = 'partner'").is_empty());
    // A condition that raises returns its error.
    let raised = support::refusal(&db, "SHOW EVENTS WHERE 1 / depth = 1");
    assert!(matches!(raised, Error::PlanError(_)), "{raised:?}");
    // A parameter binds, and a field inside detail is reached with ->>.
    let bound = events(&db, "action = $a", &params! {"a" => "create"});
    assert_eq!(bound.len(), 1, "one CREATE TABLE");
    assert_eq!(support::word(&bound[0], "kind"), "schema");
    assert_eq!(support::word(&bound[0], "name"), "t");
    let tables = events(
        &db,
        "kind = 'commit' AND detail->>'rows' = '1'",
        &params! {},
    );
    assert_eq!(tables.len(), 1, "one commit of one row");
    let missing = db.execute("SHOW EVENTS WHERE action = $nothing", &params! {});
    assert!(matches!(missing, Err(Error::PlanError(_))), "{missing:?}");

    // FOR belongs to the reports of a column; WHERE to SHOW EVENTS alone; LIMIT to the reports
    // that list rows.
    for refused in [
        "SHOW EVENTS FOR t.id",
        "SHOW VECTOR_PARTITIONS WHERE TRUE",
        "SHOW STATEMENT_STATISTICS WHERE TRUE",
        "SHOW VECTOR_INDEXES WHERE TRUE",
        "SHOW VECTOR_INDEXES LIMIT 1",
        "SHOW CONTENT_SIZE LIMIT 1",
        "SHOW CONTENT_SIZE WHERE TRUE",
        "SHOW READ_CACHE_SHARE WHERE TRUE",
        "SHOW MEMORY_LIMIT WHERE TRUE",
    ] {
        let error = support::refusal(&db, refused);
        assert!(
            matches!(error, Error::ParseError(_)),
            "{refused}: {error:?}"
        );
    }

    // A narrowed handle may not read what every writer did.
    let narrowed = support::in_contexts(&db, &[1]);
    let error = support::refusal(&narrowed, "SHOW EVENTS");
    assert!(matches!(error, Error::AdminRequired { .. }), "{error:?}");
    let narrowed = narrowed.read_session(ReadLimits::default()).unwrap();
    let error = support::refusal(&narrowed, "SHOW EVENTS");
    assert!(matches!(error, Error::AdminRequired { .. }), "{error:?}");
}

#[test]
fn a_cancel_stops_a_show_events_that_matches_nothing() {
    let folder = support::folder("show-events-cancel");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    for id in 0..1100 {
        support::run(&db, &format!("INSERT INTO t VALUES ({id})"));
    }
    let observer = support::Observer::new(Arc::new(AtomicU64::new(0)), 0, false);
    let session = Arc::new(
        db.read_session_with_progress(ReadLimits::default(), observer.clone())
            .unwrap(),
    );
    *observer.session.lock().unwrap() = Arc::downgrade(&session);
    observer.samples.lock().unwrap().clear();
    // The first report of progress cancels the session: it comes after 1,024 events are
    // passed over, none of which the condition keeps.
    observer.cancel.store(true, SeqCst);
    let sql = "SHOW EVENTS WHERE kind = 'none'";
    let canceled = session.execute(sql, &params! {});
    assert!(
        matches!(
            canceled,
            Err(Error::QueryCanceled {
                statement_timeout: false
            })
        ),
        "{canceled:?}"
    );
    let first = observer.samples.lock().unwrap()[0];
    assert!(
        (1024..2048).contains(&first[2]),
        "the scan over rejected events counts its work and meets the cancel: {first:?}"
    );
    // The session runs the next statement.
    assert!(support::rows(&*session, sql).is_empty());
}

/// The ids of every row a cursor over `sql` gives, fetched `page` rows at a time to its end.
fn paged(session: &contextdb::ReadSession, sql: &str, page: usize) -> Vec<Value> {
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    let mut ids = Vec::new();
    while cursor.has_more() {
        let fetched = cursor.fetch(std::num::NonZeroUsize::new(page)).unwrap();
        assert!(
            fetched.rows().len() <= page,
            "a page holds at most what it asked"
        );
        ids.extend(fetched.rows().iter().map(|row| row[0].clone()));
    }
    ids
}

#[test]
fn a_cursor_gives_the_rows_a_statement_gives_and_runs_the_conditions_subqueries() {
    let db = support::open(&support::folder("show-events-cursor"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT)");
    for id in 1..=100 {
        support::run(&db, &format!("INSERT INTO t VALUES ({id}, 'n{id}')"));
    }
    let session = db.read_session(ReadLimits::default()).unwrap();
    // 102 events are saved; without LIMIT both give the newest 100, in the one order.
    let whole = support::rows(&session, "SHOW EVENTS");
    let ids: Vec<_> = whole.iter().map(|row| row[0].clone()).collect();
    let numbers = (3..=102).rev().map(|n| Value::Text(n.to_string()));
    assert_eq!(ids, numbers.collect::<Vec<_>>());
    assert_eq!(
        paged(&session, "SHOW EVENTS", 7),
        ids,
        "the cursor's pages, in order"
    );
    let offset = paged(&session, "SHOW EVENTS LIMIT 10 OFFSET 95", 3);
    let numbers = (1..=7).rev().map(|n| Value::Text(n.to_string()));
    assert_eq!(
        offset,
        numbers.collect::<Vec<_>>(),
        "OFFSET counts matches, to the oldest"
    );

    // The condition's subqueries are worked out once, before the first event, with the
    // statement's parameters, directly and in a cursor.
    for (condition, wanted) in [
        ("1 IN (SELECT 1)", vec![ids[0].clone()]),
        ("name IN (SELECT n FROM t WHERE id = $id)", vec![]),
        (
            "kind = (SELECT 'schema') AND name IN (SELECT 't')",
            vec![Value::Text("2".into())],
        ),
        (
            "at <= NOW() AND id = (SELECT '50')",
            vec![Value::Text("50".into())],
        ),
        ("at > NOW()", vec![]),
    ] {
        let sql = format!("SHOW EVENTS WHERE {condition} LIMIT 1");
        let bound = params! {"id" => 1_i64};
        let direct = session.execute(&sql, &bound).unwrap();
        let direct: Vec<_> = direct.rows().iter().map(|row| row[0].clone()).collect();
        assert_eq!(direct, wanted, "{sql}");
        let mut cursor = session.open_cursor(&sql, &bound).unwrap();
        let fetched = cursor.fetch(None).unwrap();
        let fetched: Vec<_> = fetched.rows().iter().map(|row| row[0].clone()).collect();
        assert_eq!(fetched, wanted, "{sql} in a cursor");
    }
}

#[test]
fn a_cursor_pages_through_events_whose_whole_answer_is_past_memory() {
    let db = support::open(&support::folder("show-events-past-memory"));
    // Each CREATE TABLE saves its statement, 512 KiB long, in its event: 16 of them come to
    // some 8 MiB once read, past the 5 MiB a reader of 16 MiB has left once it is open.
    let note = "x".repeat(512 << 10);
    for _ in 0..16 {
        support::run(
            &db,
            &format!("CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT DEFAULT '{note}')"),
        );
        support::run(&db, "DROP TABLE big");
    }
    let session = db
        .read_session(support::reader_options(Some(16 << 20)).limits)
        .unwrap();
    let sql = "SHOW EVENTS LIMIT 5000";
    let whole = session.execute(sql, &params! {});
    assert!(
        matches!(whole, Err(Error::MemoryLimitExceeded { .. })),
        "the whole answer is past memory: {:?}",
        whole.map(|result| result.rows().len())
    );
    // Page by page, every event once, newest first: none repeated and none skipped.
    let numbers = (1..=64).rev().map(|n| Value::Text(n.to_string()));
    assert_eq!(paged(&session, sql, 4), numbers.collect::<Vec<_>>());
}

#[test]
fn a_condition_naming_no_event_column_is_refused_as_a_select_refuses_it_on_any_log() {
    // The condition is the one a SELECT takes, so a name that is no column is refused before a
    // row is read, as a SELECT refuses it, however many events there are and whatever the
    // condition would answer without it.
    let other = support::open(&support::folder("show-events-unknown-column-select"));
    support::run(&other, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let select = other
        .execute("SELECT id FROM t WHERE nonexistent_col = 1", &params! {})
        .unwrap_err();
    assert!(
        matches!(select, Error::ColumnNotFound { .. }),
        "a SELECT refuses an unknown column: {select:?}"
    );
    support::close(other);
    let check = |db: &contextdb::Database, log: &str| {
        let session = db.read_session(ReadLimits::default()).unwrap();
        for filter in ["nonexistent_col = 1", "TRUE OR nonexistent_col = 1"] {
            let sql = format!("SHOW EVENTS WHERE {filter}");
            let direct = db.execute(&sql, &params! {}).map(drop);
            let paged = session
                .open_cursor(&sql, &params! {})
                .and_then(|mut cursor| cursor.fetch(std::num::NonZeroUsize::new(10)).map(drop));
            for (how, result) in [("direct", direct), ("through a cursor", paged)] {
                let Err(error) = result else {
                    panic!("{log}, {how}: `{sql}` names no column and is refused")
                };
                assert_eq!(
                    std::mem::discriminant(&error),
                    std::mem::discriminant(&select),
                    "{log}, {how}: `{sql}` is refused as a SELECT is: {error:?} {select:?}"
                );
                assert!(
                    format!("{error:?}").contains("nonexistent_col"),
                    "{log}, {how}: the refusal names the column: {error:?}"
                );
            }
        }
    };
    let db = support::open(&support::folder("show-events-unknown-column"));
    let empty = support::rows(&db, "SHOW EVENTS LIMIT 10");
    assert!(
        empty.is_empty(),
        "a fresh store has saved no event: {empty:?}"
    );
    check(&db, "an empty log");
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO t VALUES (1)");
    check(&db, "a log of events");
    support::close(db);
}

#[test]
fn a_conditions_subquery_names_its_tables_and_its_list_moves_to_work_directly_and_in_a_cursor() {
    // A subquery in the condition reads its table as a SELECT's does: `tables_read` names it,
    // a reader limited to other tables is refused it, and a list past a reader's memory moves
    // to work, as a SELECT's does, directly and in a cursor.
    let db = support::open(&support::folder("show-events-subquery-tables"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    support::run(&db, "CREATE TABLE u (id INTEGER PRIMARY KEY)");
    support::run(
        &db,
        "CREATE TABLE secret (id INTEGER PRIMARY KEY, note TEXT)",
    );
    // Two notes name the tables t and u; 198 of 64 KiB make the list some 12 MiB, past what a
    // reader of 16 MiB has left once it is open.
    let insert = "INSERT INTO secret VALUES ($id, $note)";
    for (id, note) in [(1, "t".to_owned()), (2, "u".to_owned())] {
        db.execute(insert, &params! {"id" => id, "note" => note})
            .unwrap();
    }
    for id in 3..=200 {
        let note = support::letters(id, 64 << 10);
        db.execute(insert, &params! {"id" => id, "note" => note})
            .unwrap();
    }
    let sql = "SHOW EVENTS WHERE name IN (SELECT note FROM secret)";
    let ids = |rows: &[Vec<Value>]| rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>();
    let wanted = ids(&support::rows(
        &db,
        "SHOW EVENTS WHERE name IN ('t', 'u') LIMIT 100000",
    ));
    assert_eq!(wanted.len(), 2, "the two CREATE TABLE events name t and u");

    let session = db.read_session(ReadLimits::default()).unwrap();
    assert_eq!(
        session.tables_read(sql).unwrap().to_vec(),
        ["secret"],
        "the condition's subquery reads secret"
    );
    let only = ReadLimits {
        tables: Some(["t".to_owned()].into()),
        ..Default::default()
    };
    let limited = db.read_session(only).unwrap();
    for refused in [
        limited.execute(sql, &params! {}).map(drop),
        limited.open_cursor(sql, &params! {}).map(drop),
    ] {
        assert!(
            matches!(&refused, Err(Error::ReadLimitExceeded { field, .. }) if *field == "tables"),
            "a reader limited to t is refused secret as a SELECT's subquery is: {refused:?}"
        );
    }

    let small = db
        .read_session(support::reader_options(Some(16 << 20)).limits)
        .unwrap();
    let direct = small
        .execute(sql, &params! {})
        .unwrap_or_else(|error| panic!("directly, the list moves to work: {error:?}"));
    assert_eq!(ids(direct.rows()), wanted, "directly");
    drop(direct);
    assert_eq!(
        paged(&small, sql, 1),
        wanted,
        "in a cursor of one row a page, the list outlives each page"
    );
}
