//! `SHOW EVENTS` prints the events the store's commits saved, newest first: each event's commit,
//! its index in the commit, when the commit was made, its type, what it names, who made the
//! commit, its cause and cascade depth, and its body. Its `WHERE` is the condition a `SELECT`
//! takes, evaluated newest first until it finds the rows asked for. Without `LIMIT` it prints
//! the newest hundred.
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use contextdb::{Error, EventId, ReadLimits, ReadSession, Value, params};
use support::{Run, Shown};

/// Every event a statement's condition, with `params` bound, keeps, newest first.
fn events(on: &impl Run, filter: &str, params: &HashMap<String, Value>) -> Vec<Shown> {
    let sql = format!("SHOW EVENTS WHERE {filter} LIMIT 100000");
    let result = on
        .run(&sql, params)
        .unwrap_or_else(|error| panic!("{sql}\nwas refused: {error:?}"));
    support::shown_rows(&result)
}

#[test]
fn without_limit_the_newest_hundred_and_limit_one_stops_before_an_older_failing_condition() {
    let printed = "9007199254740993.17";
    let id = printed.parse::<EventId>().unwrap();
    assert_eq!((id.commit().get(), id.index()), ((1_u64 << 53) + 1, 17));
    assert_eq!(id.to_string(), printed);
    let json = serde_json::to_string(&id).unwrap();
    assert_eq!(json, format!("\"{printed}\""));
    assert_eq!(serde_json::from_str::<EventId>(&json).unwrap(), id);
    for invalid in ["", "1", "1.-1", "1.4294967296", "18446744073709551616.0"] {
        assert!(
            matches!(invalid.parse::<EventId>(), Err(Error::EventIdInvalid { text }) if text == invalid)
        );
        let json = serde_json::to_string(invalid).unwrap();
        assert!(serde_json::from_str::<EventId>(&json).is_err());
    }
    assert!(serde_json::from_str::<EventId>("9007199254740993.17").is_err());
    for invalid in [
        serde_json::json!({"event_id": printed, "depth": 0}),
        serde_json::json!({"event_id": format!("1.{}", u32::MAX), "depth": 1}),
    ] {
        assert!(serde_json::from_value::<contextdb::CommitCause>(invalid).is_err());
    }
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
    let mut oldest_first = support::listed_event_ids(&all);
    oldest_first.reverse();
    let mut sorted = oldest_first.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(oldest_first, sorted, "each event once, newest first");
    let create = oldest_first[0].commit().get();
    assert_eq!(
        oldest_first[..2],
        [support::event_id(create, 0), support::event_id(create, 1)],
        "the CREATE TABLE's commit saved its schema event, then its summary"
    );

    // Every event but the commit's fails the condition when it is evaluated. Newest first, the
    // setting's commit summary is the first row, and LIMIT 1 stops there; its setting event,
    // at index 0, is next.
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 777");
    let condition = "type = 'commit' OR 1 / index = 1";
    let first = support::rows(&db, &format!("SHOW EVENTS WHERE {condition} LIMIT 1"));
    let [row] = first.as_slice() else {
        panic!("the newest row qualifies: {first:?}")
    };
    assert_eq!(row[3], support::text("commit"));
    let whole = db.execute(
        &format!("SHOW EVENTS WHERE {condition} LIMIT 2"),
        &params! {},
    );
    assert!(
        matches!(whole, Err(Error::DivisionByZero)),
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
    assert!(support::rows(&db, "SHOW EVENTS WHERE subject = NULL").is_empty());
    // Every commit names who made it, so no event's principal is NULL.
    assert!(support::rows(&db, "SHOW EVENTS WHERE principal IS NULL").is_empty());
    // A condition that raises returns its error.
    let raised = support::refusal(&db, "SHOW EVENTS WHERE 1 / index = 1");
    assert!(matches!(raised, Error::DivisionByZero), "{raised:?}");
    // A parameter binds; `type` and `index` are column names; a field inside body is reached
    // with ->>.
    let bound = events(
        &db,
        "type = $a AND index = 0",
        &params! {"a" => "schema.create"},
    );
    let [row] = bound.as_slice() else {
        panic!("one CREATE TABLE: {bound:?}")
    };
    assert_eq!(support::word(row, "subject"), "t");
    assert_eq!(support::word(row, "principal"), "host", "the full handle's");
    assert_eq!(
        support::json(row, "body"),
        contextdb::serde_json::json!({
            "object": "table",
            "statement": "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        })
    );
    let sql = "SHOW EVENTS WHERE type = 'commit' AND body->>'rows' = '1' LIMIT 100000";
    let tables = support::shown(&db, sql);
    let [row] = tables.as_slice() else {
        panic!("one commit of one row: {tables:?}")
    };
    assert_eq!(
        support::json(row, "body"),
        contextdb::serde_json::json!({"rows": 1, "tables": ["t"]})
    );
    // A `$name` nothing is bound to is refused under `LIMIT 0` too, and before a subquery runs:
    // the one here gives two rows where one is wanted, refused only once it runs.
    let unbound = [
        "type = $nothing",
        "type = $nothing AND 1 = (SELECT 1 UNION ALL SELECT 2)",
    ];
    for (filter, limit) in unbound
        .iter()
        .flat_map(|f| ["", " LIMIT 0"].map(|l| (f, l)))
    {
        let missing = db.execute(&format!("SHOW EVENTS WHERE {filter}{limit}"), &params! {});
        assert!(
            matches!(&missing, Err(Error::ParameterNotBound {name}) if name == "nothing"),
            "`{filter}{limit}`: {missing:?}"
        );
    }

    // FOR belongs to the reports of a column; WHERE to SHOW EVENTS alone; LIMIT to the reports
    // that list rows.
    for refused in [
        "SHOW EVENTS FOR t.id",
        "SHOW VECTOR_PARTITIONS WHERE TRUE",
        "SHOW STATEMENT_STATISTICS WHERE TRUE",
        "SHOW STATEMENT_STATISTICS FOR t.id",
        "SHOW VECTOR_INDEXES WHERE TRUE",
        "SHOW VECTOR_INDEXES LIMIT 1",
        "SHOW CONTENT_SIZE LIMIT 1",
        "SHOW CONTENT_SIZE WHERE TRUE",
        "SHOW READ_CACHE_SHARE WHERE TRUE",
        "SHOW MEMORY_LIMIT WHERE TRUE",
    ] {
        let error = support::refusal(&db, refused);
        assert!(
            matches!(
                error,
                Error::ReportTakesNoClause { .. } | Error::SettingTakesNoClause { .. }
            ),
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
fn traversing_erased_events_counts_as_read_work_and_checks_cancellation() {
    let db = support::open(&support::folder("show-events-erased-work"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK waiting",
        "CREATE ROUTE to_waiting EVENT made TO waiting",
    ]);
    let inserted = 1100;
    let tx = db.transaction().unwrap();
    for id in 0..inserted {
        tx.execute("INSERT INTO t VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "DROP TABLE t");

    let limits = ReadLimits {
        work: Some(3),
        statement_timeout: None,
        ..ReadLimits::default()
    };
    let session = db.read_session(limits).unwrap();
    let sql = "SHOW EVENTS WHERE type = 'commit' LIMIT 3";
    assert!(matches!(
        session.execute(sql, &params! {}),
        Err(Error::ReadLimitExceeded {
            option: contextdb::OpenOption::Work,
            value: 3
        })
    ));
    // The DROP summary, schema event and INSERT summary precede the erased records.
    let first = session
        .execute("SHOW EVENTS WHERE type = 'commit' LIMIT 2", &params! {})
        .unwrap();
    assert_eq!((first.rows().len(), first.rows_examined()), (2, 3));
    let observer = support::Observer::new(Arc::new(AtomicU64::new(0)), 0, false);
    let limits = ReadLimits {
        statement_timeout: None,
        ..ReadLimits::default()
    };
    let session = Arc::new(
        db.read_session_with_progress(limits, observer.clone())
            .unwrap(),
    );
    *observer.session.lock().unwrap() = Arc::downgrade(&session);
    observer.samples.lock().unwrap().clear();
    observer.cancel.store(true, SeqCst);
    assert!(matches!(
        session.execute(sql, &params! {}),
        Err(Error::QueryCanceled)
    ));
    assert_eq!(observer.samples.lock().unwrap()[0][2], 1024);
    let whole = session.execute(sql, &params! {}).unwrap();
    assert_eq!(
        (whole.rows().len(), whole.rows_examined()),
        (3, inserted as u64 + 4)
    );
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
    let sql = "SHOW EVENTS WHERE type = 'none'";
    let canceled = session.execute(sql, &params! {});
    assert!(
        matches!(canceled, Err(Error::QueryCanceled)),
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

/// Where each event a cursor over `sql` gives sits, fetched `page` rows at a time to its end.
fn paged(session: &contextdb::ReadSession, sql: &str, page: usize) -> Vec<EventId> {
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    let mut ids = Vec::new();
    while cursor.has_more() {
        let fetched = cursor.fetch(std::num::NonZeroUsize::new(page)).unwrap();
        assert!(
            fetched.rows().len() <= page,
            "a page holds at most what it asked"
        );
        ids.extend(support::listed_event_ids(fetched.rows()));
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
    let all = support::listed_event_ids(&support::rows(&session, "SHOW EVENTS LIMIT 1000"));
    assert_eq!(all.len(), 102);
    let ids = support::listed_event_ids(&support::rows(&session, "SHOW EVENTS"));
    assert_eq!(ids, all[..100]);
    assert_eq!(
        paged(&session, "SHOW EVENTS", 7),
        ids,
        "the cursor's pages, in order"
    );
    let offset = paged(&session, "SHOW EVENTS LIMIT 10 OFFSET 95", 3);
    assert_eq!(offset, all[95..], "OFFSET counts matches, to the oldest");

    // The condition's subqueries are worked out once, before the first event, with the
    // statement's parameters, directly and in a cursor.
    let (create, summary) = (all[101], all[100]);
    for (condition, wanted) in [
        ("1 IN (SELECT 1)", vec![all[0]]),
        ("subject IN (SELECT n FROM t WHERE id = $id)", vec![]),
        (
            "type = (SELECT 'schema.create') AND subject IN (SELECT 't')",
            vec![create],
        ),
        ("at <= NOW() AND index = (SELECT 1)", vec![summary]),
        ("at > NOW()", vec![]),
    ] {
        let sql = format!("SHOW EVENTS WHERE {condition} LIMIT 1");
        let bound = params! {"id" => 1_i64};
        let direct = session.execute(&sql, &bound).unwrap();
        assert_eq!(support::listed_event_ids(direct.rows()), wanted, "{sql}");
        let mut cursor = session.open_cursor(&sql, &bound).unwrap();
        let fetched = cursor.fetch(None).unwrap();
        assert_eq!(
            support::listed_event_ids(fetched.rows()),
            wanted,
            "{sql} in a cursor"
        );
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
    // Page by page, every event once, newest first: none repeated and none skipped, each of
    // the 32 commits its schema event and its summary, the summary first.
    let pages = paged(&session, sql, 4);
    assert_eq!(pages.len(), 64);
    for (n, pair) in pages.chunks(2).enumerate() {
        let commit = pair[0].commit();
        assert_eq!(
            pair[1].commit(),
            commit,
            "commit {n}: its two events together"
        );
        assert_eq!([pair[0].index(), pair[1].index()], [1, 0], "commit {n}");
    }
    let commits: Vec<_> = pages.iter().step_by(2).map(|id| id.commit()).collect();
    assert!(
        commits.windows(2).all(|two| two[0] > two[1]),
        "newest first: {commits:?}"
    );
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
    // Directly and in a cursor, a subquery in the condition reads its table as a SELECT's does:
    // `tables_read` names it, a reader limited to other tables is refused it, and an IN list past
    // the reader's memory spills to the `spill/` folder on disk.
    let db = support::open(&support::folder("show-events-subquery-tables"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY)",
        "CREATE TABLE secret (id INTEGER PRIMARY KEY, note TEXT)",
    ]);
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
    let sql = "SHOW EVENTS WHERE subject IN (SELECT note FROM secret)";
    let wanted = support::listed_event_ids(&support::rows(
        &db,
        "SHOW EVENTS WHERE subject IN ('t', 'u') LIMIT 100000",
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
            matches!(&refused, Err(Error::TableNotAllowed { table }) if table == "secret"),
            "a reader limited to t is refused secret as a SELECT's subquery is: {refused:?}"
        );
    }

    let small = db
        .read_session(support::reader_options(Some(16 << 20)).limits)
        .unwrap();
    let direct = small
        .execute(sql, &params! {})
        .unwrap_or_else(|error| panic!("directly, the list moves to work: {error:?}"));
    assert_eq!(support::listed_event_ids(direct.rows()), wanted, "directly");
    drop(direct);
    assert_eq!(
        paged(&small, sql, 1),
        wanted,
        "in a cursor of one row a page, the list outlives each page"
    );
}

#[test]
fn a_name_that_poses_as_another_principal_prints_escaped_and_a_condition_on_the_pose_finds_nothing()
{
    let db = support::open(&support::folder("show-events-escaped-principal"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let posing = "planner (on behalf of human:alice)";
    let long = "x: %".repeat(500);
    for (id, name) in [(1, posing), (2, long.as_str())] {
        let agent = support::named(&db, support::agent(name));
        support::run(&agent, &format!("INSERT INTO t VALUES ({id})"));
    }
    let principals = support::rows(&db, "SHOW EVENTS WHERE type = 'commit' LIMIT 2");
    let principals: Vec<_> = principals.iter().map(|row| row[5].clone()).collect();
    let long = support::agent(&long).to_string();
    // The unit test pins the escaping. SQL must use that same public spelling.
    let posed = support::agent(posing).to_string();
    assert_eq!(principals, [support::text(&long), support::text(&posed)]);
    // The condition is asked of the header: the posed form matches no event, the printed one
    // matches its own.
    let unescaped = "SHOW EVENTS WHERE principal = 'agent:planner (on behalf of human:alice)'";
    assert!(support::rows(&db, unescaped).is_empty());
    let printed = format!("SHOW EVENTS WHERE principal = '{posed}'");
    assert_eq!(support::rows(&db, &printed).len(), 1);
}

#[test]
fn each_commit_names_its_principal_and_unchanged_declarations_save_no_schema_event() {
    // The full handle's commits are the host's; a handle that names a principal names it; a
    // schedule's callback is the system's. Every commit names someone. A CREATE ... IF NOT EXISTS or DROP ... IF EXISTS that
    // changed nothing saves only its commit's summary.
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    options.schedule("tick", |save| {
        save.execute("INSERT INTO t VALUES (100)", &params! {})
            .map(drop)
    });
    let db = support::open_with(&support::folder("show-events-principals"), options).unwrap();
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let agent = support::named(&db, support::agent("ann"));
    support::run(&agent, "INSERT INTO t VALUES (1)");
    let human = support::named(&db, support::human("bob"));
    support::run(&human, "INSERT INTO t VALUES (2)");
    support::run(
        &db,
        "CREATE SCHEDULE every_ten EVERY '10 seconds' EXECUTE CALLBACK tick",
    );
    now.store(110, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t WHERE id = 100"),
        1
    );
    let principals = support::rows(&db, "SHOW EVENTS WHERE type = 'commit' LIMIT 10");
    let principals: Vec<_> = principals.iter().map(|row| row[5].clone()).collect();
    let text = support::text;
    assert_eq!(
        principals,
        [
            text("system"),
            text("host"),
            text("human:bob"),
            text("agent:ann"),
            text("host")
        ],
        "newest first: the schedule's write, the CREATE SCHEDULE, bob's, ann's, the CREATE TABLE"
    );

    let schema = "SHOW EVENTS WHERE type LIKE 'schema.%' LIMIT 100";
    let before = support::rows(&db, schema).len();
    let commits = support::rows(&db, "SHOW EVENTS WHERE type = 'commit' LIMIT 100").len();
    for unchanged in [
        "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY)",
        "DROP TABLE IF EXISTS missing",
    ] {
        support::run(&db, unchanged);
    }
    assert_eq!(support::rows(&db, schema).len(), before, "no schema event");
    let after = support::rows(&db, "SHOW EVENTS WHERE type = 'commit' LIMIT 100").len();
    assert!(
        after - commits <= 2,
        "at most each statement's commit summary"
    );
    support::run(&db, "DROP TABLE IF EXISTS t");
    let dropped = support::rows(&db, schema);
    assert_eq!(dropped.len(), before + 1, "a DROP that dropped is saved");
    assert_eq!(dropped[0][3], text("schema.drop"));
    drop((agent, human));
    support::close(db);
}

#[test]
fn a_condition_on_the_header_never_unpacks_the_body_of_an_event_it_rejects() {
    // A CREATE TABLE whose statement, nearly 1 MiB of one letter, its saved event keeps packed,
    // under a reader whose limit leaves 64 KiB beyond what the open sets aside: unpacked, the
    // body is past the limit. A condition on the header alone passes it over without unpacking
    // it; a condition that reads the body, or a row that prints it, is refused for memory. A
    // row is charged once as the answer keeps it, so 2 MiB beyond the open is room for it.
    let folder = support::folder("show-events-header-first");
    let db = support::open(&folder);
    let note = "x".repeat((1 << 20) - 1024);
    let create = format!("CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT DEFAULT '{note}')");
    support::run(&db, &create);
    support::run(&db, "DROP TABLE big");
    support::close(db);
    let limit = support::opening::opening_charge(&folder, None) + (64 << 10);
    let reader = ReadSession::open_with_options(&folder, support::reader_options(Some(limit)))
        .expect("open the store for reading under the limit");
    let commits = reader
        .execute("SHOW EVENTS WHERE type = 'commit' LIMIT 10", &params! {})
        .expect("the header alone passes over the large body");
    assert_eq!(
        commits.rows().len(),
        2,
        "the CREATE TABLE's and the DROP TABLE's"
    );
    let mut cursor = reader
        .open_cursor("SHOW EVENTS WHERE index = 1", &params! {})
        .unwrap();
    assert_eq!(
        cursor.fetch(None).unwrap().rows().len(),
        2,
        "in a cursor too"
    );
    for refused in [
        "SHOW EVENTS WHERE type = 'schema.create' LIMIT 1",
        "SHOW EVENTS WHERE body->>'rows' = '0' LIMIT 10",
    ] {
        let error = reader.execute(refused, &params! {}).map(drop);
        assert!(
            matches!(error, Err(Error::MemoryLimitExceeded { .. })),
            "{refused}: {error:?}"
        );
    }
    let limit = support::opening::opening_charge(&folder, None) + (2 << 20);
    let reader = ReadSession::open_with_options(&folder, support::reader_options(Some(limit)))
        .expect("open the store for reading under 2 MiB more");
    let created = reader.execute("SHOW EVENTS WHERE type = 'schema.create'", &params! {});
    assert_eq!(
        created.map(|answer| answer.rows().len()).ok(),
        Some(1),
        "the row of some 1 MiB is charged once as the answer keeps it"
    );
}

#[test]
fn a_cursor_that_stops_inside_a_commit_resumes_with_its_commit_and_principal() {
    // A transaction of two declarations saves three events, its summary last; a cursor whose
    // page ends inside that commit reads the commit's time and principal again, from the
    // summary, for the events after the page.
    let db = support::open(&support::folder("show-events-split-commit"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let agent = support::named(&db, support::agent("ann"));
    let tx = agent.transaction().unwrap();
    support::run(&tx, "INSERT INTO t VALUES (1)");
    tx.commit().unwrap();
    let tx = db.transaction().unwrap();
    support::run(&tx, "CREATE TABLE u (id INTEGER PRIMARY KEY)");
    support::run(&tx, "CREATE TABLE v (id INTEGER PRIMARY KEY)");
    tx.commit().unwrap();
    let session = db.read_session(ReadLimits::default()).unwrap();
    let whole = support::rows(&session, "SHOW EVENTS LIMIT 100");
    assert_eq!(whole.len(), 6, "three, one and two events");
    for page in 1..=5 {
        let mut cursor = session
            .open_cursor("SHOW EVENTS LIMIT 100", &params! {})
            .unwrap();
        let mut rows = Vec::new();
        while cursor.has_more() {
            let fetched = cursor.fetch(std::num::NonZeroUsize::new(page)).unwrap();
            rows.extend(fetched.rows().iter().cloned());
        }
        assert_eq!(rows, whole, "pages of {page}");
    }
}

#[test]
fn refused_scoped_write_is_recorded_without_row_contents() {
    use std::sync::{Mutex, Weak};

    use contextdb::ScopedDatabase;
    use contextdb::serde_json::json;

    let refuse = |caller: &ScopedDatabase| {
        let tx = caller.transaction().unwrap();
        let result = tx.execute(
            "INSERT INTO t VALUES (1, $context)",
            &params! {"context" => support::context(2)},
        );
        assert!(matches!(result, Err(Error::ContextScopeViolation { .. })));
    };
    let arrival = Arc::new(Mutex::new(None::<(Weak<ScopedDatabase>, bool)>));
    let pending = arrival.clone();
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    support::at_jobs(&mut options, move |_| {
        if !support::runs(&["save_refused_write_counts"]) {
            return;
        }
        let Some((caller, interrupted)) = pending.lock().unwrap().take() else {
            return;
        };
        let caller = caller.upgrade().unwrap();
        std::thread::scope(|s| s.spawn(|| refuse(&caller)).join().unwrap());
        assert!(!interrupted, "save panicked");
    });
    let db = support::open_with(&support::folder("show-events-access-denied"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID)",
        "CREATE TABLE u (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID)",
    ]);
    let scoped = support::in_contexts(&db, &[1]);
    let ann = support::named(&scoped, support::agent("ann"));
    for (caller, table) in [(&scoped, "t"), (&ann, "u"), (&scoped, "u"), (&scoped, "t")] {
        let result = caller.execute(
            &format!("INSERT INTO {table} VALUES (1, $context)"),
            &params! {"context" => support::context(2)},
        );
        assert!(matches!(result, Err(Error::ContextScopeViolation { .. })));
    }
    let report = "SHOW EVENTS WHERE type = 'access.denied'";
    assert!(support::shown(&db, report).is_empty());
    db.finish_background_work().unwrap();
    let denied = support::shown(&db, report);
    let field = |name| {
        denied
            .iter()
            .map(|row| support::word(row, name))
            .collect::<Vec<_>>()
    };
    assert_eq!(field("principal"), ["agent:ann", "host", "host"]);
    assert_eq!(field("subject"), ["u", "u", "t"]);
    assert_eq!(
        support::json(&denied[2], "body"),
        json!({"rule": "context", "count": 2})
    );

    let caller = Arc::new(scoped.clone());
    let arm = |interrupted| *arrival.lock().unwrap() = Some((Arc::downgrade(&caller), interrupted));
    let counts = || {
        support::shown(&db, report)
            .iter()
            .map(|row| support::json(row, "body")["count"].as_u64().unwrap())
            .collect::<Vec<_>>()
    };
    refuse(&caller);
    arm(false);
    db.step_background_work().unwrap();
    assert_eq!(counts(), [1, 1, 1, 2]);
    arm(true);
    let report = db.step_background_work().unwrap();
    assert!(report.failure.unwrap().contains("save panicked"));
    assert_eq!(counts(), [1, 1, 1, 2]);
    now.store(160, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(counts(), [2, 1, 1, 1, 2]);

    db.run_all(&[
        "INSERT INTO t VALUES (1, NULL)",
        "CREATE TABLE child (id INT PRIMARY KEY, cx UUID CONTEXT_ID, note TEXT NOT IN EVENTS, \
         pid INT REFERENCES t(id) FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF",
        "CREATE EVENT TYPE born WHEN INSERT ON child",
        "CREATE SINK reader",
        "CREATE ROUTE births EVENT born TO reader",
    ]);
    for id in 1..=2 {
        let cx = support::context(id);
        let insert = format!("INSERT INTO child VALUES ({id}, '{cx}', 'actual', 1)");
        support::run(&db, &insert);
    }
    let inserted = "SHOW EVENTS WHERE type = 'row.insert' AND subject = 'child'";
    let saved = || support::listed_event_ids(&support::rows(&db, inserted));
    let before = saved();
    assert_eq!(before.len(), 2);
    support::run(&db, "DELETE FROM child");
    support::run(&scoped, "PURGE FROM child WHERE note = 'different'");
    assert_eq!(saved(), [before[0]], "the hidden row's event remains");
    support::run(&db, "PURGE FROM t WHERE id = 1, child WHERE id = 999");
    assert!(saved().is_empty(), "the deleted child follows its parent");
}

#[test]
fn show_events_counts_the_longest_type_name() {
    let path = support::folder("event-name");
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    options.schedule("advance", |_| {
        Err(Error::Raised {
            message: "cannot run".into(),
        })
    });
    let db = support::open_with(&path, options).unwrap();
    support::run(
        &db,
        "CREATE SCHEDULE beat EVERY 10 SECONDS EXECUTE CALLBACK advance SUSPEND_AFTER_FAILURES 1",
    );
    now.store(110, SeqCst);
    db.finish_background_work().unwrap();
    let read = support::open_reader(&path, None);
    let suspended = support::rows(&read, "SHOW EVENTS WHERE type = 'schedule.suspended'");
    assert_eq!(suspended.len(), 1);
    let row = &suspended[0];
    let header = size_of::<Vec<Value>>()
        + row.len() * size_of::<Value>()
        + row
            .iter()
            .filter_map(|cell| match cell {
                Value::Text(text) => Some(text.len()),
                _ => None,
            })
            .sum::<usize>();

    // Reject every header, so the peak includes no body. Leave one byte too little
    // and check that the request which was refused covers all the text we saw.
    let sql = "SHOW EVENTS WHERE type = 'absent'";
    let peak = support::run(&read, sql).peak_bytes().unwrap() as usize;
    let limit = support::opening::reader_charge(&path, None) + peak - 1;
    let tight = support::open_reader(&path, Some(limit));
    drop(tight.table_names().unwrap());
    let error = support::refusal(&tight, sql);
    assert!(
        matches!(error, Error::MemoryLimitExceeded { operation:"event",requested_bytes,available_bytes,.. }
        if requested_bytes >= header as u64 && requested_bytes == available_bytes + 1),
        "{error:?}, header needs {header} bytes"
    );
}
