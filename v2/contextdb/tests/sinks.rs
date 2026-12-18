//! A commit saves one event for each row a route selects, and each sink keeps its own place in
//! that one log: a table no route selects costs nothing, a sink with no code connected is passed
//! over without reading its backlog, an operator sends a sink back or forward with `seek_sink`
//! and sees where each one is with `SHOW SINKS`, and an erased row leaves no payload behind.
mod support;

use std::sync::{Arc, Mutex};

use contextdb::event::EventId;
use contextdb::{Database, Error, SinkConnection, SinkEvent, Value, params};
use support::*;

type Kept = Arc<Mutex<Vec<SinkEvent>>>;

/// Code connected to a sink that keeps every event it is given.
struct RecordingSink {
    events: Kept,
    connection: SinkConnection,
}

/// Connects code to `sink` that takes every event it is given and keeps it.
fn connect(db: &Database, sink: &str) -> RecordingSink {
    let events = Arc::new(Mutex::new(Vec::new()));
    let into = events.clone();
    let connection = db.connect_sink(sink, None, move |event| {
        into.lock().unwrap().push(event.clone());
        Ok(())
    });
    let connection = connection.expect("connect code that keeps its events");
    RecordingSink { events, connection }
}

/// The events of code connected to `sink`, which stays connected.
fn connect_recording_sink(db: &Database, sink: &str) -> Kept {
    connect(db, sink).events
}

/// The ids of the rows the kept events carry, in the order they came.
fn ids(kept: &Mutex<Vec<SinkEvent>>) -> Vec<i64> {
    let kept = kept.lock().unwrap();
    let id = |event: &SinkEvent| match event.values()["id"] {
        Value::Int64(id) => id,
        ref other => panic!("a row id, not {other:?}"),
    };
    kept.iter().map(id).collect()
}

/// The row of `SHOW SINKS` for `sink`.
fn sink_row(db: &Database, sink: &str) -> Shown {
    let rows = shown(db, "SHOW SINKS");
    let named = rows.into_iter().find(|row| row["name"] == text(sink));
    named.unwrap_or_else(|| panic!("SHOW SINKS lists {sink}"))
}

/// The `SHOW EVENTS` rows of the row events, newest first.
fn row_events(db: &Database) -> Vec<Shown> {
    let saved = shown(db, "SHOW EVENTS LIMIT 1000000");
    let row =
        |event: &Shown| matches!(&event["type"], Value::Text(kind) if kind.starts_with("row."));
    saved.into_iter().filter(row).collect()
}

/// How many saved events of type `kind` the store lists.
fn listed(db: &Database, kind: &str) -> usize {
    let sql = format!("SHOW EVENTS WHERE type = '{kind}' LIMIT 1000000");
    rows(db, &sql).len()
}

#[test]
fn a_table_no_route_selects_saves_no_row_event_and_a_pass_reads_none() {
    let path = folder("sinks-unrouted");
    let db = delivery_queue(&path, 0, 0);
    run(&db, "CREATE TABLE quiet(id INTEGER PRIMARY KEY, body TEXT)");
    let kept = connect_recording_sink(&db, "outgoing");
    let commits = listed(&db, "commit");
    let tx = db.transaction().unwrap();
    for id in 1..=1000 {
        tx.execute(
            "INSERT INTO quiet VALUES ($id, 'x')",
            &params! { "id" => id },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    run(&db, "UPDATE quiet SET body = 'y'");
    run(&db, "DELETE FROM quiet");
    // A route on another table selects none of these rows: each commit saved its summary alone.
    assert!(row_events(&db).is_empty());
    assert_eq!(listed(&db, "commit"), commits + 3);
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!((report.delivered, report.deferred), (Some(0), Some(0)));
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.entries_examined, metrics.queued), (0, 0));
    assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(0));
    // The routed table beside it saves its row and delivers it.
    run(&db, "INSERT INTO queued VALUES (1, 'x')");
    assert_eq!(row_events(&db).len(), 1);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(ids(&kept), [1]);
}

#[test]
fn each_sink_keeps_its_own_place_and_seek_sink_sends_it_back_or_refuses_by_name() {
    let path = folder("sinks-seek");
    let db = open(&path);
    for sql in [
        "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE TABLE fill(id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK early",
        "CREATE SINK late TYPE callback",
        "CREATE ROUTE to_early EVENT added TO early",
        "CREATE ROUTE to_late EVENT added TO late",
    ] {
        run(&db, sql);
    }
    // With no TYPE, a sink takes code; before any code connects, both are owed every row.
    for id in 1..=3 {
        db.execute(
            "INSERT INTO notes VALUES ($id, 'n')",
            &params! { "id" => id },
        )
        .unwrap();
    }
    let unseen = sink_row(&db, "early");
    assert_eq!(unseen["waiting"], Value::Int64(3));
    assert_eq!(unseen["connected"], Value::Bool(false));
    assert_eq!(unseen["attempts"], Value::Int64(0));
    assert_eq!(unseen["missed_before"], Value::Null);
    let early = connect_recording_sink(&db, "early");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!((report.delivered, report.deferred), (Some(3), Some(3)));
    assert_eq!(ids(&early), [1, 2, 3]);
    let delivered: Vec<_> = early.lock().unwrap().iter().map(|e| e.event_id).collect();
    assert!(
        early
            .lock()
            .unwrap()
            .iter()
            .all(|event| event.route == "to_early")
    );
    // Each sink has its own place in the one log: the late one still waits for all three.
    let (done, waits) = (sink_row(&db, "early"), sink_row(&db, "late"));
    assert_eq!(
        (&done["waiting"], &done["connected"]),
        (&Value::Int64(0), &Value::Bool(true))
    );
    assert!(matches!(done["last_delivered_at"], Value::Timestamp(_)));
    let Value::Text(next) = &done["next_event"] else {
        panic!("a sink that delivered names its next event: {done:?}")
    };
    assert!(next.parse::<EventId>().unwrap() > delivered[2]);
    assert_eq!(
        (&waits["waiting"], &waits["connected"]),
        (&Value::Int64(3), &Value::Bool(false))
    );
    // Sent back to its second event, the early sink is handed rows 2 and 3 again, by the same
    // ids; the late one is not moved.
    db.seek_sink("early", Some(delivered[1])).unwrap();
    assert_eq!(sink_row(&db, "early")["waiting"], Value::Int64(2));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    let again: Vec<_> = early.lock().unwrap()[3..]
        .iter()
        .map(|e| e.event_id)
        .collect();
    assert_eq!(again, delivered[1..]);
    assert_eq!(sink_row(&db, "late")["waiting"], Value::Int64(3));
    let RecordingSink {
        events: late,
        connection,
    } = connect(&db, "late");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(3));
    assert_eq!(ids(&late), [1, 2, 3]);
    // Refusals name what is wrong: a sink not declared, and a place past the newest event kept.
    let missing = db.seek_sink("nowhere", None);
    assert!(
        matches!(missing, Err(Error::SinkNotDeclared { .. })),
        "{missing:?}"
    );
    let newest = saved_range(&db).newest;
    let past: EventId = format!("{}.0", newest.commit().get() + 1).parse().unwrap();
    match db.seek_sink("early", Some(past)) {
        Err(Error::EventNotSaved {
            requested,
            newest: Some(kept),
        }) => {
            assert_eq!((requested, kept), (past, newest));
        }
        other => panic!("a seek past the newest event is EventNotSaved: {other:?}"),
    }
    // At the disk limit, the store deletes its oldest events to make room. SHOW SINKS reports
    // `missed_before` for the sink with no code connected that was still owed some of them, and
    // a seek before the oldest event left is refused with HistoryTrimmed.
    connection.disconnect();
    assert_eq!(ids(&late), [1, 2, 3]);
    db.execute("INSERT INTO notes VALUES (4, 'n')", &params! {})
        .unwrap();
    db.set_disk_limit(data_file(&path)).unwrap();
    for id in 0..1024 {
        let row = params! { "id" => id, "body" => letters(id, 3000) };
        match db.execute("INSERT INTO fill VALUES ($id, $body)", &row) {
            Ok(_) | Err(Error::DiskLimitExceeded { .. }) => {}
            Err(other) => panic!("a fill row failed for another reason: {other:?}"),
        }
        if saved_range(&db).oldest > delivered[2] {
            break;
        }
    }
    let oldest = saved_range(&db).oldest;
    assert!(oldest > delivered[2], "the oldest events gave way");
    match db.seek_sink("early", Some(delivered[0])) {
        Err(Error::HistoryTrimmed {
            requested,
            oldest: kept,
        }) => {
            assert_eq!((requested, kept), (delivered[0], oldest));
        }
        other => panic!("a seek before the oldest event kept is HistoryTrimmed: {other:?}"),
    }
    let lost = sink_row(&db, "late");
    assert!(matches!(&lost["missed_before"], Value::Text(_)), "{lost:?}");
    // From the oldest event kept, the early sink is handed what is left, and its loss is cleared.
    db.seek_sink("early", None).unwrap();
    assert_eq!(sink_row(&db, "early")["missed_before"], Value::Null);
    db.verify().expect("sound");
}

#[test]
fn a_long_backlog_for_a_sink_with_no_code_is_passed_over_while_a_connected_sink_delivers() {
    let path = folder("sinks-paused");
    let db = open(&path);
    for sql in [
        "CREATE TABLE bulk(id INTEGER PRIMARY KEY)",
        "CREATE TABLE small(id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE piled WHEN INSERT ON bulk",
        "CREATE EVENT TYPE added WHEN INSERT ON small",
        "CREATE SINK paused",
        "CREATE SINK active",
        "CREATE ROUTE pile EVENT piled TO paused",
        "CREATE ROUTE send EVENT added TO active",
    ] {
        run(&db, sql);
    }
    let tx = db.transaction().unwrap();
    for id in 1..=10_000 {
        tx.execute("INSERT INTO bulk VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    tx.commit().unwrap();
    let active = connect_recording_sink(&db, "active");
    for id in 1..=3 {
        db.execute("INSERT INTO small VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!((report.delivered, report.deferred), (Some(3), Some(10_000)));
    assert_eq!(ids(&active), [1, 2, 3]);
    // The pass read none of the paused sink's backlog, and the active sink's own three alone.
    let paused = db.sink_metrics("paused").unwrap();
    assert_eq!(
        (paused.entries_examined, paused.queued, paused.delivered),
        (0, 10_000, 0)
    );
    let sent = db.sink_metrics("active").unwrap();
    assert_eq!(
        (sent.entries_examined, sent.queued, sent.delivered),
        (3, 0, 3)
    );
    assert_eq!(sink_row(&db, "paused")["waiting"], Value::Int64(10_000));
}

#[test]
fn purge_and_drop_table_erase_row_event_payloads_and_keep_the_commit_and_schema_events() {
    let path = folder("sinks-erased");
    let db = delivery_queue(&path, 0, 0);
    for id in 1..=3 {
        let row = params! { "id" => id, "body" => format!("secret-{id}") };
        db.execute("INSERT INTO queued VALUES ($id, $body)", &row)
            .unwrap();
    }
    let saved = row_events(&db);
    let [third, _, purged] = saved.as_slice() else {
        panic!("three saved row events, not {}", saved.len())
    };
    let place = |event: &Shown| match (&event["commit"], &event["index"]) {
        (Value::Int64(commit), Value::Int64(index)) => event_id(*commit as u64, *index as u64),
        other => panic!("SHOW EVENTS places an event: {other:?}"),
    };
    let (third, purged) = (place(third), place(purged));
    let commits = listed(&db, "commit");
    run(&db, "PURGE FROM queued WHERE id = 1");
    assert_eq!(
        row_events(&db).len(),
        2,
        "the purged row's event is not listed"
    );
    assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(2));
    run(&db, "DROP TABLE queued");
    assert!(
        row_events(&db).is_empty(),
        "a dropped table's row events are not listed"
    );
    assert_eq!(listed(&db, "commit"), commits + 2);
    assert_eq!(listed(&db, "schema.drop"), 1);
    assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(0));
    let report = db.verify().expect("an erased log is sound");
    drop(report);
    close(db);
    // Each erased event keeps its place as a one-byte tombstone; no payload is left anywhere.
    let records = raw::saved_event_records(&path);
    assert_eq!(records[&purged], [0], "PURGE erased the payload");
    assert_eq!(records[&third], [0], "DROP TABLE erased the payload");
    let secret = |record: &Vec<u8>| record.windows(7).any(|w| w == b"secret-");
    assert!(!records.values().any(secret));
    let db = open(&path);
    db.verify().expect("sound once reopened");
}

#[test]
fn an_event_type_may_not_take_a_name_the_engine_saves_its_own_events_under() {
    let db = open(&folder("sinks-reserved"));
    run(&db, "CREATE TABLE t(id INTEGER PRIMARY KEY)");
    for name in [
        "commit",
        "COMMIT",
        "\"setting.set\"",
        "\"schema.create\"",
        "\"row.insert\"",
        "\"row.anything\"",
        "\"schedule.due\"",
    ] {
        let sql = format!("CREATE EVENT TYPE {name} WHEN INSERT ON t");
        let refused = refusal(&db, &sql);
        assert!(
            matches!(refused, Error::SchemaInvalid { .. }),
            "{name}: {refused:?}"
        );
    }
    for name in ["commits", "\"rows.insert\"", "\"schedules\""] {
        run(&db, &format!("CREATE EVENT TYPE {name} WHEN INSERT ON t"));
    }
}

#[test]
fn a_function_sink_commits_its_writes_with_its_bookmark_and_saves_a_refusal_without_its_text() {
    let folder = folder("function-sink");
    let db = open(&folder);
    for sql in [
        "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT)",
        "CREATE TABLE runs (id INT PRIMARY KEY, label TEXT NOT NULL)",
        "CREATE FUNCTION record_run AS 'INSERT INTO runs (id, label) VALUES ($jobs.id, $jobs.label)'",
        "CREATE EVENT TYPE job_made WHEN INSERT ON jobs",
        "CREATE SINK runner FUNCTION record_run",
        "CREATE ROUTE jobs_to_runner EVENT job_made TO runner",
        "INSERT INTO jobs VALUES (1, 'a')",
        // The function's insert breaks NOT NULL for this row.
        "INSERT INTO jobs VALUES (2, NULL)",
        "INSERT INTO jobs VALUES (3, 'c')",
    ] {
        run(&db, sql);
    }
    let refused = db.connect_sink("runner", None, |_| Ok(())).err();
    assert!(
        matches!(refused, Some(Error::SinkIsSqlFunction { .. })),
        "{refused:?}"
    );
    let dropped = refusal(&db, "DROP FUNCTION record_run");
    let reason = "function 'record_run' is run by sink 'runner'; replace the sink first";
    assert!(
        matches!(&dropped, Error::SchemaInvalid { reason: r } if r == reason),
        "{dropped:?}"
    );
    // The jobs are committed; the runs wait for delivery.
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 0);
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM runs"), [[Value::Int64(1)]]);
    let shown = sink_row(&db, "runner");
    let columns: Vec<_> = shown.keys().cloned().collect();
    assert_eq!(columns.len(), 9);
    assert_eq!(shown["type"], text("function"));
    assert_eq!(shown["connected"], Value::Bool(false));
    assert_eq!(shown["waiting"], Value::Int64(2));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], text("function failed"));
    // A refused delivery is tried again in a later cycle, in order, until the function takes it.
    db.run_maintenance_cycle().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 1);
    run(
        &db,
        "CREATE OR REPLACE FUNCTION record_run AS \
         'INSERT INTO runs (id, label) VALUES ($jobs.id, COALESCE($jobs.label, ''none''))'",
    );
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(2));
    assert_eq!(report.work_remaining, Some(false));
    let runs = rows(&db, "SELECT id, label FROM runs ORDER BY id");
    let row = |id, label: &str| vec![Value::Int64(id), text(label)];
    assert_eq!(runs, [row(1, "a"), row(2, "none"), row(3, "c")]);
    let shown = sink_row(&db, "runner");
    assert_eq!(shown["waiting"], Value::Int64(0));
    assert_eq!(shown["last_failure"], text("function failed"));
    // A delivery saved with its effects is never run again.
    close(db);
    let db = open(&folder);
    db.run_maintenance_cycle().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 3);
}

/// The routes of one event reach a sink in route-name order, whatever the order of their event
/// types. Code that asks to be tried again is left for a later poll: the cycle reports no work
/// ready until other code is connected.
#[test]
fn sibling_routes_go_in_name_order_and_a_retry_waits_for_a_later_poll() {
    let folder = folder("sibling-order");
    let db = open(&folder);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE first WHEN INSERT ON t",
        "CREATE EVENT TYPE second WHEN INSERT ON t",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE z EVENT first TO out",
        "CREATE ROUTE a EVENT second TO out",
        "INSERT INTO t VALUES (1)",
    ] {
        run(&db, sql);
    }
    let called = Arc::new(Mutex::new(Vec::new()));
    let into = called.clone();
    let retrying = db.connect_sink("out", None, move |event| {
        into.lock().unwrap().push(event.route.clone());
        Err(contextdb::SinkError::Transient("later".into()))
    });
    let retrying = retrying.expect("connect code that asks to be tried again");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(
        *called.lock().unwrap(),
        ["a", "z"],
        "each route once, by name"
    );
    assert_eq!(
        report.work_remaining,
        Some(false),
        "a retry waits for a later poll"
    );
    drop(retrying);
    let kept = connect(&db, "out");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(2));
    let routes: Vec<_> = kept
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| e.route.clone())
        .collect();
    assert_eq!(routes, ["a", "z"]);
    drop(kept);
    close(db);
}

/// Text that does not shrink when packed, `bytes` long.
fn noise(bytes: usize) -> String {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    (0..bytes)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            char::from(b'a' + (seed % 26) as u8)
        })
        .collect()
}

/// A SQL function is handed only the saved values it reads. Under a limit that holds a large
/// saved row once but not twice, a function that reads only the row's id runs. One that reads
/// the large value is refused for memory, the refusal is returned, and the delivery stays owed
/// as it was, with no failure saved.
#[test]
fn a_function_sink_decodes_only_the_values_it_reads() {
    const LIMIT: usize = 24 << 20;
    let body = noise(9 << 20);
    let folder = folder("function-sink-memory");
    let db = open(&folder);
    for sql in [
        "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)",
        "CREATE TABLE seen (id INT PRIMARY KEY)",
        "CREATE FUNCTION note_id AS 'INSERT INTO seen (id) VALUES ($big.id)'",
        "CREATE EVENT TYPE made WHEN INSERT ON big",
        "CREATE SINK ids FUNCTION note_id",
        "CREATE ROUTE to_ids EVENT made TO ids",
    ] {
        run(&db, sql);
    }
    let insert = |db: &Database, id: i64| {
        let values = params! {"id" => id, "body" => body.clone()};
        db.execute("INSERT INTO big VALUES ($id, $body)", &values)
            .unwrap();
    };
    insert(&db, 1);
    close(db);
    let db = open_limited(&folder, LIMIT);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM seen"), [[Value::Int64(1)]]);
    close(db);
    let db = open(&folder);
    for sql in [
        "CREATE FUNCTION check_body AS 'UPDATE seen SET id = id WHERE $big.body IS NULL'",
        "CREATE SINK bodies FUNCTION check_body",
        "CREATE ROUTE to_bodies EVENT made TO bodies",
    ] {
        run(&db, sql);
    }
    insert(&db, 2);
    close(db);
    let db = open_limited(&folder, LIMIT);
    let refused = db.run_maintenance_cycle();
    assert!(
        matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
        "{refused:?}"
    );
    let shown = sink_row(&db, "bodies");
    assert_eq!(shown["waiting"], Value::Int64(1));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);
    close(db);
}
