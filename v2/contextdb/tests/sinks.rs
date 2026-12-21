//! A commit saves one event for each row a route selects, and each sink keeps its own place in
//! that one log: a table no route selects costs nothing, a sink with no code connected is passed
//! over without reading its backlog, an operator sends a sink back or forward with `seek_sink`
//! and sees where each one is with `SHOW SINKS`, and an erased row leaves no payload behind.
mod support;

use std::sync::{Arc, Barrier, Mutex, mpsc};

use contextdb::{
    CommitCause, Database, Error, EventId, ReadSession, RowOperation, SinkConnection, SinkEvent,
    SinkMetrics, SinkPayload, Value, params,
};
use support::*;

/// The `SHOW EVENTS` rows of the row events, newest first.
fn row_events(db: &Database) -> Vec<Shown> {
    let saved = shown(db, "SHOW EVENTS LIMIT 1000000");
    let row =
        |event: &Shown| matches!(&event["type"], Value::Text(kind) if kind.starts_with("row."));
    saved.into_iter().filter(row).collect()
}

/// The id of the event a `SHOW EVENTS` row lists.
fn shown_event_id(event: &Shown) -> EventId {
    listed_event_id(&[event["commit"].clone(), event["index"].clone()])
}

fn assert_reported_metrics(metrics: &SinkMetrics, shown: &Shown) {
    let id = |event: Option<EventId>| event.map_or(Value::Null, |id| text(&id.to_string()));
    assert_eq!(
        metrics.waiting_bytes,
        u64::try_from(whole(shown, "waiting_bytes")).unwrap()
    );
    assert_eq!(
        metrics.missed_deliveries,
        u64::try_from(whole(shown, "missed_deliveries")).unwrap()
    );
    assert_eq!(id(metrics.missed_before), shown["missed_before"]);
    assert_eq!(id(metrics.blocked_on_event), shown["blocked_on_event"]);
}

#[test]
fn a_table_no_route_selects_saves_no_row_event_and_a_pass_reads_none() {
    let path = folder("sinks-unrouted");
    let db = delivery_queue(&path, 0, 0);
    run(&db, "CREATE TABLE quiet(id INTEGER PRIMARY KEY, body TEXT)");
    let kept = connect(&db, "outgoing").events;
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
    assert_eq!(row_ids(&kept), [1]);
}

#[test]
fn each_sink_keeps_its_own_place_and_seek_sink_sends_it_back_or_refuses_by_name() {
    let path = folder("sinks-seek");
    let db = open(&path);
    db.run_all(&[
        "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE TABLE fill(id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK early",
        "CREATE SINK late TYPE callback",
        "CREATE ROUTE to_early EVENT added TO early",
        "CREATE ROUTE to_late EVENT added TO late",
    ]);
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
    assert_eq!(unseen["blocked_on_event"], Value::Null);
    assert!(whole(&unseen, "waiting_bytes") > 0);
    assert_eq!(unseen["max_waiting_bytes"], Value::Null);
    assert_eq!(unseen["max_attempts"], Value::Null);
    assert_eq!(unseen["overflow_policy"], text("drop-oldest"));
    assert_eq!(unseen["missed_deliveries"], Value::Int64(0));
    assert_reported_metrics(&db.sink_metrics("early").unwrap(), &unseen);
    let early = connect(&db, "early").events;
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!((report.delivered, report.deferred), (Some(3), Some(3)));
    assert_eq!(row_ids(&early), [1, 2, 3]);
    let delivered: Vec<_> = {
        let events = early.lock().unwrap();
        assert!(events.iter().all(|e| e.route == "to_early"));
        events.iter().map(|e| e.event_id).collect()
    };
    // Each sink has its own place in the one log: the late one still waits for all three.
    let (done, waits) = (sink_row(&db, "early"), sink_row(&db, "late"));
    assert_eq!(
        (&done["waiting"], &done["connected"]),
        (&Value::Int64(0), &Value::Bool(true))
    );
    assert_eq!(done["waiting_bytes"], Value::Int64(0));
    let scanned = db.sink_metrics("early").unwrap();
    assert_reported_metrics(&scanned, &done);
    assert!(scanned.entries_examined > 0);
    assert_eq!(waits["waiting_bytes"], unseen["waiting_bytes"]);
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
    assert_eq!(db.sink_metrics("early").unwrap().entries_examined, 0);
    assert_eq!(sink_row(&db, "early")["waiting"], Value::Int64(2));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    let again = early.lock().unwrap();
    assert!(
        again[3..]
            .iter()
            .map(|e| e.event_id)
            .eq(delivered[1..].iter().copied())
    );
    drop(again);
    assert_eq!(sink_row(&db, "late")["waiting"], Value::Int64(3));
    let RecordingSink {
        events: late,
        connection,
    } = connect(&db, "late");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(3));
    assert_eq!(row_ids(&late), [1, 2, 3]);
    // Seeking to the reserved u32::MAX index moves to index 0 of the next commit without
    // corrupting the sink position record.
    db.seek_sink(
        "early",
        Some(event_id(delivered[0].commit().get(), u32::MAX.into())),
    )
    .unwrap();
    assert_eq!(sink_row(&db, "early")["waiting"], Value::Int64(2));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    let after_max = early.lock().unwrap();
    assert!(
        after_max[5..]
            .iter()
            .map(|e| e.event_id)
            .eq(delivered[1..].iter().copied())
    );
    drop(after_max);
    // Refusals name what is wrong: a sink not declared, and a place past the newest event kept.
    let missing = db.seek_sink("nowhere", None);
    assert!(
        matches!(missing, Err(Error::SinkNotDeclared { .. })),
        "{missing:?}"
    );
    let newest = saved_range(&db).newest;
    let past = event_id(newest.commit().get() + 1, 0);
    let scanned = db.sink_metrics("early").unwrap().entries_examined;
    assert!(scanned > 0);
    match db.seek_sink("early", Some(past)) {
        Err(Error::EventNotSaved {
            requested,
            newest: Some(kept),
        }) => {
            assert_eq!((requested, kept), (past, newest));
        }
        other => panic!("a seek past the newest event is EventNotSaved: {other:?}"),
    }
    assert_eq!(db.sink_metrics("early").unwrap().entries_examined, scanned);
    // At the disk limit, the store deletes its oldest events to make room. SHOW SINKS reports
    // `missed_before` for the sink with no code connected that was still owed some of them, and
    // a seek before the oldest event left is refused with HistoryTrimmed.
    connection.disconnect();
    assert_eq!(row_ids(&late), [1, 2, 3]);
    run(&db, "INSERT INTO notes VALUES (4, 'n')");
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
    assert!(whole(&lost, "missed_deliveries") > 0, "{lost:?}");
    assert_reported_metrics(&db.sink_metrics("late").unwrap(), &lost);
    // From the oldest event kept, the early sink is handed what is left, and its loss is cleared.
    db.seek_sink("early", None).unwrap();
    let cleared = sink_row(&db, "early");
    assert_eq!(cleared["missed_before"], Value::Null);
    assert_reported_metrics(&db.sink_metrics("early").unwrap(), &cleared);
    db.verify().expect("sound");
    close(db);
    let offline = ReadSession::open_with_options(&path, reader_options(None)).unwrap();
    let report = offline.event_bus_status().unwrap();
    assert!(!report.live);
    for row in shown(&offline, "SHOW SINKS") {
        let sink = report
            .sinks
            .iter()
            .find(|sink| text(&sink.name) == row["name"])
            .unwrap();
        assert_reported_metrics(&sink.metrics, &row);
        assert_eq!(sink.metrics.entries_examined, 0);
    }
}

#[test]
fn a_long_backlog_for_a_sink_with_no_code_is_passed_over_while_a_connected_sink_delivers() {
    let path = folder("sinks-paused");
    let db = open(&path);
    db.run_all(&[
        "CREATE TABLE bulk(id INTEGER PRIMARY KEY)",
        "CREATE TABLE small(id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE piled WHEN INSERT ON bulk",
        "CREATE EVENT TYPE added WHEN INSERT ON small",
        "CREATE SINK paused",
        "CREATE SINK active",
        "CREATE ROUTE pile EVENT piled TO paused",
        "CREATE ROUTE send EVENT added TO active",
    ]);
    let tx = db.transaction().unwrap();
    for id in 1..=10_000 {
        tx.execute("INSERT INTO bulk VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    tx.commit().unwrap();
    let active = connect(&db, "active").events;
    for id in 1..=3 {
        db.execute("INSERT INTO small VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!((report.delivered, report.deferred), (Some(3), Some(10_000)));
    assert_eq!(row_ids(&active), [1, 2, 3]);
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
    let (third, purged) = (shown_event_id(third), shown_event_id(purged));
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
        "\"access.denied\"",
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
    db.run_all(&[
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
    ]);
    let refused = db.connect_sink("runner", None, |_| Ok(())).err();
    assert!(
        matches!(refused, Some(Error::SinkIsSqlFunction { .. })),
        "{refused:?}"
    );
    let dropped = refusal(&db, "DROP FUNCTION record_run");
    let reason = "function 'record_run' is run by sink 'runner'; drop or replace the sink first";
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
    assert_eq!(shown.len(), 15);
    assert_eq!(shown["type"], text("function"));
    assert!(!db.event_bus_status().unwrap().sinks[0].callback_registered);
    assert_eq!(shown["connected"], Value::Bool(false));
    assert_eq!(shown["waiting"], Value::Int64(2));
    assert_eq!(shown["attempts"], Value::Int64(1));
    let failed = shown_event_id(&row_events(&db)[1]);
    assert_eq!(shown["blocked_on_event"], text(&failed.to_string()));
    assert_eq!(shown["last_failure"], text("function failed"));
    assert_reported_metrics(&db.sink_metrics("runner").unwrap(), &shown);
    let offline = ReadSession::open_with_options(&folder, reader_options(None)).unwrap();
    let report = offline.event_bus_status().unwrap();
    assert!(!report.live);
    assert_reported_metrics(&report.sinks[0].metrics, &shown);
    drop((report, offline));
    // A refused delivery is tried again in a later cycle, in order, until the function takes it.
    db.run_maintenance_cycle().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 1);
    assert_eq!(sink_row(&db, "runner")["attempts"], Value::Int64(2));
    // The pending events predate the new column and use its default.
    let use_fallback = "CREATE OR REPLACE FUNCTION record_run AS \
         'INSERT INTO runs (id, label) VALUES ($jobs.id, COALESCE($jobs.label, $jobs.fallback))'";
    db.run_all(&[
        "ALTER TABLE jobs ADD COLUMN fallback TEXT DEFAULT 'none'",
        use_fallback,
    ]);
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(2));
    assert_eq!(report.work_remaining, Some(false));
    let runs = rows(&db, "SELECT id, label FROM runs ORDER BY id");
    let row = |id, label: &str| vec![Value::Int64(id), text(label)];
    assert_eq!(runs, [row(1, "a"), row(2, "none"), row(3, "c")]);
    let shown = sink_row(&db, "runner");
    assert_eq!(shown["waiting"], Value::Int64(0));
    assert_eq!(shown["waiting_bytes"], Value::Int64(0));
    assert_eq!(shown["blocked_on_event"], Value::Null);
    assert_eq!(shown["missed_deliveries"], Value::Int64(0));
    assert_eq!(shown["last_failure"], text("function failed"));
    let metrics = db.sink_metrics("runner").unwrap();
    assert_reported_metrics(&metrics, &shown);
    assert!(metrics.entries_examined > 0);
    // A delivery saved with its effects is never run again.
    close(db);
    let db = open(&folder);
    assert_eq!(db.sink_metrics("runner").unwrap().entries_examined, 0);
    db.run_maintenance_cycle().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 3);
    let label = "x".repeat(2 << 10);
    db.run_all(&[
        "CREATE OR REPLACE FUNCTION record_run AS 'INSERT INTO runs VALUES ($jobs.id, ''old'')'",
        &format!("INSERT INTO jobs (id, label) VALUES (4, '{label}')"),
    ]);
    let body = json(&row_events(&db)[0], "body");
    assert_eq!(body["omitted_columns"][0], "label");
    run(&db, "UPDATE jobs SET label = 'current' WHERE id = 4");
    run(&db, use_fallback);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    let latest = rows(&db, "SELECT id, label FROM runs WHERE id = 4");
    assert_eq!(latest, [row(4, "current")]);
}

#[test]
fn skip_and_attempt_limits_settle_failed_deliveries() {
    let db = open(&folder("sink-skip"));
    db.run_all(&[
        "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT)",
        "CREATE TABLE runs (id INT PRIMARY KEY, label TEXT NOT NULL)",
        "CREATE FUNCTION record_run AS 'INSERT INTO runs VALUES ($jobs.id, $jobs.label)'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK out FUNCTION record_run",
        "CREATE ROUTE to_out EVENT made TO out",
        "INSERT INTO jobs VALUES (1, NULL)",
        "INSERT INTO jobs VALUES (2, 'good')",
    ]);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(0));
    let blocked = sink_row(&db, "out");
    let Value::Text(event) = &blocked["blocked_on_event"] else {
        panic!("failed delivery must identify its event: {blocked:?}");
    };
    let skip = format!("ALTER SINK out SKIP EVENT '{event}'");
    let err = refusal(&db, &skip.replace("SINK out", "SINK missing"));
    assert!(matches!(err, Error::SinkNotDeclared { .. }));
    assert!(matches!(
        refusal(&db, &format!("{skip} ROUTE wrong")),
        Error::SinkDeliveryNotOwed { .. }
    ));
    let commits = listed(&db, "commit");
    let scanned = db.sink_metrics("out").unwrap().entries_examined;
    assert!(scanned > 0);
    run(&db, &format!("{skip} ROUTE to_out"));
    assert_eq!(db.sink_metrics("out").unwrap().entries_examined, scanned);
    assert_eq!(listed(&db, "commit"), commits);
    assert!(matches!(
        refusal(&db, &skip),
        Error::SinkDeliveryNotOwed { .. }
    ));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));

    run(&db, "INSERT INTO jobs VALUES (3, NULL)");
    run(&db, "INSERT INTO jobs VALUES (4, 'also good')");
    run(
        &db,
        "CREATE OR REPLACE SINK out FUNCTION record_run MAX_ATTEMPTS 1",
    );
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(
        rows(&db, "SELECT id FROM runs ORDER BY id"),
        [[Value::Int64(2)], [Value::Int64(4)]]
    );
    let position = sink_row(&db, "out");
    assert_eq!(position["waiting"], Value::Int64(0));
    assert_eq!(position["waiting_bytes"], Value::Int64(0));
    assert_eq!(position["blocked_on_event"], Value::Null);
    assert_eq!(position["max_attempts"], Value::Int64(1));
    assert_eq!(position["missed_deliveries"], Value::Int64(2));
    assert_eq!(position["last_failure"], text("function failed"));
    db.verify().expect("settled deliveries leave a sound store");
}

#[test]
fn a_sql_sink_stops_its_own_reactions_at_the_declared_depth() {
    let db = open(&folder("sink-cascade"));
    db.run_all(&[
        "SET CASCADE_DEPTH_LIMIT 2",
        "CREATE TABLE jobs (id INT PRIMARY KEY, n INT NOT NULL)",
        "CREATE FUNCTION advance AS 'UPDATE jobs SET n = n + 1 WHERE id = $jobs.id'",
        "CREATE EVENT TYPE changed WHEN UPDATE ON jobs",
        "CREATE SINK out FUNCTION advance",
        "CREATE ROUTE to_out EVENT changed TO out",
        "INSERT INTO jobs VALUES (1, 0)",
        "UPDATE jobs SET n = 10 WHERE id = 1",
    ]);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    assert_eq!(int(&db, "SELECT n FROM jobs"), 12);
    let events = row_events(&db);
    assert_eq!(events.len(), 3);
    for (depth, event) in events.iter().rev().enumerate() {
        assert_eq!(whole(event, "cascade_depth"), depth as i64);
    }
    for pair in events.windows(2) {
        let prior = shown_event_id(&pair[1]).to_string();
        assert_eq!(pair[0]["caused_by"], text(&prior));
    }
    assert_eq!(events[2]["caused_by"], Value::Null);
    let sink = sink_row(&db, "out");
    assert_eq!(sink["last_failure"], text("cascade limit"));
    assert_eq!(sink["missed_deliveries"], Value::Int64(1));
    assert_eq!(sink["waiting"], Value::Int64(0));
    run(&db, "UPDATE jobs SET n = 20 WHERE id = 1");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    assert_eq!(int(&db, "SELECT n FROM jobs"), 22);
}

#[test]
fn a_callback_can_write_up_to_the_limit_without_leaking_its_cause() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    for (name, full) in [("callback-depth", false), ("callback-depth-full", true)] {
        let folder = folder(name);
        let now = Arc::new(AtomicU64::new(1000));
        let db = open_with(&folder, clock_options(Arc::new(Millis(now.clone())))).unwrap();
        declare_out(&db);
        run(&db, "CREATE ROUTE to_out EVENT made TO out");
        run(&db, "SET CASCADE_DEPTH_LIMIT 1");
        if full {
            run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
            fill_to_limit(&db, &folder);
        }
        let parent = Mutex::new(None);
        let checked = Arc::new(Mutex::new(false));
        let checked_in_callback = checked.clone();
        let writer = db.clone();
        let callback_clock = now.clone();
        let _code = db
            .connect_sink("out", None, move |event| {
                let json = serde_json::to_value(event).unwrap();
                assert_eq!(json["event_id"], event.event_id.to_string());
                assert_eq!(json["committed_at_ms"], event.committed_at_ms);
                assert_eq!(json["route"], "to_out");
                assert_eq!(json["event_type"], "made");
                let id = int(&writer, "SELECT COUNT(*) FROM t");
                let payload = serde_json::json!({"Row": {
                    "table": "t",
                    "operation": "INSERT",
                    "values": {"id": {"Int64": id}},
                    "omitted_columns": [],
                }});
                assert_eq!(json["payload"], payload);
                assert_eq!(serde_json::to_value(&event.payload).unwrap(), payload);
                if id == 1 {
                    assert_eq!(event.committed_at_ms, 1234);
                    assert!(event.cause.is_none());
                    assert_eq!(json["cause"], serde_json::Value::Null);
                    *parent.lock().unwrap() = Some(event.event_id);
                    callback_clock.store(3456, SeqCst);
                    run(&writer, "INSERT INTO t VALUES (2)");
                    callback_clock.store(4567, SeqCst);
                } else {
                    assert_eq!(event.committed_at_ms, 3456);
                    let cause = event.cause.unwrap();
                    assert_eq!(cause.event_id(), parent.lock().unwrap().unwrap());
                    assert_eq!(cause.depth(), 1);
                    assert_eq!(json["cause"], serde_json::json!({
                        "event_id": cause.event_id().to_string(), "depth": 1,
                    }));
                    let restored: CommitCause = serde_json::from_value(json["cause"].clone()).unwrap();
                    assert_eq!(restored.event_id(), cause.event_id());
                    assert_eq!(restored.depth(), cause.depth());
                    let saved = saved_events(&writer);
                    assert!(saved.contains(&event.event_id));
                    let sql = "INSERT INTO t VALUES (3)";
                    let check_refusal = |refused| {
                        assert!(
                            matches!(&refused, Error::SinkCascadeDepthExceeded { sink, depth: 2 } if sink == "out"),
                            "{refused:?}"
                        );
                    };

                    check_refusal(refusal(&writer, sql));
                    assert_eq!(saved_events(&writer), saved, "the statement deleted nothing");

                    let tx = writer.transaction().unwrap();
                    run(&tx, sql);
                    check_refusal(tx.commit().unwrap_err());
                    assert_eq!(saved_events(&writer), saved, "the transaction deleted nothing");

                    check_refusal(refusal(&writer, "SET CASCADE_DEPTH_LIMIT 4"));
                    assert_eq!(saved_events(&writer), saved, "SET deleted nothing");
                    check_refusal(writer.set_memory_limit(64 * 1024 * 1024u64).unwrap_err());
                    assert_eq!(saved_events(&writer), saved, "set_memory_limit deleted nothing");
                    let limit = writer.disk_limit().unwrap();
                    check_refusal(writer.set_disk_limit(limit).unwrap_err());
                    assert_eq!(saved_events(&writer), saved, "set_disk_limit deleted nothing");
                    if full {
                        // A duplicate insert on another thread still makes room.
                        let refused = std::thread::scope(|scope| {
                            scope
                                .spawn(|| refusal(&writer, "INSERT INTO t VALUES (1)"))
                                .join()
                                .unwrap()
                        });
                        assert!(matches!(refused, Error::UniqueViolation { .. }), "{refused:?}");
                        assert!(!still_saved(&writer, saved[0]), "the ordinary write made room");
                    }
                    *checked_in_callback.lock().unwrap() = true;
                }
                Ok(())
            })
            .unwrap();
        now.store(1234, SeqCst);
        run(&db, "INSERT INTO t VALUES (1)");
        now.store(2345, SeqCst);
        let report = db.run_maintenance_cycle().unwrap();
        assert!(*checked.lock().unwrap(), "{report:?}");
        if !full {
            assert_eq!(report.delivered, Some(2));
            run(&db, "INSERT INTO t VALUES (3)");
            assert_eq!(
                row_events(&db)
                    .iter()
                    .map(|r| whole(r, "cascade_depth"))
                    .collect::<Vec<_>>(),
                [0, 1, 0]
            );
        }
    }
}

/// The routes of one event reach a sink in route-name order, whatever the order of their event
/// types. Code that asks to be tried again is left for a later poll: the cycle reports no work
/// ready until other code is connected.
#[test]
fn sibling_routes_go_in_name_order_and_a_retry_waits_for_a_later_poll() {
    assert_eq!(
        serde_json::to_value(contextdb::SinkError::OutcomeUncertain("retry".into())).unwrap(),
        serde_json::json!({"OutcomeUncertain": "retry"})
    );
    let folder = folder("sibling-order");
    let db = open(&folder);
    db.run_all(&[
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE first WHEN INSERT ON t",
        "CREATE EVENT TYPE second WHEN INSERT ON t",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE z EVENT first TO out",
        "CREATE ROUTE a EVENT second TO out",
        "INSERT INTO t VALUES (1)",
    ]);
    let called = Arc::new(Mutex::new(Vec::new()));
    let into = called.clone();
    let uncertain = db
        .connect_sink("out", None, move |event| {
            into.lock().unwrap().push(event.route.clone());
            Err(contextdb::SinkError::OutcomeUncertain("retry".into()))
        })
        .unwrap();
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.deferred, Some(1));
    assert_eq!(report.work_remaining, Some(false));
    assert_eq!(*called.lock().unwrap(), ["a"], "z must wait for a");
    uncertain.disconnect();
    called.lock().unwrap().clear();
    let into = called.clone();
    let retrying = db.connect_sink("out", None, move |event| {
        into.lock().unwrap().push(event.route.clone());
        if event.route == "a" {
            return Ok(());
        }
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
    assert_eq!(report.delivered, Some(1));
    let events = kept.events.lock().unwrap();
    assert!(events.iter().map(|e| e.route.as_str()).eq(["z"]));
    drop(events);
    drop(kept);

    run(&db, "CREATE OR REPLACE SINK out MAX_ATTEMPTS 1");
    let _connection = db
        .connect_sink("out", None, |_| {
            Err(contextdb::SinkError::Transient("later".into()))
        })
        .unwrap();
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(0));
    let position = sink_row(&db, "out");
    assert_eq!(position["missed_deliveries"], Value::Int64(2));
    assert_eq!(position["waiting_bytes"], Value::Int64(0));
    assert_eq!(position["blocked_on_event"], Value::Null);
    close(db);
}

/// A SQL function is handed only the saved values it reads. Under a limit that holds a large
/// saved row once but not twice, a function that reads only the row's id runs. One that reads
/// the large value is refused for memory, the refusal is returned, and the delivery stays owed
/// as it was, with no failure saved.
#[test]
fn a_function_sink_decodes_only_the_values_it_reads() {
    const LIMIT: usize = 24 << 20;
    let body = letters(1, 9 << 20);
    let folder = folder("function-sink-memory");
    let db = open(&folder);
    db.run_all(&[
        "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)",
        "CREATE TABLE seen (id INT PRIMARY KEY)",
        "CREATE FUNCTION note_id AS 'INSERT INTO seen (id) VALUES ($big.id)'",
        "CREATE EVENT TYPE made WHEN INSERT ON big INCLUDE (body)",
        "CREATE SINK ids FUNCTION note_id",
        "CREATE ROUTE to_ids EVENT made TO ids",
    ]);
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
    db.run_all(&[
        "CREATE FUNCTION check_body AS 'UPDATE seen SET id = id WHERE $big.body IS NULL'",
        "CREATE SINK bodies FUNCTION check_body",
        "CREATE ROUTE to_bodies EVENT made TO bodies",
    ]);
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

/// Opens `folder` with the Rust code of trigger `audited`, or without any code.
fn open_audited(folder: &std::path::Path, code: bool) -> Database {
    let mut options = contextdb::DatabaseOpenOptions::default();
    match code {
        true => options.trigger("audited", |_, _| Ok(())),
        false => options.without_code(),
    };
    open_with(folder, options).expect("open the audited store")
}

/// At a full disk limit, where any write first deletes the oldest saved events, five writes are
/// refused before anything is deleted. A function replaced by one that reads a row its route
/// does not supply, or a column its table lacks, is refused at once, and so is a DROP of the
/// sink or the event type a route still uses. Opened without Rust code, a delivery whose
/// function writes a table with a Rust trigger is refused with `CallbackMissing`, and the sink
/// still owes it: the saved events, the waiting count and the sink's failure fields are as they
/// were. With the code back and the limit raised, it is delivered.
#[test]
fn at_a_full_disk_a_refused_declaration_or_missing_code_deletes_no_saved_event() {
    let folder = folder("full-disk-refusals");
    let db = open_audited(&folder, true);
    db.run_all(&[
        "CREATE TABLE jobs (id INT PRIMARY KEY)",
        "CREATE TABLE other (id INT PRIMARY KEY)",
        "CREATE TABLE audit (id INT PRIMARY KEY)",
        "CREATE TABLE fill (id INT PRIMARY KEY, body TEXT)",
        "CREATE TRIGGER audited ON audit WHEN INSERT",
        "CREATE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($jobs.id)'",
        "CREATE EVENT TYPE job_made WHEN INSERT ON jobs",
        "CREATE SINK recorder FUNCTION record",
        "CREATE ROUTE jobs_to_recorder EVENT job_made TO recorder",
    ]);
    fill_to_limit(&db, &folder);
    run(&db, "INSERT INTO jobs VALUES (1)");
    let saved = saved_events(&db);
    let replaced = refusal(
        &db,
        "CREATE OR REPLACE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($other.id)'",
    );
    let reason = "route 'jobs_to_recorder' supplies table 'jobs' to function 'record', which \
                  reads a row of table 'other'";
    assert!(
        matches!(&replaced, Error::SchemaInvalid { reason: r } if r == reason),
        "{replaced:?}"
    );
    assert_eq!(saved_events(&db), saved, "the replacement deleted nothing");
    let functions = rows(&db, "SHOW FUNCTIONS");
    let unknown = db.execute(
        "CREATE OR REPLACE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($jobs.nonexistent)'",
        &params! {},
    );
    assert!(
        matches!(&unknown, Err(Error::ColumnNotFound { column, .. }) if column == "nonexistent"),
        "a column the table lacks is refused at the statement: {unknown:?}"
    );
    assert_eq!(
        rows(&db, "SHOW FUNCTIONS"),
        functions,
        "the old function is kept"
    );
    assert_eq!(
        saved_events(&db),
        saved,
        "the unknown column deleted nothing"
    );
    for drop in ["DROP SINK recorder", "DROP EVENT TYPE job_made"] {
        let refused = refusal(&db, drop);
        assert!(
            matches!(&refused, Error::SchemaInvalid { reason } if reason.ends_with("drop the route first")),
            "{drop}: {refused:?}"
        );
        assert_eq!(saved_events(&db), saved, "{drop} deleted nothing");
    }
    close(db);
    let db = open_audited(&folder, false);
    let missing = db.run_maintenance_cycle();
    assert!(
        matches!(&missing, Err(Error::CallbackMissing { declaration, .. }) if declaration == "audited"),
        "{missing:?}"
    );
    assert_eq!(saved_events(&db), saved, "the delivery deleted nothing");
    let shown = sink_row(&db, "recorder");
    assert_eq!(shown["waiting"], Value::Int64(1));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);
    assert_eq!(shown["missed_before"], Value::Null);
    close(db);
    // With the code back and room to write, the delivery is made.
    let db = open_audited(&folder, true);
    db.set_disk_limit(data_file(&folder) + (1 << 20)).unwrap();
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM audit"), [[Value::Int64(1)]]);
    close(db);
}

/// One sink's code answers, then choosing for the next sink fails: its reader names a principal
/// and the table's grant table is malformed. The cycle returns that failure, and the first
/// answer is saved all the same, so once the second sink is connected again the first sink's
/// code is not called a second time.
#[test]
fn an_answer_is_saved_when_choosing_for_a_later_sink_fails() {
    let folder = folder("answer-kept-on-failure");
    let db = open(&folder);
    db.run_all(&[
        "CREATE TABLE bad_grants (id UUID PRIMARY KEY, issuer INTEGER, subject TEXT, acl_id UUID)",
        "CREATE TABLE secret (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES bad_grants(acl_id))",
        "CREATE EVENT TYPE made WHEN INSERT ON secret",
        "CREATE SINK first TYPE callback",
        "CREATE SINK second TYPE callback",
        "CREATE ROUTE to_first EVENT made TO first",
        "CREATE ROUTE to_second EVENT made TO second",
        "INSERT INTO secret VALUES (1, NULL)",
    ]);
    let first = connect(&db, "first");
    let narrowed = db.connect_sink("second", Some(agent("reader")), |_| Ok(()));
    let narrowed = narrowed.expect("connect code that reads as an agent");
    let failed = db.run_maintenance_cycle();
    assert!(
        matches!(failed, Err(Error::SchemaInvalid { .. })),
        "{failed:?}"
    );
    assert_eq!(row_ids(&first.events), [1]);
    assert_eq!(sink_row(&db, "first")["waiting"], Value::Int64(0));
    drop(narrowed);
    let second = connect(&db, "second");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(row_ids(&first.events), [1], "the first sink is called once");
    assert_eq!(row_ids(&second.events), [1]);
    drop((first, second));
    close(db);

    // If flushing a callback answer before a SQL sink fails, the fallback flush at the end of
    // the pass still has the answer and saves it, so the callback is never called twice.
    struct FailOnce(std::sync::atomic::AtomicBool);
    impl contextdb::DatabasePlugin for FailOnce {
        fn before_commit(
            &self,
            _: &contextdb::ChangeSet,
            _: contextdb::CommitSource,
        ) -> contextdb::Result<()> {
            if self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::PlanError("flush refused".into()));
            }
            Ok(())
        }
    }
    let fail = Arc::new(FailOnce(std::sync::atomic::AtomicBool::new(false)));
    let mut opts = contextdb::DatabaseOpenOptions::default();
    opts.plugin = Some(fail.clone());
    let db = open_with(&support::folder("answer-kept-on-flush-failure"), opts).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK a TYPE callback",
        "CREATE FUNCTION noop AS 'SELECT $t.id'",
        "CREATE SINK b FUNCTION noop",
        "CREATE ROUTE to_a EVENT made TO a",
        "CREATE ROUTE to_b EVENT made TO b",
        "INSERT INTO t VALUES (1)",
    ]);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (seen_cb, fail_cb) = (seen.clone(), fail.clone());
    let conn = db
        .connect_sink("a", None, move |ev| {
            seen_cb.lock().unwrap().push(ev.clone());
            fail_cb.0.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    let failed = db.run_maintenance_cycle();
    assert!(
        matches!(failed, Err(Error::PlanError(ref msg)) if msg == "flush refused"),
        "{failed:?}"
    );
    assert_eq!(row_ids(&seen), [1]);
    assert_eq!(sink_row(&db, "a")["waiting"], Value::Int64(0));
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(row_ids(&seen), [1], "callback is not called a second time");
    drop(conn);
    close(db);
}

/// A table dropped while a sink's code runs erases the event the code was handed. The answer
/// then settles nothing, and it is not counted delivered.
#[test]
fn a_call_whose_event_is_erased_while_it_runs_is_not_counted_delivered() {
    let folder = folder("erased-during-call");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    let (entered, done) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (inside, after) = (entered.clone(), done.clone());
    let code = db.connect_sink("out", None, move |_| {
        inside.wait();
        after.wait();
        Ok(())
    });
    let code = code.expect("connect code that waits for the drop");
    std::thread::scope(|scope| {
        let cycle = scope.spawn(|| db.run_maintenance_cycle());
        entered.wait();
        // The drop holds the writer's turn until the pass chooses row 2. Both
        // row 1's outcome and row 2's admission then see the erased events.
        let watch = Arc::downgrade(&db);
        *clock.action.lock().unwrap() = Some(Box::new(move || {
            done.wait();
            let db = watch.upgrade().unwrap();
            while db.sink_metrics("out").unwrap().entries_examined < 2 {
                std::thread::yield_now();
            }
        }));
        clock.arm_at(2);
        run(&*db, "DROP TABLE t");
        let report = cycle.join().unwrap().unwrap();
        assert_eq!(report.deferred, Some(0));
        assert_eq!(report.delivered, Some(0), "no outcome was saved");
    });
    assert_eq!(db.sink_metrics("out").unwrap().delivered, 0);
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    drop(code);
    close(Arc::into_inner(db).unwrap());
    assert!(raw::pending_deliveries(&folder).is_empty());
}

/// Maintenance run from inside a sink's own code does not report the pass that called the code
/// as work it must wait for.
#[test]
fn maintenance_inside_a_sinks_code_does_not_wait_on_its_own_pass() {
    let folder = folder("maintenance-inside-sink");
    let db = open(&folder);
    declare_out(&db);
    run(&db, "CREATE ROUTE to_out EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1)");
    let handle = Arc::new(Mutex::new(Some(db.clone())));
    let nested = Arc::new(Mutex::new(Vec::new()));
    let (inner, into) = (handle.clone(), nested.clone());
    let code = db.connect_sink("out", None, move |_| {
        if let Some(db) = inner.lock().unwrap().as_ref() {
            let report = db.run_maintenance_cycle().expect("a cycle inside the sink");
            into.lock().unwrap().push(report.work_remaining);
        }
        Ok(())
    });
    let code = code.expect("connect code that runs maintenance");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(*nested.lock().unwrap(), [Some(false)]);
    handle.lock().unwrap().take();
    drop(code);
    close(db);
}

/// After a reopen, a SQL sink owes only a pending sibling route, so the pass never scans the log.
/// Under each memory limit from 1 MiB up, in steps of 64 KiB, the store either refuses to open
/// for memory, or a cycle refuses for memory with nothing saved, the function's write absent and
/// the delivery still owed, or the cycle delivers and counts it in the sink's counters, which
/// the pass made before the delivery committed. Some limit below 64 MiB delivers.
#[test]
fn a_pending_delivery_after_a_reopen_is_refused_whole_or_delivered_and_counted() {
    let name = "outbox";
    let folder = folder("pending-only-restart");
    let db = open(&folder);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY)".to_owned(),
        "CREATE TABLE done (id INT PRIMARY KEY)".into(),
        "CREATE FUNCTION f AS 'INSERT INTO done (id) VALUES ($t.id)'".into(),
        "CREATE EVENT TYPE made WHEN INSERT ON t".into(),
        format!("CREATE SINK {name} FUNCTION f"),
        format!("CREATE ROUTE a EVENT made TO {name}"),
        format!("CREATE ROUTE z EVENT made TO {name}"),
        "INSERT INTO t VALUES (1)".into(),
    ] {
        run(&db, &sql);
    }
    // Route `a` inserts row 1; route `z` repeats it and is refused, so it stays pending.
    db.run_maintenance_cycle().unwrap();
    assert_eq!(db.sink_metrics(name).unwrap().queued, 1);
    let replaced = "CREATE OR REPLACE FUNCTION f AS 'INSERT INTO done (id) VALUES ($t.id + 100)'";
    run(&db, replaced);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM done"), 1);
    close(db);
    let mut delivered = None;
    for limit in (1 << 20..64 << 20).step_by(64 << 10) {
        let copy = support::folder("pending-only-restart-copy");
        std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.memory_limit = contextdb::MemoryLimit::Bytes(limit);
        let db = match open_with(&copy, options) {
            Ok(db) => db,
            Err(Error::MemoryLimitExceeded { .. }) => continue,
            Err(other) => panic!("opening under a limit failed for another reason: {other:?}"),
        };
        let cycle = db.run_maintenance_cycle();
        let metrics = db.sink_metrics(name);
        drop(db);
        let db = open(&copy);
        let done = int(&db, "SELECT COUNT(*) FROM done");
        let waiting = db.sink_metrics(name).unwrap().queued;
        close(db);
        match cycle {
            Err(Error::MemoryLimitExceeded { .. }) => {
                assert_eq!((done, waiting), (1, 1), "refused at {limit}");
            }
            Ok(report) => {
                assert_eq!((done, waiting), (2, 0), "delivered at {limit}");
                delivered = Some((report.delivered, metrics.unwrap().delivered));
                break;
            }
            Err(other) => panic!("a cycle under a limit failed for another reason: {other:?}"),
        }
    }
    assert_eq!(
        delivered,
        Some((Some(1), 1)),
        "counted in the report and the sink's counters"
    );
}

/// The store's clock, which runs `action` at the `n`-th read after `arm_at(n)`. A pass reads
/// it under the writer's turn after choosing a delivery, once a sink's code has answered. A
/// statement reads it first to time itself and then, with every lock it takes held, to stamp
/// what it declares.
#[derive(Default)]
struct Hooked {
    reads_left: std::sync::atomic::AtomicU64,
    action: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

impl Hooked {
    fn arm(&self) {
        self.arm_at(1);
    }

    fn arm_at(&self, n: u64) {
        self.reads_left
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }
}

impl contextdb::Clock for Hooked {
    fn now(&self) -> std::time::SystemTime {
        let ordering = std::sync::atomic::Ordering::SeqCst;
        let left = self
            .reads_left
            .fetch_update(ordering, ordering, |n| n.checked_sub(1));
        if left == Ok(1)
            && let Some(action) = self.action.lock().unwrap().as_mut()
        {
            action();
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000)
    }
}

/// A store opened with `options` whose notes each name an ACL list, every new note routed to
/// callback sink `out`, grant 1 giving agent `a` list 1, `more` declared, and `notes` saved as
/// (id, list).
fn store_with_grants(
    folder: &std::path::Path,
    options: contextdb::DatabaseOpenOptions,
    more: &[&str],
    notes: &[(i64, u128)],
) -> Database {
    let db = open_with(folder, options).expect("open");
    let declared = [
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
        "CREATE TABLE notes (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES grants(acl_id))",
        "CREATE EVENT TYPE made WHEN INSERT ON notes",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE to_out EVENT made TO out",
    ];
    for sql in declared.iter().chain(more) {
        run(&db, sql);
    }
    grant(&db, 1);
    for &(id, list) in notes {
        let insert = "INSERT INTO notes VALUES ($id, $acl)";
        (db.execute(insert, &params! { "id" => id, "acl" => acl(list) })).unwrap();
    }
    db
}

/// Gives agent `a` ACL list 1 by grant `id`.
fn grant(db: &Database, id: i64) {
    let grant = "INSERT INTO grants VALUES ($id, 'agent', 'a', $acl)";
    (db.execute(grant, &params! { "id" => id, "acl" => acl(1) })).unwrap();
}

/// A pass chooses a sink's next delivery, passing over a row its code may not see, and takes
/// the writer's turn to mark it in flight. The code is disconnected in between, when the clock
/// is read under that turn. The disconnected code is not called again: the pass chooses afresh
/// from the sink's saved place and finds no code, and both later rows stay owed to the code
/// connected next.
#[test]
fn code_disconnected_after_a_delivery_is_chosen_is_not_called() {
    let folder = folder("disconnected-after-choice");
    let clock = Arc::new(Hooked::default());
    let mut options = clock_options(clock.clone());
    let during_admission = Arc::new(Mutex::new(None::<SinkConnection>));
    let armed = during_admission.clone();
    options.plugin = Some(refusing_plugin(move || {
        if let Some(connection) = armed.lock().unwrap().take() {
            connection.disconnect();
        }
        None
    }));
    // Agent `a` may see rows 1 and 3; row 2 is passed over.
    let db = store_with_grants(&folder, options, &[], &[(1, 1), (2, 2), (3, 1)]);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (into, arm) = (seen.clone(), clock.clone());
    let code = db.connect_sink("out", Some(agent("a")), move |event| {
        into.lock().unwrap().push(event.values()["id"].clone());
        arm.arm();
        Ok(())
    });
    let mut code = Some(code.expect("connect code that reads as agent a"));
    let disconnect = move || code.take().map_or((), SinkConnection::disconnect);
    *clock.action.lock().unwrap() = Some(Box::new(disconnect));
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [Value::Int64(1)],
        "called only while connected"
    );
    assert_eq!(report.delivered, Some(1));
    let next = connect(&db, "out");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    assert_eq!(row_ids(&next.events), [2, 3]);
    // After an idle gap the sink starts at its first new delivery. Disconnect this time
    // from before_commit, after selection and the check under the turn but before the call.
    run(&db, "CREATE TABLE quiet (id INT PRIMARY KEY)");
    db.execute(
        "INSERT INTO notes VALUES (4, $acl)",
        &params! { "acl" => acl(1) },
    )
    .unwrap();
    let event = shown_event_id(&row_events(&db)[0]);
    assert_eq!(sink_row(&db, "out")["next_event"], text(&event.to_string()));
    *during_admission.lock().unwrap() = Some(next.connection);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(0));
    assert_eq!(row_ids(&next.events), [2, 3]);
    let metrics = db.sink_metrics("out").unwrap();
    assert_eq!((metrics.queued, metrics.uncertain), (1, 0));
    let pending = sink_row(&db, "out");
    assert_ne!(pending["next_event"], text(&event.to_string()));
    assert_eq!(whole(&pending, "attempts"), 0);
    db.verify().unwrap();
    let replacement = connect(&db, "out");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&replacement.events), [4]);
    assert_eq!(replacement.events.lock().unwrap()[0].event_id, event);
    drop(replacement);
    close(db);
}

/// A pass chooses a row its sink's code may see, then waits for the writer's turn to mark it,
/// while a DELETE of the grant that lets the code see it holds the turn inside its trigger. The
/// pass's wait lets the trigger go on, and the DELETE commits before the pass takes the turn.
/// The row is settled without a call or failure. Restoring the grant does not revive it.
#[test]
fn a_row_whose_grant_goes_while_its_delivery_waits_for_the_turn_is_not_handed_over() {
    let folder = folder("grant-gone-before-mark");
    let clock = Arc::new(Hooked::default());
    // The trigger meets row 1's call holding the turn, then the pass's wait for the turn.
    let (inside, go) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (meet, wait) = (inside.clone(), go.clone());
    let mut options = clock_options(clock.clone());
    options.trigger("revoking", move |_, _| {
        _ = (meet.wait(), wait.wait());
        Ok(())
    });
    let revoking = ["CREATE TRIGGER revoking ON grants WHEN DELETE"];
    let db = store_with_grants(&folder, options, &revoking, &[(1, 1), (2, 1)]);
    // Row 1's call starts the DELETE and returns once it holds the turn. The pass then chooses
    // row 2, and its next clock read is made waiting for the turn the trigger holds.
    *clock.action.lock().unwrap() = Some(Box::new(move || _ = go.wait()));
    let (seen, (start, started)) = (Arc::new(Mutex::new(Vec::new())), mpsc::channel());
    let (into, arm) = (seen.clone(), clock.clone());
    let code = db.connect_sink("out", Some(agent("a")), move |event| {
        into.lock().unwrap().push(event.values()["id"].clone());
        if event.values()["id"] == Value::Int64(1) {
            start.send(()).unwrap();
            inside.wait();
            arm.arm();
        }
        Ok(())
    });
    let code = code.expect("connect code that reads as agent a");
    std::thread::scope(|scope| {
        let db = &db;
        let revoking = scope.spawn(move || {
            started.recv().unwrap();
            run(db, "DELETE FROM grants WHERE id = 1");
        });
        assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
        revoking.join().unwrap();
    });
    let sink = sink_row(&db, "out");
    assert_eq!(sink["waiting"], Value::Int64(0));
    assert_eq!(sink["waiting_bytes"], Value::Int64(0));
    assert_eq!(sink["missed_deliveries"], Value::Int64(0));
    assert_eq!(sink["last_failure"], Value::Null);
    grant(&db, 2);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(0));
    assert_eq!(*seen.lock().unwrap(), [Value::Int64(1)]);
    code.disconnect();
    close(db);
}

#[test]
fn scoped_sinks_see_a_move_and_purge_from_their_own_contexts() {
    let db = open(&folder("sink-context-move"));
    db.run_all(&[
        "CREATE TABLE notes (id INT PRIMARY KEY, ctx UUID CONTEXT_ID, body TEXT)",
        "CREATE EVENT TYPE moved WHEN UPDATE ON notes",
        "CREATE EVENT TYPE erased WHEN PURGE ON notes",
        "CREATE SINK a",
        "CREATE SINK b",
        "CREATE ROUTE move_a EVENT moved TO a",
        "CREATE ROUTE move_b EVENT moved TO b",
        "CREATE ROUTE purge_a EVENT erased TO a",
        "CREATE ROUTE purge_b EVENT erased TO b",
    ]);
    let a = connect(&in_contexts(&db, &[1]), "a").events;
    let b = connect(&in_contexts(&db, &[2]), "b").events;
    db.execute(
        "INSERT INTO notes VALUES (1, $ctx, 'private')",
        &params! {"ctx" => context(1)},
    )
    .unwrap();
    db.execute(
        "UPDATE notes SET ctx = $ctx WHERE id = 1",
        &params! {"ctx" => context(2)},
    )
    .unwrap();
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    run(&db, "PURGE FROM notes WHERE id = 1");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    let payloads = |kept: &Mutex<Vec<SinkEvent>>| -> Vec<SinkPayload> {
        kept.lock()
            .unwrap()
            .iter()
            .map(|e| e.payload.clone())
            .collect()
    };
    let (a, b) = (payloads(&a), payloads(&b));
    let [
        SinkPayload::Row {
            operation: RowOperation::Delete,
            values,
            ..
        },
    ] = a.as_slice()
    else {
        panic!("the old context gets a key-only delete: {a:?}");
    };
    assert_eq!(values.len(), 1);
    assert_eq!(values["id"], Value::Int64(1));
    let [
        SinkPayload::Row {
            operation: RowOperation::Insert,
            values,
            ..
        },
        SinkPayload::Purge { table, key, .. },
    ] = b.as_slice()
    else {
        panic!("the new context gets an insert and a purge: {b:?}");
    };
    assert_eq!(values["body"], text("private"));
    assert_eq!(table, "notes");
    assert_eq!(key.len(), 1);
    assert_eq!(key["id"], Value::Int64(1));
    let hidden = sink_row(&db, "a");
    assert_eq!(hidden["waiting"], Value::Int64(0));
    assert_eq!(hidden["missed_deliveries"], Value::Int64(0));
}

/// Sink `a`'s code answers three rows in one pass, and each answer is saved while sink `b`'s
/// row waits to be marked; the clock read there connects new code to `b` each time. Code
/// replaced after `b`'s row was chosen is never called. The pass stops `b` at the first stale
/// choice and finishes, `b` still owing its row and more work reported. The next cycle, with no
/// more replacement, hands the row once to the code connected last.
#[test]
fn code_replaced_after_each_choice_is_never_called_and_the_cycle_ends() {
    let folder = folder("replaced-after-choice");
    let clock = Arc::new(Hooked::default());
    let options = clock_options(clock.clone());
    let db = Arc::new(open_with(&folder, options).expect("open"));
    db.run_all(&[
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TABLE u (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE made_t WHEN INSERT ON t",
        "CREATE EVENT TYPE made_u WHEN INSERT ON u",
        "CREATE SINK a TYPE callback",
        "CREATE SINK b TYPE callback",
        "CREATE ROUTE to_a EVENT made_t TO a",
        "CREATE ROUTE to_b EVENT made_u TO b",
        "INSERT INTO t VALUES (1), (2), (3)",
        "INSERT INTO u VALUES (1)",
    ]);
    // Each call to `b`'s code records which connection it was, counted from 0.
    let called = Arc::new(Mutex::new(Vec::new()));
    let mut connect_b = {
        let (db, called) = (Arc::downgrade(&db), called.clone());
        let mut made = 0;
        move || {
            let (into, number) = (called.clone(), made);
            made += 1;
            let code = move |_: &SinkEvent| {
                into.lock().unwrap().push(number);
                Ok(())
            };
            let db = db.upgrade().expect("the store is open");
            drop(db.connect_sink("b", None, code).expect("connect code to b"));
        }
    };
    connect_b();
    *clock.action.lock().unwrap() = Some(Box::new(connect_b));
    let arm = clock.clone();
    let a = db.connect_sink("a", None, move |_| {
        arm.arm();
        Ok(())
    });
    let a = a.expect("connect code to a");
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(3), "only `a` is delivered");
    assert_eq!(report.work_remaining, Some(true), "`b` still owes its row");
    assert!(
        called.lock().unwrap().is_empty(),
        "no replaced code is called"
    );
    assert_eq!(sink_row(&db, "b")["waiting"], Value::Int64(1));
    // `a` is answered, so the clock is armed no more and `b` keeps its last code.
    let report = db.run_maintenance_cycle().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(
        *called.lock().unwrap(),
        [3],
        "once, by the code connected last"
    );
    assert_eq!(sink_row(&db, "b")["waiting"], Value::Int64(0));
    a.disconnect();
    clock.action.lock().unwrap().take();
    let db = Arc::into_inner(db).expect("the only handle");
    close(db);
}

/// A sink is dropped only once no route sends to it, and then wholly: `SHOW SINKS` no longer
/// lists it, a `schema.drop` event is saved, its place and pending deliveries leave the store,
/// which verifies, and its connected code is called no more and is not connected to a sink
/// declared again under the name. That sink starts after the drop, with no attempt, failure or
/// pending delivery left over.
#[test]
fn a_dropped_sink_leaves_nothing_behind_and_its_name_starts_clean() {
    let folder = folder("dropped-sink");
    let db = open(&folder);
    declare_out(&db);
    run(&db, "CREATE ROUTE a EVENT made TO out");
    run(&db, "CREATE ROUTE z EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1), (2)");
    // Code that asks for every delivery again leaves the sink owing them, some as pending.
    let calls = Arc::new(Mutex::new(0));
    let refusing = |db: &Database| {
        let counted = calls.clone();
        let code = db.connect_sink("out", None, move |_| {
            *counted.lock().unwrap() += 1;
            Err(contextdb::SinkError::Transient("later".into()))
        });
        code.expect("connect code that asks again")
    };
    let code = refusing(&db);
    db.run_maintenance_cycle().unwrap();
    drop(code);
    close(db);
    assert!(!raw::pending_deliveries(&folder).is_empty());
    let db = open(&folder);
    let code = refusing(&db);
    run(&db, "CREATE OR REPLACE SINK out MAX_ATTEMPTS 3");
    let refused = refusal(&db, "DROP SINK out");
    assert!(
        matches!(&refused, Error::SchemaInvalid { reason } if reason.contains("route 'a'")),
        "{refused:?}"
    );
    let dropped = listed(&db, "schema.drop");
    for sql in ["DROP ROUTE a", "DROP ROUTE z", "DROP SINK out"] {
        run(&db, sql);
    }
    assert_eq!(listed(&db, "schema.drop"), dropped + 3);
    let names = shown(&db, "SHOW SINKS");
    assert!(
        names.iter().all(|row| row["name"] != text("out")),
        "{names:?}"
    );
    let called = *calls.lock().unwrap();
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(0));
    assert_eq!(
        *calls.lock().unwrap(),
        called,
        "the dropped sink's code is not called"
    );
    drop(db.verify().expect("a store with a dropped sink is sound"));
    run(&db, "CREATE SINK out TYPE callback");
    let connected = &sink_row(&db, "out")["connected"];
    assert_eq!(
        connected,
        &Value::Bool(false),
        "the old code went with the drop"
    );
    run(&db, "DROP SINK out");
    code.disconnect();
    close(db);
    let records = raw::vector_records(&folder);
    let sinks = records.keys().filter(|key| key.first() == Some(&14));
    assert_eq!(sinks.count(), 0, "no place or pending delivery is left");
    let db = open(&folder);
    db.run_all(&[
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE a EVENT made TO out",
        "INSERT INTO t VALUES (3)",
    ]);
    let next = connect(&db, "out");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(
        row_ids(&next.events),
        [3],
        "only what was saved after it was declared again"
    );
    let shown = sink_row(&db, "out");
    assert_eq!(shown["waiting"], Value::Int64(0));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);
    drop(next);
    close(db);
}

/// DROP SINK runs only as a statement of its own. Inside a transaction it is refused as PURGE
/// is, and inside a sink's code, whose pass it would wait for, with `CallbackReentry`; the sink
/// stays until it is dropped alone.
#[test]
fn drop_sink_is_refused_inside_a_transaction_or_a_sinks_code() {
    let folder = folder("drop-sink-alone");
    let db = Arc::new(open(&folder));
    declare_out(&db);
    run(&*db, "CREATE SINK spare TYPE callback");
    run(&*db, "CREATE ROUTE to_out EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    let tx = db.transaction().unwrap();
    let refused = refusal(&tx, "DROP SINK spare");
    assert!(
        matches!(
            refused,
            Error::RequiresStandaloneExecution {
                statement: "DROP SINK"
            }
        ),
        "{refused:?}"
    );
    drop(tx);
    let inside = Arc::new(Mutex::new(None));
    let (into, handle) = (inside.clone(), Arc::downgrade(&db));
    let code = db.connect_sink("out", None, move |_| {
        let db = handle.upgrade().expect("the store is open");
        *into.lock().unwrap() = db.execute("DROP SINK spare", &params! {}).err();
        Ok(())
    });
    let code = code.expect("connect code that drops a sink");
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    let refused = inside.lock().unwrap().take();
    assert!(
        matches!(&refused, Some(Error::CallbackReentry { operation }) if operation == "DROP SINK inside a sink"),
        "{refused:?}"
    );
    assert!(
        shown(&*db, "SHOW SINKS")
            .iter()
            .any(|row| row["name"] == text("spare"))
    );
    run(&*db, "DROP SINK spare");
    code.disconnect();
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A store whose sink `out` is owed two rows by route `a`, opened with `clock`.
fn store_with_one_sink(folder: &std::path::Path, clock: &Arc<Hooked>) -> Arc<Database> {
    let options = clock_options(clock.clone());
    let db = Arc::new(open_with(folder, options).expect("open"));
    declare_out(&db);
    run(&*db, "CREATE ROUTE a EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1), (2)");
    db
}

/// A seek of a sink begun while a DROP SINK of it holds delivery waits for the drop and is then
/// refused, so no place is made for the dropped sink. The store verifies, and a sink declared
/// again under the name can be sent back like any other.
#[test]
fn a_seek_begun_during_a_drop_sink_is_refused_and_makes_no_place() {
    let folder = folder("seek-during-drop");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    // The drop, holding delivery and the writer's turn, waits until the seek is about to begin.
    let ((held, holding), (seeking, seek_begins)) = (mpsc::channel(), mpsc::channel());
    let wait = move || {
        held.send(()).unwrap();
        seek_begins.recv().unwrap();
    };
    *clock.action.lock().unwrap() = Some(Box::new(wait));
    clock.arm_at(2);
    let seek = std::thread::scope(|scope| {
        let dropping = scope.spawn(|| run(&*db, "DROP SINK out"));
        holding.recv().unwrap();
        seeking.send(()).unwrap();
        let seek = db.seek_sink("out", None);
        dropping.join().unwrap();
        seek
    });
    assert!(
        matches!(&seek, Err(Error::SinkNotDeclared { sink_name }) if sink_name == "out"),
        "{seek:?}"
    );
    drop(db.verify().expect("no place is kept for the dropped sink"));
    run(&*db, "CREATE SINK out TYPE callback");
    db.seek_sink("out", None)
        .expect("the sink declared again is sent back");
    drop(db.verify().expect("its place is sound"));
    close(Arc::into_inner(db).expect("the only handle"));
}

/// Code connected while a DROP SINK of its sink holds delivery and the writer's turn is
/// connected to the declaration being dropped, and the drop disconnects it. A sink declared
/// again under the name starts with no code, and the code connected to it then stays.
#[test]
fn code_connected_during_a_drop_sink_goes_with_it() {
    let folder = folder("connect-during-drop");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    let during = Arc::new(Mutex::new(None));
    let (handle, into) = (Arc::downgrade(&db), during.clone());
    let connect_during = move || {
        let db = handle.upgrade().expect("the store is open");
        *into.lock().unwrap() = Some(db.connect_sink("out", None, |_| Ok(())));
    };
    *clock.action.lock().unwrap() = Some(Box::new(connect_during));
    clock.arm_at(2);
    run(&*db, "DROP SINK out");
    let during = during
        .lock()
        .unwrap()
        .take()
        .expect("the code was connected");
    let during = during.expect("the sink was still declared");
    run(&*db, "CREATE SINK out TYPE callback");
    assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(false));
    let next = connect(&db, "out");
    assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(true));
    during.disconnect();
    let connected = &sink_row(&db, "out")["connected"];
    assert_eq!(
        connected,
        &Value::Bool(true),
        "the old connection takes nothing away"
    );
    drop(next);
    close(Arc::into_inner(db).expect("the only handle"));
}

/// Disconnects its connection when it is let go.
struct DisconnectOnDrop(Option<SinkConnection>);

impl Drop for DisconnectOnDrop {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            connection.disconnect();
        }
    }
}

/// A DROP SINK whose code holds something that disconnects another sink's code when it is let
/// go returns, and that other code is disconnected.
#[test]
fn a_drop_sink_whose_code_disconnects_other_code_when_let_go_returns() {
    let folder = folder("drop-sink-releases-code");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "CREATE SINK spare TYPE callback");
    let spare = db.connect_sink("spare", None, |_| Ok(())).unwrap();
    let held = DisconnectOnDrop(Some(spare));
    let code = db.connect_sink("out", None, move |_| {
        let _held = &held;
        Ok(())
    });
    let code = code.expect("connect code that holds the other connection");
    run(&*db, "DROP ROUTE a");
    run(&*db, "DROP SINK out");
    assert_eq!(sink_row(&db, "spare")["connected"], Value::Bool(false));
    code.disconnect();
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A place kept in the store for a sink that is not declared is damage to `verify`. A sink with
/// no code whose place counts the most deliveries waiting a count holds, beside a sink whose
/// code asks to retry, is damage to the delivery pass, which adds up what it leaves owed.
#[test]
fn a_place_kept_for_a_sink_not_declared_or_counting_past_a_count_is_damage() {
    let clock = Arc::new(Hooked::default());
    type Meets = fn(&Database) -> contextdb::Result<()>;
    let damaged = |name, places, change: fn(&mut [u8]), (meets, said): (Meets, &str)| {
        let folder = folder(name);
        let db = store_with_one_sink(&folder, &clock);
        run(&*db, "CREATE SINK spare TYPE callback");
        run(&*db, "CREATE ROUTE b EVENT made TO spare");
        run(&*db, "INSERT INTO t VALUES (3)");
        close(Arc::into_inner(db).expect("the only handle"));
        raw::copy_sink_place(&folder, places, change);
        let db = open(&folder);
        let damage = meets(&db);
        assert!(
            matches!(&damage, Err(Error::StoreCorrupted { reason, .. }) if reason.contains(said)),
            "{name}: {damage:?}"
        );
        close(db);
    };
    let verified: Meets = |db| db.verify().map(drop);
    let ghost = (verified, "sink ghost, which is not declared");
    damaged("place-without-sink", ("out", "ghost"), |_| {}, ghost);
    // `out`, with no code, is owed the most a count holds; `spare` asks to retry its row.
    let delivered: Meets = |db| {
        let retry = |_: &SinkEvent| Err(contextdb::SinkError::Transient("later".into()));
        let _code = db.connect_sink("spare", None, retry)?;
        db.run_maintenance_cycle().map(drop)
    };
    let most = |place: &mut [u8]| place[12..20].copy_from_slice(&u64::MAX.to_le_bytes());
    let counted = (delivered, "inconsistent sink position");
    damaged("place-past-a-count", ("out", "out"), most, counted);
}

/// A transaction that drops an event type no route uses is refused at its commit when another
/// write has since routed that event type, and the route stays, still from that event type to
/// its sink. (`event_retention`'s cap tests show the refusal deletes no saved event.)
#[test]
fn a_dropped_event_type_another_write_routed_since_is_refused_at_commit() {
    let folder = folder("drop-event-type-overtaken");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    overtaken_drop(&db, || {});
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A sink declared again while the DROP SINK of its name is still telling its plug-in starts
/// with no code connected and counts from nothing: the drop took the old code and counters
/// away before it let the writer's turn go. The code taken away is the dropping statement's
/// alone: the statement declaring the sink again never lets it go, and the drop lets it go on
/// its own thread once it holds no lock, so a destructor of what the code captured that runs a
/// DROP SINK runs it.
#[test]
fn a_sink_declared_again_while_its_drop_tells_the_plugin_starts_disconnected_and_clean() {
    let folder = folder("declared-again-during-drop-hook");
    let (paused, options) = paused_commit();
    let db = Arc::new(open_with(&folder, options).expect("open"));
    declare_out(&db);
    run(&*db, "CREATE SINK spare TYPE callback");
    run(&*db, "CREATE ROUTE a EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    let returned = Arc::new(Mutex::new(None));
    let guard = RunsWhenLetGo {
        db: Arc::downgrade(&db),
        sql: "DROP SINK spare",
        returned: returned.clone(),
    };
    let kept = Arc::new(Mutex::new(Vec::new()));
    let into = kept.clone();
    let code = db.connect_sink("out", None, move |event| {
        let _guard = &guard;
        into.lock().unwrap().push(event.clone());
        Ok(())
    });
    // Dropping the connection leaves the code connected: the sink's registry is its only hold.
    drop(code.expect("connect code that runs a drop when let go"));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(db.sink_metrics("out").unwrap().delivered, 1);
    run(&*db, "DROP ROUTE a");
    paused
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (connected, delivered, during, dropper) = std::thread::scope(|scope| {
        let dropping = scope.spawn(|| run(&*db, "DROP SINK out"));
        // The drop is saved and its plug-in is being told; the writer's turn is free.
        paused.meet.wait();
        run(&*db, "CREATE SINK out TYPE callback");
        let connected = sink_row(&db, "out")["connected"].clone();
        let delivered = db.sink_metrics("out").unwrap().delivered;
        let during = returned.lock().unwrap().is_some();
        let dropper = dropping.thread().id();
        paused.meet.wait();
        dropping.join().expect("the drop's thread");
        (connected, delivered, during, dropper)
    });
    assert_eq!(
        (connected, delivered),
        (Value::Bool(false), 0),
        "the sink declared again has neither the old code nor the old counts"
    );
    assert!(!during, "the CREATE let no code go");
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned, Some((Ok(()), on)) if *on == dropper),
        "the drop let its code go on its own thread, with no lock held: {returned:?}"
    );
    assert!(
        db.event_bus_status()
            .unwrap()
            .sinks
            .iter()
            .all(|sink| sink.name != "spare")
    );
    assert_eq!(row_ids(&kept), [1]);
    close(Arc::into_inner(db).expect("the only handle"));
}

/// What a `DROP SINK spare` run by a destructor returned, and the thread it ran on.
type Returned = Option<(contextdb::Result<()>, std::thread::ThreadId)>;

/// Runs `sql` on the store when it is let go, and keeps what that returned and the thread it ran
/// on.
struct RunsWhenLetGo {
    db: std::sync::Weak<Database>,
    sql: &'static str,
    returned: Arc<Mutex<Returned>>,
}

impl Drop for RunsWhenLetGo {
    fn drop(&mut self) {
        if let Some(db) = self.db.upgrade() {
            let ran = db.execute(self.sql, &params! {}).map(drop);
            *self.returned.lock().unwrap() = Some((ran, std::thread::current().id()));
        }
    }
}

/// A callback that disconnects itself during its call leaves the delivery pass the last hold on
/// it. What it captured is let go as a sink call is, so a destructor that runs `DROP SINK` is
/// refused `CallbackReentry`, and maintenance returns.
#[test]
fn a_callback_let_go_by_the_pass_whose_destructor_drops_a_sink_is_refused_reentry() {
    let folder = folder("callback-destructor-drops-sink");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "CREATE SINK spare TYPE callback");
    let returned = Arc::new(Mutex::new(None));
    let guard = RunsWhenLetGo {
        db: Arc::downgrade(&db),
        sql: "DROP SINK spare",
        returned: returned.clone(),
    };
    let own: Arc<Mutex<Option<SinkConnection>>> = Arc::new(Mutex::new(None));
    let slot = own.clone();
    let code = db.connect_sink("out", None, move |_| {
        let _guard = &guard;
        if let Some(connection) = slot.lock().unwrap().take() {
            connection.disconnect();
        }
        Ok(())
    });
    *own.lock().unwrap() = Some(code.expect("connect code that disconnects itself"));
    // The connection holds the code, and the code holds its own slot: let go of the test's
    // hold so the code's only other hold is the delivery pass's.
    drop(own);
    db.run_maintenance_cycle().expect("maintenance returns");
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned, Some((Err(Error::CallbackReentry { .. }), _))),
        "{returned:?}"
    );
    assert_eq!(sink_row(&db, "spare")["name"], text("spare"));
    close(Arc::into_inner(db).expect("the only handle"));
}

/// Code connected while a pass holds the writer's turn to mark a delivery chosen for other code,
/// and disconnected at once on another thread, is let go on that thread and never by the pass,
/// which compares connections under its turn without taking a hold on any code. What the code
/// holds writes a row when it is let go; the write waits for the turn and commits. The pass
/// hands nothing to the code it chose for, now replaced, and the row stays owed.
#[test]
fn code_disconnected_while_a_pass_holds_the_turn_is_let_go_by_the_disconnect() {
    let folder = folder("let-go-by-disconnect");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "CREATE TABLE gone (id INT PRIMARY KEY)");
    let returned = Arc::new(Mutex::new(None));
    let (hand, handed) = mpsc::channel::<SinkConnection>();
    let replace = {
        let (db, returned) = (Arc::downgrade(&db), returned.clone());
        move || {
            let (sql, returned) = ("INSERT INTO gone VALUES (1)", returned.clone());
            let guard = RunsWhenLetGo {
                db: db.clone(),
                sql,
                returned,
            };
            let open = db.upgrade().expect("the store is open");
            let code = open.connect_sink("out", None, move |_| {
                let _guard = &guard;
                Ok(())
            });
            hand.send(code.expect("connect the replacement")).unwrap();
        }
    };
    *clock.action.lock().unwrap() = Some(Box::new(replace));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (into, arm) = (seen.clone(), clock.clone());
    let first = db.connect_sink("out", None, move |event| {
        into.lock().unwrap().push(event.values()["id"].clone());
        arm.arm();
        Ok(())
    });
    let first = first.expect("connect the code the pass chooses for");
    let disconnected = std::thread::scope(|scope| {
        let disconnecting = scope.spawn(move || {
            handed.recv().expect("the code is replaced").disconnect();
            std::thread::current().id()
        });
        db.run_maintenance_cycle().unwrap();
        // Lets go of the sender, so a disconnect that was never handed its code ends.
        drop(clock.action.lock().unwrap().take());
        disconnecting.join().unwrap()
    });
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned, Some((Ok(()), on)) if *on == disconnected),
        "{returned:?}"
    );
    assert_eq!(rows(&*db, "SELECT id FROM gone"), [[Value::Int64(1)]]);
    assert_eq!(*seen.lock().unwrap(), [Value::Int64(1)]);
    assert_eq!(db.sink_metrics("out").unwrap().queued, 1);
    first.disconnect();
    close(Arc::into_inner(db).expect("the only handle"));
}

/// One cycle of `rotation`: its report's delivered and deferred counts, calls in order and readiness.
type Pass = ((Option<u64>, Option<u64>), Vec<(String, i64)>, Option<bool>);

/// Runs `passes` cycles over callback sinks `sinks`, each sent rows 1 to `rows` of `t`, whose code
/// asks to retry each call `ready` refuses, given the sink, the row and its calls before;
/// `between` runs before each cycle after the first. Answers each cycle, and the store.
fn rotation(
    name: &str,
    (sinks, rows): (&[String], i64),
    ready: fn(&str, i64, usize) -> bool,
    (passes, between): (usize, fn(&Database, usize)),
) -> (Database, Vec<Pass>) {
    let db = open(&folder(name));
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    for sink in sinks {
        run(&db, &format!("CREATE SINK {sink} TYPE callback"));
        run(&db, &format!("CREATE ROUTE r_{sink} EVENT made TO {sink}"));
    }
    insert_rows(&db, 1..rows + 1);
    let calls: Arc<Mutex<Vec<(String, i64)>>> = Arc::default();
    let codes: Vec<SinkConnection> = (sinks.iter())
        .map(|sink| {
            let (name, calls) = (sink.clone(), calls.clone());
            let code = db.connect_sink(sink, None, move |event| {
                let Value::Int64(id) = event.values()["id"] else {
                    panic!("a row id");
                };
                let mut calls = calls.lock().unwrap();
                let before = calls.iter().filter(|c| c.0 == name && c.1 == id).count();
                calls.push((name.clone(), id));
                match ready(&name, id, before) {
                    true => Ok(()),
                    false => Err(contextdb::SinkError::Transient("later".into())),
                }
            });
            code.expect("connect code that retries")
        })
        .collect();
    let mut made = Vec::new();
    for pass in 0..passes {
        if pass > 0 {
            between(&db, pass);
        }
        let before = calls.lock().unwrap().len();
        let report = db.run_maintenance_cycle().unwrap();
        let called = calls.lock().unwrap()[before..].to_vec();
        made.push((
            (report.delivered, report.deferred),
            called,
            report.work_remaining,
        ));
    }
    codes.into_iter().for_each(SinkConnection::disconnect);
    (db, made)
}

/// Saves the rows `ids` of `t`.
fn insert_rows(db: &Database, ids: std::ops::Range<i64>) {
    let values: Vec<String> = ids.map(|id| format!("({id})")).collect();
    run(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
}

/// A failed callback stops only its sink. Recovery retries the failed row before later
/// rows, and the 256-call cap still rotates both within a backlog and across sinks.
#[test]
fn a_capped_pass_leaves_no_retry_and_no_sink_behind_for_good() {
    let out = ["out".to_owned()];
    let ready = |_: &str, id: i64, before: usize| id != 1 || before > 0;
    let (db, made) = rotation("resume-within-sink", (&out, 257), ready, (3, |_, _| {}));
    assert_eq!(made[0].0, (Some(0), Some(1)));
    assert_eq!(made[0].2, Some(false));
    assert_eq!(made[0].1, [("out".to_owned(), 1)], "stop at the failure");
    assert_eq!(made[1].0.0, Some(256));
    let ids: Vec<i64> = made[1].1.iter().map(|(_, id)| *id).collect();
    assert_eq!(
        ids,
        (1..=256).collect::<Vec<_>>(),
        "retry first, then in order"
    );
    assert_eq!(made[2].1, [("out".to_owned(), 257)]);
    assert_eq!(db.sink_metrics("out").unwrap().queued, 0);
    close(db);

    let sinks: Vec<String> = (0..257).map(|at| format!("s{at:03}")).collect();
    let ready = |sink: &str, _: i64, _: usize| sink == "s256";
    let (db, made) = rotation("resume-across-sinks", (&sinks, 1), ready, (2, |_, _| {}));
    assert_eq!((made[0].0.0, made[0].1.len()), (Some(0), 256));
    assert_eq!(made[1].0.0, Some(1));
    let s256 = db.sink_metrics("s256").unwrap();
    assert_eq!((s256.delivered, s256.queued), (1, 0));
    close(db);

    let sinks = ["a", "b", "c"].map(str::to_owned);
    let ready = |_: &str, _: i64, _: usize| true;
    let (db, made) = rotation("resume-each-sink", (&sinks, 100), ready, (2, |_, _| {}));
    assert_eq!(made[0].0.0, Some(256));
    let each = |sink: &str| made[0].1.iter().filter(|c| c.0 == sink).count();
    assert_eq!([each("a"), each("b"), each("c")], [86, 85, 85], "in turn");
    assert_eq!(made[1].0.0, Some(44));
    assert_eq!(
        made[1].1[..3],
        [("b", 86), ("c", 86), ("a", 87)].map(|(sink, id)| (sink.to_owned(), id)),
        "the next pass begins at the sink after the last caller, each where it was left"
    );
    assert_eq!(db.sink_metrics("b").unwrap().delivered, 100);
    close(db);

    let sinks = ["a", "b"].map(str::to_owned);
    let ready = |sink: &str, id: i64, before: usize| (sink, id) != ("a", 1) || before > 0;
    let more = |db: &Database, pass: usize| {
        insert_rows(db, 128 * pass as i64 + 1..128 * (pass as i64 + 1) + 1)
    };
    let (db, made) = rotation("retry-among-new-rows", (&sinks, 128), ready, (3, more));
    assert_eq!(made[0].1.len(), 129, "the other sink drains its backlog");
    assert_eq!(made[0].0, (Some(128), Some(1)));
    assert_eq!(made[1].1.len(), 256);
    assert_eq!(made[1].1[0], ("a".to_owned(), 1), "the retry first");
    assert_eq!(made[2].1.len(), 256);
    assert_eq!(db.sink_metrics("a").unwrap().retried, 1);
    close(db);
}

/// A seek and a DROP SINK of a sink owed a backlog of pending deliveries each remove the whole
/// backlog in one write, under one fixed memory limit however long the backlog is.
#[test]
fn a_seek_or_drop_removes_a_backlog_of_any_length_under_one_memory_limit() {
    let limit = (support::opening::open_floor() + (2 << 20)) as u64;
    for rows in [1_000, 4_000, 16_000] {
        let folder = folder(&format!("backlog-under-one-limit-{rows}"));
        let db = open(&folder);
        db.run_all(&[
            "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
            "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
            "CREATE EVENT TYPE made WHEN INSERT ON t",
            "CREATE SINK out TYPE callback",
            "CREATE ROUTE r_out EVENT made TO out",
        ]);
        pending_backlog(&db, rows, 1000);
        run(&db, "DROP ROUTE r_out");
        close(db);
        assert_eq!(raw::pending_deliveries(&folder).len(), rows);
        type Removal = fn(&Database) -> contextdb::Result<()>;
        let seek: Removal = |db| db.seek_sink("out", None);
        let drop_sink: Removal = |db| db.execute("DROP SINK out", &params! {}).map(drop);
        for (name, removal) in [("seek", seek), ("drop", drop_sink)] {
            let copy = support::folder("backlog-under-one-limit-copy");
            std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
            let db = open_limited(&copy, limit as usize);
            let removed = removal(&db);
            close(db);
            let left = raw::pending_deliveries(&copy).len();
            assert!(
                removed.is_ok() && left == 0,
                "{name} of {rows}: {removed:?}, {left} left"
            );
        }
    }
    // A long backlog makes the seek write several parts before commit. At the disk limit,
    // a refused part must release its pages and make room for the next seek.
    let folder = folder("many-routes");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
    );
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
    );
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK out TYPE callback");
    let tx = db.transaction().unwrap();
    for n in 0..40 {
        tx.execute(
            &format!("CREATE ROUTE r{n:x<62} EVENT made TO out"),
            &params! {},
        )
        .unwrap();
    }
    tx.commit().unwrap();
    pending_backlog(&db, 8000, 8000);
    close(db);
    let oldest = raw::saved_event_ids(&folder)[0];
    let db = open(&folder);
    run(&db, "CREATE TABLE fill (id INT PRIMARY KEY, body TEXT)");
    db.set_disk_limit(data_file(&folder)).unwrap();
    // These page-sized rows spend the space left by the 320,000 pending records
    // just before the inserts themselves would start retiring old events.
    for id in 0..485 {
        let row = params! { "id" => id, "body" => letters(id, 3000) };
        db.execute("INSERT INTO fill VALUES ($id, $body)", &row)
            .unwrap();
    }
    assert!(still_saved(&db, oldest));
    let refused = db.seek_sink("out", None);
    support::assert_disk_refusal(refused);
    assert!(!still_saved(&db, oldest));
    db.seek_sink("out", None).expect("retry after making room");
    close(db);
    assert!(raw::pending_deliveries(&folder).is_empty());
}

/// Make every grant lookup exceed the remaining quota, so the pass leaves all routes pending.
/// The principal is shared. The filter would have to make several copies of its name.
fn pending_backlog(db: &Database, rows: usize, batch: usize) {
    let other = context(2);
    for first in (0..rows).step_by(batch) {
        let values: Vec<_> = (first..first + batch)
            .map(|id| format!("({id}, '{other}')"))
            .collect();
        run(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    }
    let room = if rows == 8000 { 256 } else { 24 };
    let principal = agent(&"x".repeat(room << 19));
    let code = db
        .connect_sink("out", Some(principal), |_| {
            panic!("grant lookup should fail")
        })
        .unwrap();
    db.set_memory_limit(db.memory_used().unwrap() + (room << 20) as u64)
        .unwrap();
    db.run_maintenance_cycle().unwrap();
    code.disconnect();
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
}

/// Refuses the first commit once armed, and arms its clock when it hears that refusal.
#[derive(Default)]
struct RefusesOnce {
    armed: std::sync::atomic::AtomicBool,
    clock: Arc<AfterRefusal>,
}

impl contextdb::DatabasePlugin for RefusesOnce {
    fn before_commit(
        &self,
        _: &contextdb::ChangeSet,
        _: contextdb::CommitSource,
    ) -> contextdb::Result<()> {
        match self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            true => Err(Error::PlanError("refused by the host".into())),
            false => Ok(()),
        }
    }

    fn commit_failed(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource, _: &Error) {
        self.clock
            .refused
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A clock that runs its action at the first reading after a refusal is heard.
#[derive(Default)]
struct AfterRefusal {
    refused: std::sync::atomic::AtomicBool,
    action: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl contextdb::Clock for AfterRefusal {
    fn now(&self) -> std::time::SystemTime {
        if self
            .refused
            .swap(false, std::sync::atomic::Ordering::SeqCst)
            && let Some(action) = self.action.lock().unwrap().take()
        {
            action();
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000)
    }
}

/// A function replaced after its delivery was refused and before the refusal is saved leaves
/// the sink clean: nothing is saved for the old function, and the replacement takes the
/// delivery in the same pass.
#[test]
fn a_function_replaced_while_its_refusal_is_saved_leaves_the_replacement_clean() {
    let folder = folder("function-replaced-during-refusal");
    let plugin = Arc::new(RefusesOnce::default());
    let mut options = support::clock_options(plugin.clock.clone());
    options.plugin = Some(plugin.clone());
    let db = Arc::new(open_with(&folder, options).expect("open"));
    db.run_all(&[
        "CREATE TABLE jobs (id INT PRIMARY KEY)",
        "CREATE TABLE runs (id INT PRIMARY KEY)",
        "CREATE FUNCTION record_run AS 'INSERT INTO runs (id) VALUES ($jobs.id)'",
        "CREATE EVENT TYPE job_made WHEN INSERT ON jobs",
        "CREATE SINK runner FUNCTION record_run",
        "CREATE ROUTE jobs_to_runner EVENT job_made TO runner",
        "INSERT INTO jobs VALUES (1)",
    ]);
    let (handle, replaced) = (Arc::downgrade(&db), Arc::new(Mutex::new(None)));
    let into = replaced.clone();
    *plugin.clock.action.lock().unwrap() = Some(Box::new(move || {
        let db = handle.upgrade().expect("the store is open");
        let sql = "CREATE OR REPLACE FUNCTION record_run AS \
                   'INSERT INTO runs (id) VALUES ($jobs.id + 100)'";
        *into.lock().unwrap() = Some(db.execute(sql, &params! {}).map(drop));
    }));
    plugin
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let report = db.run_maintenance_cycle().unwrap();
    let replaced = replaced.lock().unwrap().take();
    assert!(matches!(replaced, Some(Ok(()))), "{replaced:?}");
    assert_eq!(report.delivered, Some(1));
    assert_eq!(rows(&*db, "SELECT id FROM runs"), [[Value::Int64(101)]]);
    let shown = sink_row(&db, "runner");
    assert_eq!(
        (&shown["waiting"], &shown["last_failure"]),
        (&Value::Int64(0), &Value::Null),
        "the old function's refusal is not saved on the sink"
    );
    close(Arc::into_inner(db).expect("the only handle"));
}
