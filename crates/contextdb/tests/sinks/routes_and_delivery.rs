fn sink_job(db: &Database, name: &str) -> contextdb::MaintenanceJob {
    db.maintenance_jobs()
        .unwrap()
        .iter()
        .find(|job| matches!(&job.job,contextdb::JobName::Sink{sink} if sink == name))
        .unwrap()
        .clone()
}

fn sink_state(db: &Database, name: &str) -> contextdb::JobState {
    sink_job(db, name).state
}

fn sink_clock() -> (
    Arc<std::sync::atomic::AtomicU64>,
    contextdb::DatabaseOpenOptions,
) {
    let now = Arc::new(std::sync::atomic::AtomicU64::new(1_800_000_000));
    (now.clone(), clock_options(Arc::new(At(now))))
}
fn next_poll(now: &std::sync::atomic::AtomicU64) {
    now.fetch_add(60, std::sync::atomic::Ordering::SeqCst);
}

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
    let report = db.finish_background_work().unwrap();
    assert_eq!(
        (report.delivered, report.deferred_deliveries),
        (Some(0), Some(0))
    );
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.entries_examined, metrics.waiting), (Some(0), 0));
    assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(0));
    // The routed table beside it saves its row and delivers it.
    run(&db, "INSERT INTO queued VALUES (1, 'x')");
    assert_eq!(row_events(&db).len(), 1);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&kept), [1]);
}

#[test]
fn alter_sink_seek_sends_a_sink_to_an_event_or_to_the_oldest() {
    let db = open(&folder("sinks-seek-in-sql"));
    declare_out(&db);
    run(&db, "CREATE ROUTE to_out EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1), (2), (3)");
    let sent = connect(&db, "out").events;
    db.finish_background_work().unwrap();
    let second = sent.lock().unwrap()[1].event_id;
    for (to, comes_again) in [(format!("'{second}'"), vec![2, 3]), ("OLDEST".into(), vec![1, 2, 3])] {
        sent.lock().unwrap().clear();
        run(&db, &format!("ALTER SINK out SEEK {to}"));
        db.finish_background_work().unwrap();
        assert_eq!(row_ids(&sent), comes_again, "SEEK {to}");
    }
    close(db);
}

#[test]
fn a_sink_sent_back_waits_once_for_each_of_its_own_routes_of_an_event_not_erased() {
    let db = open(&folder("sinks-seek-counts-routes"));
    declare_out(&db);
    db.run_all(&[
        "CREATE SINK other",
        "CREATE ROUTE a EVENT made TO out",
        "CREATE ROUTE b EVENT made TO out",
        "CREATE ROUTE c EVENT made TO other",
        "INSERT INTO t VALUES (1), (2), (3)",
        "PURGE FROM t WHERE id = 1",
        "ALTER SINK out SEEK OLDEST",
    ]);
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(4));
    db.verify().unwrap();
    close(db);
}

/// A sink is moved at once, not when a transaction commits.
#[test]
fn alter_sink_seek_is_refused_in_a_transaction() {
    let db = open(&folder("sinks-seek-in-a-transaction"));
    declare_out(&db);
    let refused = refusal(&db.transaction().unwrap(), "ALTER SINK out SEEK OLDEST");
    let alone = Error::RequiresStandaloneExecution { statement: "ALTER SINK" };
    assert_eq!(refused.to_string(), alone.to_string());
    close(db);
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
    assert_eq!(unseen["suspend_after_failures"], Value::Null);
    assert_eq!(unseen["overflow_policy"], text("drop-oldest"));
    assert_eq!(unseen["missed_deliveries"], Value::Int64(0));
    assert_reported_metrics(&db.sink_metrics("early").unwrap(), &unseen);
    let early = connect(&db, "early").events;
    let report = db.finish_background_work().unwrap();
    assert_eq!(
        (report.delivered, report.deferred_deliveries),
        (Some(3), Some(3))
    );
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
    assert!(scanned.entries_examined > Some(0));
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
    assert_eq!(db.sink_metrics("early").unwrap().entries_examined, Some(0));
    assert_eq!(sink_row(&db, "early")["waiting"], Value::Int64(2));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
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
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(3));
    assert_eq!(row_ids(&late), [1, 2, 3]);
    // Seeking to the reserved u32::MAX index moves to index 0 of the next commit without
    // corrupting the sink position record.
    db.seek_sink(
        "early",
        Some(event_id(delivered[0].commit().get(), u32::MAX.into())),
    )
    .unwrap();
    assert_eq!(sink_row(&db, "early")["waiting"], Value::Int64(2));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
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
    assert!(scanned > Some(0));
    match db.seek_sink("early", Some(past)) {
        Err(Error::EventNotSaved {
            requested,
            newest: kept,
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
        assert_eq!(sink.metrics.entries_examined, None);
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
    let report = db.finish_background_work().unwrap();
    assert_eq!(
        (report.delivered, report.deferred_deliveries),
        (Some(3), Some(10_000))
    );
    assert_eq!(row_ids(&active), [1, 2, 3]);
    // The pass read none of the paused sink's backlog, and the active sink's own three alone.
    let paused = db.sink_metrics("paused").unwrap();
    assert_eq!(
        (paused.entries_examined, paused.waiting, paused.delivered),
        (Some(0), 10_000, Some(0))
    );
    let sent = db.sink_metrics("active").unwrap();
    assert_eq!(
        (sent.entries_examined, sent.waiting, sent.delivered),
        (Some(3), 0, Some(3))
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
            matches!(refused, Error::ReservedEventType { .. }),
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
    let (now, options) = sink_clock();
    let db = open_with(&folder, options).unwrap();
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
    let refused = db
        .connect_sink("runner", None, |_, _, answer| answer.success())
        .err();
    assert!(
        matches!(refused, Some(Error::SinkIsSqlFunction { .. })),
        "{refused:?}"
    );
    let dropped = refusal(&db, "DROP FUNCTION record_run");
    let reason = "function 'record_run' is used by sink 'runner', so it was not dropped; drop sink 'runner' first";
    assert!(
        matches!(&dropped, Error::DeclarationStillUsed { .. }) && dropped.to_string() == reason,
        "{dropped:?}"
    );
    // The jobs are committed; the runs wait for delivery.
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 0);
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM runs"), [[Value::Int64(1)]]);
    let shown = sink_row(&db, "runner");
    assert_eq!(shown.len(), 19);
    assert_eq!(shown["type"], text("function"));
    assert_eq!(
        db.event_bus_status().unwrap().sinks[0].connected,
        Some(false)
    );
    assert_eq!(shown["connected"], Value::Bool(false));
    assert_eq!(shown["waiting"], Value::Int64(2));
    assert_eq!(shown["attempts"], Value::Int64(1));
    let failed = shown_event_id(&row_events(&db)[1]);
    assert_eq!(shown["blocked_on_event"], text(&failed.to_string()));
    assert_eq!(shown["last_failure"], text("function failed"));
    assert_eq!(db.sink_metrics("runner").unwrap().retried, Some(0));
    assert_reported_metrics(&db.sink_metrics("runner").unwrap(), &shown);
    let offline = ReadSession::open_with_options(&folder, reader_options(None)).unwrap();
    let report = offline.event_bus_status().unwrap();
    assert!(!report.live);
    assert_reported_metrics(&report.sinks[0].metrics, &shown);
    drop((report, offline));
    // A refused delivery is tried again at the next poll.
    next_poll(&now);
    db.finish_background_work().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 1);
    assert_eq!(sink_row(&db, "runner")["attempts"], Value::Int64(2));
    assert_eq!(db.sink_metrics("runner").unwrap().retried, Some(1));
    // The pending events predate the new column and use its default.
    let use_fallback = "CREATE OR REPLACE FUNCTION record_run AS \
         'INSERT INTO runs (id, label) VALUES ($jobs.id, COALESCE($jobs.label, $jobs.fallback))'";
    db.run_all(&[
        "ALTER TABLE jobs ADD COLUMN fallback TEXT DEFAULT 'none'",
        use_fallback,
    ]);
    next_poll(&now);
    let report = db.finish_background_work().unwrap();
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
    assert!(metrics.entries_examined > Some(0));
    assert_eq!(metrics.retried, Some(2));
    // A delivery saved with its effects is never run again.
    close(db);
    let db = open_with(&folder, clock_options(Arc::new(At(now.clone())))).unwrap();
    assert_eq!(db.sink_metrics("runner").unwrap().entries_examined, Some(0));
    db.finish_background_work().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM runs"), 3);
    let label = "x".repeat(2 << 10);
    let omit_label =
        "CREATE OR REPLACE FUNCTION record_run AS 'INSERT INTO runs VALUES ($jobs.id, ''old'')'";
    db.run_all(&[
        omit_label,
        &format!("INSERT INTO jobs (id, label) VALUES (4, '{label}')"),
    ]);
    let body = json(&row_events(&db)[0], "body");
    assert_eq!(body["omitted_columns"][0], "label");
    run(&db, "UPDATE jobs SET label = 'current' WHERE id = 4");
    run(&db, use_fallback);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let latest = rows(&db, "SELECT id, label FROM runs WHERE id = 4");
    assert_eq!(latest, [row(4, "current")]);

    // The first attempt finds the omitted label in the live row, then fails on the duplicate id.
    db.run_all(&[
        "INSERT INTO runs VALUES (5, 'existing')",
        omit_label,
        &format!("INSERT INTO jobs (id, label) VALUES (5, '{label}')"),
        use_fallback,
    ]);
    next_poll(&now);
    let events = row_events(&db);
    assert_eq!(json(&events[0], "body")["omitted_columns"][0], "label");
    let pending = shown_event_id(&events[0]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let shown = sink_row(&db, "runner");
    assert_eq!(shown["attempts"], Value::Int64(1));
    assert_eq!(shown["last_failure"], text("function failed"));
    let metrics = db.sink_metrics("runner").unwrap();
    assert_eq!(metrics.blocked_on_event, Some(pending));
    assert_eq!(metrics.waiting, 1);
    assert_eq!(metrics.missed_deliveries, 0);
    assert_eq!(metrics.delivered, Some(1));
    assert_eq!(metrics.retried, Some(0));

    // The retry cannot bind the omitted label once the source row is gone.
    run(&db, "DELETE FROM jobs WHERE id = 5");
    next_poll(&now);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let metrics = db.sink_metrics("runner").unwrap();
    assert_eq!(metrics.blocked_on_event, None);
    assert_eq!(metrics.waiting, 0);
    assert_eq!(metrics.missed_deliveries, 1);
    assert_eq!(metrics.delivered, Some(1));
    assert_eq!(metrics.retried, Some(1));
    assert_eq!(
        rows(&db, "SELECT id, label FROM runs WHERE id = 5"),
        [row(5, "existing")]
    );
}

#[test]
fn skip_and_resume_advance_a_suspended_sink() {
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
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let blocked = sink_row(&db, "out");
    let Value::Text(event) = &blocked["blocked_on_event"] else {
        panic!("failed delivery must identify its event: {blocked:?}");
    };
    let skip = format!("ALTER SINK out SKIP EVENT '{event}'");
    let err = refusal(&db, &skip.replace("SINK out", "SINK missing"));
    assert!(matches!(err, Error::SinkNotDeclared { .. }));
    assert!(matches!(
        refusal(&db, &format!("{skip} ROUTE wrong")),
        Error::SinkNotAtEvent { .. }
    ));
    let commits = listed(&db, "commit");
    let scanned = db.sink_metrics("out").unwrap().entries_examined;
    assert!(scanned > Some(0));
    run(&db, &format!("{skip} ROUTE to_out"));
    assert_eq!(db.sink_metrics("out").unwrap().entries_examined, scanned);
    assert_eq!(listed(&db, "commit"), commits);
    assert!(matches!(refusal(&db, &skip), Error::SinkNotAtEvent { .. }));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));

    run(&db, "INSERT INTO jobs VALUES (3, NULL)");
    run(&db, "INSERT INTO jobs VALUES (4, 'also good')");
    run(
        &db,
        "CREATE OR REPLACE SINK out FUNCTION record_run SUSPEND_AFTER_FAILURES 1",
    );
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let suspended = sink_row(&db, "out");
    assert_eq!(suspended["state"], text("suspended"));
    assert_eq!(suspended["waiting"], Value::Int64(2));
    let Value::Text(at) = &suspended["blocked_on_event"] else {
        panic!("missing failed event")
    };
    run(&db, &format!("ALTER SINK out SKIP EVENT '{at}'"));
    run(&db, "ALTER SINK out RESUME");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(
        rows(&db, "SELECT id FROM runs ORDER BY id"),
        [[Value::Int64(2)], [Value::Int64(4)]]
    );
    let position = sink_row(&db, "out");
    assert_eq!(position["waiting"], Value::Int64(0));
    assert_eq!(position["waiting_bytes"], Value::Int64(0));
    assert_eq!(position["blocked_on_event"], Value::Null);
    assert_eq!(position["suspend_after_failures"], Value::Int64(1));
    assert_eq!(position["missed_deliveries"], Value::Int64(2));
    assert_eq!(position["last_failure"], text("function failed"));
    db.verify().expect("settled deliveries leave a sound store");
}

#[test]
fn a_sql_sink_follows_its_own_reactions_past_the_trigger_limit() {
    let db = open(&folder("sink-cascade"));
    db.run_all(&[
        "SET CASCADE_DEPTH_LIMIT 2",
        "CREATE TABLE jobs (id INT PRIMARY KEY, n INT NOT NULL)",
        "CREATE FUNCTION advance AS 'UPDATE jobs SET n = n + 1 WHERE id = $jobs.id AND n < 13'",
        "CREATE EVENT TYPE changed WHEN UPDATE ON jobs",
        "CREATE SINK out FUNCTION advance",
        "CREATE ROUTE to_out EVENT changed TO out",
        "INSERT INTO jobs VALUES (1, 0)",
        "UPDATE jobs SET n = 10 WHERE id = 1",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(4));
    assert_eq!(int(&db, "SELECT n FROM jobs"), 13);
    let events = row_events(&db);
    assert_eq!(events.len(), 4);
    for (depth, event) in events.iter().rev().enumerate() {
        assert_eq!(whole(event, "cascade_depth"), depth as i64);
    }
    for pair in events.windows(2) {
        let prior = shown_event_id(&pair[1]).to_string();
        assert_eq!(pair[0]["caused_by"], text(&prior));
    }
    assert_eq!(events[3]["caused_by"], Value::Null);
    let sink = sink_row(&db, "out");
    assert_eq!(sink["last_failure"], Value::Null);
    assert_eq!(sink["missed_deliveries"], Value::Int64(0));
    assert_eq!(sink["waiting"], Value::Int64(0));
    run(&db, "UPDATE jobs SET n = 20 WHERE id = 1");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(int(&db, "SELECT n FROM jobs"), 20);
}

#[test]
fn a_callback_can_write_past_the_trigger_limit_without_leaking_its_cause() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    for (name, full) in [("callback-depth", false), ("callback-depth-full", true)] {
        let folder = folder(name);
        let now = Arc::new(AtomicU64::new(1000));
        let db = open_with(&folder, clock_options(Arc::new(Millis(now.clone())))).unwrap();
        declare_out(&db);
        run(&db, "CREATE ROUTE to_out EVENT made TO out");
        run(&db, "SET CASCADE_DEPTH_LIMIT 1");
        if !full {
            run(&db, "CREATE TABLE spare (id INT PRIMARY KEY)");
        }
        if full {
            run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
            fill_to_limit(&db, &folder);
            // With a page left, no compaction begins beside the callback: the saved place of its
            // pass would take the page the last write needs.
            db.set_disk_limit(data_file(&folder) + 4096).unwrap();
        }
        let parent = Mutex::new(None);
        let checked = Arc::new(Mutex::new(false));
        let checked_in_callback = checked.clone();
        let writer = db.clone();
        let callback_clock = now.clone();
        let _code = db
            .connect_sink("out", None, move |_, event, answer| {
                let json = serde_json::to_value(&event).unwrap();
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
                } else if id == 2 {
                    assert_eq!(event.committed_at_ms, 3456);
                    let cause = event.cause.unwrap();
                    assert_eq!(cause.event_id(), parent.lock().unwrap().unwrap());
                    assert_eq!(cause.depth(), 1);
                    assert_eq!(
                        json["cause"],
                        serde_json::json!({
                            "event_id": cause.event_id().to_string(), "depth": 1,
                        })
                    );
                    let restored: CommitCause =
                        serde_json::from_value(json["cause"].clone()).unwrap();
                    assert_eq!(restored.event_id(), cause.event_id());
                    assert_eq!(restored.depth(), cause.depth());
                    let saved = saved_events(&writer);
                    assert!(saved.contains(&event.event_id));
                    let tx = writer.transaction().unwrap();
                    run(&tx, "INSERT INTO t VALUES (3)");
                    tx.commit().unwrap();
                    run(&writer, "SET CASCADE_DEPTH_LIMIT 4");
                    writer.set_memory_limit(64 * 1024 * 1024u64).unwrap();
                    let limit = writer.disk_limit().unwrap();
                    writer.set_disk_limit(limit).unwrap();
                    if !full {
                        let tx = writer.transaction().unwrap();
                        run(&tx, "CREATE TABLE IF NOT EXISTS spare (id INT PRIMARY KEY)");
                        std::thread::scope(|scope| {
                            scope
                                .spawn(|| run(&writer, "DROP TABLE spare"))
                                .join()
                                .unwrap();
                        });
                        tx.commit().unwrap();
                    }
                    *checked_in_callback.lock().unwrap() = true;
                } else {
                    assert_eq!(id, 3);
                    assert_eq!(event.cause.unwrap().depth(), 2);
                }
                answer.success()
            })
            .unwrap();
        now.store(1234, SeqCst);
        run(&db, "INSERT INTO t VALUES (1)");
        now.store(2345, SeqCst);
        let report = db.finish_background_work().unwrap();
        assert!(*checked.lock().unwrap(), "{report:?}");
        if !full {
            assert_eq!(report.delivered, Some(3));
            run(&db, "INSERT INTO t VALUES (4)");
            assert_eq!(
                row_events(&db)
                    .iter()
                    .map(|r| whole(r, "cascade_depth"))
                    .collect::<Vec<_>>(),
                [0, 2, 1, 0]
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
        .connect_sink("out", None, move |_, event, answer| {
            into.lock().unwrap().push(event.route.clone());
            answer.failure(contextdb::SinkError::OutcomeUncertain("retry".into()))
        })
        .unwrap();
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.deferred_deliveries, Some(1));
    assert_eq!(report.work_remaining, Some(false));
    assert_eq!(*called.lock().unwrap(), ["a"], "z must wait for a");
    uncertain.disconnect();
    called.lock().unwrap().clear();
    let into = called.clone();
    let retrying = db.connect_sink("out", None, move |_, event, answer| {
        into.lock().unwrap().push(event.route.clone());
        if event.route == "a" {
            return answer.success();
        }
        answer.failure(contextdb::SinkError::Transient("later".into()))
    });
    let retrying = retrying.expect("connect code that asks to be tried again");
    let report = db.finish_background_work().unwrap();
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
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    let events = kept.events.lock().unwrap();
    assert!(events.iter().map(|e| e.route.as_str()).eq(["z"]));
    drop(events);
    drop(kept);

    run(&db, "CREATE OR REPLACE SINK out SUSPEND_AFTER_FAILURES 1");
    let _connection = db
        .connect_sink("out", None, |_, _, answer| {
            answer.failure(contextdb::SinkError::Transient("later".into()))
        })
        .unwrap();
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let position = sink_row(&db, "out");
    assert_eq!(position["missed_deliveries"], Value::Int64(0));
    assert_eq!(position["waiting"], Value::Int64(2));
    assert_eq!(position["state"], text("suspended"));
    assert!(matches!(position["blocked_on_event"], Value::Text(_)));
    close(db);
}

#[test]
fn verify_finds_no_damage_in_a_delivery_that_waits_to_be_tried_again() {
    let db = open(&folder("verify-retry"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE SINK out",
        "CREATE ROUTE r EVENT added TO out",
    ]);
    let _connection = db.connect_sink("out", None, |_, _, answer| {
        answer.failure(contextdb::SinkError::Transient("later".into()))
    });
    run(&db, "INSERT INTO t VALUES (1)");
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.deferred_deliveries, Some(1));
    db.verify().expect("a delivery that failed is no damage");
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
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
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
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.memory_refused, Some(true));
    assert!(
        matches!(sink_state(&db,"bodies"),contextdb::JobState::Waits(w) if matches!(&w[..],[contextdb::WaitsFor::Memory{..}]))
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
        matches!(&replaced, Error::RouteFunctionTable { .. }) && replaced.to_string() == reason,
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
            matches!(&refused, Error::DeclarationStillUsed { .. } if refused.to_string().ends_with("drop route 'jobs_to_recorder' first")),
            "{drop}: {refused:?}"
        );
        assert_eq!(saved_events(&db), saved, "{drop} deleted nothing");
    }
    close(db);
    let db = open_audited(&folder, false);
    db.finish_background_work().unwrap();
    assert!(
        matches!(sink_state(&db,"recorder"),contextdb::JobState::Waits(w) if matches!(&w[..],[contextdb::WaitsFor::Code]))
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
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM audit"), [[Value::Int64(1)]]);
    close(db);
}

/// The code of a sink has answered for a plain row when choosing its next event fails: its reader
/// names a principal and the grant table of that row's table is malformed. The answer is saved
/// once the code is away, so code connected again is not called for the plain row.
#[test]
fn an_answer_is_saved_when_choosing_the_next_event_of_its_own_sink_fails() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    let folder = folder("answer-kept-on-its-own-failure");
    let db = open(&folder);
    db.run_all(&[
        "CREATE TABLE bad_grants (id UUID PRIMARY KEY, issuer INTEGER, subject TEXT, acl_id UUID)",
        "CREATE TABLE plain (id INT PRIMARY KEY)",
        "CREATE TABLE secret (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES bad_grants(acl_id))",
        "CREATE EVENT TYPE plain_made WHEN INSERT ON plain",
        "CREATE EVENT TYPE secret_made WHEN INSERT ON secret",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE send_plain EVENT plain_made TO out",
        "CREATE ROUTE send_secret EVENT secret_made TO out",
        "INSERT INTO plain VALUES (1)",
        "INSERT INTO secret VALUES (2, NULL)",
    ]);
    let called = Arc::new(AtomicU64::new(0));
    let calls = called.clone();
    let narrowed = db.connect_sink("out", Some(agent("reader")), move |_, _, answer| {
        calls.fetch_add(1, SeqCst);
        answer.success()
    });
    let narrowed = narrowed.expect("connect code that reads as an agent");
    db.finish_background_work().unwrap();
    assert!(
        matches!(sink_state(&db,"out"), contextdb::JobState::Failed(contextdb::Failure::Other(e)) if matches!(&*e,Error::GrantColumnType{..}))
    );
    assert_eq!(called.load(SeqCst), 1);
    narrowed.disconnect();
    db.finish_background_work().unwrap();
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(1));
    let whole = connect(&db, "out");
    db.finish_background_work().unwrap();
    assert_eq!(row_ids(&whole.events), [2], "row 1 was delivered already");
    drop(whole);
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
    let narrowed = db.connect_sink("second", Some(agent("reader")), |_, _, answer| {
        answer.success()
    });
    let narrowed = narrowed.expect("connect code that reads as an agent");
    db.finish_background_work().unwrap();
    assert!(
        matches!(sink_state(&db,"second"), contextdb::JobState::Failed(contextdb::Failure::Other(e)) if matches!(&*e,Error::GrantColumnType{..}))
    );
    assert_eq!(row_ids(&first.events), [1]);
    assert_eq!(sink_row(&db, "first")["waiting"], Value::Int64(0));
    drop(narrowed);
    let second = connect(&db, "second");
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(row_ids(&first.events), [1], "the first sink is called once");
    assert_eq!(row_ids(&second.events), [1]);
    drop((first, second));
    close(db);

    // A save the disk limit refuses keeps the answer for the retry. The callback runs only once.
    let path = support::folder("answer-kept-on-refused-save");
    let db = open(&path);
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK a TYPE callback MAX_WAITING_BYTES 1M OVERFLOW_POLICY 'refuse-writes'",
        "CREATE FUNCTION noop AS 'SELECT $t.id'",
        "CREATE SINK b FUNCTION noop",
        "CREATE ROUTE to_a EVENT made TO a",
        "CREATE ROUTE to_b EVENT made TO b",
        "INSERT INTO t VALUES (1)",
        "CREATE TABLE fill (id INTEGER PRIMARY KEY)",
    ]);
    let (keep, answers) = mpsc::channel();
    let conn = db
        .connect_sink("a", None, move |_, _, answer| keep.send(answer).unwrap())
        .unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    // The transaction keeps the pages that a save frees.
    let reads = db.transaction().unwrap();
    db.set_disk_limit(data_file(&path)).unwrap();
    fill_until_no_save_fits(&db);
    answers.try_recv().unwrap().success();
    db.finish_background_work().unwrap();
    assert!(
        matches!(sink_state(&db,"a"),contextdb::JobState::Waits(w) if matches!(&w[..],[contextdb::WaitsFor::DiskLimit]))
    );
    assert_eq!(sink_row(&db, "a")["waiting"], Value::Int64(1));
    drop(reads);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert!(
        answers.try_recv().is_err(),
        "callback is not called a second time"
    );
    drop(conn);
    close(db);
}

/// A table dropped while a sink's code runs erases the event the code was handed. The answer
/// then settles nothing, and it is not counted delivered.
#[test]
fn a_call_whose_event_is_erased_while_it_runs_is_not_counted_delivered() {
    let folder = folder("erased-during-call");
    let clock = Arc::new(Acting::default());
    let db = store_with_one_sink(&folder, &clock);
    let (entered, done) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (inside, after) = (entered.clone(), done.clone());
    let code = db.connect_sink("out", None, move |_, _, answer| {
        inside.wait();
        after.wait();
        answer.success()
    });
    let code = code.expect("connect code that waits for the drop");
    std::thread::scope(|scope| {
        let cycle = scope.spawn(|| db.finish_background_work());
        entered.wait();
        run(&*db, "DROP TABLE t");
        done.wait();
        let report = cycle.join().unwrap().unwrap();
        assert_eq!(report.deferred_deliveries, Some(0));
        assert_eq!(report.delivered, Some(0), "no outcome was saved");
    });
    assert_eq!(db.sink_metrics("out").unwrap().delivered, Some(0));
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    drop(code);
    close(Arc::into_inner(db).unwrap());
    assert!(raw::pending_deliveries(&folder).is_empty());
}

/// Compaction requested by a sink never waits for its caller.
#[test]
fn vacuum_inside_a_sink_does_not_wait_for_the_call() {
    let folder = folder("maintenance-inside-sink");
    let db = open(&folder);
    declare_out(&db);
    run(&db, "CREATE ROUTE to_out EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1)");
    let nested = Arc::new(Mutex::new(Vec::new()));
    let into = nested.clone();
    let code = db
        .connect_sink("out", None, move |db, _, answer| {
            into.lock()
                .unwrap()
                .push(shown(&db, "VACUUM")[0]["waits_for"].clone());
            answer.success()
        })
        .unwrap();
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(*nested.lock().unwrap(), [Value::Null]);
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
    db.finish_background_work().unwrap();
    assert_eq!(db.sink_metrics(name).unwrap().waiting, 1);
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
        let cycle = db.finish_background_work();
        let metrics = db.sink_metrics(name);
        drop(db);
        let db = open(&copy);
        let done = int(&db, "SELECT COUNT(*) FROM done");
        let waiting = db.sink_metrics(name).unwrap().waiting;
        close(db);
        match cycle {
            Err(Error::MemoryLimitExceeded { .. }) => {
                assert_eq!((done, waiting), (1, 1), "refused at {limit}");
            }
            Ok(report) if report.memory_refused == Some(true) && report.delivered == Some(0) => {
                assert_eq!((done, waiting), (1, 1), "waiting at {limit}");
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
        Some((Some(1), Some(1))),
        "counted in the report and the sink's counters"
    );
}

include!("sql_delivery.rs");

#[test]
fn a_program_that_writes_knows_that_nothing_was_delivered_yet() {
    let db = open(&folder("sinks-nothing-counted"));
    run(&db, "CREATE SINK quiet");
    let report = db.event_bus_status().unwrap();
    assert_eq!(report.access_denials_dropped, Some(0));
    let metrics = &report.sinks[0].metrics;
    assert_eq!((metrics.delivered, metrics.retried), (Some(0), Some(0)));
    assert_eq!(metrics.memory_refused, Some(false));
}

include!("route_conditions.rs");
