mod support;
use contextdb::{Error, params};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use support::workev;
use support::*;
use workev::open_with;
#[test]
fn a_schedule_runs_its_callback_on_any_handle() {
    for (kind, (policy, within, missed)) in [
        ("", "", 1),
        ("skip", "", 1),
        ("catch-up", "", 0),
        ("catch-up", " WITHIN 120 SECONDS", 3),
        ("catch-up", " WITHIN 10 SECONDS", 1),
        ("fail-and-audit", "", 0),
        ("refused", "", 1),
        ("drop-other", "", 1),
        ("row-tx", "", 1),
        ("purge", "", 1),
    ]
    .into_iter()
    .enumerate()
    {
        let folder = folder(&format!("schedule-{policy}-{missed}"));
        let now = Arc::new(AtomicU64::new(100));
        let refusing = Arc::new(AtomicBool::new(policy == "refused"));
        let unnamed = || clock_options(Arc::new(At(now.clone())));
        let options = || {
            let (mut options, refusing) = (unnamed(), refusing.clone());
            options.schedule("advance", move |save| {
                save.execute("UPDATE ticks SET calls = calls + 1", &params! {})?;
                if refusing.load(SeqCst) {
                    return Err(Error::PlanError("callback refused".into()));
                }
                Ok(())
            });
            options.schedule("other", |_| {
                Err(Error::PlanError("not this schedule's TX".into()))
            });
            options
        };
        let suffix = match policy {
            "" | "refused" | "drop-other" | "row-tx" | "purge" => String::new(),
            _ => format!(" MISSED_TICK_POLICY '{policy}'{within}"),
        };
        let ddl =
            format!("CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK advance{suffix}");
        let db = open_with(&folder, options()).unwrap();
        run(&db, "CREATE TABLE ticks (id INT PRIMARY KEY, calls INT)");
        run(&db, "INSERT INTO ticks VALUES (1, 0)");
        run(&db, "CREATE TABLE unrelated (id INT PRIMARY KEY)");
        run(&db, "CREATE EVENT TYPE tick WHEN UPDATE ON ticks");
        run(&db, "CREATE SINK audit TYPE callback");
        run(&db, "CREATE ROUTE ticks_to_audit EVENT tick TO audit");
        let narrow = |db: &contextdb::Database| match kind % 3 {
            0 => in_contexts(db, &[]),
            1 => with_labels(db, &[]),
            _ => named(db, agent("a")),
        };
        let narrowed = narrow(&db);
        let denied = refusal(&narrowed, &ddl);
        assert!(matches!(denied, Error::AdminRequired { .. }));
        drop(narrowed);
        run(&db, &ddl);
        // The status lists the schedule, and says its code runs it.
        let status = serde_json::to_value(&*db.event_bus_status().unwrap()).unwrap();
        let listed = &status["schedules"][0];
        assert_eq!(listed["name"], "timer");
        assert_eq!(listed["state"], "running");
        db.finish_background_work().unwrap();
        assert_eq!(
            int(&db, "SELECT calls FROM ticks"),
            0,
            "CREATE SCHEDULE fires nothing"
        );
        now.store(109, SeqCst);
        if policy == "drop-other" {
            run(&db, "CREATE ROUTE timer EVENT tick TO audit");
            run(&db, "DROP ROUTE timer");
        }
        if policy == "purge" {
            run(&db, "INSERT INTO unrelated VALUES (1)");
            run(&db, "PURGE FROM unrelated");
        }
        db.finish_background_work().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), 0);
        let pending = (policy == "row-tx").then(|| {
            let tx = db.transaction().unwrap();
            run(&tx, "INSERT INTO unrelated VALUES (1)");
            tx
        });
        now.store(110, SeqCst);
        let first = db.finish_background_work().unwrap();
        assert_eq!(
            first.failure.is_some(),
            policy == "refused",
            "{policy}: {first:?}"
        );
        if let Some(tx) = pending {
            tx.commit()
                .expect("due tick must preserve row transactions");
            assert_eq!(int(&db, "SELECT id FROM unrelated"), 1);
        }
        let prior = i64::from(policy != "refused");
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior);
        close(db);
        let db = open_with(&folder, options()).unwrap();
        refusing.store(false, SeqCst);
        db.finish_background_work().unwrap();
        // Only the refused run is still due at 110.
        let prior = 1;
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior);
        close(db);
        now.store(145, SeqCst); // Closed across the ticks at 120, 130 and 140.
        let db = open_with(&folder, options()).unwrap();
        let events = connect(&db, "audit").events;
        let delivered = || events.lock().unwrap().len() as i64;
        db.finish_background_work().unwrap();
        assert_eq!(
            rows(&db, "SHOW EVENTS WHERE type = 'schedule.missed'").len(),
            usize::from(policy == "fail-and-audit"),
            "{policy}"
        );
        let calls = int(&db, "SELECT calls FROM ticks");
        assert_eq!(calls, prior + missed, "{policy}");
        assert_eq!(delivered(), prior + missed);
        db.finish_background_work().unwrap();
        assert_eq!(delivered(), prior + missed);
        assert!(
            events
                .lock()
                .unwrap()
                .windows(2)
                .all(|pair| pair[0].event_id < pair[1].event_id),
            "event ids rise, never repeat"
        );
        close(db);
        let db = open_with(&folder, options()).unwrap();
        db.finish_background_work().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior + missed);
        now.store(150, SeqCst);
        db.finish_background_work().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior + missed + 1);
        now.store(160, SeqCst);
        close(db);
        if policy.is_empty() {
            // Reopened at a due tick without the schedule's code: the open is refused by name.
            let refused = open_with(&folder, unnamed()).map(drop);
            assert!(
                matches!(&refused, Err(Error::CallbackMissing { code, .. }) if code == "advance"),
                "{refused:?}"
            );
            // Opened without code, as a tool that does not own the store's code opens it, the
            // schedule is paused and said to be: a cycle the caller runs leaves its due tick
            // pending, and the next open that has the code runs it.
            let calls = int(&open_reader(&folder, None), "SELECT calls FROM ticks");
            let bare = || {
                let mut options = unnamed();
                options.without_code();
                options
            };
            let db = open_with(&folder, bare()).unwrap();
            let status = serde_json::to_value(&*db.event_bus_status().unwrap()).unwrap();
            assert_eq!(status["schedules"][0]["state"], "waiting_for_code");
            db.finish_background_work().unwrap();
            assert_eq!(int(&db, "SELECT calls FROM ticks"), calls, "paused");
            close(db);
            let db = open_with(&folder, options()).unwrap();
            db.finish_background_work().unwrap();
            assert_eq!(
                int(&db, "SELECT calls FROM ticks"),
                calls + 1,
                "the tick the paused open left pending runs once the code is there"
            );
            close(db);
            // Without code, DROP SCHEDULE drops it: then an open without its code is no longer
            // refused.
            let db = open_with(&folder, bare()).unwrap();
            run(&db, "DROP SCHEDULE timer");
            close(db);
            close(open_with(&folder, unnamed()).expect("no schedule is left to need code"));
        }
    }
}

#[test]
fn a_write_goes_through_during_a_schedules_callback() {
    let now = Arc::new(AtomicU64::new(100));
    let mut options = clock_options(Arc::new(At(now.clone())));
    options.callback_wait = Some(std::time::Duration::from_millis(10));
    // The schedule's code writes through a handle made after the open, taken back at the end.
    let writer: Arc<Mutex<Option<contextdb::ScopedDatabase>>> = Default::default();
    let held = writer.clone();
    options.schedule("advance", move |_| {
        let writer = held.lock().unwrap().clone().expect("a handle");
        let write = || writer.execute("INSERT INTO ticks VALUES (1)", &params! {});
        std::thread::scope(|s| s.spawn(write).join().unwrap()).map(|_| ())
    });
    let db = open_with(&folder("schedule-wait"), options).unwrap();
    run(&db, "CREATE TABLE ticks (id INT PRIMARY KEY)");
    run(
        &db,
        "CREATE SCHEDULE timer EVERY '1 seconds' EXECUTE CALLBACK advance",
    );
    *writer.lock().unwrap() = Some(db.scoped_with_constraints(None, None, None));
    now.store(101, SeqCst);
    let result = db.finish_background_work().unwrap();
    writer.lock().unwrap().take();
    assert_eq!(result.failure, None);
    assert_eq!(int(&db, "SELECT id FROM ticks"), 1);
}

#[test]
fn an_event_schedule_saves_one_tick_each_due_time_and_its_routes_deliver_it() {
    let folder = folder("schedule-due-ticks");
    let now = Arc::new(AtomicU64::new(1_000));
    let mut options = clock_options(Arc::new(At(now.clone())));
    // Opened without code: an event schedule needs none, and still runs.
    options.without_code();
    let db = open_with(&folder, options).unwrap();
    db.run_all(&[
        "CREATE SCHEDULE beat EVERY 60 SECONDS",
        "CREATE EVENT TYPE beat_due WHEN SCHEDULE beat",
        "CREATE EVENT TYPE also_due WHEN SCHEDULE beat",
        "CREATE SINK pulse TYPE callback",
        "CREATE ROUTE beat_to_pulse EVENT beat_due TO pulse",
        "CREATE ROUTE also_to_pulse EVENT also_due TO pulse",
        "CREATE TABLE beats (id INT PRIMARY KEY, n INT)",
        "INSERT INTO beats VALUES (1, 0)",
        "CREATE FUNCTION count_beat AS 'UPDATE beats SET n = n + 1'",
        "CREATE SINK counter FUNCTION count_beat",
        "CREATE ROUTE beat_to_counter EVENT beat_due TO counter",
    ]);
    // The type, subject, principal and body of each saved tick.
    let ticks = |db: &contextdb::Database| {
        let saved = rows(db, "SHOW EVENTS WHERE type = 'schedule.due'");
        saved
            .into_iter()
            .map(|row| row[3..].to_vec())
            .collect::<Vec<_>>()
    };
    db.finish_background_work().unwrap();
    assert!(ticks(&db).is_empty(), "not due yet");
    // Three intervals pass: one tick, and the next due time is after now.
    now.store(1_185, SeqCst);
    let saving = db.finish_background_work().unwrap();
    assert_eq!(
        saving.work_remaining,
        Some(false),
        "the counter has consumed the tick"
    );
    db.finish_background_work().unwrap();
    assert_eq!(
        int(&db, "SELECT n FROM beats"),
        1,
        "one tick, one SQL delivery"
    );
    let text = |t: &str| contextdb::Value::Text(t.into());
    let body = contextdb::Value::Json(serde_json::json!({}));
    let saved = vec![
        text("schedule.due"),
        text("beat"),
        text("system"),
        contextdb::Value::Null,
        contextdb::Value::Int64(0),
        body,
    ];
    assert_eq!(ticks(&db), [saved]);
    let status = serde_json::to_value(&*db.event_bus_status().unwrap()).unwrap();
    assert_eq!(status["schedules"][0]["state"], "running");
    // A narrowed reader is not handed a tick; an administrator's sink is, once for each route.
    let narrowed = named(&db, agent("a"));
    let text = |t: &str| contextdb::Value::Text(t.into());
    assert_eq!(
        rows(&db, "SHOW SCHEDULES"),
        [[
            text("beat"),
            text("running"),
            contextdb::Value::Int64(1_240_000),
            contextdb::Value::Null,
            contextdb::Value::Int64(0),
            contextdb::Value::Null
        ]]
    );
    let hidden = refusal(&narrowed, "SHOW SCHEDULES");
    assert!(matches!(hidden, Error::AdminRequired { .. }), "{hidden:?}");
    let hidden = connect(&narrowed, "pulse");
    db.finish_background_work().unwrap();
    assert!(
        hidden.events.lock().unwrap().is_empty(),
        "a narrowed reader is not handed a tick"
    );
    drop(hidden);
    let connected = connect(&db, "pulse");
    db.finish_background_work().unwrap();
    assert!(
        connected.events.lock().unwrap().is_empty(),
        "the hidden tick was passed over"
    );
    db.seek_sink("pulse", None).unwrap();
    db.finish_background_work().unwrap();
    let heard: Vec<_> = connected
        .events
        .lock()
        .unwrap()
        .iter()
        .map(|e| format!("{} {:?}", e.route, e.payload))
        .collect();
    let due = r#"ScheduleDue { schedule: "beat" }"#;
    let expected = [
        format!("also_to_pulse {due}"),
        format!("beat_to_pulse {due}"),
    ];
    assert_eq!(heard, expected);
    // A callback schedule is named by no event type, and a used schedule is not dropped.
    drop((connected, narrowed));
    close(db);
    let runs = Arc::new(AtomicU64::new(0));
    let ran = runs.clone();
    let mut options = clock_options(Arc::new(At(now.clone())));
    options.schedule("advance", move |_| {
        ran.fetch_add(1, SeqCst);
        Ok(())
    });
    let db = open_with(&folder, options).unwrap();
    run(
        &db,
        "CREATE SCHEDULE tx_beat EVERY '1 minute' EXECUTE CALLBACK advance",
    );
    let refused = [
        (
            "CREATE EVENT TYPE tx_due WHEN SCHEDULE tx_beat",
            "schedule 'tx_beat' runs a callback and emits no schedule event",
        ),
        (
            "CREATE EVENT TYPE no_due WHEN SCHEDULE nowhere",
            "schedule 'nowhere' does not exist",
        ),
        (
            "DROP SCHEDULE beat",
            "schedule 'beat' is used by event type 'also_due'; drop or replace the event type first",
        ),
        (
            "CREATE SCHEDULE beat EVERY '1 minute' EXECUTE CALLBACK advance",
            "schedule 'beat' runs a callback and emits no schedule event",
        ),
        (
            "CREATE ROUTE filtered EVENT beat_due TO pulse WHERE kind IN ('a')",
            "route 'filtered' cannot filter a schedule by a row column",
        ),
        (
            "CREATE FUNCTION reads_row AS 'UPDATE beats SET n = $beats.n'",
            "",
        ),
        (
            "CREATE SINK counter FUNCTION reads_row",
            "route 'beat_to_counter' supplies a schedule to function 'reads_row', which reads a \
             row of table 'beats'",
        ),
    ];
    for (sql, reason) in refused {
        if reason.is_empty() {
            run(&db, sql);
            continue;
        }
        let error = refusal(&db, sql);
        assert!(
            matches!(&error, Error::SchemaInvalid { reason: r } if r == reason),
            "{sql}: {error:?}"
        );
    }
    // Either interval form serves both kinds; a schedule that saves ticks runs in whole seconds.
    let declared = now.load(SeqCst);
    db.run_all(&[
        "CREATE SCHEDULE quoted_beat EVERY '2 minutes'",
        "CREATE EVENT TYPE quoted_due WHEN SCHEDULE quoted_beat",
        "CREATE ROUTE quoted_to_pulse EVENT quoted_due TO pulse",
        "CREATE SCHEDULE counted_tx EVERY 30 SECONDS EXECUTE CALLBACK advance",
    ]);
    // Each runs at its own deadline: the counted TX interval calls its code at 30 seconds, and
    // the quoted interval saves its tick at two minutes.
    let quoted = |db: &contextdb::Database| {
        let beat = contextdb::Value::Text("quoted_beat".into());
        ticks(db).iter().filter(|tick| tick[1] == beat).count()
    };
    for (after, calls) in [(29, 0), (30, 1)] {
        now.store(declared + after, SeqCst);
        db.finish_background_work().unwrap();
        assert_eq!(runs.load(SeqCst), calls, "TX code at {after} seconds");
        assert_eq!(quoted(&db), 0, "no tick at {after} seconds");
    }
    for (after, saved) in [(119, 0), (120, 1)] {
        now.store(declared + after, SeqCst);
        db.finish_background_work().unwrap();
        assert_eq!(quoted(&db), saved, "ticks at {after} seconds");
    }
    let error = refusal(&db, "CREATE SCHEDULE half_beat EVERY '1500 milliseconds'");
    let whole = "a schedule without a callback runs in whole seconds: 1500 milliseconds";
    assert!(
        matches!(&error, Error::PlanError(detail) if detail == whole),
        "{error:?}"
    );
    let names: Vec<_> = rows(&db, "SHOW SCHEDULES")
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert!(names.contains(&text("quoted_beat")) && names.contains(&text("counted_tx")));

    let now = Arc::new(AtomicU64::new(100));
    let options = clock_options(Arc::new(At(now.clone())));
    let db = open_with(&support::folder("schedule-expiry-backlog"), options).unwrap();
    db.run_all(&[
        "CREATE SCHEDULE timer EVERY 1 SECONDS",
        "CREATE EVENT TYPE tick WHEN SCHEDULE timer",
        "CREATE SINK bounded MAX_WAITING_BYTES 1 OVERFLOW_POLICY 'refuse-writes'",
        "CREATE ROUTE refused_tick EVENT tick TO bounded",
        "CREATE TABLE blocked (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "INSERT INTO blocked VALUES (1)",
        "CREATE EVENT TYPE blocked_expiry WHEN DELETE ON blocked",
        "CREATE ROUTE refused_expiry EVENT blocked_expiry TO bounded",
        "CREATE TABLE ready (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "INSERT INTO ready VALUES (1)",
        "CREATE EVENT TYPE ready_expiry WHEN DELETE ON ready",
        "CREATE SINK expiry",
        "CREATE ROUTE routed_expiry EVENT ready_expiry TO expiry",
    ]);
    let expiry = connect(&db, "expiry");
    now.store(101, SeqCst);
    assert_eq!(
        db.finish_background_work().unwrap().work_remaining,
        Some(false)
    );
    assert_eq!(db.maintenance_jobs().unwrap().iter().filter(|j|matches!(&j.state, contextdb::JobState::Waits(w) if w.iter().any(|wait| matches!(wait, contextdb::WaitsFor::RoomInSink {sink} if sink=="bounded")))).count(),2);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM blocked"), 1);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM ready"), 0);
    assert!(ticks(&db).is_empty());
    run(&db, "CREATE OR REPLACE SINK bounded");
    db.finish_background_work().unwrap();
    assert_eq!(int(&db, "SELECT COUNT(*) FROM blocked"), 0);
    assert_eq!(expiry.events.lock().unwrap()[0].route, "routed_expiry");
    assert_eq!(ticks(&db).len(), 1);
}
