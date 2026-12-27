#[test]
fn sql_sink_upsert_operation_matrix() {
    let db = open(&folder("sql-sink-operation-matrix"));
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY)",
        "CREATE TABLE stock (id INTEGER PRIMARY KEY, label TEXT)",
        "INSERT INTO stock VALUES (1, 'old'), (3, 'old')",
        "CREATE TABLE audit (operation TEXT, id INTEGER, label TEXT)",
        "CREATE FUNCTION inserted AS 'INSERT INTO audit VALUES (''insert'', $stock.id, $stock.label)'",
        "CREATE FUNCTION updated AS 'INSERT INTO audit VALUES (''update'', $stock.id, $stock.label)'",
        "CREATE TRIGGER stock_insert AFTER INSERT ON stock FOR EACH ROW EXECUTE FUNCTION inserted()",
        "CREATE TRIGGER stock_update AFTER UPDATE ON stock FOR EACH ROW EXECUTE FUNCTION updated()",
        "CREATE FUNCTION upsert AS 'INSERT INTO stock VALUES (1, ''changed''), (2, ''new'') \
            ON CONFLICT (id) DO UPDATE SET label = ''changed'''",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK out FUNCTION upsert",
        "CREATE ROUTE to_out EVENT made TO out",
        "INSERT INTO jobs VALUES (1)",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    db.run_all(&[
        "CREATE OR REPLACE FUNCTION upsert AS \
            'INSERT INTO stock VALUES (4, ''new''), (3, ''changed'') \
             ON CONFLICT (id) DO UPDATE SET label = ''changed'''",
        "INSERT INTO jobs VALUES (2)",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    db.run_all(&[
        "CREATE OR REPLACE FUNCTION upsert AS \
            'INSERT INTO stock VALUES (5, ''first''), (5, ''second'') \
             ON CONFLICT (id) DO UPDATE SET label = ''final'''",
        "INSERT INTO jobs VALUES (3)",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));

    assert_eq!(
        rows(
            &db,
            "SELECT operation, id, label FROM audit ORDER BY id, operation"
        ),
        [
            vec![text("update"), Value::Int64(1), text("changed")],
            vec![text("insert"), Value::Int64(2), text("new")],
            vec![text("update"), Value::Int64(3), text("changed")],
            vec![text("insert"), Value::Int64(4), text("new")],
            // Both triggers for the repeated key see the final staged value.
            vec![text("insert"), Value::Int64(5), text("final")],
            vec![text("update"), Value::Int64(5), text("final")],
        ]
    );
    assert_eq!(
        rows(&db, "SELECT label FROM stock WHERE id = 5"),
        [[text("final")]]
    );
}

#[test]
fn sql_backpressure_pauses_a_chain_without_spending_attempts() {
    let db = open(&folder("sql-sink-backpressure"));
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY)",
        "CREATE TABLE ready (id INTEGER PRIMARY KEY)",
        "CREATE TABLE finished (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION prepare_job AS 'INSERT INTO ready VALUES ($jobs.id)'",
        "CREATE FUNCTION finish_job AS 'INSERT INTO finished VALUES ($ready.id)'",
        "CREATE EVENT TYPE submitted WHEN INSERT ON jobs",
        "CREATE EVENT TYPE prepared WHEN INSERT ON ready",
        "CREATE EVENT TYPE completed WHEN INSERT ON finished",
        "CREATE SINK first FUNCTION prepare_job",
        "CREATE SINK second FUNCTION finish_job SUSPEND_AFTER_FAILURES 1",
        "CREATE SINK terminal",
        "CREATE ROUTE to_first EVENT submitted TO first",
        "CREATE ROUTE to_second EVENT prepared TO second",
        "CREATE ROUTE to_terminal EVENT completed TO terminal",
        "INSERT INTO finished VALUES (0)",
    ]);
    let cap = whole(&sink_row(&db, "terminal"), "waiting_bytes");
    run(
        &db,
        &format!(
            "CREATE OR REPLACE SINK terminal MAX_WAITING_BYTES {cap} OVERFLOW_POLICY 'refuse-writes'"
        ),
    );
    run(&db, "INSERT INTO jobs VALUES (1)");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    for _ in 0..2 {
        let report = db.finish_background_work().unwrap();
        assert_eq!(
            (report.delivered, report.deferred_deliveries),
            (Some(0), Some(1))
        );
        assert!(
            matches!(sink_state(&db,"second"),contextdb::JobState::Waits(w) if w==[contextdb::WaitsFor::RoomInSink {sink:"terminal".into()}])
        );
        let blocked = sink_row(&db, "second");
        assert_eq!(blocked["waiting"], Value::Int64(1));
        assert_eq!(blocked["attempts"], Value::Int64(0));
        assert_eq!(blocked["missed_deliveries"], Value::Int64(0));
        assert_eq!(blocked["last_failure"], Value::Null);
        assert_eq!(db.sink_metrics("second").unwrap().retried, Some(0));
        assert_eq!(
            rows(&db, "SELECT id FROM finished ORDER BY id"),
            [[Value::Int64(0)]]
        );
    }

    let terminal = connect(&db, "terminal");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(3));
    assert_eq!(row_ids(&terminal.events), [0, 1]);
    assert_eq!(db.sink_metrics("second").unwrap().retried, Some(0));
    db.verify().unwrap();
}

#[test]
fn sql_function_binds_added_event_exclusions_and_vectors_to_defaults() {
    let db = open(&folder("sql-sink-added-columns"));
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY)",
        "CREATE TABLE copied (id INTEGER PRIMARY KEY, secret TEXT, v VECTOR(2))",
        "CREATE FUNCTION copy_job AS 'SELECT $jobs.id'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK out FUNCTION copy_job",
        "CREATE ROUTE to_out EVENT made TO out",
        "INSERT INTO jobs VALUES (1), (2)",
        "DELETE FROM jobs",
        "DROP ROUTE to_out",
        "ALTER TABLE jobs ADD COLUMN secret TEXT NOT IN EVENTS DEFAULT 'saved default'",
        "ALTER TABLE jobs ADD COLUMN v VECTOR(2) DEFAULT '[1.0, 2.0]'",
        "INSERT INTO jobs VALUES (2, 'current', [3.0, 4.0])",
        "CREATE OR REPLACE FUNCTION copy_job AS 'INSERT INTO copied VALUES ($jobs.id, $jobs.secret, $jobs.v)'",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    let row = |id| {
        vec![
            Value::Int64(id),
            text("saved default"),
            Value::Vector(vec![1.0, 2.0]),
        ]
    };
    assert_eq!(
        rows(&db, "SELECT id, secret, v FROM copied ORDER BY id"),
        [row(1), row(2)]
    );
}

#[test]
fn an_old_purge_event_refuses_to_bind_a_missing_column() {
    let (now, opts) = sink_clock();
    let db = open_with(&folder("sql-sink-old-purge"), opts).unwrap();
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, secret TEXT NOT IN EVENTS)",
        "CREATE TABLE copied (id INTEGER PRIMARY KEY, secret TEXT)",
        "CREATE FUNCTION copy_job AS 'SELECT $jobs.id'",
        "CREATE EVENT TYPE changed WHEN PURGE ON jobs",
        "CREATE SINK out FUNCTION copy_job SUSPEND_AFTER_FAILURES 2",
        "CREATE ROUTE to_out EVENT changed TO out",
        "INSERT INTO jobs VALUES (1, 'erased')",
        "PURGE FROM jobs WHERE id = 1",
        "DROP ROUTE to_out",
        "CREATE OR REPLACE FUNCTION copy_job AS 'INSERT INTO copied VALUES ($jobs.id, $jobs.secret)'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE ROUTE made_to_out EVENT made TO out",
        "INSERT INTO jobs VALUES (1, 'reused')",
    ]);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let blocked = sink_row(&db, "out");
    assert_eq!(blocked["waiting"], Value::Int64(2));
    assert_eq!(blocked["attempts"], Value::Int64(1));
    assert_eq!(blocked["last_failure"], text("function failed"));
    assert_eq!(db.sink_metrics("out").unwrap().retried, Some(0));
    assert_eq!(int(&db, "SELECT COUNT(*) FROM copied"), 0);

    next_poll(&now);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let stopped = sink_row(&db, "out");
    assert_eq!(stopped["state"], text("suspended"));
    assert_eq!(stopped["waiting"], Value::Int64(2));
    let Value::Text(at) = &stopped["blocked_on_event"] else {
        panic!("no blocked event")
    };
    run(&db, &format!("ALTER SINK out SKIP EVENT '{at}'"));
    run(&db, "ALTER SINK out RESUME");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let settled = sink_row(&db, "out");
    assert_eq!(settled["waiting"], Value::Int64(0));
    assert_eq!(settled["missed_deliveries"], Value::Int64(1));
    assert_eq!(db.sink_metrics("out").unwrap().retried, Some(1));
    assert_eq!(
        rows(&db, "SELECT id, secret FROM copied"),
        [[Value::Int64(1), text("reused")]]
    );
}

#[test]
fn a_sql_delivery_uses_the_function_current_at_its_turn() {
    let clock = Arc::new(Hooked::default());
    let db = Arc::new(
        open_with(
            &folder("sql-sink-replaced-after-choice"),
            clock_options(clock.clone()),
        )
        .unwrap(),
    );
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY)",
        "CREATE TABLE runs (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION record_job AS 'INSERT INTO runs VALUES ($jobs.id)'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK out FUNCTION record_job",
        "CREATE ROUTE to_out EVENT made TO out",
        "INSERT INTO jobs VALUES (1)",
    ]);
    let weak = Arc::downgrade(&db);
    *clock.action.lock().unwrap() = Some(Box::new(move || {
        let db = weak.upgrade().unwrap();
        run(
            &*db,
            "CREATE OR REPLACE FUNCTION record_job AS 'INSERT INTO runs VALUES ($jobs.id + 100)'",
        );
    }));
    clock.arm();
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(report.work_remaining, Some(false));
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    assert_eq!(sink_row(&db, "out")["last_failure"], Value::Null);
    assert_eq!(
        rows(db.as_ref(), "SELECT id FROM runs"),
        [[Value::Int64(101)]]
    );
}

#[test]
fn a_sql_delivery_erased_after_selection_does_not_spend_the_call_budget() {
    let clock = Arc::new(Hooked::default());
    let db = Arc::new(
        open_with(
            &folder("sql-sink-gone-after-choice"),
            clock_options(clock.clone()),
        )
        .unwrap(),
    );
    db.run_all(&[
        "CREATE TABLE discarded (id INTEGER PRIMARY KEY)",
        "CREATE TABLE kept (id INTEGER PRIMARY KEY)",
        "CREATE TABLE runs (id INTEGER)",
        "CREATE FUNCTION record_job AS 'INSERT INTO runs VALUES (1)'",
        "CREATE EVENT TYPE discarded_job WHEN INSERT ON discarded",
        "CREATE EVENT TYPE kept_job WHEN INSERT ON kept",
        "CREATE SINK out FUNCTION record_job",
        "CREATE ROUTE discard_route EVENT discarded_job TO out",
        "CREATE ROUTE keep_route EVENT kept_job TO out",
        "INSERT INTO discarded VALUES (1)",
    ]);
    let values = (1..=256)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(", ");
    run(&*db, &format!("INSERT INTO kept VALUES {values}"));
    let weak = Arc::downgrade(&db);
    *clock.action.lock().unwrap() = Some(Box::new(move || {
        let db = weak.upgrade().unwrap();
        run(&*db, "DROP TABLE discarded");
    }));
    clock.arm();
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(256));
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    assert_eq!(sink_row(&db, "out")["attempts"], Value::Int64(0));
    assert_eq!(sink_row(&db, "out")["last_failure"], Value::Null);
    assert_eq!(int(db.as_ref(), "SELECT COUNT(*) FROM runs"), 256);
}

#[test]
fn sql_delivery_rechecks_its_event_after_retention_cleanup() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let now = Arc::new(AtomicU64::new(1_800_000_000));
    let db = open_with(
        &folder("sql-sink-retention-after-choice"),
        clock_options(Arc::new(At(now.clone()))),
    )
    .unwrap();
    db.run_all(&[
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY)",
        "CREATE TABLE runs (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION record_job AS 'INSERT INTO runs VALUES ($jobs.id)'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK out FUNCTION record_job",
        "CREATE ROUTE to_out EVENT made TO out",
        "SET EVENT_RETENTION_AGE '1 day'",
        "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS",
        "INSERT INTO jobs VALUES (1)",
    ]);
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    let report = db.finish_background_work().unwrap();
    // Expiry and delivery are independent. The first save settles the only event.
    let delivered = whole(&sink_row(&db, "out"), "waiting");
    assert_eq!(delivered, 0);
    let written = int(&db, "SELECT COUNT(*) FROM runs");
    assert!((0..=1).contains(&written));
    assert_eq!(report.delivered, Some(written as u64));
    assert_eq!(
        db.sink_metrics("out").unwrap().entries_examined,
        Some(written as u64)
    );
    assert_eq!(report.work_remaining, Some(false));
    let position = sink_row(&db, "out");
    assert_eq!(position["missed_deliveries"], Value::Int64(1 - written));
    assert_eq!(position["attempts"], Value::Int64(0));
    assert_eq!(position["last_failure"], Value::Null);
}
