//! Retention of saved events: the oldest leave first, what a sink is still owed stays, and gaps
//! may be left between those that are kept. Every kept commit ends in a summary. The store counts
//! their bytes: `verify` checks the log against its counts, and an export copies both. How the log
//! gives way at a full disk is in `limits/events/retention.rs`.
use crate::support;
use crate::support::event_retention::*;
use contextdb::{Error, EventId, params};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use support::{Run, rows, run, saved_events, saved_range, still_saved};

#[test]
fn denial_flushes_commit_one_bounded_batch_per_caller() {
    let db = support::workev::open_with(
        &support::folder("bounded-denial-flush"),
        contextdb::DatabaseOpenOptions::default(),
    )
    .unwrap();
    let tx = db.transaction().unwrap();
    for i in 0..65 {
        run(
            &tx,
            &format!("CREATE TABLE t{i} (id INT PRIMARY KEY, cx UUID CONTEXT_ID)"),
        );
    }
    tx.commit().unwrap();
    let scoped = support::in_contexts(&db, &[1]);
    let second = support::named(&scoped, support::agent("other"));
    for i in 0..65 {
        let cx = support::context(2);
        let denied = format!("INSERT INTO t{i} VALUES (1, '{cx}')");
        for _ in 0..2 {
            assert!(matches!(
                support::refusal(&scoped, &denied),
                Error::ContextScopeViolation { .. }
            ));
        }
    }
    let cx = support::context(2);
    assert!(matches!(
        support::refusal(&second, &format!("INSERT INTO t0 VALUES (1, '{cx}')")),
        Error::ContextScopeViolation { .. }
    ));

    // Each step saves a bounded batch for the next caller in line.
    let first = db.step_background_work().unwrap();
    assert_eq!(first.work_remaining, Some(true));
    assert_eq!(support::shown(&db, DENIED_EVENTS).len(), 32);
    for (saved, more) in [(32, true), (64, true), (65, false)] {
        let report = db.step_background_work().unwrap();
        assert_eq!(report.work_remaining, Some(more));
        let events = support::shown(&db, DENIED_EVENTS);
        let host: std::collections::BTreeMap<_, _> = events
            .iter()
            .filter(|row| support::word(row, "principal") == "host")
            .map(|row| (support::word(row, "subject"), support::json(row, "body")))
            .collect();
        assert_eq!(events.len(), saved + 1);
        assert_eq!(host.len(), saved);
        for i in 0..saved {
            assert_eq!(host[&format!("t{i}")]["count"], 2);
        }
        assert!(events.iter().any(|row| {
            support::word(row, "principal") == "agent:other"
                && support::word(row, "subject") == "t0"
                && support::json(row, "body")["count"] == 1
        }));
    }
    drop((second, scoped));
    verify_and_close(db);
}

#[test]
fn age_retention_runs_even_if_a_denial_flush_fails() {
    use std::sync::atomic::AtomicBool;

    let now = Arc::new(AtomicU64::new(100));
    let synced = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(AtomicBool::new(false));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    let disk_synced = synced.clone();
    options.storage = Some(support::storage(move |call| {
        if matches!(call, support::Call::Sync) {
            disk_synced.store(true, SeqCst);
        }
    }));
    let refuse = armed.clone();
    support::at_jobs(&mut options, move |_| {
        let fails = support::runs(&["save_refused_write_counts"]) && refuse.swap(false, SeqCst);
        assert!(!fails, "the denial commit fails");
    });
    let db = support::open_with(&support::folder("denial-after-retention"), options).unwrap();
    db.run_all(&[
        "SET EVENT_RETENTION_AGE '1 second'",
        "CREATE TABLE t (id INT PRIMARY KEY, cx UUID CONTEXT_ID)",
    ]);
    let stale = saved_range(&db).newest;
    let scoped = support::in_contexts(&db, &[1]);
    let cx = support::context(2);
    assert!(matches!(
        support::refusal(&scoped, &format!("INSERT INTO t VALUES (1, '{cx}')")),
        Error::ContextScopeViolation { .. }
    ));
    drop(scoped);
    now.store(110, SeqCst);
    synced.store(false, SeqCst);
    armed.store(true, SeqCst);
    let report = db.finish_background_work().unwrap();
    assert!(report.failure.unwrap().contains("the denial commit fails"));
    assert!(synced.load(SeqCst));
    assert!(!still_saved(&db, stale));
    assert!(support::shown(&db, DENIED_EVENTS).is_empty());
    now.store(170, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(support::shown(&db, DENIED_EVENTS).len(), 1);
    verify_and_close(db);
}

#[test]
fn schedule_failures_leave_the_rest_of_maintenance_runnable_and_reported() {
    for policy in ["fail-and-audit", "catch-up"] {
        let now = Arc::new(AtomicU64::new(100));
        let calls = Arc::new(AtomicU64::new(0));
        let mut options = support::clock_options(Arc::new(support::At(now.clone())));
        let attempts = calls.clone();
        options.schedule("fail", move |_| {
            attempts.fetch_add(1, SeqCst);
            Err(Error::Raised {
                message: "schedule refused".into(),
            })
        });
        let db = support::workev::open_with(
            &support::folder(&format!("isolated-schedule-{policy}")),
            options,
        )
        .unwrap();
        db.run_all(&[
            "SET EVENT_RETENTION_AGE '1 second'",
            "CREATE TABLE old (id INT PRIMARY KEY) RETAIN 1 SECONDS",
            "INSERT INTO old VALUES (1)",
            "CREATE TABLE notes (id INT PRIMARY KEY)",
            "CREATE EVENT TYPE note WHEN INSERT ON notes",
            "CREATE SINK later MAX_WAITING_BYTES 64K",
            "CREATE ROUTE pending_note EVENT note TO later",
            "INSERT INTO notes VALUES (1)",
            "CREATE SCHEDULE z_tick EVERY 10 SECONDS",
        ]);
        let within = if policy == "catch-up" {
            " WITHIN 120 SECONDS"
        } else {
            ""
        };
        run(
            &db,
            &format!(
                "CREATE SCHEDULE a_failure EVERY 10 SECONDS EXECUTE CALLBACK fail \
                 MISSED_TICK_POLICY '{policy}'{within}"
            ),
        );
        support::declare_docs(&db, 2, "INDEXING_THRESHOLD 100000");
        support::insert_doc(&db, 1, "a", Some(vec![1.0, 0.0])).unwrap();
        let oldest = saved_range(&db).oldest;
        now.store(135, SeqCst);

        run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        let report = db.finish_background_work().unwrap();
        let jobs = db.maintenance_jobs().unwrap();
        let failed=jobs.iter().find(|j|matches!(&j.job,contextdb::JobName::Schedule{schedule} if schedule=="a_failure")).unwrap();
        if policy == "fail-and-audit" {
            let message = Error::ScheduleMissedRuns {
                schedule: "a_failure".into(),
                missed_runs: 3,
            }
            .to_string();
            assert_eq!(failed.last_failure.as_ref(), Some(&message));
            assert_eq!(calls.load(SeqCst), 0);
            let events = support::shown(&db, "SHOW EVENTS WHERE type = 'schedule.missed'");
            assert_eq!(events.len(), 1);
            assert_eq!(support::json(&events[0], "body")["missed_runs"], 3);
        } else {
            assert!(
                failed
                    .last_failure
                    .as_ref()
                    .unwrap()
                    .contains("schedule refused")
            );
            assert_eq!(calls.load(SeqCst), 1);
        }
        drop(jobs);
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM old"), 0);
        assert!(!still_saved(&db, oldest));
        assert_eq!(
            rows(&db, "SHOW EVENTS WHERE type = 'schedule.due'").len(),
            1
        );
        assert_eq!(report.vector.maintenance_vectors_done, Some(1));
        assert!(report.compacted_pages.is_some());
        let sinks = support::shown(&db, "SHOW SINKS");
        assert_eq!(sinks[0]["waiting"], contextdb::Value::Int64(1));
        assert_eq!(
            sinks[0]["state"],
            contextdb::Value::from("waiting_for_code")
        );
        db.finish_background_work().unwrap();
        assert_eq!(
            calls.load(SeqCst),
            u64::from(policy == "catch-up"),
            "a retry waits for its time"
        );
        assert_eq!(
            rows(&db, "SHOW EVENTS WHERE type = 'schedule.due'").len(),
            1
        );
        verify_and_close(db);
    }
}

#[test]
fn a_schedule_failure_keeps_progress_in_the_cycle_report() {
    let now = Arc::new(AtomicU64::new(100));
    // The saves the jobs may still make.
    let left = Arc::new(AtomicU64::new(u64::MAX));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    let budget = left.clone();
    support::at_jobs(&mut options, move |saved| {
        if saved {
            budget.fetch_sub(1, SeqCst);
        } else {
            assert!(budget.load(SeqCst) > 0, "the save fails");
        }
    });
    options.schedule("fail", |_| {
        Err(Error::Raised {
            message: "schedule refused".into(),
        })
    });
    let db = support::workev::open_with(&support::folder("schedule-progress-on-failure"), options)
        .unwrap();
    db.run_all(&[
        "CREATE SCHEDULE a_tick EVERY 10 SECONDS",
        "CREATE SCHEDULE z_failure EVERY 10 SECONDS EXECUTE CALLBACK fail MISSED_TICK_POLICY 'fail-and-audit'",
    ]);
    support::declare_docs(&db, 2, "INDEXING_THRESHOLD 100000");
    support::insert_doc(&db, 1, "a", Some(vec![1.0, 0.0])).unwrap();

    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    // One step runs the jobs one after another. Two of the three independent saves are made.
    left.store(2, SeqCst);
    now.store(135, SeqCst);
    let report = db.step_background_work().unwrap();
    assert!(report.failure.unwrap().contains("the save fails"));
    let jobs = db.maintenance_jobs().unwrap();
    let failed =
        |job: &&contextdb::MaintenanceJob| matches!(job.state, contextdb::JobState::Failed(_));
    assert_eq!(jobs.iter().filter(failed).count(), 1, "{jobs:?}");
    drop(jobs);
    let events = || {
        rows(
            &db,
            "SHOW EVENTS WHERE type IN ('schedule.due','schedule.missed')",
        )
        .len() as u64
    };
    assert_eq!(
        events() + report.vector.maintenance_vectors_done.unwrap(),
        2
    );
    assert_eq!(
        report.vector.maintenance_vectors_remaining,
        Some(1 - report.vector.maintenance_vectors_done.unwrap())
    );
    left.store(u64::MAX, SeqCst);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    let next = db.finish_background_work().unwrap();
    assert_eq!(events(), 2);
    assert_eq!(
        next.vector.maintenance_vectors_done.unwrap()
            + report.vector.maintenance_vectors_done.unwrap(),
        1
    );
    assert_eq!(next.work_remaining, Some(false));
    verify_and_close(db);
}

/// A closed store whose seven user commits saved nine events, and where each sits, oldest
/// first: a CREATE TABLE's two, five inserts' one each, and a CREATE INDEX's two.
fn store_with_events(name: &str) -> (PathBuf, Vec<EventId>) {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    for id in 1..=5 {
        support::run(&db, &format!("INSERT INTO t VALUES ({id}, 0)"));
    }
    support::run(&db, "CREATE INDEX tn ON t (n)");
    let saved = support::saved_events(&db);
    support::close(db);
    (folder, saved)
}

/// What `verify` says of a copy of `folder` once `change` has been made to the copy.
fn verified_after(folder: &Path, name: &str, change: impl FnOnce(&Path)) -> contextdb::Result<()> {
    let copy = support::folder(name);
    std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
    change(&copy);
    let db = support::open(&copy);
    let verified = db.verify().map(drop);
    support::close(db);
    verified
}

#[test]
fn verify_checks_the_summaries_and_counts_of_the_saved_events() {
    // A store that never saved an event counts none, and is sound.
    let fresh = support::folder("event-counts-fresh");
    verify_and_close(support::open(&fresh));
    assert_eq!(
        support::raw::saved_event_numbers(&fresh),
        (support::event_id(0, 0), 0)
    );
    let (folder, saved) = store_with_events("event-counts");
    let (oldest, bytes) = support::raw::saved_event_numbers(&folder);
    assert_eq!((saved.len(), oldest), (9, saved[0]));
    assert!(verified_after(&folder, "event-counts-sound", |_| ()).is_ok());
    // The last commit holds the CREATE INDEX event and its summary. Retirement may stop
    // inside the oldest commit or just past the last summary. A pinned earlier event may leave
    // a gap before this summary.
    let summary = saved[8];
    let past = EventId::new(summary.commit(), summary.index() + 1);
    for (name, gone, marks, sound) in [
        ("part-way", &saved[..1], (Some(saved[1]), None), true),
        ("retired", &saved[..], (Some(past), None), true),
        ("gap", &saved[7..8], (None, None), true),
        ("no-summary", &saved[8..9], (None, None), false),
        ("stale-oldest", &saved[..1], (None, None), false),
        ("late-oldest", &[][..], (Some(saved[1]), None), false),
        // The byte count must agree even when every event has been retired.
        ("bill", &[][..], (None, Some(bytes + 1)), false),
        ("empty-bill", &saved[..], (None, Some(bytes + 1)), false),
    ] {
        let verified = verified_after(&folder, &format!("event-counts-{name}"), |at| {
            support::raw::remove_events_and_update_retention_metadata(at, gone, marks)
        });
        assert!(
            matches!(
                (&verified, sound),
                (Ok(()), true) | (Err(Error::StoreCorrupted { .. }), false)
            ),
            "{name}: {verified:?}"
        );
    }
    let record = support::raw::saved_event_records(&folder)
        .remove(&summary)
        .unwrap();
    let damage = verified_after(&folder, "event-final-index", |at| {
        let reserved = EventId::new(summary.commit(), u32::MAX);
        support::raw::insert_saved_event(at, reserved, &record);
        let db = support::open(at);
        assert!(
            matches!(db.execute("SHOW EVENTS", &params! {}), Err(Error::StoreCorrupted { reason, .. }) if reason == contextdb::Damage::EventKey)
        );
        support::close(db);
    });
    assert!(
        matches!(damage, Err(Error::StoreCorrupted { reason, .. }) if reason == contextdb::Damage::EventKey)
    );
}

#[test]
fn an_export_copies_the_saved_events_and_their_counts_and_saves_none_in_its_source() {
    let (folder, saved) = store_with_events("event-counts-export");
    let db = support::open(&folder);
    let shown = support::rows(&db, "SHOW EVENTS LIMIT 100000");
    let checked = db.verify().expect("source is sound");
    let dest = support::folder("event-counts-export-copy").join("copy");
    db.export_snapshot(&dest).expect("export");
    assert_eq!(
        support::saved_events(&db),
        saved,
        "the export saved no event in its source"
    );
    support::close(db);
    let source = support::raw::saved_event_numbers(&folder);
    assert_eq!(support::raw::saved_event_numbers(&dest), source);
    let copy = support::open(&dest);
    assert_eq!(*copy.verify().expect("the copy is sound"), *checked);
    assert_eq!(support::saved_events(&copy), saved);
    assert_eq!(
        support::rows(&copy, "SHOW EVENTS LIMIT 100000"),
        shown,
        "an export copies every event with the same id and detail"
    );
    support::close(copy);
}

#[test]
fn at_the_smallest_memory_a_setting_commits_after_a_200_kib_event() {
    // The smallest memory a writer is promised is what its open holds and the room to commit one
    // setting, whatever size the events saved before it.
    let folder = support::folder("events-smallest-memory-after-a-large-event");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)");
    let sql = format!(
        "CREATE INDEX hn ON h (n) /* {} */",
        support::letters(5, 200 << 10)
    );
    support::run(&db, &sql);
    support::close(db);
    let db = smallest_writer(&folder);
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
    let shown = support::rows(&db, "SHOW STORAGE_COMPACTION");
    let interval = vec![
        support::text("min_interval"),
        contextdb::Value::Int64(2 * 3600 * 1000),
        support::text("declared"),
    ];
    assert!(
        shown.contains(&interval),
        "the setting committed at the smallest memory reads back as declared: {shown:?}"
    );
    // A LIMIT far above the events there are costs the memory of the events read, not of the
    // LIMIT asked; the setting's commit saves its setting event at index 0 and its commit event
    // last, newest first.
    let saved = support::rows(&db, "SHOW EVENTS LIMIT 100000");
    assert_eq!(
        [&saved[0][3], &saved[1][3]],
        [&support::text("commit"), &support::text("setting.set")],
        "newest first: commit summary, then its setting event: {saved:?}"
    );
    assert_eq!(saved[0][0], saved[1][0], "same commit number");
    assert_eq!(
        saved[1][1],
        contextdb::Value::Int64(0),
        "setting event at index 0"
    );
    verify_and_close(db);
}

#[test]
fn sink_limits_account_for_overflow_and_keep_owed_events_past_retention() {
    use support::{int, refusal, sink_row, whole};

    let db = support::open(&support::folder("event-policy-overflow"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE TABLE unrelated (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK bounded MAX_WAITING_BYTES 4K",
        "CREATE SINK other",
        "CREATE ROUTE a EVENT made TO bounded",
        "CREATE ROUTE b EVENT made TO other",
    ]);
    let count = 16;
    for id in 0..count {
        let body = support::letters(id, 500);
        run(&db, &format!("INSERT INTO t VALUES ({id}, '{body}')"));
    }
    let bounded = sink_row(&db, "bounded");
    let waiting = whole(&bounded, "waiting");
    let bytes = whole(&bounded, "waiting_bytes");
    assert!((1..count).contains(&waiting));
    assert!((1..=4096).contains(&bytes));
    assert_eq!(whole(&bounded, "missed_deliveries"), count - waiting);
    assert_eq!(whole(&sink_row(&db, "other"), "waiting"), count);

    run(&db, "SET EVENT_RETENTION_SIZE 4K");
    db.finish_background_work().unwrap();
    assert_eq!(whole(&sink_row(&db, "bounded"), "waiting"), waiting);
    assert!(whole(&sink_row(&db, "other"), "missed_deliveries") > 0);

    let replace = format!(
        "CREATE OR REPLACE SINK bounded MAX_WAITING_BYTES {bytes} OVERFLOW_POLICY 'refuse-writes'"
    );
    run(&db, &replace);
    assert!(matches!(
        refusal(&db, "INSERT INTO t VALUES (99, 'refused')"),
        Error::SinkBacklogFull { sink } if sink == "bounded"
    ));
    assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), count);
    assert_eq!(whole(&sink_row(&db, "bounded"), "waiting_bytes"), bytes);
    run(&db, "INSERT INTO unrelated VALUES (1)");
    verify_and_close(db);
}

#[test]
fn excluded_column_is_fetched_for_a_function_and_invalid_declarations_are_refused() {
    use contextdb::serde_json::json;
    use support::{refusal, shown, text};

    let db = support::open(&support::folder("event-policy-function-fetch"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, secret TEXT NOT IN EVENTS)",
        "CREATE TABLE result (id INTEGER PRIMARY KEY, secret TEXT)",
        "CREATE FUNCTION copy_secret AS 'INSERT INTO result VALUES ($t.id, $t.secret)'",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE EVENT TYPE removed WHEN DELETE ON t",
        "CREATE SINK out FUNCTION copy_secret",
        "CREATE ROUTE r EVENT made TO out",
    ]);
    for (sql, kind) in [
        (
            "CREATE TABLE bad (id INTEGER PRIMARY KEY NOT IN EVENTS)",
            "KeyColumnNotInEvents",
        ),
        (
            "CREATE EVENT TYPE bad_purge WHEN PURGE ON t INCLUDE (secret)",
            "IncludeWithoutRow",
        ),
        (
            "CREATE ROUTE bad_delete EVENT removed TO out",
            "RouteColumnOmitted",
        ),
    ] {
        assert_eq!(refusal(&db, sql).name(), kind, "{sql}");
    }
    run(&db, "INSERT INTO t VALUES (1, 'private')");
    db.finish_background_work().unwrap();
    assert_eq!(rows(&db, "SELECT secret FROM result"), [[text("private")]]);
    let events = shown(
        &db,
        "SHOW EVENTS WHERE type = 'row.insert' AND subject = 't'",
    );
    let [event] = events.as_slice() else {
        panic!("expected one insert event: {events:?}");
    };
    assert_eq!(
        support::json(event, "body"),
        json!({"row": {"id": 1}, "omitted_columns": ["secret"]})
    );
    support::close(db);
}

#[test]
fn age_retention_removes_old_unpinned_events_but_keeps_owed_ones() {
    let (db, now, _) = pinned_log("event-policy-age");
    let pinned = rows(&db, "SHOW EVENTS WHERE type = 'row.insert'");
    assert_eq!(pinned.len(), 1);
    let pinned = support::listed_event_id(&pinned[0]);
    let old = saved_range(&db);
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO t VALUES (2)");
    run(&tx, "INSERT INTO gaps VALUES (0)");
    tx.commit().unwrap();
    let summary = saved_range(&db).newest;
    assert_eq!(summary.index(), 2);
    let held = EventId::new(summary.commit(), 0);
    let gap = EventId::new(summary.commit(), 1);
    // Scan while the gap is live so the cache keeps a separate summary run.
    run(&db, "SET EVENT_RETENTION_AGE '12 hours'");
    assert!(still_saved(&db, gap));
    // A fresh commit before an expired one cannot stop the age scan after a clock rollback.
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    run(&db, "INSERT INTO unpinned VALUES (1)");
    let fresh = saved_range(&db).newest;
    now.store(1_000_000, SeqCst);
    run(&db, "INSERT INTO unpinned VALUES (2)");
    let rolled_back = saved_range(&db).newest;
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    db.finish_background_work().unwrap();
    assert!(!still_saved(&db, old.oldest));
    assert!(still_saved(&db, pinned));
    assert!(!still_saved(&db, old.newest));
    assert!(still_saved(&db, fresh));
    assert!(!still_saved(&db, rolled_back));
    assert!(still_saved(&db, held));
    assert!(!still_saved(&db, gap));
    assert!(still_saved(&db, summary));
    db.verify().unwrap();

    let code = support::connect(&db, "pinned");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    assert_eq!(support::row_ids(&code.events), [1, 2]);
    assert!(!still_saved(&db, held));
    assert!(!still_saved(&db, summary));
    verify_and_close(db);
}

/// However many events are past the age limit, they are all gone when the background work is.
#[test]
fn age_retention_removes_every_old_event_at_once() {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let options = support::clock_options(Arc::new(support::At(now.clone())));
    let db = support::open_with(&support::folder("many-old-events"), options).unwrap();
    run(&db, "SET EVENT_RETENTION_AGE '1 day'");
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK gone");
    run(&db, "CREATE ROUTE r EVENT made TO gone");
    let tx = db.transaction().unwrap();
    for id in 1..=1_000 {
        tx.execute("INSERT INTO t VALUES ($id)", &params! {"id" => id})
            .unwrap();
    }
    tx.commit().unwrap();
    db.run_all(&["DROP ROUTE r", "DROP SINK gone"]); // the events are owed to nobody
    let old = saved_events(&db).len();
    assert!(old > 1_000, "one for each row");
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    run(&db, "INSERT INTO t VALUES (1001)");
    let young = saved_events(&db).split_off(old);
    db.finish_background_work().unwrap();
    assert_eq!(saved_events(&db), young, "all the others are too old");
    verify_and_close(db);
}
