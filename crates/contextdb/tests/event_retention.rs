//! Retention may leave gaps between saved events. Every kept commit ends in a summary. The store
//! counts their bytes: `verify` checks the log against its counts, and an export copies both. At
//! a full disk limit the oldest events are deleted so writes go on. While a reader that started
//! before the deletion is still open, the pages the deleted events freed cannot be reused; they
//! can once that reader closes.
mod support;

use contextdb::{Database, Error, EventId, params};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use support::{RowDelivery, Run, rows, run, saved_events, saved_range, still_saved};

#[track_caller]
fn verify_and_close(db: Database) {
    db.verify().expect("sound");
    support::close(db);
}

const DENIED_EVENTS: &str = "SHOW EVENTS WHERE type = 'access.denied' LIMIT 1000";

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
fn memory_pressure_defers_a_denial_and_other_callers_still_flush() {
    let db = support::open(&support::folder("denial-memory-pressure"));
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, cx UUID CONTEXT_ID)",
    );
    let scoped = support::in_contexts(&db, &[1]);
    // The principal is charged to the queue once, but saving its summary needs space for
    // the name again. Leave enough memory for a small caller to commit.
    let named = support::named(&scoped, support::agent(&"x".repeat(512 << 10)));
    let cx = support::context(2);
    let denied = format!("INSERT INTO t VALUES (1, '{cx}')");
    for caller in [&named, &named, &scoped] {
        assert!(matches!(
            support::refusal(caller, &denied),
            Error::ContextScopeViolation { .. }
        ));
    }
    drop((named, scoped));
    let room = support::used(&db) + support::limit_work_bytes() + (128 << 10);
    db.set_memory_limit(room as u64).unwrap();
    let report = db.finish_background_work().expect("defer the large caller");
    assert_eq!(report.work_remaining, Some(false));
    assert_eq!(report.deferred_deliveries, Some(0));
    let saved = support::shown(&db, DENIED_EVENTS);
    assert_eq!(saved.len(), 1);
    assert_eq!(support::word(&saved[0], "principal"), "host");
    assert_eq!(support::json(&saved[0], "body")["count"], 1);

    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
    db.finish_background_work().unwrap();
    let saved = support::shown(&db, DENIED_EVENTS);
    assert_eq!(saved.len(), 2);
    assert_eq!(support::word(&saved[0], "principal").len(), (512 << 10) + 6);
    assert_eq!(support::json(&saved[0], "body")["count"], 2);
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

/// A store whose disk limit is its data file's length and whose free pages rows of one page
/// filled until one was refused, so every write must fit in the pages the writes before it
/// freed.
fn full(name: &str) -> (PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::filled(
        &folder,
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO t VALUES (1, 0)",
        ],
    );
    (folder, db)
}

/// A transaction drops an event type, another write then routes it, and the store is then
/// filled until a write is refused at its disk limit. The transaction's commit is refused for
/// the route it would leave dangling and deletes no saved event: every saved event stays, and
/// the route stays on its event type and sink. (Its own snapshot holds the pages a deletion
/// would free, so no write deletes for room while it is open; the case where its writing turn
/// would delete is the log past its cap, in `at_the_cap`.)
#[test]
fn a_transaction_whose_drop_another_write_overtook_is_refused_at_its_disk_limit_and_deletes_nothing()
 {
    let folder = support::folder("full-disk-refused-drop-deletes-nothing");
    let db = support::open(&folder);
    support::declare_out(&db);
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::overtaken_drop(&db, || support::fill_to_limit(&db, &folder));
    support::close(db);
}

#[test]
fn a_write_refused_for_room_leaves_the_oldest_events_it_gave_way_given_way() {
    let (folder, db) = full("events-give-way-for-a-refused-write");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    support::close(db);
    // A statement of rows that cannot fit however many events are deleted runs again after each
    // batch until none is left: every saved event deleted, and the oldest-event mark past them.
    let db = support::open(&folder);
    let rows = (10_000..10_200).map(|id| format!("({id}, '{}')", support::letters(id, 3000)));
    let sql = format!(
        "INSERT INTO fill VALUES {}",
        rows.collect::<Vec<_>>().join(", ")
    );
    support::assert_log_exhausted(&db, support::refusal(&db, &sql));
    support::close(db);
    let (past, bytes) = support::raw::saved_event_numbers(&folder);
    assert_eq!(bytes, 0, "nothing counted");
    // And raising the limit of the full store is taken, and the store grows past it; its events
    // are saved on after the newest.
    let db = support::open(&folder);
    let limit = support::data_file(&folder);
    db.set_disk_limit(limit + (1 << 20)).unwrap();
    let body = params! { "body" => support::letters(1, 300_000) };
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    db.execute("INSERT INTO big VALUES (1, $body)", &body)
        .unwrap();
    assert!(support::data_file(&folder) > limit);
    support::close(db);
    let (again, _) = support::raw::saved_event_numbers(&folder);
    assert!(
        again > past,
        "the next event is saved after those retired: {again:?} {past:?}"
    );
}

#[test]
fn a_write_at_its_disk_limit_meets_a_count_of_event_bytes_below_the_events_as_damage() {
    // 200 updates save some 10 KiB of events, which the store then counts as 10 bytes. Rows
    // written at the disk limit make the oldest events retire, and the first event retired
    // past the count is damage.
    let folder = support::folder("events-understated");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "INSERT INTO t VALUES (1, 0)");
    for n in 1..=200 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    support::close(db);
    support::raw::remove_events_and_update_retention_metadata(&folder, &[], (None, Some(10)));
    let db = support::open(&folder);
    let refused = support::fill_until_refused(&db, "fill", 3000, 1024);
    assert!(
        matches!(&refused, Error::StoreCorrupted { reason, .. } if reason.to_string().contains("event")),
        "{refused:?}"
    );
    support::close(db);
}

#[test]
fn a_disk_limit_raise_over_a_count_of_event_bytes_past_any_sum_is_refused_as_damage() {
    // A raise does not retire the events past their size limit before it commits, so its own
    // commit is the first to add to the count. A count of u64::MAX is damage there, and the
    // refused raise leaves the limit, the saved events and the count as they were.
    let folder = support::folder("events-overstated");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "INSERT INTO t VALUES (1, 0)");
    let limit = 4 * support::data_file(&folder);
    db.set_disk_limit(limit).unwrap();
    support::close(db);
    support::raw::remove_events_and_update_retention_metadata(&folder, &[], (None, Some(u64::MAX)));
    let db = support::open(&folder);
    let state = || (rows(&db, "SHOW DISK_LIMIT"), saved_events(&db));
    let before = state();
    let raised = db.set_disk_limit(2 * limit);
    assert!(
        matches!(&raised, Err(Error::StoreCorrupted { reason, .. }) if reason.to_string().contains("event")),
        "{raised:?}"
    );
    assert_eq!(state(), before, "the limit and saved events stay");
    support::close(db);
    assert_eq!(
        support::raw::saved_event_numbers(&folder).1,
        u64::MAX,
        "the count stays"
    );
}

/// A copy of `base` named `name`, open with its disk limit at the length of its file.
fn open_limited_copy(base: &Path, name: &str) -> Database {
    let folder = support::folder(name);
    std::fs::copy(base.join("data"), folder.join("data")).unwrap();
    let db = support::open(&folder);
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    db
}

/// The row of `fill` numbered `id`, about a page of text.
fn fill_row(id: i64) -> std::collections::HashMap<String, contextdb::Value> {
    params! { "id" => id, "body" => support::letters(id, 3000) }
}

/// Has a transaction of 100 page-sized rows refused at the disk limit.
fn assert_large_transaction_refused(db: &Database) {
    let tx = db.transaction().unwrap();
    for id in -100..0 {
        tx.execute("INSERT INTO fill VALUES ($id, $body)", &fill_row(id))
            .unwrap();
    }
    let refused = tx.commit();
    support::assert_disk_refusal(refused);
}

/// How many saved events are left after 75 writes of four page-sized rows to `db` at its disk
/// limit.
fn kept_after_small_writes(db: Database) -> usize {
    // A write that a page split takes past the room kept is refused once while old events are
    // deleted to make that room, then run again, as its refusal says.
    let write = |n: i64| {
        let tx = db.transaction().unwrap();
        for id in 4 * n..4 * n + 4 {
            tx.execute("INSERT INTO fill VALUES ($id, $body)", &fill_row(id))
                .unwrap();
        }
        tx.commit()
    };
    for n in 0..75 {
        match write(n) {
            Ok(_) => {}
            Err(Error::DiskLimitExceeded { .. }) => {
                write(n).unwrap();
            }
            Err(other) => panic!("write {n}: {other:?}"),
        }
    }
    let kept = saved_events(&db).len();
    verify_and_close(db);
    kept
}

#[test]
fn a_refused_writes_owed_room_is_spent_once_made_and_later_writes_give_way_as_any_would() {
    // After a write is refused at the disk limit, the oldest saved events are deleted until the
    // 100 pages it missed are free. Once they are, later writes delete events only for the few
    // pages each needs. The later writes here take 300 pages, three times those, so by the end a
    // store that had the refusal has used up the room made for it and keeps within 8 events (some
    // 32 pages) of one that did not; still reserving the refused write's 100 pages would delete
    // some 24 more events, two to eight pages.
    let base = support::folder("owed-room-base");
    let db = support::open(&base);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "CREATE INDEX tn ON t (n)");
    // 70 schema changes of a 30,000-letter statement each, saved while the disk had room: each
    // takes eight pages for its two events, its own and its commit's. A clean close gives back the free pages at the end of the file, and each copy's
    // limit is the length it left.
    for i in 0..70 {
        let word = ["DROP INDEX tn", "CREATE INDEX tn ON t (n)"][i % 2];
        let sql = format!("{word} /* {} */", support::letters(i as i64, 30_000));
        support::run(&db, &sql);
    }
    support::close(db);
    let plain = kept_after_small_writes(open_limited_copy(&base, "owed-room-plain"));
    let refused = open_limited_copy(&base, "owed-room-refused");
    assert_large_transaction_refused(&refused);
    let after = kept_after_small_writes(refused);
    assert!(
        after + 8 >= plain,
        "the refused write's room, once made, is owed no more: {after} events are kept after it \
         and {plain} without it"
    );
}

#[test]
fn a_disk_limit_raise_retires_no_saved_event_and_a_lowering_at_a_full_limit_gives_way() {
    for sql_setting in [false, true] {
        setting_at_spent_limit(sql_setting);
    }
}

fn setting_at_spent_limit(sql_setting: bool) {
    // A raise never retires saved events to make its own room: its commit runs under the higher
    // limit, and one that does not fit even so is refused with the events kept. Raises
    // of a byte at a full limit each save events into the pages left, until one finds none; SQL
    // takes whole KiB, still less than a page past the file.
    let (folder, db) = full("events-raise-refused");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    let first = support::saved_range(&db).oldest;
    let mut limit = support::data_file(&folder);
    let refused = (0..2000).find_map(|n| {
        let raised = db.set_disk_limit(limit + 1).err();
        let oldest = support::saved_range(&db).oldest;
        assert_eq!(oldest, first, "raise {n} retired no saved event");
        limit += u64::from(raised.is_none());
        raised.map(|error| (n, error))
    });
    let Some((_, Error::DiskLimitExceeded { help, .. })) = refused else {
        panic!("a byte more gives no page, so the pages run out for a raise: {refused:?}")
    };
    assert_eq!(help, contextdb::DiskHelp::RaiseFurther);
    let sql = format!("SET DISK_LIMIT {}K", limit.div_ceil(1024) + 1);
    // A raise by SQL after the refused raise is refused too.
    support::assert_disk_refusal(db.execute(&sql, &params! {}));
    assert_eq!(
        support::saved_range(&db).oldest,
        first,
        "a refused raise kept every saved event"
    );
    assert_eq!(db.disk_limit().unwrap(), contextdb::DiskLimit::Bytes(limit));
    // A lowering is no raise: refused for room, it deletes the oldest saved events, as any other
    // write does.
    if sql_setting {
        support::run(&db, "SET EVENT_INLINE_LIMIT 8K");
    } else {
        db.set_disk_limit(limit - 1).unwrap();
        assert_eq!(
            db.disk_limit().unwrap(),
            contextdb::DiskLimit::Bytes(limit - 1)
        );
    }
    let oldest = support::saved_range(&db).oldest;
    assert!(
        oldest > first,
        "the setting deleted the oldest: {first:?} {oldest:?}"
    );
    verify_and_close(db);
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
    let db = crate::smallest_writer(&folder);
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

/// Stores whose saved events reach the default 64 MiB retention limit. These run in the
/// release profile: each writes over 64 MiB of events.
mod at_the_cap {
    use super::{support, verify_and_close};
    use contextdb::{Database, DatabaseOpenOptions, DiskLimit};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    const CAP: u64 = 64 << 20;
    /// The `i`th of a run of schema changes of `h`, which alternately drop and create its index,
    /// carrying a comment of `padding` letters, which saving barely shrinks.
    fn schema_statement(i: i64, padding: usize) -> String {
        let word = if i % 2 == 0 {
            "DROP INDEX hn"
        } else {
            "CREATE INDEX hn ON h (n)"
        };
        format!("{word} /* {} */", support::letters(i, padding))
    }
    /// Schema changes of `h` that make one saved event each, of an 8 KiB statement.
    fn schema_changes(on: &impl support::Run, from: i64, count: i64) {
        for i in from..from + count {
            support::run(on, &schema_statement(i, 8192));
        }
    }
    /// Drops `h`'s index with a statement whose own saved event is past the cap: a comment of
    /// 66 MiB.
    fn drop_index_with_oversized_event(db: &Database) {
        support::run(
            db,
            &format!("DROP INDEX hn /* {} */", support::letters(-7, 66 << 20)),
        );
    }
    /// Opens with room for a 66 MiB statement; the open commits nothing.
    fn opened(folder: &Path, mut options: DatabaseOpenOptions) -> Database {
        options.memory_limit = contextdb::MemoryLimit::Bytes(1 << 30);
        support::open_with(folder, options).unwrap()
    }
    fn begun(name: &str) -> (PathBuf, Database) {
        let folder = support::folder(name);
        let db = opened(&folder, DatabaseOpenOptions::default());
        support::run(&db, "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)");
        support::run(&db, "CREATE INDEX hn ON h (n)");
        (folder, db)
    }
    fn exceed_cap(db: &Database) {
        let tx = db.transaction().unwrap();
        for i in 0..2200 {
            support::run(&tx, &schema_statement(i, 32 << 10));
        }
        tx.commit().unwrap();
    }
    /// A store whose saved events are 2,200 records of 32 KiB, about 70 MiB, saved by one
    /// transaction whose own events its commit keeps: some 190 records, more than a batch of 64
    /// (RETIRE_BATCH_KEYS), past the cap. Its disk limit is `limit`; answers where each of its
    /// events sits.
    fn backlog(name: &str, limit: DiskLimit) -> (PathBuf, Vec<contextdb::EventId>) {
        let (folder, db) = begun(name);
        db.set_disk_limit(limit).unwrap();
        exceed_cap(&db);
        support::close(db);
        let saved = support::raw::saved_event_ids(&folder);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes > CAP + 128 * (32 << 10),
            "more than two batches of records past the cap: {bytes}"
        );
        (folder, saved)
    }

    #[test]
    fn a_transaction_whose_drop_another_write_overtook_is_refused_before_any_event_is_deleted() {
        // A transaction drops an event type; another write then routes it. The log is then
        // past the cap, so the transaction's writing turn would delete the oldest events before
        // its commit. The drop is refused first, and every saved event stays.
        let (folder, db) = begun("cap-refused-drop-deletes-nothing");
        support::declare_out(&db);
        support::overtaken_drop(&db, || exceed_cap(&db));
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the log is still past the cap: {bytes}");
    }

    #[test]
    fn at_the_smallest_memory_a_disk_limit_change_ends_a_store_past_the_cap_inside_it() {
        // Once a new DISK_LIMIT is answered, the background work deletes the oldest saved events,
        // in as many batches as it takes, until the events kept fit under the 64 MiB cap. This
        // holds even at the smallest memory a writer is promised.
        let (folder, _) = backlog("cap-smallest-memory-limit", DiskLimit::Bytes(1 << 30));
        let db = crate::smallest_writer(&folder);
        db.set_disk_limit(DiskLimit::Bytes(2 << 30)).unwrap();
        db.finish_background_work().unwrap();
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the raise's commit and the deleting after it end the store inside its cap: {bytes}"
        );
        verify_and_close(support::open(&folder));
    }

    #[test]
    fn a_transaction_at_the_cap_on_an_unlimited_disk_gives_many_batches_way_in_its_own_commit() {
        // Saved events are bounded however large one transaction is: the oldest are deleted inside
        // its commit, as many batches of 64 (RETIRE_BATCH_KEYS) as its own events need, and none
        // of its own.
        let (folder, db) = begun("cap-one-transaction");
        for from in (0..8400).step_by(525) {
            let tx = db.transaction().unwrap();
            schema_changes(&tx, from, 525);
            tx.commit().unwrap();
        }
        let before = support::saved_events(&db);
        let tx = db.transaction().unwrap();
        schema_changes(&tx, 8400, 400);
        tx.commit().unwrap();
        let after = support::saved_events(&db);
        let last = before[before.len() - 1];
        let own = after.iter().filter(|at| **at > last).count();
        assert_eq!(
            own, 401,
            "every schema change saved an event, and the commit its summary"
        );
        let gone = before.iter().filter(|at| **at < after[0]).count();
        assert!(
            gone > 64 && gone < before.len(),
            "more than a batch of the oldest was deleted in the one commit, and none of its own: \
             {gone} of {}",
            before.len()
        );
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the saved events stay inside their cap: {bytes}"
        );
        assert!(
            bytes > CAP - (1 << 20),
            "and delete only what the cap asks: {bytes}"
        );
    }

    #[test]
    fn an_event_past_the_cap_is_kept_by_its_commit_and_gives_way_after_the_next() {
        // An event past the cap is kept through the commit that saved it, which deletes at
        // least as many older events as it saved. After the next commit the background work
        // brings the log back under the cap, and the event past it goes too.
        let (folder, db) = begun("cap-oversized-then-small");
        schema_changes(&db, 0, 200);
        let before = support::saved_events(&db);
        drop_index_with_oversized_event(&db);
        // The oversized commit's events: the schema event past the cap, then its summary.
        let kept = support::saved_events(&db);
        let [.., newest_before, oversized, _] = kept.as_slice() else {
            panic!("the oversized commit's events are kept: {kept:?}")
        };
        assert_eq!(
            before.last(),
            Some(newest_before),
            "the oversized commit saved two events, and both are kept"
        );
        let gone = before.iter().filter(|at| **at < kept[0]).count();
        assert!(gone >= 2, "as many older events are deleted: {gone}");
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the oversized event is kept whole: {bytes}");
        let db = support::open(&folder);
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        db.finish_background_work().unwrap();
        let after = support::saved_range(&db).oldest;
        assert!(
            after > *oversized,
            "the oversized event was deleted: {after:?}"
        );
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes < 1 << 20,
            "only the small commit's events are left: {bytes}"
        );
    }

    #[test]
    fn at_the_smallest_memory_a_setting_commits_after_an_event_past_the_cap() {
        // The smallest memory a writer is promised is what its open holds and the room to
        // commit one setting, however large the events it deletes.
        let (folder, db) = begun("cap-smallest-memory");
        drop_index_with_oversized_event(&db);
        // The oversized event comes before its commit's summary.
        let saved = support::saved_events(&db);
        let own = saved[saved.len() - 2];
        support::close(db);
        let db = crate::smallest_writer(&folder);
        support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
        verify_and_close(db);
        let (oldest, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            oldest > own,
            "the setting deleted the oversized event, {own:?}: the oldest is {oldest:?}"
        );
        assert!(
            bytes < 1 << 20,
            "the setting deleted the oversized event: {bytes}"
        );
    }

    fn recovered_limit_and_log_bytes(folder: &Path) -> (DiskLimit, u64) {
        let db = support::open(folder);
        let limit = db.disk_limit().unwrap();
        verify_and_close(db);
        (limit, support::raw::saved_event_numbers(folder).1)
    }

    fn assert_next_open_drains_log(folder: &Path, after: &str) {
        let db = support::open(folder);
        db.finish_background_work().unwrap();
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(folder);
        assert!(bytes <= CAP, "{after}: next open left {bytes} event bytes");
    }

    #[test]
    fn a_kill_in_a_disk_limit_change_past_the_cap_leaves_the_counts_whole_and_the_next_open_ends_it()
     {
        // A new disk limit, higher or lower, for a store whose events are past their cap by more
        // than a batch: after the answer the background work deletes the old events in batches,
        // each in a commit of its own. A kill at
        // any storage call leaves the old limit with every event, or the new limit with only
        // whole batches deleted; the counts match the events either way, and the work of the
        // next open brings the log inside its cap.
        let test = "at_the_cap::a_kill_in_a_disk_limit_change_past_the_cap_leaves_the_counts_whole_and_the_next_open_ends_it";
        if let Some(role) = support::role() {
            let (storage, calls) =
                support::faulting_before_call(role.number("stop_at"), true, false);
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            let db = opened(&role.folder, options);
            support::say(format!("changing {}", calls.load(Ordering::SeqCst)));
            db.set_disk_limit(DiskLimit::Bytes(role.number("limit")))
                .unwrap();
            support::say("changed 1");
            db.finish_background_work().unwrap();
            support::close(db);
            support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
            return;
        }
        let old = DiskLimit::Bytes(1 << 30);
        let (source, own) = backlog("cap-limit-source", old);
        for limit in [2 << 30, 512 << 20] {
            let (new, role) = (DiskLimit::Bytes(limit), format!("changer limit={limit}"));
            let counted = support::folder("cap-limit-count");
            std::fs::copy(source.join("data"), counted.join("data")).unwrap();
            let (begins, calls, _) = support::learned(test, &role, &counted, Some("changing"));
            // Whether a kill left the new limit saved and the events still past the cap: the
            // deleting after the setting's commit is the part a kill can cut short.
            let mut seen = [false; 3];
            support::for_each_stop(
                test,
                &role,
                begins + 1..=calls,
                source.clone(),
                |k, folder, before| {
                    let at = format!("limit {limit}, killed at storage call {k}");
                    let answered = support::last_number(before, "changed").is_some();
                    let (now, bytes) = recovered_limit_and_log_bytes(folder);
                    let kept = support::raw::saved_event_ids(folder);
                    if now == old {
                        assert!(!answered, "{at}: the change was answered");
                        assert_eq!(kept, own, "{at}: the old limit keeps every event");
                    } else {
                        assert_eq!(now, new, "{at}");
                        let newest = own[own.len() - 1];
                        let saved = kept.iter().filter(|at| **at > newest).count();
                        assert_eq!(saved, 2, "{at}: the change saved its commit's two events");
                        let gone = own.iter().filter(|at| **at < kept[0]).count();
                        assert!(
                            bytes <= CAP || gone % 64 == 0,
                            "{at}: whole batches were deleted, {gone} events"
                        );
                    }
                    seen[usize::from(now == new) + usize::from(now == new && bytes > CAP)] = true;
                    assert_next_open_drains_log(folder, &at);
                },
            );
            assert_eq!(
                seen,
                [true, true, true],
                "limit {limit}: kills land before the change commits, after it with events past \
                 the cap, and after they were deleted"
            );
        }
    }

    #[test]
    fn a_drain_that_fails_after_a_setting_is_told_and_the_next_open_finishes_it() {
        // A setting is answered before the background work deletes old events down to the cap.
        // If a write of that deleting fails, the storage error is told, the setting stays saved,
        // and the work of the next open finishes deleting.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        let (old, raised) = (DiskLimit::Bytes(1 << 30), DiskLimit::Bytes(2 << 30));
        let (folder, _) = backlog("drain-refused", old);
        // Counts, while armed, the syncs and the writes since the last of them, and fails one
        // write: the first after `syncs` syncs and `writes` writes past the last of them.
        let watched = |(syncs, writes): (u64, u64)| {
            let armed = Arc::new(AtomicBool::new(false));
            let seen = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
            let failed = Arc::new(AtomicBool::new(false));
            let (on, counted, cut) = (armed.clone(), seen.clone(), failed.clone());
            let storage = support::failing_storage(move |call| match call {
                _ if !on.load(SeqCst) => Ok(()),
                support::Call::Sync => {
                    counted[0].fetch_add(1, SeqCst);
                    counted[1].store(0, SeqCst);
                    Ok(())
                }
                support::Call::Write(..) => {
                    let after = counted[1].fetch_add(1, SeqCst);
                    match counted[0].load(SeqCst) == syncs
                        && after == writes
                        && !cut.swap(true, SeqCst)
                    {
                        true => Err(std::io::Error::other("the giving way's first write fails")),
                        false => Ok(()),
                    }
                }
                _ => Ok(()),
            });
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            (options, armed, seen, failed)
        };
        // One setting's commit, counted on a copy of the store once a first setting gave its saved
        // events way to their cap: its syncs, and its writes after the last of them.
        let copy = support::folder("drain-refused-count");
        std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
        let (options, armed, seen, _) = watched((u64::MAX, u64::MAX));
        let db = opened(&copy, options);
        support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 777");
        db.finish_background_work().unwrap();
        armed.store(true, SeqCst);
        support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 778");
        armed.store(false, SeqCst);
        let one_commit = (seen[0].load(SeqCst), seen[1].load(SeqCst));
        support::close(db);
        assert!(one_commit.0 > 0, "a commit syncs the data file");

        // The storage error stops the open, so the call that waited for the work tells it.
        let assert_deleting_failed = |db: &Database| {
            let told = db.finish_background_work().map(drop);
            assert!(
                matches!(&told, Err(contextdb::Error::StoreIo { .. })),
                "a storage error in the deleting is told: {told:?}"
            );
        };

        // The raise's commit is one such commit; the write after it is the deleting's first.
        let (options, armed, _, failed) = watched(one_commit);
        let db = opened(&folder, options);
        armed.store(true, SeqCst);
        db.set_disk_limit(raised)
            .expect("the raise is saved, whatever the deleting after it meets");
        assert!(!failed.load(SeqCst), "the raise's own writes went through");
        assert_deleting_failed(&db);
        armed.store(false, SeqCst);
        assert!(
            failed.load(SeqCst),
            "a write after the raise's commit was failed"
        );
        drop(db);
        let (limit, bytes) = recovered_limit_and_log_bytes(&folder);
        assert_eq!(limit, raised, "the raise is saved");
        assert!(bytes > CAP, "the deleting was cut short: {bytes}");
        assert_next_open_drains_log(&folder, "after the failure");

        let (options, armed, _, failed) = watched(one_commit);
        let db = opened(&copy, options);
        armed.store(true, SeqCst);
        support::run(&db, "SET EVENT_RETENTION_SIZE 32M");
        assert_deleting_failed(&db);
        armed.store(false, SeqCst);
        assert!(failed.load(SeqCst), "the deletion after the setting failed");
        drop(db);
        verify_and_close(support::open(&copy));
        assert!(support::raw::saved_event_numbers(&copy).1 > 32 << 20);
        let db = support::open(&copy);
        let setting = support::shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 1");
        assert_eq!(support::json(&setting[0], "body")["to"], 32 << 20);
        db.finish_background_work().unwrap();
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        verify_and_close(db);
        assert!(support::raw::saved_event_numbers(&copy).1 <= 32 << 20);
    }

    /// Tells which thread waits for the commit lock while a trigger's code holds it.
    struct Waiting(std::sync::Mutex<std::sync::mpsc::Sender<std::thread::ThreadId>>);
    impl contextdb::Clock for Waiting {
        fn now(&self) -> std::time::SystemTime {
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000)
        }
        fn monotonic(&self) -> std::time::Duration {
            let _ = self.0.lock().unwrap().send(std::thread::current().id());
            std::time::Duration::ZERO
        }
    }

    /// A write past the cap deletes a batch of older events with itself and the rest after it let
    /// the lock go, up to as many as it added. It never deletes its own events there, nor those
    /// of a commit that another thread made in between.
    #[test]
    fn a_write_that_deletes_old_events_after_its_commit_keeps_its_own_and_those_of_a_later_commit()
    {
        let (tell, waits) = std::sync::mpsc::channel();
        let mut options = support::clock_options(Arc::new(Waiting(tell.into())));
        let meet = Arc::new(std::sync::Barrier::new(2));
        let holds = meet.clone();
        options.trigger("hold", move |_, _| {
            _ = (holds.wait(), holds.wait());
            Ok(())
        });
        use support::Run;
        let db = opened(&support::folder("cap-commit-before-the-deleting"), options);
        db.run_all(&[
            "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)",
            "CREATE INDEX hn ON h (n)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY)",
            "CREATE TABLE held (id INTEGER PRIMARY KEY)",
            "CREATE EVENT TYPE made WHEN INSERT ON t",
            "CREATE SINK out",
            "CREATE ROUTE r EVENT made TO out",
            "CREATE TRIGGER hold ON held WHEN INSERT",
        ]);
        let insert = |ids: std::ops::Range<i64>| {
            let rows: Vec<_> = ids.map(|id| format!("({id})")).collect();
            support::run(&db, &format!("INSERT INTO t VALUES {}", rows.join(", ")));
        };
        let made = || {
            support::rows(
                &db,
                "SHOW EVENTS WHERE type = 'row.insert' AND subject = 't' LIMIT 1000",
            )
            .len()
        };
        insert(0..300);
        // From here the log is past the cap. The oldest events go first, and this large one last.
        drop_index_with_oversized_event(&db);
        let letters = support::letters(-8, 66 << 20);
        let create = format!("CREATE INDEX hn ON h (n) /* {letters} */");
        std::thread::scope(|scope| {
            let wait_of = |thread| while waits.recv().unwrap() != thread {};
            scope.spawn(|| support::run(&db, "INSERT INTO held VALUES (1)"));
            meet.wait();
            let write = scope.spawn(|| insert(1000..1200));
            wait_of(write.thread().id());
            // The lock is given in the order asked for: this one stands before the deleting, for
            // which the write asks once it is saved.
            let other = scope.spawn(|| support::run(&db, &create));
            wait_of(other.thread().id());
            meet.wait();
        });
        assert_eq!(made(), 200, "all older events went, and none of the write");
        let own = support::rows(&db, "SHOW EVENTS WHERE type = 'schema.create' LIMIT 1000");
        assert_eq!(own.len(), 1, "the later commit keeps its event");
        drop(own);
        db.verify().unwrap();
    }
}

fn smallest_writer(folder: &Path) -> Database {
    let limit = support::opening::opening_charge(folder, None) + support::limit_commit_bytes();
    support::open_limited(folder, limit)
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

fn pinned_log(name: &str) -> (Database, Arc<AtomicU64>, Arc<AtomicU64>) {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let (storage, reads) = support::counting_bytes_read();
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    options.storage = Some(storage);
    let db = support::open_with(&support::folder(name), options).unwrap();
    db.run_all(&[
        "SET EVENT_RETENTION_SIZE UNLIMITED",
        "SET EVENT_RETENTION_AGE '1 day'",
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK pinned MAX_WAITING_BYTES 1M",
        "CREATE ROUTE r EVENT made TO pinned",
        "INSERT INTO t VALUES (1)",
        "CREATE TABLE unpinned (id INTEGER PRIMARY KEY)",
        "CREATE TABLE gaps (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE loose WHEN INSERT ON gaps",
        "CREATE SINK unheld",
        "CREATE ROUTE loose_route EVENT loose TO unheld",
    ]);
    (db, now, reads)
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

#[test]
fn writes_skip_pinned_events_between_expirations_and_unrelated_deliveries() {
    let (db, now, reads) = pinned_log("event-policy-prefix");
    // Put a later expiry in front of the long pinned run.
    now.fetch_add(1, SeqCst);
    run(&db, "INSERT INTO unpinned VALUES (-1)");
    now.fetch_sub(1, SeqCst);
    // Each pinned row keeps its commit summary, with an expiring event between them.
    // The uncompressed names take 12 MiB, so with an 8 MiB cache a full scan reads at least 4 MiB.
    let writer = support::named(&db, support::agent(&"x".repeat(96 << 10)));
    for id in 2..=129 {
        let tx = writer.transaction().unwrap();
        run(&tx, &format!("INSERT INTO t VALUES ({id})"));
        run(&tx, &format!("INSERT INTO gaps VALUES ({id})"));
        tx.commit().unwrap();
    }
    drop(writer);
    now.fetch_add(24 * 60 * 60 + 1, SeqCst);
    // Allow one pass when the events expire and another when the size limit changes.
    for (id, setup) in [
        (1, "INSERT INTO unpinned VALUES (0)"),
        (2, "SET EVENT_RETENTION_SIZE 4K"),
    ] {
        run(&db, setup);
        db.finish_background_work().unwrap();
        now.fetch_add(1, SeqCst);
        reads.store(0, SeqCst);
        run(&db, &format!("INSERT INTO unpinned VALUES ({id})"));
        let bytes = reads.load(SeqCst);
        assert!(bytes < 4 << 20, "write after {setup} read {bytes} bytes");
    }
    assert_eq!(db.sink_metrics("pinned").unwrap().waiting, 129);
    let kept = saved_events(&db);
    assert_eq!(kept.len(), 129 * 2 + 1, "pinned pairs and last write");
    run(&db, "CREATE TABLE copied (id INTEGER PRIMARY KEY)");
    let copy = "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($unpinned.id)'";
    run(&db, copy);
    run(&db, "CREATE EVENT TYPE later WHEN INSERT ON unpinned");
    run(&db, "CREATE SINK other FUNCTION copy MAX_WAITING_BYTES 1M");
    run(&db, "CREATE ROUTE second EVENT later TO other");
    run(&db, "INSERT INTO unpinned VALUES (4)");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    reads.store(0, SeqCst);
    run(&db, "CREATE TABLE fresh (id INTEGER PRIMARY KEY)");
    assert!(reads.load(SeqCst) < 4 << 20);
    let last = *kept.last().unwrap();
    db.seek_sink("pinned", Some(last)).unwrap();
    run(&db, "INSERT INTO unpinned VALUES (3)");
    db.finish_background_work().unwrap();
    assert!(saved_range(&db).oldest >= last);
    verify_and_close(db);

    let (db, _, reads) = pinned_log("event-policy-unbounded");
    let writer = support::named(&db, support::agent(&"x".repeat(96 << 10)));
    for id in 10..170 {
        run(&writer, &format!("INSERT INTO unpinned VALUES ({id})"));
    }
    drop(writer);
    db.run_all(&[
        "CREATE TABLE unrelated (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE later WHEN INSERT ON unpinned",
        "CREATE SINK unbounded",
        "CREATE ROUTE to_unbounded EVENT later TO unbounded",
        "INSERT INTO unpinned VALUES (1), (2)",
    ]);
    db.finish_background_work().unwrap();
    let db = Arc::new(db);
    let writer = Arc::downgrade(&db);
    let _connection = db
        .connect_sink("unbounded", None, move |_, event, answer| {
            if event.values()["id"] == contextdb::Value::Int64(2) {
                // The previous delivery is saved, and maintenance has yet to scan for age.
                let db = writer.upgrade().unwrap();
                reads.store(0, SeqCst);
                run(&*db, "INSERT INTO unrelated VALUES (1)");
                let bytes = reads.load(SeqCst);
                assert!(bytes < 4 << 20, "write after delivery read {bytes} bytes");
            }
            answer.success()
        })
        .unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    verify_and_close(Arc::into_inner(db).unwrap());
}
