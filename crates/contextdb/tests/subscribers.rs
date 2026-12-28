//! What a subscriber hears of a commit, when, and what it is charged.
mod support;
use contextdb::{CommitEvent, CommitSource, DatabaseOpenOptions, Error, MemoryLimit};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    mpsc::{Receiver, TryRecvError::Empty},
};
use support::*;

#[test]
fn a_refused_commit_leaves_nothing_and_subscribers_hear_only_after_disk_confirms() {
    for outcome in ["commit", "refusal"] {
        let folder = folder(&format!("observers-{outcome}"));
        let subscribers = Arc::new(Mutex::new(Vec::<Receiver<CommitEvent>>::new()));
        let hears_nothing = |subscribers: &Mutex<Vec<Receiver<CommitEvent>>>| {
            for rx in subscribers.lock().unwrap().iter() {
                assert_eq!(rx.try_recv(), Err(Empty));
            }
        };
        let armed = Arc::new(AtomicBool::new(false));
        let (checking, watching) = (armed.clone(), subscribers.clone());
        let mut options = DatabaseOpenOptions::default();
        options.trigger("judge", move |_, _| match outcome {
            "commit" => Ok(()),
            _ => Err(Error::Raised {
                message: "the trigger refuses".into(),
            }),
        });
        options.storage = Some(storage(move |call| {
            if checking.load(SeqCst) && matches!(call, Call::Write(..) | Call::Sync) {
                hears_nothing(&watching);
            }
        }));
        let db = open_with(&folder, options).unwrap();
        run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
        run(&db, "CREATE TRIGGER judge ON notes WHEN INSERT");
        subscribers.lock().unwrap().push(db.subscribe().unwrap());
        let bounded = db.subscribe_with_capacity(1).unwrap();
        subscribers.lock().unwrap().push(bounded);
        let before = watermark(&db);
        let tx = db.transaction().unwrap();
        run(&tx, "INSERT INTO notes VALUES (1), (2)");
        hears_nothing(&subscribers);
        armed.store(true, SeqCst);
        let result = tx.commit();
        armed.store(false, SeqCst);
        if outcome == "refusal" {
            assert!(
                matches!(&result, Err(Error::Raised { message: s }) if s.as_ref() == "the trigger refuses"),
                "{result:?}"
            );
            assert_eq!(watermark(&db), before);
        } else {
            result.unwrap();
            for rx in subscribers.lock().unwrap().iter() {
                let event = rx.try_recv().expect("confirmed commit");
                assert_eq!(event.source, CommitSource::User);
                assert_eq!(event.commit, watermark(&db));
                assert_eq!(event.tables_changed(), ["notes"]);
                assert_eq!(event.row_count, 2);
                assert_eq!(
                    serde_json::to_value(&event).unwrap(),
                    serde_json::json!({
                        "source": "User",
                        "commit": event.commit.get().to_string(),
                        "row_count": 2,
                        "tables_changed": ["notes"],
                    })
                );
            }
        }
        hears_nothing(&subscribers);
        subscribers.lock().unwrap().clear();
        run(&db, "DROP TRIGGER judge");
        let db = reopen(db, &folder);
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM notes"),
            if outcome == "commit" { 2 } else { 0 }
        );
    }
}

/// The save of the limit reads the clock, which panics, or needs a page, and the drive is full.
#[test]
fn a_memory_limit_whose_commit_fails_is_not_in_force_nor_remembered() {
    let folder = folder("memory-limit-commit-fails");
    let clock = Arc::new(Acting::default());
    let mut options = clock_options(clock.clone());
    // A file that has to grow finds the drive full.
    let (full, data) = (Arc::new(AtomicBool::new(false)), folder.join("data"));
    let no_room = full.clone();
    options.storage = Some(failing_storage(move |call| match call {
        Call::Resize(len) if no_room.load(SeqCst) && len > std::fs::metadata(&data)?.len() => {
            Err(std::io::ErrorKind::StorageFull.into())
        }
        _ => Ok(()),
    }));
    let gib = MemoryLimit::from_gib;
    let db = open_with(&folder, options).unwrap();
    db.set_memory_limit(gib(1)).unwrap();
    for limit in [gib(2), MemoryLimit::from_mib(512)] {
        clock.at_next(|| panic!("the clock fails"));
        let set = std::panic::AssertUnwindSafe(|| db.set_memory_limit(limit));
        assert!(std::panic::catch_unwind(set).is_err());
        assert_eq!(db.memory_limit().unwrap(), gib(1));
    }
    run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY)");
    // The transaction keeps the pages that a save frees.
    let reads = db.transaction().unwrap();
    full.store(true, SeqCst);
    fill_until_no_save_fits(&db);
    for limit in [gib(2), MemoryLimit::from_mib(512)] {
        let refused = db.set_memory_limit(limit);
        assert!(
            matches!(refused, Err(Error::DiskFull { .. })),
            "{refused:?}"
        );
        assert_eq!(db.memory_limit().unwrap(), gib(1));
    }
    full.store(false, SeqCst);
    drop(reads);
    close(db);
    assert_eq!(open(&folder).memory_limit().unwrap(), gib(1));
}

#[test]
fn statistics_limits_take_effect_in_commit_order() {
    let db = open(&folder("statistics-commit-order"));
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    for _ in 0..100 {
        let together = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for limit in 1..=2 {
                let set = format!("SET STATEMENT_STATISTICS_LIMIT {limit}");
                let (db, together) = (&db, &together);
                scope.spawn(move || {
                    together.wait();
                    run(db, &set)
                });
            }
        });
        run(&db, "SELECT id FROM t");
        run(&db, "SELECT COUNT(*) FROM t");
        // The one saved last holds.
        let last = &shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 1")[0];
        let saved = json(last, "body")["to"].as_u64();
        let kept = run(&db, "SHOW STATEMENT_STATISTICS").rows().len() as u64;
        assert_eq!(Some(kept), saved);
    }
}

#[test]
fn a_full_subscriber_only_loses_events() {
    let db = open(&folder("observers-heard"));
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let rx = db.subscribe_with_capacity(1).unwrap();
    let every = db.subscribe().unwrap();
    let (tx, insert) = (db.transaction().unwrap(), "INSERT INTO notes VALUES (1)");
    let _ = (run(&tx, insert), refusal(&tx, insert));
    tx.commit().unwrap();
    run(&db, "INSERT INTO notes VALUES (2)");
    let sources: Vec<_> = every.try_iter().map(|event| event.source).collect();
    assert_eq!(sources, [CommitSource::User, CommitSource::AutoCommit]);
    assert_eq!(rx.try_recv().unwrap().row_count, 1, "first event kept");
    assert_eq!(rx.try_recv().unwrap_err(), Empty, "later events dropped");
    // Under memory pressure the write pays for its own notice: the commit stands and is heard.
    let db = open_limited(&folder("observers-summary"), 16 << 20);
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let full = db.subscribe_with_capacity(1).unwrap();
    run(&db, "INSERT INTO notes VALUES (1)");
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO notes VALUES (2)");
    // The commit also stages its own event: a kept number and a record, each staged at 320
    // bytes, the record's key of 9 bytes twice and at most 256 bytes of event.
    let (free, slot) = (limit_bytes(&db) - used(&db), size_of::<CommitEvent>() + 64);
    let event = 2 * 320 + 18 + 256;
    let first = db
        .subscribe_with_capacity((free - 128 - event) / slot)
        .unwrap();
    let left = limit_bytes(&db) - used(&db);
    assert!(
        left < 128 + 143 + event,
        "under one table's summary and the commit's event: {left}"
    );
    tx.commit().expect("a notice never refuses its commit");
    let notice = first.try_recv().expect("the last commit is heard");
    assert_eq!(notice.tables_changed(), ["notes"]);
    assert_eq!(notice.commit, watermark(&db));
    assert!(full.try_recv().unwrap().commit < notice.commit && full.try_recv() == Err(Empty));
    let health = db.subscription_health().unwrap();
    assert_eq!([health.events_sent, health.events_dropped], [2, 1]);
    assert_eq!(health.active_channels, 2);
    let (kept, held) = (notice.clone(), used(&db));
    drop(notice);
    assert_eq!(used(&db), held, "a copy keeps the charge");
    drop(kept);
    assert!(used(&db) < held, "the last copy gives it back");
    // The subscription above holds nearly the whole limit. Reopen so the empty notice has room.
    close(db);
    let db = open_limited(&folder("observers-summary"), 16 << 20);
    let hear = db.subscribe_with_capacity(1).unwrap();
    run(&db, "CREATE TABLE more (id INT PRIMARY KEY)");
    let empty = hear
        .try_recv()
        .map(|e| (e.commit, e.tables_changed().len()));
    assert_eq!(empty, Ok((watermark(&db), 0)), "no row, no table named");
}
#[test]
fn a_commit_summary_is_charged_until_its_last_copy_drops() {
    // A table whose name is the longest a name may be, 63 bytes.
    let name = "n".repeat(63);
    let folder = folder("observers-summary-charged");
    let db = open_limited(&folder, 16 << 20);
    run(
        &db,
        &format!("CREATE TABLE \"{name}\" (id INT PRIMARY KEY)"),
    );
    let hear = db.subscribe_with_capacity(1).unwrap();
    run(&db, &format!("INSERT INTO \"{name}\" VALUES (1)"));
    let notice = hear.try_recv().expect("the commit is heard");
    assert_eq!(notice.tables_changed(), std::slice::from_ref(&name));
    let (kept, held) = (notice.clone(), used(&db));
    drop(notice);
    assert_eq!(used(&db), held, "a copy keeps the charge");
    drop(kept);
    let given = held - used(&db);
    let made = 2 * size_of::<usize>() + size_of::<String>() + name.len();
    assert!(
        given >= made,
        "the last copy gives back the whole charge, {given} bytes, of what was made, {made}"
    );
}

#[test]
fn scoped_commit_wakeups_coalesce_and_report_only_commit_numbers() {
    let db = open(&folder("scoped-commit-wakeups"));
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let scoped = in_contexts(&db, &[1]);
    let wakeups = scoped.subscribe_commit_ids().unwrap();
    run(&db, "INSERT INTO t VALUES (1)");
    let first = watermark(&db);
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(wakeups.try_recv().unwrap(), first);
    assert_eq!(wakeups.try_recv(), Err(Empty));
    run(&db, "INSERT INTO t VALUES (3)");
    assert_eq!(wakeups.try_recv().unwrap(), watermark(&db));
    assert_eq!(wakeups.try_recv(), Err(Empty));
}

#[test]
fn a_declaration_beside_row_writes_is_refused_in_a_transaction_and_in_a_programs_code() {
    fn refused_in_write(on: &impl Run) {
        assert!(matches!(
            refusal(on, "DROP SINK spare"),
            Error::RequiresStandaloneExecution {
                statement: "DROP SINK"
            }
        ));
        assert!(matches!(
            refusal(on, "CREATE TABLE more (id INT PRIMARY KEY)"),
            Error::MixedSchemaAndRowWrite
        ));
    }
    let now = Arc::new(AtomicU64::new(100));
    let mut options = clock_options(Arc::new(At(now.clone())));
    let calls = Arc::new(AtomicU64::new(0));
    let triggered = calls.clone();
    options.trigger("check_write", move |save, _| {
        refused_in_write(save);
        triggered.fetch_add(1, SeqCst);
        Ok(())
    });
    let scheduled = calls.clone();
    options.schedule("tick", move |save| {
        refused_in_write(save);
        scheduled.fetch_add(1, SeqCst);
        Ok(())
    });
    let db = open_with(&folder("ddl-admission"), options).unwrap();
    db.run_all(&[
        "CREATE SINK spare",
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TRIGGER check_write ON t WHEN INSERT",
        "CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK tick",
    ]);
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO t VALUES (1)");
    refused_in_write(&tx);
    tx.commit().unwrap();
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(calls.load(SeqCst), 2);
    now.store(110, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(calls.load(SeqCst), 3);
}
