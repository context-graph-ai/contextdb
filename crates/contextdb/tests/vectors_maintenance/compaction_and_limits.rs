#[test]
fn deleted_edges_are_reclaimed_by_maintenance_and_compaction_rewrites_only_the_pruned() {
    let folder = support::folder("deleted-edges-reclaimed");
    let sent = Arc::new(AtomicU64::new(0));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let sent = sent.clone();
        move |call| {
            if let support::Call::Write(_, bytes) = call {
                sent.fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
        }
    }));
    let db = support::open_with(&folder, options).expect("open");
    let sql = "CREATE TABLE edges (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(16)) \
               HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST";
    support::run(&db, sql);
    let tx = db.transaction().unwrap();
    for id in 1..=400 {
        let (body, v) = (support::letters(id, 6200), support::vector(id, 16));
        let p = params! { "id" => id, "body" => body, "v" => Value::Vector(v) };
        tx.execute("INSERT INTO edges VALUES ($id, $body, $v)", &p)
            .unwrap();
    }
    tx.commit().unwrap();
    support::seal_all(&db);
    support::run(&db, "SET STORAGE_COMPACTION STOP_RATIO 0");
    support::run(&db, "SET STORAGE_COMPACTION START_RATIO 0.01");
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::run(&db, "DELETE FROM edges WHERE id <= 10");
    let before = support::data_file(&folder);
    let held = db.transaction().unwrap();
    let waiting = db.step_background_work().unwrap().compaction_waiting_on;
    assert_eq!(waiting, Some(WaitsFor::Readers), "a reader holds pages");
    drop(held);
    let start = sent.load(Ordering::SeqCst);
    support::maintenance(&db);
    let idle = db.step_background_work().unwrap();
    let written = sent.load(Ordering::SeqCst);
    assert_eq!(idle.work_remaining, Some(false), "reclaim ran to idle");
    assert_eq!(
        (idle.compaction_waiting_on.clone(), idle.deferred_rows),
        (None, Some(0))
    );
    let length = support::data_file(&folder);
    // The pages the delete freed belong to the newest commit, so this cycle gives back at most
    // the older free pages at the end of the file.
    assert!(length <= before, "reclaim report {idle:?}");
    assert!(
        2 * (written - start) < before,
        "only pruned pages are rewritten"
    );
    db.step_background_work().unwrap();
    assert_eq!(sent.load(Ordering::SeqCst), written, "idle writes nothing");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM edges"), 390);
    db.verify().unwrap();
}

#[test]
fn a_wake_advances_every_needy_partition_once_and_a_stall_skips_none_and_blocks_no_expiry() {
    const WIDE: usize = 512;
    // Room for a step over the 120 vectors of 2 KiB of each small partition (240 KiB), not
    // over the 800 of the large one (1,600 KiB).
    let limit = support::opening::open_floor() + support::limit_commit_bytes() + (640 << 10);
    let at = Arc::new(AtomicU64::new(100));
    let folder = support::folder("wake-all");
    let db = support::open_with(&folder, at_clock(&at)).unwrap();
    support::run(
        &db,
        "CREATE TABLE gone (id INTEGER PRIMARY KEY, due TIMESTAMP EXPIRES) RETAIN 1 SECONDS",
    );
    support::declare_docs(&db, WIDE, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 20");
    // Ten grouped partitions, each given enough new rows to be due again.
    let fill = |db: &Database, from: i64, large: i64| {
        for p in 0..10_i64 {
            let (first, rows) = (p * 1000 + from, if p == 9 { large } else { 40 });
            support::load_docs(db, first..=first + rows - 1, &format!("p{p}"), |n| {
                support::gathered(n, WIDE)
            });
        }
    };
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    fill(&db, 1, 400);
    support::maintenance(&db);
    fill(&db, 501, 200);
    support::cycle(&db); // discover the ten builds
    let before = support::watermark(&db).get();
    let report = support::cycle(&db);
    let commits = support::watermark(&db).get() - before;
    assert!(
        commits == 10 && count(report.remaining_partitions) == 10,
        "a commit for each of ten partitions, none twice"
    );
    support::maintenance(&db);
    // Due once more; the limit below holds a step of each small partition, not of the large.
    fill(&db, 701, 200);
    support::cycle(&db);
    support::close(db);
    let mut options = at_clock(&at);
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit as u64);
    let db = support::open_with(&folder, options).unwrap();
    support::cycle(&db);
    db.execute(
        "INSERT INTO gone VALUES (1, $due)",
        &params! { "due" => Value::Timestamp(101_000) },
    )
    .unwrap();
    at.store(110, Ordering::SeqCst);
    let cycle = db.finish_background_work().unwrap();
    assert!(
        cycle.expired_rows == Some(1),
        "a stalled partition does not hold back expiry"
    );
    // Only the refused partition is stalled; the other due ones are built in the same cycle
    // and not marked.
    assert!(
        count(cycle.vector.stalled_partitions) == 1,
        "only the large partition is stalled: {cycle:?}"
    );
    assert!(
        db.maintenance_jobs().unwrap().iter().any(|job|matches!(job.state,contextdb::JobState::Waits(ref on) if on.iter().any(|w|matches!(w,WaitsFor::Memory{..})))),
        "the cycle ran to its end"
    );
}

/// A sweep begins no sooner than MIN_INTERVAL after the last ended, and none under way is held.
#[test]
fn automatic_compaction_waits_its_interval_after_a_sweep_ends() {
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let db = support::open_with(&support::folder("compact-interval"), at_clock(&clock)).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT NOT NULL) \
         HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST",
        "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS",
    ]);
    let body = support::letters(1, 6000);
    // The first batch is deleted: free pages low in the file with data above them.
    let slack = |at: i64| {
        for first in [at, at + 400] {
            let tx = db.transaction().unwrap();
            for id in first..first + 400 {
                tx.execute(
                    "INSERT INTO t VALUES ($id, $b)",
                    &params! { "id" => id, "b" => body.clone() },
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }
        support::run(
            &db,
            &format!("DELETE FROM t WHERE id >= {at} AND id < {}", at + 400),
        );
        support::run(&db, &format!("INSERT INTO t VALUES ({}, 'x')", -at - 1));
    };
    let moved = || count(db.step_background_work().unwrap().compacted_pages);
    slack(0);
    assert_eq!(moved(), 0, "the first look opens the first window");
    clock.fetch_add(3600, Ordering::SeqCst);
    assert!(moved() > 0, "a pass starts at the window's end");
    // The interval never holds a pass under way: it runs to its end with the clock still.
    let end = |_| db.step_background_work().unwrap().work_remaining == Some(false);
    assert!((0..1000).any(end), "no end of work in 1,000 cycles");
    slack(10_000);
    // The interval is stamped when the pass ends, and new free pages inside it start no pass.
    assert_eq!(moved(), 0, "slack again, but the last sweep ended just now");
    clock.fetch_add(3599, Ordering::SeqCst);
    assert_eq!(moved(), 0, "one second short of the interval from that end");
    // The window's statistic is the fewest free pages any commit of it left: the slack's
    // inserts used every free page before its delete freed more, so the first window to fall
    // due after the end has no surplus.
    clock.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        moved(),
        0,
        "the window that held the slack's commits ends with no surplus"
    );
    // A new window starts from nothing, so space a large removal freed counts as surplus one
    // window later, and the sweep starts at that window's end.
    clock.fetch_add(3599, Ordering::SeqCst);
    assert_eq!(moved(), 0, "one second short of the next window's end");
    clock.fetch_add(1, Ordering::SeqCst);
    assert!(
        moved() > 0,
        "a window with no commit leaves the removal's pages as surplus at its end"
    );
}

#[test]
fn space_no_commit_used_for_an_interval_is_given_back() {
    // A pass starts at a window's end for space no commit of the window used, and
    // one that ends having moved nothing is not started again until a commit frees a page: the
    // store gives back the half it lost with no call, then reads nothing while left alone.
    let at = Arc::new(AtomicU64::new(1_000));
    let options = at_clock(&at);
    let folder = support::folder("interval-surplus");
    let db = support::open_with(&folder, options).unwrap();
    let ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT) \
               HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST";
    support::run(&db, ddl);
    let tx = db.transaction().unwrap();
    for id in 1..=2000 {
        let row = params! { "id" => id, "body" => support::letters(id, 1000) };
        tx.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    // The low half goes, so what is left lies above the free space and must move down.
    support::run(&db, "DELETE FROM t WHERE id <= 1000");
    let full = support::data_file(&folder);
    // One cycle a window later each time: the default MIN_INTERVAL is 60 seconds.
    let window = || {
        at.fetch_add(61, Ordering::SeqCst);
        db.step_background_work().unwrap()
    };
    let (mut moved, mut rested) = (0, false);
    for _ in 0..full / 4096 {
        let report = window();
        // One step a cycle: 256, a page's copy (2), above it two branch levels and t's page (3).
        let step = count(report.compaction_pages_read) + count(report.compaction_pages_written);
        assert!(step <= 256 + 2 + 3, "more than one step: {report:?}");
        moved += count(report.compacted_pages);
        if moved > 0 && count(report.compaction_pages_read) == 0 {
            rested = true;
            break;
        }
    }
    assert!(
        moved > 0 && rested,
        "a pass moved {moved} pages and the tidy-up came to rest"
    );
    assert!(
        support::data_file(&folder) < full,
        "the lost half was given back with no call"
    );
    for _ in 0..3 {
        let report = window();
        let read = (count(report.compaction_pages_read), report.compacted_pages);
        assert_eq!(
            read,
            (0, Some(0)),
            "a store left alone reads nothing: {report:?}"
        );
    }
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 1000);
    db.verify().unwrap();
}

#[test]
fn concurrent_storage_compaction_declarations_keep_each_others_clauses() {
    let folder = support::folder("compaction-concurrent-declarations");
    let db = support::open(&folder);
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for sql in [
            "SET STORAGE_COMPACTION START_RATIO 0.4",
            "SET STORAGE_COMPACTION STOP_RATIO 0.02",
        ] {
            let (db, barrier) = (&db, &barrier);
            scope.spawn(move || {
                barrier.wait();
                support::run(db, sql);
            });
        }
    });
    let live = support::rows(&db, "SHOW STORAGE_COMPACTION");
    for (setting, value) in [("start_ratio", 0.4), ("stop_ratio", 0.02)] {
        assert!(
            live.iter().any(
                |row| row[..2] == [support::text(setting), Value::Float64(value)]
                    && row[2] == support::text("declared")
            ),
            "{setting} must hold its declared {value}; neither declaration may erase the other: {live:?}"
        );
    }
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::rows(&db, "SHOW STORAGE_COMPACTION"),
        live,
        "the live setting equals the persisted one"
    );
}

#[test]
fn refused_vector_step_reports_zero_completed_rows() {
    const DIMENSION: usize = 16;
    let folder = support::folder("vector-step-disk-refusal-count");
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "INDEXING_THRESHOLD 100");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    let tx = db.transaction().expect("begin");
    support::insert_docs(&tx, 1..=200, DIMENSION, |_| String::from("a"));
    tx.commit().expect("commit");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    // Pack the store right up to its disk limit and pin a reader so no page can be reused;
    // the vector build step's commit must then be refused for disk space.
    let limit = support::data_file(&folder);
    db.set_disk_limit(limit).unwrap();
    let reader = support::open_reader(&folder, None);
    let _pinned = reader
        .open_cursor("SELECT id FROM docs", &params! {})
        .unwrap();
    let mut id = 1_i64;
    while db
        .execute(
            "INSERT INTO fill VALUES ($id, $body)",
            &params! { "id" => id, "body" => support::letters(id, 3000) },
        )
        .is_ok()
        || db
            .execute(
                "INSERT INTO fill VALUES ($id, 'x')",
                &params! { "id" => id },
            )
            .is_ok()
    {
        id += 1;
    }
    let (done, remaining) = cycle(&db);
    assert_eq!(
        done, 0,
        "a vector step whose commit was refused for disk space must not report staged rows as completed (done={done}, remaining={remaining})"
    );
    assert!(
        remaining > 0,
        "uncommitted vector work must remain pending (remaining={remaining})"
    );
    assert_eq!(state(&db).1, "disk_limit");
    drop((_pinned, reader));
    support::close(db);
}

#[test]
fn the_compaction_interval_counts_elapsed_time() {
    let clock = Arc::new(support::TwoClocks::default());
    clock.wall.store(7_200_000, Ordering::SeqCst);
    let options = support::clock_options(clock.clone());
    let db = support::open_with(&support::folder("compact-wall-clock"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT) HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST",
        "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS",
    ]);
    let tx = db.transaction().unwrap();
    let body = support::letters(1, 6000);
    for id in 1..=800_i64 {
        tx.execute(
            "INSERT INTO t VALUES ($id, $body)",
            &params! {"id" => id, "body" => body.clone()},
        )
        .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "DELETE FROM t WHERE id <= 400");
    support::run(&db, "INSERT INTO t VALUES (0, 'x')");
    let moved = || db.step_background_work().unwrap().compacted_pages.unwrap();
    assert_eq!(moved(), 0);
    clock.wall.store(14_400_000, Ordering::SeqCst);
    clock.elapsed.store(1_800_000, Ordering::SeqCst);
    assert_eq!(moved(), 0, "only half the interval has passed");
    clock.wall.store(16_199_999, Ordering::SeqCst);
    clock.elapsed.store(3_599_999, Ordering::SeqCst);
    assert_eq!(moved(), 0, "one millisecond short");
    // Set the clock back half an hour, still later than when the wait began.
    clock.wall.store(14_400_001, Ordering::SeqCst);
    clock.elapsed.store(3_600_000, Ordering::SeqCst);
    assert!(moved() > 0, "the window ended");
}
