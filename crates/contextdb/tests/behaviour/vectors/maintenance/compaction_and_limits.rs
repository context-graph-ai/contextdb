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
