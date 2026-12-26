/// What one cycle reports: the vectors it sealed and the vectors still unindexed.
fn cycle(db: &Database) -> (u64, u64) {
    vecmaint::done_left(&support::cycle(db))
}

/// A storage door that counts each write and sync of the store in `writes`.
fn counting_writes(writes: &Arc<AtomicU64>) -> contextdb::WrapStorage {
    let writes = writes.clone();
    support::storage(move |call| {
        if matches!(call, support::Call::Write(..) | support::Call::Sync) {
            writes.fetch_add(1, Ordering::SeqCst);
        }
    })
}

/// Options whose clock reads the second held in `at`.
fn at_clock(at: &Arc<AtomicU64>) -> DatabaseOpenOptions {
    support::clock_options(Arc::new(support::At(at.clone())))
}

#[test]
fn sealing_advances_only_when_asked_and_in_bounded_cycles() {
    const DIMENSION: usize = 8;
    let folder = support::folder("sealing-in-cycles");
    let db = support::open(&folder);
    // The column declares a size it never reaches, so no partition here is ever grouped.
    support::declare_docs(
        &db,
        DIMENSION,
        "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000000000",
    );
    // 4,196 vectors fit in the pending blocks of two partitions.
    let tx = db.transaction().expect("begin");
    support::insert_docs(&tx, 1..=4196, DIMENSION, |n| {
        String::from(if n <= 3000 { "a" } else { "b" })
    });
    tx.commit().expect("commit");
    let before = support::watermark(&db);
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::watermark(&db),
        before,
        "a held worker saves nothing on reopen"
    );
    let queries = [
        support::vector(94_001, DIMENSION),
        support::vector(94_002, DIMENSION),
    ];
    // Ten rows of everything, of a and of b: each equals the reference for both vectors.
    // Returns the rows the three searches read for the first vector.
    let examined = |on: &dyn Run, state: &str| -> [u64; 3] {
        let stored = support::stored(&on, support::DOCS);
        let scopes = [
            (None, None),
            (Some("ctx = 'a'"), Some("a")),
            (Some("ctx = 'b'"), Some("b")),
        ];
        scopes.map(|(filter, ctx): (Option<&str>, Option<&str>)| {
            let passes =
                |row: &[contextdb::Value]| ctx.is_none_or(|ctx| row[1] == support::text(ctx));
            let sql = support::nearest_sql("docs", "v", filter, 10);
            let mut read = Vec::new();
            for query in &queries {
                let wanted = stored.nearest(passes, query, 10);
                assert_eq!(wanted.len(), 10, "{state}");
                let result = support::assert_nearest(&on, &sql, query, &wanted, state);
                read.push(result.rows_examined());
            }
            read[0]
        })
    };

    // Before any cycle every vector is pending; a reopen and a reader read the same rows.
    let pending = examined(&db, "nothing sealed");
    // Nothing seals unless a cycle is called: not a search, not a close, not an open.
    let db = support::reopen(db, &folder);
    assert_eq!(examined(&db, "nothing sealed, after reopen"), pending);
    let reader = support::open_reader(&folder, None);
    assert_eq!(examined(&reader, "nothing sealed, a reader"), pending);

    // Neither a step nor a poll seals a partial block. Lowering the limit makes
    // both partitions due. A step seals one partition.
    assert_eq!(cycle(&db), (0, 4196));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let unsealed = support::watermark(&db);
    let first = db.step_background_work().unwrap();
    assert_eq!(
        first.work_remaining,
        Some(true),
        "1196 vectors wait, so work remains"
    );
    assert_eq!(vecmaint::done_left(&first.vector), (3000, 1196));
    let after_first = support::watermark(&db);
    assert!(after_first > unsealed, "a cycle that sealed made no commit");
    let partly = examined(&db, "after the first cycle");
    assert_eq!(examined(&reader, "after the first cycle, a reader"), partly);

    // The second seals the rest; later physical maintenance leaves the logical position alone.
    support::run(&db, "CREATE TABLE side (id INTEGER PRIMARY KEY)"); // a write between two cycles
    assert_eq!(cycle(&db), (1196, 0));
    let after_second = support::watermark(&db);
    assert!(
        after_second > after_first,
        "a cycle that sealed made no commit"
    );
    assert_eq!(cycle(&db), (0, 0));
    assert_eq!(
        support::watermark(&db),
        after_second,
        "a cycle with nothing to seal leaves the logical position alone"
    );
    // A copy nobody else has open waits on no reader.
    let copy = support::folder("sealing-copy").join("snapshot");
    db.export_snapshot(&copy).expect("export");
    let waiting = support::open(&copy)
        .step_background_work()
        .unwrap()
        .compaction_waiting_on;
    assert_eq!(waiting, None, "a copy has no reader to wait on");
    let sealed = examined(&db, "after the last cycle");
    for (read, pending) in sealed.into_iter().zip([4196, 3000, 1196]) {
        assert!(
            (10..pending).contains(&read),
            "a sealed search read {read} rows"
        );
    }
    assert_eq!(examined(&reader, "after the last cycle, a reader"), sealed);
    // Pending vectors are screened as a block's slots: a scope reads no more rows while
    // some wait than once all are sealed, plus the ten asked for (as vectors_memory.rs).
    for ((pending, partly), sealed) in pending.into_iter().zip(partly).zip(sealed) {
        let fewer = pending.max(partly) <= sealed + 10;
        assert!(
            fewer,
            "rows read pending {pending}, partly {partly}, sealed {sealed}"
        );
    }

    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT DEFAULT");
    // A cycle reports exactly the vectors that came to wait since the one before.
    // Ten new rows.
    support::insert_docs(&db, 4197..=4206, DIMENSION, |_| "a".to_owned());
    db.run_all(&[
        "CREATE TABLE other (id INT PRIMARY KEY, v VECTOR(8))",
        "INSERT INTO other VALUES (1, [1, 0, 0, 0, 0, 0, 0, 0])",
        "DROP TABLE other",
    ]);
    assert_eq!(support::seal_all(&db), 10);
    // A sealed row whose vector changes, twice, waits once.
    for fresh in [94_101, 94_102] {
        db.execute(
            "UPDATE docs SET v = $v WHERE id = 1",
            &params! { "v" => support::vector(fresh, DIMENSION) },
        )
        .expect("change a vector");
    }
    assert_eq!(support::seal_all(&db), 1);
    // Five new rows, of which two are deleted and one loses its vector before the cycle.
    support::insert_docs(&db, 4207..=4211, DIMENSION, |_| "b".to_owned());
    support::run(&db, "DELETE FROM docs WHERE id IN (4207, 4208)");
    support::run(&db, "UPDATE docs SET v = NULL WHERE id = 4209");
    assert_eq!(support::seal_all(&db), 2);
    // A row with no vector, and a sealed row that is deleted, leave nothing to seal.
    support::insert_doc(&db, 4212, "a", None).expect("a row with no vector");
    support::run(&db, "DELETE FROM docs WHERE id = 2");
    let before = support::watermark(&db);
    let deleted = support::run(&db, "DELETE FROM docs WHERE FALSE");
    assert_eq!(deleted.rows_affected(), 0);
    assert_eq!(support::watermark(&db), before);
    assert_eq!(cycle(&db), (0, 0));
    // Deleted vector pages may compact without changing the logical position.
    assert_eq!(support::watermark(&db), before);
    // A sealed row that moves to the other partition waits there.
    support::run(&db, "UPDATE docs SET ctx = 'b' WHERE id = 3");
    assert_eq!(support::seal_all(&db), 1);
    examined(&db, "at the end");

    // An empty store seals nothing; its internal metadata can still compact.
    let folder = support::folder("sealing-nothing");
    let db = support::open(&folder);
    let before = support::watermark(&db);
    let report = db
        .step_background_work()
        .expect("a cycle of an empty store");
    let vector = report.vector;
    assert_eq!(
        [
            report.delivered,
            report.expired_rows,
            report.deferred_rows,
            vector.maintenance_vectors_done,
            vector.maintenance_vectors_remaining,
            vector.remaining_partitions,
            vector.stalled_partitions,
        ]
        .map(count),
        [0; 7]
    );
    assert_eq!(support::watermark(&db), before);
    support::declare(&db);
    support::insert(&db, 1..=10);
    let before = support::watermark(&db);
    assert_eq!(cycle(&db), (0, 0));
    // This table has no vectors; physical maintenance leaves the logical position alone.
    assert_eq!(support::watermark(&db), before);
    support::assert_rows_are(&db, 1..=10);

    // A commit that leaves a partition at its limit of unindexed vectors, one block of the
    // column by default, seals that partition's whole blocks itself, with no cycle called. A
    // block takes 63 vectors of 4,096 numbers under a UUID key, which is longer than an
    // integer's, and at most 63 under any key of a byte or more (`BLOCK_BYTES` over a slot of
    // 4,104 bytes and a key end of 4). So no one-row commit leaves 64 unindexed, the one that
    // seals has 63 unindexed and seals one block, and 64 such commits seal once.
    const WIDE: usize = 4096;
    let folder = support::folder("sealing-in-the-commit");
    let db = support::open(&folder);
    support::declare_docs(&db, WIDE, "");
    let (mut left, mut seals) = (0, 0);
    for n in 1..=64_i64 {
        support::insert_doc(&db, n, "a", Some(support::vector(n, WIDE))).expect("a one-row commit");
        let now = support::whole(&support::the_partition(&db), "unindexed_vectors");
        assert!(
            now < 64,
            "the one-row commit of row {n} left {now} vectors unindexed"
        );
        if now <= left {
            seals += 1;
            assert!(
                left + 1 >= 63 && left + 1 - now <= 63,
                "row {n}'s commit sealed {} of {} unindexed: one block, and only at the limit",
                left + 1 - now,
                left + 1
            );
        }
        left = now;
    }
    assert_eq!(seals, 1, "64 one-row commits completed one block");

    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    // A declared count seals its reaching commit. Once cycles finish their work,
    // a further idle cycle writes and syncs nothing.
    support::maintenance(&db);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 2");
    for (id, pending) in [(65, 1), (66, 0)] {
        support::insert_doc(&db, id, "a", Some(support::vector(id, WIDE))).unwrap();
        assert_eq!(
            support::whole(&support::the_partition(&db), "unindexed_vectors"),
            pending
        );
    }
    support::close(db);
    let writes = Arc::new(AtomicU64::new(0));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(counting_writes(&writes));
    let db = support::open_with(&folder, options).expect("reopen through the counting door");
    let logical = support::watermark(&db);
    // Two cycles relocate metadata then retire and trim its pages; the third is idle.
    for step in 0..2 {
        let before = support::data_file(&folder);
        let report = db.step_background_work().unwrap();
        assert_eq!(vecmaint::done_left(&report.vector), (0, 0));
        assert!(
            support::data_file(&folder) <= before,
            "drain cycle {step} grew the file"
        );
        assert_eq!(support::watermark(&db), logical);
    }
    let idle = support::data_file(&folder);
    let opened = writes.load(Ordering::SeqCst);
    assert_eq!(cycle(&db), (0, 0));
    assert_eq!(support::watermark(&db), logical);
    assert_eq!(support::data_file(&folder), idle);
    assert_eq!(
        writes.load(Ordering::SeqCst) - opened,
        0,
        "writes or syncs by a cycle of a store with nothing left to do"
    );
}

/// The vectors of the one partition of `docs` that are in no block yet.
fn waiting(db: &Database) -> i64 {
    support::whole(&support::the_partition(db), "unindexed_vectors")
}

#[test]
fn a_limit_above_one_block_is_the_number_that_waits() {
    const WIDE: usize = 512;
    let db = support::open(&support::folder("limit-above-a-block"));
    support::declare_docs(&db, WIDE, "");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 600");
    let insert = |n| {
        support::insert_doc(&db, n, "a", Some(support::vector(n, WIDE))).expect("a one-row commit");
        waiting(&db)
    };
    for n in 1..=599_i64 {
        assert_eq!(
            insert(n),
            n,
            "the user set 600, so {n} vectors wait, though one block has no room for more than 491"
        );
    }
    // A block of 262,144 bytes keeps, after a count of 4, a slot of 520 bytes, 4 for where its key
    // ends and a key of 9 for each vector of 512 numbers: 491 of them.
    assert_eq!(
        insert(600),
        600 - (262_144 - 4) / (520 + 4 + 9),
        "the 600th vector sends one block of them"
    );
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 100");
    let left = insert(601);
    assert!(
        left < 100,
        "after an insert fewer vectors wait than the user's limit of 100: {left}"
    );
    each_found_first(&db, (1..=601).step_by(60), |n| support::vector(n, WIDE));
    db.verify().unwrap();
}

/// The worker's test opens its stores with the engine's worker, the default, here and not
/// through `support::open_with`, which gives every other test the caller's cycles. It waits on
/// the worker's own commits, never on time: the door tells it of each sync made on a thread
/// other than the test's. Under a clock that never moves no poll interval passes, so a commit
/// is all that can wake the worker.
fn open_with_worker(
    folder: &Path,
    poll: bool,
    first: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
) -> (Database, mpsc::Receiver<()>) {
    struct Tick(
        AtomicU64,
        u64,
        std::thread::ThreadId,
        Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    );
    impl contextdb::Clock for Tick {
        fn monotonic(&self) -> std::time::Duration {
            crate::support::elapsed(self)
        }

        fn now(&self) -> std::time::SystemTime {
            let at = self.0.fetch_add(self.1, Ordering::SeqCst);
            if std::thread::current().id() != self.2
                && let Some((checked, allowed)) = self.3.lock().unwrap().take()
            {
                checked.send(()).unwrap();
                allowed.recv().unwrap();
            }
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(at)
        }
    }
    let test_thread = std::thread::current().id();
    let (told, syncs) = mpsc::channel();
    let mut options = support::clock_options(Arc::new(Tick(
        AtomicU64::new(1_700_000_000),
        if poll { 60 } else { 0 },
        test_thread,
        Mutex::new(first),
    )));
    options.storage = Some(support::storage(move |call| {
        if matches!(call, support::Call::Sync) && std::thread::current().id() != test_thread {
            let _ = told.send(());
        }
    }));
    let db = Database::open_with_options(folder, options).expect("open with the worker");
    (db, syncs)
}

/// Waits for the worker's syncs until `rested` holds. A sync is seen before it reaches the
/// file, so a write of the test's own, which waits behind the commit the worker is in, comes
/// before each look.
fn until_rested(db: &Database, syncs: &mpsc::Receiver<()>, rested: impl Fn(&Database) -> bool) {
    for mark in 1_i64.. {
        syncs
            .recv()
            .expect("the door is let go only when the store is");
        support::run(db, &format!("INSERT INTO marks (id) VALUES ({mark})"));
        if rested(db) {
            return;
        }
    }
}

#[test]
fn the_worker_runs_cycles_until_nothing_is_left() {
    let grouped = |db: &Database| {
        let partition = support::shown(db, "SHOW VECTOR_PARTITIONS FOR docs.v").remove(0);
        lists_of(&partition).is_some() && state_of(&partition).0 == "idle"
    };
    let (db, syncs) = open_with_worker(&support::folder("the-worker"), false, None);
    support::run(&db, "CREATE TABLE marks (id INTEGER PRIMARY KEY)");
    // 336 wide vectors fill one block and leave a few waiting. Their commit makes the first IVF
    // due and wakes the worker; the test calls no cycle.
    support::declare_docs(&db, 768, "INDEXING_THRESHOLD 300");
    support::load_docs(&db, 1..=336, "a", |n| support::gathered(n, 768));
    until_rested(&db, &syncs, grouped);
    let report = support::cycle(&db);
    assert_eq!(
        (
            count(report.maintenance_vectors_remaining),
            count(report.remaining_partitions)
        ),
        (0, 0),
        "the build took the vectors that waited beside the full block too"
    );
    // `close` stops the worker and joins it, so once it returns nothing holds the store, and
    // the door with the worker's end of the channel is let go.
    support::close(db);
    loop {
        match syncs.try_recv() {
            Ok(()) => {}
            Err(mpsc::TryRecvError::Disconnected) => break,
            Err(mpsc::TryRecvError::Empty) => panic!("a thread held the store after close"),
        }
    }

    // Partition a holds 99 sealed vectors; one pending row of b brings the column to its
    // INDEXING_THRESHOLD of 100. At the first 60-second clock gap, a persisted 120-second
    // poll leaves b pending. Closing waits behind that clock check and joins any due cycle;
    // after a 30-second declaration, the worker groups a and seals b without a caller cycle.
    let folder = support::folder("the-worker-woken");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE marks (id INTEGER PRIMARY KEY)");
    support::declare_docs(&db, 16, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=99, "a", gathered);
    support::index_all(&db);
    assert!(!grouped(&db), "a column below its threshold groups nothing");
    support::load_docs(&db, 100..=100, "b", gathered);
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 120 SECONDS");
    support::close(db);
    let (checked, entered) = mpsc::channel();
    let (release, allowed) = mpsc::channel();
    let (db, _) = open_with_worker(&folder, true, Some((checked, allowed)));
    entered.recv().unwrap();
    release.send(()).unwrap();
    let db = support::reopen(db, &folder);
    let pending = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR docs.v").remove(1);
    assert_eq!(support::whole(&pending, "unindexed_vectors"), 1);
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 30 SECONDS");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    support::close(db);
    let (db, syncs) = open_with_worker(&folder, true, None);
    until_rested(&db, &syncs, |db| {
        grouped(db)
            && support::shown(db, "SHOW VECTOR_PARTITIONS FOR docs.v")
                .iter()
                .all(|p| support::whole(p, "unindexed_vectors") == 0)
    });
    support::close(db);

    let folder = support::folder("worker-expiry-continuation");
    let frozen = Arc::new(AtomicU64::new(1_699_999_999));
    let db = support::open_with(&folder, at_clock(&frozen)).unwrap();
    db.run_all(&[
        "CREATE TABLE marks (id INT PRIMARY KEY)",
        "CREATE TABLE a_parent (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "CREATE TABLE b_child (id INT PRIMARY KEY, p INT REFERENCES a_parent(id), expires TIMESTAMP EXPIRES) RETAIN 1 SECONDS",
        "INSERT INTO a_parent VALUES (1), (2)",
        "INSERT INTO b_child VALUES (1, 1, NULL)",
    ]);
    db.execute(
        "INSERT INTO b_child VALUES (2, 2, $pin)",
        &params! {"pin"=>Value::Timestamp(i64::MAX)},
    )
    .unwrap();
    support::declare_docs(&db, 16, "INDEXING_THRESHOLD 1");
    support::close(db);
    let (db, syncs) = open_with_worker(&folder, false, None);
    // Crossing wakes one vector cycle; its only pending vector cannot be built without sealing.
    // The frozen clock permits no timer cycle, so only expiry continuation removes parent 1.
    support::load_docs(&db, 1..=1, "a", gathered);
    until_rested(&db, &syncs, |db| {
        support::rows(db, "SELECT id FROM a_parent") == [[Value::Int64(2)]]
    });
    assert_eq!(
        support::rows(&db, "SELECT id FROM b_child"),
        [[Value::Int64(2)]]
    );
    db.verify().unwrap();
    support::close(db);

    let folder = support::folder("worker-downward-crossing");
    let db = support::open(&folder);
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::run(&db, "CREATE TABLE marks (id INT PRIMARY KEY)");
    support::declare_docs(&db, 16, "PARTITION_KEY(ctx) INDEXING_THRESHOLD 2000");
    support::load_docs(&db, 1..=10, "a", gathered);
    support::index_all(&db);
    support::run(&db, "DELETE FROM docs WHERE id <= 2");
    support::load_docs(&db, 1001..=3000, "b", gathered);
    support::index_all(&db);
    support::close(db);
    let (db, syncs) = open_with_worker(&folder, true, None);
    support::run(&db, "DELETE FROM docs WHERE id BETWEEN 1001 AND 1010");
    until_rested(&db, &syncs, |db| {
        support::shown(db, "SHOW VECTOR_PARTITIONS FOR docs.v")
            .iter()
            .find(|p| support::whole(p, "live_rows") == 8)
            .is_some_and(|p| state_of(p).0 == "idle" && support::whole(p, "tombstones") == 0)
    });
    let before = support::data_file(&folder);
    support::run(&db, "DELETE FROM docs WHERE id > 1010");
    support::run(&db, "DELETE FROM marks");
    until_rested(&db, &syncs, |db| {
        support::data_file(&folder) < before
            && db
                .maintenance_jobs()
                .unwrap()
                .iter()
                .any(|j| j.job == contextdb::JobName::Compaction && j.finished > 0)
    });
    db.verify().unwrap();
    support::close(db);

    // A no-commit cycle must wait for another poll, even above a declared zero stop ratio.
    type ClockGate = (u64, mpsc::Sender<()>, mpsc::Receiver<()>);
    struct PollClock {
        calls: Arc<AtomicU64>,
        main: std::thread::ThreadId,
        worker_only: bool,
        round: u64,
        // Whole windows the fixture has moved on, for both threads.
        shift: Arc<AtomicU64>,
        gate: Mutex<Vec<ClockGate>>,
    }
    impl contextdb::Clock for PollClock {
        fn monotonic(&self) -> std::time::Duration {
            crate::support::elapsed(self)
        }

        fn now(&self) -> std::time::SystemTime {
            let worker = std::thread::current().id() != self.main;
            if worker || !self.worker_only {
                let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                let mut gate = self.gate.lock().unwrap();
                if gate.first().is_some_and(|(at, _, _)| *at == call) {
                    let (_, checked, allowed) = gate.remove(0);
                    checked.send(()).unwrap();
                    allowed.recv().unwrap();
                }
            }
            std::time::UNIX_EPOCH
                + std::time::Duration::from_secs(
                    1_700_000_000
                        + self.shift.load(Ordering::SeqCst)
                        + 60 * (self.round + u64::from(worker)),
                )
        }
    }
    let folder = support::folder("worker-no-progress-poll");
    let calls = Arc::new(AtomicU64::new(0));
    let io = Arc::new(AtomicU64::new(0));
    let main = std::thread::current().id();
    let shift = Arc::new(AtomicU64::new(0));
    let mut options = support::clock_options(Arc::new(PollClock {
        calls: calls.clone(),
        main,
        worker_only: false,
        round: 0,
        shift: shift.clone(),
        gate: Mutex::new(Vec::new()),
    }));
    options.storage = Some(counting_writes(&io));
    let db = support::open_with(&folder, options).unwrap();
    db.run_all(&[
        "CREATE TABLE quiet (id INT PRIMARY KEY)",
        "INSERT INTO quiet VALUES (1)",
        "SET STORAGE_COMPACTION STOP_RATIO 0",
        "SET STORAGE_COMPACTION START_RATIO 0.000001",
        "SET MAINTENANCE_POLL_INTERVAL 60 SECONDS",
    ]);
    // Each drain cycle runs one MIN_INTERVAL (60 seconds by default) after the last, so every
    // one is at a window's end and a pass may start. A window whose commits used its free pages
    // has no surplus at its end, so one quiet cycle proves nothing; a window with no commit
    // starts from nothing, and when the cycle at its end also moves nothing the fixture is
    // drained.
    let mut idle = false;
    let mut quiet = 0;
    for _ in 0..32 {
        shift.fetch_add(60, Ordering::SeqCst);
        let before = io.load(Ordering::SeqCst);
        let length = support::data_file(&folder);
        let report = db.step_background_work().unwrap();
        assert!(support::data_file(&folder) <= length);
        if io.load(Ordering::SeqCst) != before {
            quiet = 0;
            continue;
        }
        assert_eq!(report.compacted_pages, Some(0));
        quiet += 1;
        if quiet == 2 {
            idle = true;
            break;
        }
    }
    assert!(
        idle,
        "the no-progress fixture drains within thirty-two cycles"
    );
    // The cycle the worker's is bounded by is a drained one at the next window's end, as the
    // worker's first cycle of each round is.
    shift.fetch_add(60, Ordering::SeqCst);
    calls.store(0, Ordering::SeqCst);
    let before = io.load(Ordering::SeqCst);
    assert_eq!(db.step_background_work().unwrap().compacted_pages, Some(0));
    assert_eq!(io.load(Ordering::SeqCst), before);
    assert!(calls.load(Ordering::SeqCst) > 0);
    let position = support::watermark(&db);
    support::close(db);
    for round in 0..2 {
        let (checked, entered) = mpsc::channel();
        let (release, allowed) = mpsc::channel();
        let (opened, at_open) = mpsc::channel();
        let (proceed, drained) = mpsc::channel();
        calls.store(0, Ordering::SeqCst);
        io.store(0, Ordering::SeqCst);
        let mut options = support::clock_options(Arc::new(PollClock {
            calls: calls.clone(),
            main,
            worker_only: true,
            round,
            shift: shift.clone(),
            // Drain before the first poll; hold the worker at its next clock read.
            gate: Mutex::new(vec![(1, opened, drained), (2, checked, allowed)]),
        }));
        options.storage = Some(support::storage({
            let io = io.clone();
            move |call| {
                if std::thread::current().id() != main
                    && matches!(call, support::Call::Write(..) | support::Call::Sync)
                {
                    io.fetch_add(1, Ordering::SeqCst);
                }
            }
        }));
        let db = Database::open_with_options(&folder, options).unwrap();
        at_open.recv().unwrap();
        proceed.send(()).unwrap();
        entered.recv().unwrap();
        assert_eq!(support::watermark(&db), position);
        release.send(()).unwrap();
        db.finish_background_work().unwrap();
        assert_eq!(support::watermark(&db), position);
        support::close(db);
        assert_eq!(
            io.load(Ordering::SeqCst),
            0,
            "no-progress worker writes nothing"
        );
        let reader = support::open_reader(&folder, None);
        assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM quiet"), 1);
    }
}

/// A clock whose second is what `F` answers. `F` runs on the thread that asks for the time.
struct Asked<F>(F);
impl<F: Fn() -> u64 + Send + Sync + 'static> contextdb::Clock for Asked<F> {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs((self.0)())
    }
}

/// Options whose clock stands at second 10, before the first poll interval is over, and panics
/// on every thread but the test's while `broken` holds.
fn breaking_clock(broken: &Arc<AtomicBool>) -> DatabaseOpenOptions {
    let (test, broken) = (std::thread::current().id(), broken.clone());
    support::clock_options(Arc::new(Asked(move || {
        let fails = std::thread::current().id() != test && broken.load(Ordering::SeqCst);
        assert!(!fails, "the clock fails");
        10
    })))
}

/// Calls `code` in `before_commit` of each commit a job makes, and in none of the test's own.
fn at_job_commits(options: &mut DatabaseOpenOptions, code: impl Fn() + Send + Sync + 'static) {
    struct AtCommit<F>(std::thread::ThreadId, F);
    impl<F: Fn() + Send + Sync> contextdb::DatabasePlugin for AtCommit<F> {
        fn before_commit(
            &self,
            _: &contextdb::ChangeSet,
            _: contextdb::CommitSource,
        ) -> contextdb::Result<()> {
            if std::thread::current().id() != self.0 {
                (self.1)();
            }
            Ok(())
        }
    }
    options.plugin = Some(Arc::new(AtCommit(std::thread::current().id(), code)));
}

/// Makes every commit of a job panic while the answer holds, as it does at first.
fn failing_job_commits(options: &mut DatabaseOpenOptions) -> Arc<AtomicBool> {
    let broken = Arc::new(AtomicBool::new(true));
    let fails = broken.clone();
    at_job_commits(options, move || {
        assert!(!fails.load(Ordering::SeqCst), "a maintenance commit fails");
    });
    broken
}

/// Creates the table `kept` of rows retained one second, with `rows` rows.
fn kept(db: &Database, rows: i64) {
    support::run(
        db,
        "CREATE TABLE kept (id INT PRIMARY KEY) RETAIN 1 SECONDS",
    );
    let values: Vec<String> = (1..=rows).map(|n| format!("({n})")).collect();
    support::run(
        db,
        &format!("INSERT INTO kept VALUES {}", values.join(", ")),
    );
}

/// The job that removes the expired rows of `kept`.
fn expiry_of_kept() -> JobName {
    JobName::ExpiredRows {
        table: "kept".into(),
    }
}

/// What `maintenance_jobs` says of one job.
fn job(db: &Database, name: &JobName) -> contextdb::MaintenanceJob {
    let jobs = db.maintenance_jobs().expect("a handle that sees every job");
    let found = jobs.iter().find(|job| job.job == *name).cloned();
    found.unwrap_or_else(|| panic!("{name:?} is among the jobs"))
}

/// Asserts that the last failure of `job` names `cause`. It stays when the job runs again.
fn assert_told(job: &contextdb::MaintenanceJob, cause: &str) {
    let told = job.last_failure.as_deref().unwrap_or_default();
    assert!(
        told.contains(cause),
        "the job says why it failed ({cause}): {job:?}"
    );
}

/// Asserts that `job`, which nothing can start now, stands failed for `cause`.
fn assert_failed(job: &contextdb::MaintenanceJob, cause: &str) {
    assert!(
        matches!(job.state, JobState::Failed(_)),
        "the failure is the state of the job: {job:?}"
    );
    assert_told(job, cause);
}

#[test]
fn a_failed_second_batch_of_expiry_is_reported_keeps_the_first_and_a_later_run_finishes() {
    let now = Arc::new(AtomicU64::new(1_700_000_000));
    let mut options = at_clock(&now);
    // Every batch after the first fails, however often it is tried, until more are allowed.
    let allowed = Arc::new(AtomicU64::new(1));
    let left = allowed.clone();
    at_job_commits(&mut options, move || {
        let one = left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        assert!(one.is_ok(), "a maintenance commit fails");
    });
    let db = support::open_with(&support::folder("failed-expiry-batch"), options).unwrap();
    kept(&db, 3000);
    now.fetch_add(10, Ordering::SeqCst);
    let report = db.finish_background_work().unwrap();
    let failure = report.failure.as_deref().unwrap_or_default();
    assert!(
        failure.contains("maintenance panicked: a maintenance commit fails"),
        "the failed batch is reported: {report:?}"
    );
    let first = count(report.expired_rows);
    assert!(
        (1..3000).contains(&first),
        "the report counts the batch before the failed one: {report:?}"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM kept"),
        3000 - first as i64,
        "the first batch stays removed and the failed one removed nothing"
    );

    allowed.store(u64::MAX, Ordering::SeqCst);
    now.fetch_add(60, Ordering::SeqCst);
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.failure, None, "the later run does not fail");
    assert_eq!(
        count(report.expired_rows),
        3000 - first,
        "the later run goes on after the first batch"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM kept"),
        0,
        "the later run finishes: {report:?}"
    );
    support::close(db);
}

#[test]
fn a_failure_of_the_clock_on_the_worker_is_published() {
    // The worker's own look at the clock fails as well, and must not end it.
    let options = breaking_clock(&Arc::new(AtomicBool::new(true)));
    let db = support::open_with(&support::folder("failing-worker-clock"), options).unwrap();
    db.finish_background_work().unwrap();
    assert_failed(&job(&db, &JobName::Compaction), "the clock fails");
    support::close(db);
}

#[test]
fn a_writer_at_the_disk_limit_behind_a_reader_is_refused_while_the_jobs_fail() {
    let folder = support::folder("failing-worker-at-the-limit");
    // The jobs start by themselves, so the writer waits for them; compaction only ever fails.
    let options = breaking_clock(&Arc::new(AtomicBool::new(true)));
    let db = Database::open_with_options(&folder, options).unwrap();
    let held = support::pinned_at_the_limit(&db, &folder);
    let body = params! {"body" => support::letters(1, 3000)};
    let refused = db.execute("INSERT INTO t VALUES (1, $body)", &body);
    let reader = "a reader on an older commit holds the freed space; end that reader or raise the \
                  disk limit";
    assert!(
        matches!(&refused, Err(contextdb::Error::DiskLimitExceeded { operation: "write", help, .. }) if help.to_string() == reader),
        "a failed job frees nothing, so the writer is told what holds the room: {refused:?}"
    );
    assert_told(&job(&db, &JobName::Compaction), "the clock fails");
    drop(held);
    support::close(db);
}

/// A clock at the second the test sets, which announces each look the worker takes for jobs, with
/// the second of that look.
struct Poll {
    clock: support::At,
    test: std::thread::ThreadId,
    worker: std::sync::OnceLock<std::thread::ThreadId>,
    looked: mpsc::Sender<u64>,
}
impl contextdb::Clock for Poll {
    fn now(&self) -> std::time::SystemTime {
        self.clock.now()
    }

    // Each look reads both clocks. Announce just the worker's elapsed reading.
    fn monotonic(&self) -> std::time::Duration {
        let elapsed = self.clock.monotonic();
        let asks = std::thread::current().id();
        if asks != self.test && asks == *self.worker.get_or_init(|| asks) {
            self.looked.send(elapsed.as_secs()).ok();
        }
        elapsed
    }
}

/// Options whose clock reads the second held in `now`, and the seconds of the worker's looks.
fn announced_looks(now: &Arc<AtomicU64>) -> (DatabaseOpenOptions, mpsc::Receiver<u64>) {
    let (looked, looks) = mpsc::channel();
    let options = support::clock_options(Arc::new(Poll {
        clock: support::At(now.clone()),
        test: std::thread::current().id(),
        worker: std::sync::OnceLock::new(),
        looked,
    }));
    (options, looks)
}

#[test]
fn the_poll_interval_alone_runs_a_failed_job_again_and_clears_its_failure() {
    let now = Arc::new(AtomicU64::new(1_700_000_000));
    let (mut options, looks) = announced_looks(&now);
    let broken = failing_job_commits(&mut options);
    let folder = support::folder("worker-retry-interval");
    let db = Database::open_with_options(&folder, options).unwrap();
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 1 SECONDS");
    kept(&db, 10);
    now.fetch_add(10, Ordering::SeqCst);
    db.finish_background_work().unwrap();
    assert_told(&job(&db, &expiry_of_kept()), "a maintenance commit fails");

    broken.store(false, Ordering::SeqCst);
    let due = now.fetch_add(1, Ordering::SeqCst) + 1;
    // The first look at the new second starts the job; by the second look that start is over.
    let seen = looks.iter().filter(|second| *second == due).take(2);
    assert_eq!(seen.count(), 2, "the worker looks for jobs by itself");
    let expiry = job(&db, &expiry_of_kept());
    assert!(
        !matches!(expiry.state, JobState::Failed(_)),
        "a second is the poll interval, so the job runs again and its failure is cleared: \
         {expiry:?}"
    );
    support::close(db);
}

#[test]
fn a_last_handle_closed_on_the_worker_is_given_back_and_another_process_can_open() {
    if let Some(role) = support::role() {
        let mut options = DatabaseOpenOptions::default();
        options.deadline = Some(std::time::UNIX_EPOCH);
        support::close(support::open_with(&role.folder, options).expect("the store is free"));
        return support::say("opened");
    }
    let test = "a_last_handle_closed_on_the_worker_is_given_back_and_another_process_can_open";
    let (give, given) = mpsc::channel::<Database>();
    let (back, closed) = mpsc::channel();
    // The first thread other than the test's to ask for the time is the worker, at its first
    // look for jobs. It waits there for the handle.
    let (main, given) = (std::thread::current().id(), Mutex::new(Some(given)));
    let options = support::clock_options(Arc::new(Asked(move || {
        if std::thread::current().id() != main {
            let first = given.lock().unwrap().take();
            if let Some(db) = first.and_then(|given| given.recv().ok()) {
                back.send(db.close()).ok();
            }
        }
        1_700_000_000
    })));
    let folder = support::folder("closed-on-the-worker");
    give.send(Database::open_with_options(&folder, options).unwrap())
        .unwrap();
    let closed = closed.recv().expect("the worker closes the handle");
    let Err(contextdb::CloseError::StillHeld(db)) = closed else {
        panic!("the worker cannot end the store it runs: {closed:?}");
    };
    support::close(db);
    let lines = Child::start(test, "opener", &folder).end();
    assert_eq!(lines, ["opened"], "the close by the test let the store go");
}

#[test]
fn a_batch_that_panics_is_published_and_its_rows_expire_when_it_runs_again() {
    let now = Arc::new(AtomicU64::new(1_700_000_000));
    let mut options = at_clock(&now);
    let broken = failing_job_commits(&mut options);
    let db = support::open_with(&support::folder("panicking-batch"), options).unwrap();
    kept(&db, 10);
    now.fetch_add(10, Ordering::SeqCst);
    db.finish_background_work().unwrap();
    let expiry = job(&db, &expiry_of_kept());
    assert_failed(&expiry, "maintenance panicked: a maintenance commit fails");
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM kept"),
        10,
        "a batch that panics removes nothing"
    );

    broken.store(false, Ordering::SeqCst);
    now.fetch_add(60, Ordering::SeqCst);
    db.finish_background_work().unwrap();
    let again = job(&db, &expiry_of_kept());
    assert!(
        !matches!(again.state, JobState::Failed(_)),
        "the run that succeeds ends the failure: {again:?}"
    );
    assert_eq!(
        again.last_failure, expiry.last_failure,
        "the latest failure of this open can still be read"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM kept"),
        0,
        "the rows expire when the batch runs again"
    );
    support::close(db);
}

#[test]
fn a_failure_of_the_clock_after_a_sealing_run_is_told_and_a_wake_runs_it_again() {
    let broken = Arc::new(AtomicBool::new(false));
    let mut options = breaking_clock(&broken);
    // A commit reads the clock after its plug-in: the first partition's commit is whole, and
    // the clock fails in the second's.
    let (commits, breaks) = (AtomicU64::new(0), broken.clone());
    at_job_commits(&mut options, move || {
        let second = commits.fetch_add(1, Ordering::SeqCst) == 1;
        breaks.fetch_or(second, Ordering::SeqCst);
    });
    let db = support::open_with(&support::folder("worker-sealing-clock"), options).unwrap();
    support::declare_docs(&db, 16, "PARTITION_KEY (ctx)");
    support::load_docs(&db, 1..=3, "a", gathered);
    support::load_docs(&db, 4..=5, "b", gathered);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    db.finish_background_work().unwrap();
    let sealing = JobName::WaitingVectors {
        table: "docs".into(),
        column: "v".into(),
    };
    let failed = job(&db, &sealing);
    assert_failed(&failed, "the clock fails");
    assert_eq!(failed.finished, 3, "what was sealed before stays reported");

    // The clock still stands before the poll interval's end, so only the wake of the setting
    // can run the job again.
    broken.store(false, Ordering::SeqCst);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    db.finish_background_work().unwrap();
    let again = job(&db, &sealing);
    assert!(
        !matches!(again.state, JobState::Failed(_)),
        "the woken run ends the failure: {again:?}"
    );
    assert_eq!(again.finished, 5, "the woken run seals the rest");
    support::close(db);
}

/// The dimension, the vector and the statement of the searches in the next test.
const SEARCHED: usize = 16;

fn searched_for() -> Vec<f32> {
    support::vector(95_000, SEARCHED)
}

fn search_of_ten() -> String {
    support::nearest_sql("docs", "v", None, 10)
}

/// What one commit shows a reader as one line: the vectors still waiting to be sealed as
/// `SHOW VECTOR_INDEXES` gives them, the rows a search read, then each key with the bits of its
/// distance. Two readings of one commit give the same line.
fn told(progress: &support::Shown, result: &QueryResult) -> String {
    let pending = support::whole(progress, "unindexed_vectors");
    let rows: Vec<String> = support::found(result, "the search of ten")
        .iter()
        .map(|near| format!("{:?}:{:016x}", near.key, near.distance.to_bits()))
        .collect();
    let read = result.rows_examined();
    format!("{pending} | {read} | {}", rows.join(","))
}

/// The seal progress of `docs.v` that a door reads now.
fn seal_progress(on: &impl Run) -> support::Shown {
    let mut shown = support::shown(on, "SHOW VECTOR_INDEXES");
    assert_eq!(shown.len(), 1, "docs.v is the store's one vector column");
    shown.remove(0)
}

/// The vectors a line says are waiting to be sealed, and the rows of its search.
fn pending_of(line: &str) -> i64 {
    let pending = line.split(" | ").next().expect("a line");
    pending
        .parse()
        .expect("a line begins with its pending vectors")
}
fn rows_of(line: &str) -> &str {
    line.rsplit(" | ").next().expect("a line")
}

#[test]
fn a_reader_in_another_process_searches_while_the_writer_seals() {
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "looping" => looping(&role),
            "stopped" => stopped(&role),
            other => panic!("no role {other:?} in this test"),
        };
    }
    let test = "a_reader_in_another_process_searches_while_the_writer_seals";
    let folder = support::folder("reader-beside-sealing");
    let db = support::open(&folder);
    support::declare_docs(&db, SEARCHED, "PARTITION_KEY (ctx)");
    let insert = |numbers: std::ops::Range<i64>| {
        let tx = db.transaction().expect("begin");
        support::insert_docs(&tx, numbers, SEARCHED, |n| format!("c{}", n % 2));
        tx.commit().expect("commit");
    };
    for first in (1..6001).step_by(1000) {
        insert(first..first + 1000);
    }
    // The line of the newest commit: the search equals the reference there, and this is what
    // it reads and returns.
    let newest = || -> String {
        let stored = support::stored(&db, support::DOCS);
        let wanted = stored.nearest(|_| true, &searched_for(), 10);
        let sql = search_of_ten();
        let found = support::assert_nearest(&db, &sql, &searched_for(), &wanted, "the writer");
        told(&seal_progress(&db), &found)
    };
    let mut commits = vec![newest()];

    // One reader is stopped halfway through the storage reads of a search of the first commit,
    // where every vector is pending.
    let (lines, mut held) = support::stopped_halfway(test, "stopped", &folder);
    assert_eq!(lines.first(), commits.first(), "a search nothing stopped");

    // A second reader searches in a loop, and announces each answer that differs from its
    // last. Every line it announces must be the line of a commit, and it must come to the
    // newest one: it is never refused and never told to try again.
    let mut looping = Child::start(test, "looping", &folder);
    let mut follow = |commits: &[String]| {
        let newest = commits.last().expect("a commit");
        loop {
            let Some(line) = looping.line() else {
                panic!("the looping reader ended; it had still to reach\n{newest}")
            };
            assert!(
                commits.contains(&line),
                "the looping reader announced an answer that is no commit's:\n{line}"
            );
            if line == *newest {
                return;
            }
        }
    };
    follow(&commits);

    // The writer seals cycle by cycle and inserts and changes between. Each step is one
    // commit that changes what a reader is shown, so the reader can be seen to arrive at it:
    // a write changes the rows or the vectors waiting to be sealed, and a seal leaves fewer
    // vectors waiting and changes no row a search returns.
    let (seal, write) = (true, false);
    let steps: [(bool, &dyn Fn()); 10] = [
        (seal, &|| assert_eq!(cycle(&db), (3000, 3000))),
        (write, &|| insert(6001..6501)),
        (seal, &|| assert_eq!(cycle(&db), (250, 3250))),
        (seal, &|| assert_eq!(cycle(&db), (3250, 0))),
        (write, &|| insert(6501..7001)),
        (seal, &|| assert_eq!(cycle(&db), (250, 250))),
        (seal, &|| assert_eq!(cycle(&db), (250, 0))),
        (write, &|| {
            let tx = db.transaction().expect("begin");
            for id in 1..=300_i64 {
                tx.execute(
                    "UPDATE docs SET v = $v WHERE id = $id",
                    &params! { "id" => id, "v" => support::vector(95_100 + id, SEARCHED) },
                )
                .expect("change a vector");
            }
            tx.commit().expect("commit");
        }),
        (seal, &|| assert_eq!(cycle(&db), (150, 150))),
        (seal, &|| assert_eq!(cycle(&db), (150, 0))),
    ];
    for (sealed, step) in steps {
        support::run(
            &db,
            if sealed {
                "SET UNINDEXED_VECTOR_LIMIT 1"
            } else {
                "SET UNINDEXED_VECTOR_LIMIT DEFAULT"
            },
        );
        step();
        let line = newest();
        let was = commits.last().expect("a commit");
        assert_ne!(&line, was, "a step left what a reader is shown as it was");
        if sealed {
            assert_eq!(
                rows_of(&line),
                rows_of(was),
                "a seal moves vectors into blocks and changes no row a search returns"
            );
            assert!(
                pending_of(&line) < pending_of(was),
                "a seal that sealed vectors left as many waiting to be sealed:\n{was}\n{line}"
            );
        }
        commits.push(line);
        follow(&commits);
    }

    // The reader that was stopped inside its search through all of it answers with the rows
    // of the commit it began at, for the work that commit took; its next search is of the
    // newest commit.
    held.tell("go");
    assert_eq!(
        held.line().as_ref(),
        commits.first(),
        "the search that was stopped"
    );
    assert!(held.line().is_some_and(|line| line.starts_with("reads ")));
    assert_eq!(
        held.line().as_ref(),
        commits.last(),
        "the stopped reader's next search"
    );
    held.end();
    looping.kill();
}

/// Opens the store for reading and searches without end, announcing an answer's line each
/// time it differs from the one before. The parent kills it.
fn looping(role: &support::Role) {
    let (sql, query) = (search_of_ten(), searched_for());
    let mut last = String::new();
    loop {
        // Each round reads one commit: the newest when the round begins.
        let reader = support::open_reader(&role.folder, None)
            .into_one_moment()
            .expect("a reader is never refused while the writer seals");
        let sealing = seal_progress(&reader);
        let result = match support::search(&reader, &sql, &query) {
            Ok(result) => result,
            Err(error) => panic!("a reader was refused while the writer sealed: {error:?}"),
        };
        let line = told(&sealing, &result);
        if line != last {
            support::say(&line);
            last = line;
        }
    }
}

/// Opens the store for reading and searches once. At storage read number `pause_at` of that
/// search it announces `reading` and waits for a line; `pause_at` 0 never stops. Then it
/// announces the answer's line and `reads <n>`, the storage reads the search made. Then it
/// searches once more and announces that answer's line.
fn stopped(role: &support::Role) {
    let (reader, searching, reads) = support::reader_pausing(role);
    let (sql, query) = (search_of_ten(), searched_for());

    // The writer makes no commit until this reader is stopped inside its search, and none
    // after the parent lets it go, so each search and the progress read before it are of one
    // commit.
    let sealing = seal_progress(&reader);
    searching.store(true, Ordering::SeqCst);
    let result = support::search(&reader, &sql, &query).expect("a reader's search is not refused");
    searching.store(false, Ordering::SeqCst);
    support::say(told(&sealing, &result));
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
    let sealing = seal_progress(&reader);
    let next = support::search(&reader, &sql, &query).expect("the reader's next search");
    support::say(told(&sealing, &next));
}

#[test]
fn vectors_below_the_limit_wait_through_poll_intervals_until_the_limit_is_lowered_to_their_number()
{
    let now = Arc::new(AtomicU64::new(1_700_000_000));
    let (mut options, looks) = announced_looks(&now);
    let (told, syncs) = mpsc::channel();
    let test = std::thread::current().id();
    options.storage = Some(support::storage(move |call| {
        if matches!(call, support::Call::Sync) && std::thread::current().id() != test {
            told.send(()).ok();
        }
    }));
    let db = Database::open_with_options(support::folder("forty-wait"), options).unwrap();
    support::run(&db, "CREATE TABLE marks (id INTEGER PRIMARY KEY)");
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 1 SECONDS");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 100");
    support::declare_docs(&db, GROUPED, AT_1000);
    support::load_docs(&db, 1..=40, "a", gathered);
    for poll in 1..=3 {
        let due = now.fetch_add(60, Ordering::SeqCst) + 60;
        // The first look at the new second starts what a poll starts; by the second that is over.
        let seen = looks.iter().filter(|second| *second == due).take(2);
        assert_eq!(seen.count(), 2, "the worker looks for work by itself");
        for _ in 0..3 {
            db.finish_background_work().unwrap();
        }
        assert_eq!(
            waiting(&db),
            40,
            "time alone puts no vector into a block: after {poll} polls and every step there is, \
             40 vectors under a limit of 100 still wait"
        );
    }
    // A vector that waits is found like any other.
    each_found_first(&db, 1..=40, gathered);

    while syncs.try_recv().is_ok() {}
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 40");
    // The clock stands still from here, so only the SET itself can have woken the worker.
    until_rested(&db, &syncs, |db| waiting(db) == 0);
    each_found_first(&db, 1..=40, gathered);
    db.verify().unwrap();
    support::close(db);
}

#[test]
fn the_write_that_reaches_the_limit_writes_one_block_whatever_the_length_of_the_keys() {
    let folder = support::folder("one-block-of-long-keys");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE docs (id TEXT PRIMARY KEY, v VECTOR(16))");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 600");
    // The 200 keys that come first in the order of the store are the long ones.
    for n in 1..=600 {
        let id = if n <= 200 {
            format!("a{n:06}{}", "x".repeat(2200))
        } else {
            format!("z{n:06}")
        };
        let row = params! { "id" => id, "v" => gathered(n) };
        db.execute("INSERT INTO docs VALUES ($id, $v)", &row).unwrap();
        if n < 600 {
            assert_eq!(waiting(&db), n, "fewer than 600 wait");
        }
    }
    // Of 262,140 bytes a slot takes 24, the place where its key ends 4 and a key 2,207 at least.
    let most = 262_140 / (24 + 4 + 2207);
    let written = 600 - waiting(&db);
    assert!(
        (1..=most).contains(&written),
        "a write that reaches the limit writes one block, of {most} vectors at most: {written}"
    );
    db.verify().unwrap();
    support::close(db);
    let records = support::raw::vector_records(&folder);
    let blocks = records.keys().filter(|key| key[0] == 0).count();
    assert_eq!(blocks, 1, "one block for one write");
}
