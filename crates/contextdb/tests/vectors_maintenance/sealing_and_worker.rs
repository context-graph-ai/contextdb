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
        let now = support::whole(&support::the_partition(&db), "pending_tuples");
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
            support::whole(&support::the_partition(&db), "pending_tuples"),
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
    // 336 wide vectors fill one block and leave fewer than 20% pending. Their commit makes
    // the first IVF due and wakes the worker; the test calls no cycle.
    support::declare_docs(&db, 768, "INDEXING_THRESHOLD 300");
    support::load_docs(&db, 1..=336, "a", |n| support::gathered(n, 768));
    until_rested(&db, &syncs, grouped);
    // No poll or step seals the four left in the partial block.
    let report = support::cycle(&db);
    assert_eq!(
        (
            count(report.maintenance_vectors_remaining),
            count(report.remaining_partitions)
        ),
        (4, 0),
        "partial block after the worker came to rest"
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
    assert_eq!(support::whole(&pending, "pending_tuples"), 1);
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 30 SECONDS");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    support::close(db);
    let (db, syncs) = open_with_worker(&folder, true, None);
    until_rested(&db, &syncs, |db| {
        grouped(db)
            && support::shown(db, "SHOW VECTOR_PARTITIONS FOR docs.v")
                .iter()
                .all(|p| support::whole(p, "pending_tuples") == 0)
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

/// A host clock for the worker's failure rows. Each call off the test's thread is numbered and
/// sent with whether it panics, which `fault` decides from the number and from whether the
/// handle `watched` holds can read a cycle's report; `step` seconds pass at each. A handle in
/// `closing` is closed by the next such call, and the refused handle is sent back.
struct Faulty {
    test: std::thread::ThreadId,
    at: AtomicU64,
    step: u64,
    fault: fn(u64, bool) -> bool,
    calls: Mutex<(u64, mpsc::Sender<(u64, bool)>)>,
    watched: Mutex<Option<Database>>,
    closing: Mutex<Option<(Database, mpsc::Sender<Database>)>>,
}
impl contextdb::Clock for Faulty {
    fn now(&self) -> std::time::SystemTime {
        let mut at = self.at.load(Ordering::SeqCst);
        if std::thread::current().id() != self.test {
            if let Some((db, back)) = self.closing.lock().unwrap().take() {
                let Err(contextdb::CloseError::StillHeld(db)) = db.close() else {
                    panic!("the worker's own thread closed the store it runs");
                };
                back.send(db).unwrap();
            }
            let mut watched = self.watched.lock().unwrap();
            let reported = watched.as_ref().is_some_and(|db| failure(db).is_some());
            let mut calls = self.calls.lock().unwrap();
            calls.0 += 1;
            let (n, fault) = (calls.0, (self.fault)(calls.0, reported));
            let _ = calls.1.send((n, fault));
            at = self.at.fetch_add(self.step, Ordering::SeqCst);
            if fault {
                let held = watched.take();
                drop((calls, watched, held));
                panic!("the clock fails at call {n}");
            }
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(at)
    }
}

/// A clock whose calls `fault` makes panic, the receiver of its calls, and options that open
/// with it and the engine's worker.
fn faulty(
    fault: fn(u64, bool) -> bool,
    step: u64,
) -> (
    Arc<Faulty>,
    mpsc::Receiver<(u64, bool)>,
    DatabaseOpenOptions,
) {
    let (told, calls) = mpsc::channel();
    let clock = Arc::new(Faulty {
        test: std::thread::current().id(),
        at: AtomicU64::new(1_700_000_000),
        step,
        fault,
        calls: Mutex::new((0, told)),
        watched: Mutex::new(None),
        closing: Mutex::new(None),
    });
    let options = support::clock_options(clock.clone());
    (clock, calls, options)
}

/// A host plug-in whose `before_commit` panics at the commit that brings `0` from 1 to 0, counting
/// none on the thread `skip`, and tells `fired` first.
struct Failing(AtomicU64, Option<std::thread::ThreadId>, mpsc::Sender<()>);
impl contextdb::DatabasePlugin for Failing {
    fn before_commit(
        &self,
        _: &contextdb::ChangeSet,
        _: contextdb::CommitSource,
    ) -> contextdb::Result<()> {
        if self.1 != Some(std::thread::current().id()) && self.0.fetch_sub(1, Ordering::SeqCst) == 1
        {
            let _ = self.2.send(());
            panic!("a maintenance commit fails");
        }
        Ok(())
    }
}

/// The last cycle's failure once a cycle has reported, `Some(None)` after one that finished.
fn failure(db: &Database) -> Option<Option<String>> {
    let jobs = db.maintenance_jobs().ok()?;
    let job = jobs
        .iter()
        .find(|j| matches!(j.state, contextdb::JobState::Failed(_)));
    (!jobs.is_empty()).then(|| job.and_then(|j| j.last_failure.clone()))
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

#[test]
fn a_failed_maintenance_turn_is_published_and_retried_from_committed_work() {
    if let Some(role) = support::role() {
        let mut options = DatabaseOpenOptions::default();
        options.deadline = Some(std::time::UNIX_EPOCH);
        support::close(support::open_with(&role.folder, options).expect("the store is free"));
        return support::say("opened");
    }
    let test = "a_failed_maintenance_turn_is_published_and_retried_from_committed_work";
    let clock_fails = |failure: Option<Option<String>>| {
        failure
            .flatten()
            .is_some_and(|f| f.contains("the clock fails at call"))
    };

    // Caller-driven: the second batch of an expiry panics in its commit. The cycle returns the
    // failure and reports it beside the first batch's rows; the next cycle goes on from the
    // committed batch, so the failed batch's rows go then. No worker runs, so close is ok.
    let now = Arc::new(AtomicU64::new(1_700_000_000));
    let mut options = at_clock(&now);
    let (fired, _) = mpsc::channel();
    let plugin = Arc::new(Failing(AtomicU64::new(u64::MAX), None, fired));
    options.plugin = Some(plugin.clone());
    let db = support::open_with(&support::folder("failed-expiry-batch"), options).unwrap();
    kept(&db, 3000);
    now.fetch_add(10, Ordering::SeqCst);
    plugin.0.store(2, Ordering::SeqCst);
    let report = db.finish_background_work().unwrap();
    assert!(
        report
            .failure
            .as_ref()
            .is_some_and(|s| s.contains("panic: a maintenance commit fails")),
        "{report:?}"
    );
    let first = count(report.expired_rows);
    assert!(first > 0 && support::int(&db, "SELECT COUNT(*) FROM kept") == 3000 - first as i64);
    now.fetch_add(60, Ordering::SeqCst);
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.failure, None);
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM kept"),
        0,
        "{report:?}"
    );
    support::close(db);

    // Worker and jobs read the clock independently. A failure belongs to the job.
    let folder = support::folder("failing-worker-clock");
    let (_clock, calls, options) = faulty(|_, _| true, 0);
    let db = Database::open_with_options(&folder, options).unwrap();
    assert_eq!(calls.recv().unwrap(), (1, true));
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    while !clock_fails(failure(&db)) {
        assert!(calls.recv().unwrap().1);
    }
    support::close(db);

    // A writer at the disk limit with every free page pinned waits in its admission, and is
    // woken by the failure of the attempt its own wake admits: no attempt reaches a cycle, so
    // only a published failure wakes it, and it is refused for the pinned pages.
    let (_clock, calls, options) = faulty(|_, _| true, 0);
    let pinned = support::folder("failing-worker-at-the-limit");
    let db = Database::open_with_options(&pinned, options).unwrap();
    assert_eq!(calls.recv().unwrap(), (1, true));
    let held = support::pinned_at_the_limit(&db, &pinned);
    let body = params! {"body" => support::letters(1, 3000)};
    let refused = db.execute("INSERT INTO t VALUES (1, $body)", &body);
    let reader = "a reader on an older commit holds the freed space; end that reader or raise the \
                  disk limit";
    assert!(
        matches!(&refused, Err(contextdb::Error::DiskLimitExceeded { operation: "write", hint, .. }) if *hint == reader),
        "{refused:?}"
    );
    while !clock_fails(failure(&db)) {
        assert!(calls.recv().unwrap().1);
    }
    drop(held);
    support::close(db);

    // One failure of a turn's clock read with no later wake: the interval alone admits the next
    // attempt, whose cycle clears the failure.
    let folder = support::folder("worker-retry-interval");
    let db = support::open(&folder);
    support::run(&db, "SET MAINTENANCE_POLL_INTERVAL 1 SECONDS");
    support::close(db);
    let (clock, calls, options) = faulty(|n, _| n == 3, 0);
    let db = Database::open_with_options(&folder, options).unwrap();
    let first: Vec<_> = (0..4).map(|_| calls.recv().unwrap()).collect();
    assert_eq!(first, [(1, false), (2, false), (3, true), (4, false)]);
    while failure(&db) != Some(None) {
        clock.at.fetch_add(1, Ordering::SeqCst);
        calls.recv().unwrap();
    }
    support::close(db);

    // The sole handle, moved into the clock, is refused on the worker's thread and given back;
    // closed from the test's thread, the store is free for another process.
    let (clock, _calls, options) = faulty(|_, _| false, 0);
    let db = Database::open_with_options(&folder, options).unwrap();
    let (back, given) = mpsc::channel();
    *clock.closing.lock().unwrap() = Some((db, back));
    support::close(given.recv().unwrap());
    let lines = Child::start(test, "opener", &folder).end();
    assert_eq!(lines, ["opened"]);

    // A batch's commit panics on the worker: the cycle publishes it, and the retry an interval
    // later expires the rows.
    let (clock, calls, mut options) = faulty(|_, _| false, 0);
    let (fired, failed) = mpsc::channel();
    let plugin = Arc::new(Failing(
        AtomicU64::new(u64::MAX),
        Some(std::thread::current().id()),
        fired,
    ));
    options.plugin = Some(plugin.clone());
    let db = Database::open_with_options(&folder, options).unwrap();
    kept(&db, 10);
    plugin.0.store(1, Ordering::SeqCst);
    clock.at.fetch_add(10, Ordering::SeqCst);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    failed.recv().unwrap();
    while failure(&db) == Some(None) {
        calls.recv().unwrap();
    }
    clock.at.fetch_add(1, Ordering::SeqCst);
    while failure(&db) != Some(None) || support::int(&db, "SELECT COUNT(*) FROM kept") > 0 {
        calls.recv().unwrap();
    }
    support::close(db);

    // The clock read after a sealing cycle fails: it is told after the cycle's own report, and
    // a wake retries it.
    let (clock, calls, options) = faulty(|_, reported| reported, 60);
    let db = Database::open_with_options(support::folder("worker-sealing-clock"), options).unwrap();
    *clock.watched.lock().unwrap() = Some(db.clone());
    while !calls.recv().unwrap().1 {}
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    while failure(&db) != Some(None) {
        calls.recv().unwrap();
    }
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
    let pending = support::whole(progress, "pending_tuples");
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
