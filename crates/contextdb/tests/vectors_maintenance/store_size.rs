const SIZE_NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL, embedding VECTOR(384) INDEXING_THRESHOLD 1000000000)";

/// Writes notes with five text sizes. Filler at nonpositive keys holds no vector, so deleting it
/// frees pages without creating vector tombstones. Returns the bytes of notes at positive keys.
fn insert_size_notes(tx: &contextdb::Transaction<'_>, ids: std::ops::Range<i64>) -> u64 {
    let mut bytes = 0;
    for id in ids {
        let body = support::letters(id, 200 + 1500 * id.rem_euclid(5) as usize);
        let embedding = if id > 0 {
            bytes += 8 + body.len() as u64 + 4 * 384;
            Value::Vector(support::vector(id, 384))
        } else {
            Value::Null
        };
        tx.execute(
            "INSERT INTO notes (id, body, embedding) VALUES ($id, $body, $embedding)",
            &params! { "id" => id, "body" => body, "embedding" => embedding },
        )
        .unwrap_or_else(|error| panic!("note {id} was refused: {error:?}"));
    }
    bytes
}

#[test]
fn a_small_fixed_store_stays_within_its_recorded_size() {
    // The bytes put in: 1,500 ids of 8 bytes, 1,500 vectors of 1,536 bytes and 4,800,000
    // bytes of text. The generated letters do not compress by an eighth, so their stored bytes
    // stay exact. And the most bytes the data file may have: the store is at most 1.5 times
    // its data once maintenance rests.
    const PUT_IN: u64 = 7_116_000;
    const RECORDED: u64 = PUT_IN * 3 / 2;

    let folder = support::folder("small-fixed-store");
    let writes = Arc::new(AtomicU64::new(0));
    let options = || {
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(counting_writes(&writes));
        options
    };
    let db = support::open_with(&folder, options()).expect("open through the counting door");
    support::run(&db, SIZE_NOTES);
    // The first batch leaves low pages free after its negative keys are removed.
    let mut put_in = 0;
    for first in [-500_i64, 1, 501, 1001] {
        let tx = db.transaction().expect("begin");
        put_in += insert_size_notes(&tx, first..first + 500);
        tx.commit().expect("commit five hundred notes");
    }
    assert_eq!(put_in, PUT_IN, "the bytes this test put in");
    // Every vector is in a block when the length is read: commits seal whole blocks, cycles
    // the rest.
    support::seal_all(&db);
    let partitions = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR notes.embedding");
    let left = support::whole(&partitions[0], "pending_tuples");
    assert_eq!(left, 0, "vectors left unsealed");
    db.run_all(&[
        "ALTER TABLE notes SET RETAIN 1 DAYS",
        "ALTER TABLE notes ADD COLUMN expires TIMESTAMP EXPIRES",
    ]);
    db.execute(
        "UPDATE notes SET expires = $due WHERE id < 0",
        &params! { "due" => Value::Timestamp(-1) },
    )
    .unwrap();
    // The bar is the size at rest, not the interval: MIN_INTERVAL 0 keeps a window of one
    // commit, so passes start in this short session with no clock.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    let mut expired = 0;
    let done = (0..1000).any(|_| {
        let report = db.run_maintenance_cycle().unwrap();
        expired += count(report.expired_rows);
        report.work_remaining == Some(false) && report.owed == Some(false)
    });
    assert!(done && expired == 500, "{expired} of 500 rows expired");
    // Ratios declared through SQL survive reopen and steer both starting and an active walk.
    let configured = |db: Database, start: f64, stop: f64| {
        support::run(&db, "SET STORAGE_COMPACTION START_RATIO 1");
        support::run(&db, &format!("SET STORAGE_COMPACTION STOP_RATIO {stop}"));
        support::run(&db, &format!("SET STORAGE_COMPACTION START_RATIO {start}"));
        support::close(db);
        let db = support::open_with(&folder, options()).unwrap();
        assert_eq!(
            support::rows(&db, "SHOW STORAGE_COMPACTION"),
            [
                vec![
                    support::text("start_ratio"),
                    Value::Float64(start),
                    support::text("declared")
                ],
                vec![
                    support::text("stop_ratio"),
                    Value::Float64(stop),
                    support::text("declared")
                ],
                // The interval is shown beside the ratios, in whole milliseconds, and the
                // one declared above survives reopen with them.
                vec![
                    support::text("min_interval"),
                    Value::Int64(0),
                    support::text("declared")
                ],
            ]
        );
        db
    };
    let stopped = |db: &Database| {
        for _ in 0..16 {
            let before = (support::data_file(&folder), support::watermark(db));
            let cycle = db.run_maintenance_cycle().unwrap();
            assert_eq!(cycle.compacted_pages, Some(0));
            assert_eq!(
                cycle.compaction_free_ratio, None,
                "a cycle that did not start measured nothing"
            );
            assert!(support::data_file(&folder) <= before.0);
            assert_eq!(support::watermark(db), before.1);
        }
    };
    let db = configured(db, 1.0, 0.99);
    stopped(&db);
    // The fixed load, with maintenance at rest, is within its recorded size.
    let rested = support::data_file(&folder);
    assert!(
        rested <= RECORDED,
        "the data file is {rested} bytes long; the most recorded is {RECORDED} for {PUT_IN} put in"
    );
    // A store that loses half its rows gives the space back with no call from the user: the
    // cycles alone bring the file within the recorded bar for what is left.
    let db = configured(db, 0.05, 0.02);
    support::run(&db, "DELETE FROM notes WHERE id > 750");
    let kept: u64 = (1..=750_u64)
        .map(|id| 8 + 4 * 384 + 200 + 1500 * (id % 5))
        .sum();
    let mut idle = false;
    for _ in 0..support::data_file(&folder) / 4096 {
        let before = writes.load(Ordering::SeqCst);
        db.run_maintenance_cycle().unwrap();
        if writes.load(Ordering::SeqCst) == before {
            idle = true;
            break;
        }
    }
    assert!(
        idle,
        "an idle cycle writes and syncs nothing, and the cycles reach one"
    );
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 750);
    assert_eq!(support::int(&db, "SELECT SUM(id) FROM notes"), 281_625);
    db.verify().unwrap();
    // Measure after maintenance, before clean close can shorten the file.
    let length = support::data_file(&folder);
    assert!(
        length <= 2 * kept,
        "the data file is {length} bytes long; the most recorded for a store is twice what it \
         holds, and {kept} bytes are left of the {PUT_IN} put in"
    );
    support::close(db);
}

#[test]
fn the_same_rows_in_more_commits_end_at_the_same_size() {
    // The notes of the test above, 24 times over (about 200 MB), written in 1, 2, 4 and 8
    // commits, the quarter of negative id deleted, then maintained until a cycle has nothing to
    // do and compacted to rest: the free pages left are below the start share, so no pass of
    // its own begins. Disk use follows content, not how it was committed: the data files end
    // within one compaction step, 256 pages of 4 KiB, of each other. At this size the same
    // stores left uncompacted differ by several steps. Runs in the release profile only.
    const SCALE: i64 = 24;
    const STEP: u64 = 256 * 4096;
    let sizes = [1_i64, 2, 4, 8].map(|commits| {
        let folder = support::folder(&format!("same-rows-in-{commits}-commits"));
        let db = support::open(&folder);
        support::run(&db, SIZE_NOTES);
        let each = 2000 * SCALE / commits;
        for first in (0..commits).map(|commit| -500 * SCALE + commit * each) {
            let tx = db.transaction().expect("begin");
            insert_size_notes(&tx, first..first + each);
            tx.commit().expect("commit the notes");
        }
        support::run(&db, "DELETE FROM notes WHERE id < 0");
        support::maintenance(&db);
        while db.compact_now().unwrap().work_remaining != Some(false) {}
        assert_eq!(
            support::int(&db, "SELECT COUNT(*) FROM notes"),
            1500 * SCALE
        );
        // Measured after maintenance, before a clean close can shorten the file.
        support::data_file(&folder)
    });
    let (least, most) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
    assert!(
        most - least <= STEP,
        "the same rows in 1, 2, 4 and 8 commits came to {sizes:?} bytes, more than one step apart"
    );
}
