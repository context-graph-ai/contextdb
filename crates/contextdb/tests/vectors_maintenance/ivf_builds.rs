// ---- IVFs ----

/// The dimension of the tests of an IVF, and the clause under which a partition of 2,000
/// rows is cut into groups.
const GROUPED: usize = 16;
const AT_1000: &str = "INDEXING_THRESHOLD 1000";

fn gathered(n: i64) -> Vec<f32> {
    support::gathered(n, GROUPED)
}

/// A partition's `maintenance_state` and `maintenance_reason`.
fn state_of(partition: &support::Shown) -> (String, String) {
    (
        support::word(partition, "maintenance_state"),
        support::word(partition, "maintenance_reason"),
    )
}

/// A partition's `lists`: the groups of the IVF in force, `None` with none.
fn lists_of(partition: &support::Shown) -> Option<i64> {
    match support::field(partition, "lists") {
        Value::Null => None,
        _ => Some(support::whole(partition, "lists")),
    }
}

/// The state and reason, and the groups, of the one partition of `docs`.
fn state(db: &Database) -> (String, String) {
    state_of(&support::the_partition(db))
}
fn lists(db: &Database) -> Option<i64> {
    lists_of(&support::the_partition(db))
}

/// Asserts that a search for the ten rows nearest `query` under EXACT, AUTO and INDEXED each
/// returns the reference.
fn every_mode_answers(db: &Database, query: &[f32], state: &str) {
    let wanted = support::stored(db, support::DOCS).nearest(|_| true, query, 10);
    for mode in ["EXACT", "AUTO", "INDEXED"] {
        let sql = support::by_mode(None, mode, 10);
        let state = format!("{mode} {state}");
        support::assert_nearest(db, &sql, query, &wanted, &state);
    }
}

/// Asserts that a search under INDEXED for the vector of each of `ids` answers soundly with
/// that row first.
fn each_found_first(db: &Database, ids: impl Iterator<Item = i64>, vector: fn(i64) -> Vec<f32>) {
    let stored = support::stored(db, support::DOCS);
    let sql = support::by_mode(None, "INDEXED", 1);
    for id in ids {
        let query = vector(id);
        let result = support::answer(db, &sql, &query);
        let state = format!("row {id}, searched for under INDEXED by its own vector");
        let answer = support::assert_sound(&result, &stored, |_| true, &query, 1, &state);
        assert_eq!(answer[0].key, Value::Int64(id), "{state}");
    }
}

/// What a build reports of itself in a partition's row: the slots it reads, has packed and
/// has left.
fn progress(partition: &support::Shown) -> [i64; 3] {
    ["total", "done", "remaining"]
        .map(|part| support::whole(partition, &format!("maintenance_vectors_{part}")))
}

#[test]
fn a_ivf_is_built_in_bounded_cycles_and_switched_in_one() {
    let folder = support::folder("ivf-in-cycles");
    let second = Arc::new(AtomicU64::new(100));
    let db = support::open_with(&folder, at_clock(&second)).unwrap();
    support::run(
        &db,
        "CREATE TABLE expired (id INTEGER PRIMARY KEY, due TIMESTAMP EXPIRES) RETAIN 1 SECONDS",
    );
    // 2,000 rows are this column's size, and half of the 4,000 vectors a partition of it may
    // have outside an IVF and still be searched INDEXED: every search below is served.
    support::declare_docs(&db, GROUPED, "INDEXING_THRESHOLD 2000");
    support::load_docs(&db, 1..=2000, "a", gathered);
    db.run_all(&[
        "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT)",
        "INSERT INTO edges VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'D')",
    ]);
    let walk = "SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[e]->(b) COLUMNS (b.id AS b_id))";
    let query = gathered(60_000);
    let late = support::vector(60_001, GROUPED);
    let late_sql = support::by_mode(None, "INDEXED", 1);
    let found_late = |state: &str| {
        let stored = support::stored(&db, support::DOCS);
        let result = support::answer(&db, &late_sql, &late);
        let answer = support::assert_sound(&result, &stored, |_| true, &late, 1, state);
        assert_eq!(answer[0].key, Value::Int64(2001), "{state}");
    };

    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let first = support::watermark(&db);
    every_mode_answers(&db, &query, "before any cycle");
    assert_eq!(support::watermark(&db), first);
    for number in 1..=19_u64 {
        if number == 6 {
            // A write between two cycles commits and is found.
            support::insert_doc(&db, 2001, "a", Some(late.clone())).expect("a write in a build");
            found_late("written between two cycles");
        }
        db.execute(
            "INSERT INTO expired VALUES ($id, $due)",
            &params! { "id" => number as i64, "due" => Value::Timestamp((100 + number as i64) * 1000) },
        )
        .unwrap();
        second.store(100 + number, Ordering::SeqCst);
        let before = support::watermark(&db).get();
        let cycle = db.step_background_work().unwrap();
        assert_eq!(
            cycle.expired_rows,
            Some(1),
            "expiry beside build cycle {number}"
        );
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM expired"), 0);
        assert_eq!(support::rows(&db, walk).len(), 1, "walk in cycle {number}");
        let report = cycle.vector;
        let commits = support::watermark(&db).get() - before - 1;
        // The vectors the cycle reports done and left, the partitions left, and its commits:
        // the first writes what waits into blocks and finds that a build is due, the second
        // begins it, ten find centroids, one gives every slot its group, one writes the groups,
        // two measure and one switches: 17. The last two have nothing to do. The late row went
        // into a block in its own commit.
        // Physical compaction can advance on any cycle; it never adds a logical commit to the
        // build and expiry counts below.
        let wanted = match number {
            1 => (2000, 2000, 1, 1),
            14 => (2000, 0, 1, 1),
            15 | 16 => (0, 0, 1, 1),
            17 => (0, 0, 0, 1),
            18 | 19 => (0, 0, 0, 0),
            _ => (0, 2000, 1, 1),
        };
        assert_eq!(
            (
                count(report.maintenance_vectors_done),
                count(report.maintenance_vectors_remaining),
                count(report.remaining_partitions),
                commits
            ),
            wanted,
            "cycle {number}"
        );
        let partition = support::the_partition(&db);
        let probes = support::field(&partition, "probes").clone();
        if number < 17 {
            let state = if number == 1 { "pending" } else { "building" };
            assert_eq!(state_of(&partition).0, state, "after cycle {number}");
            assert_eq!((lists_of(&partition), probes), (None, Value::Null));
            let packed = if number < 14 { 0 } else { 2000 };
            assert_eq!(progress(&partition), [2000, packed, 2000 - packed]);
            // Until the switch every mode returns what EXACT returns.
            every_mode_answers(&db, &query, &format!("after cycle {number}"));
        } else {
            assert_eq!(state_of(&partition).0, "idle", "after cycle {number}");
            assert_eq!(lists_of(&partition), Some(45), "round(sqrt(2000))");
            // The recorded figure, within the 45 groups: it follows from the width measured over
            // the reach's distinct middles.
            assert_eq!(probes, Value::Int64(16), "probes after the switch");
            assert_eq!(progress(&partition), [0, 0, 0]);
        }
    }
    found_late("after the switch");
}

/// The bytes inspection reports for the index of the one partition.
fn index_bytes(db: &Database) -> i64 {
    support::whole(&support::the_partition(db), "durable_index_bytes")
}

#[test]
fn a_ivf_keeps_a_code_of_every_slot_and_measures_its_width() {
    let (_, db) = support::built("ivf-index-bytes", GROUPED, AT_1000, 2000);
    let partition = support::the_partition(&db);
    assert_eq!(lists_of(&partition), Some(45));
    // 2,000 slots of 24 bytes with keys of 9 are one block. The index is 45 centroids of 16
    // numbers, the record of 45 groups, the block's 2,000 binary codes of 4 bytes behind their
    // count, and the mean: a count of 8 bytes and the sum of each of the 16 numbers in 8.
    assert_eq!(
        support::whole(&partition, "durable_vector_bytes"),
        2000 * 24
    );
    assert_eq!(
        index_bytes(&db),
        45 * 4 * 16 + (12 + 8 * 46 + 4 * 16) + (4 + 2000 * 4) + 8 + 8 * 16
    );
}

#[test]
fn sealing_after_a_ivf_keeps_a_code_of_every_slot() {
    let (_, db) = support::built("sealing-after-ivf", GROUPED, AT_1000, 2000);
    let before = index_bytes(&db);
    support::load_docs(&db, 2001..=2300, "a", gathered);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    assert_eq!(count(support::cycle(&db).maintenance_vectors_done), 300);
    // 300 binary codes, and the count of the one tail block they are in.
    assert_eq!(index_bytes(&db) - before, 300 * 4 + 4);
    each_found_first(&db, 2001..=2300, gathered);
}

#[test]
fn vectors_sealed_while_a_first_build_starts_are_found_after_the_switch() {
    // Vectors of 64 numbers, of which a block takes 3,083: fewer than one cycle seals.
    const WIDE: usize = 64;
    fn wide(n: i64) -> Vec<f32> {
        support::gathered(n, WIDE)
    }
    let folder = support::folder("sealed-while-first-build-starts");
    let db = support::open(&folder);
    // The IVF is never built again, so the vectors sealed after it stay in its tail.
    support::declare_docs(&db, WIDE, "INDEXING_THRESHOLD 1000 COMPACTION NONE");
    support::load_docs(&db, 1..=2000, "a", wide);
    // A cycle advances builds before it seals: the first seals, and the second begins the
    // partition's first build. Of the 3,500 rows written then, their commit seals a whole
    // block, and the third cycle seals the start of the next.
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    assert_eq!(count(support::cycle(&db).maintenance_vectors_done), 2000);
    assert_eq!(state(&db).0, "pending");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT DEFAULT");
    support::cycle(&db);
    assert_eq!(count(support::cycle(&db).maintenance_vectors_done), 0);
    assert_eq!(state(&db).0, "building");
    support::load_docs(&db, 2001..=5500, "a", wide);
    let left = support::whole(&support::the_partition(&db), "unindexed_vectors");
    assert!(0 < left && left < 3500, "the commit sealed a block");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    assert_eq!(
        count(support::cycle(&db).maintenance_vectors_done),
        left as u64
    );
    support::index_all(&db);
    assert_eq!((state(&db).0, lists(&db)), ("idle".to_owned(), Some(45)));

    // Every search under INDEXED answers, and a row sealed in those cycles is the first row
    // of a search for its own vector, from the block that was filled and from the one begun.
    each_found_first(&db, (2001..=5500).step_by(233), wide);
    let stored = support::stored(&db, support::DOCS);
    let query = wide(60_002);
    let result = support::answer(&db, &support::by_mode(None, "INDEXED", 10), &query);
    support::assert_sound(&result, &stored, |_| true, &query, 10, "ten rows of 5,500");
}

#[test]
fn a_ivf_holds_every_live_vector_once_and_no_stale_slot() {
    let (_, small) = support::built("one-group-late-tail", GROUPED, "INDEXING_THRESHOLD 20", 20);
    support::run(&small, "SET UNINDEXED_VECTOR_LIMIT 1");
    support::run(&small, "DELETE FROM docs WHERE id <= 10");
    support::cycle(&small);
    support::cycle(&small);
    support::load_docs(&small, 21..=21, "a", gathered);
    support::cycle(&small);
    support::cycle(&small);
    support::cycle(&small);
    assert_eq!(lists(&small), Some(1));
    support::load_docs(&small, 22..=22, "a", gathered);
    support::cycle(&small);
    small
        .verify()
        .expect("a one-group switch retires late-tail binary codes");

    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000";
    let (_, db) = support::built("ivf-no-stale", GROUPED, clauses, 1000);
    support::load_docs(&db, 1001..=2000, "b", gathered);
    support::index_all(&db);
    // 150 rows of a get another vector and 150 rows of b are deleted: each leaves a slot.
    let tx = db.transaction().expect("begin");
    for id in 1..=150_i64 {
        tx.execute(
            "UPDATE docs SET v = $v WHERE id = $id",
            &params! { "id" => id, "v" => support::vector(61_000 + id, GROUPED) },
        )
        .expect("change a vector");
    }
    tx.commit().expect("commit");
    support::run(&db, "DELETE FROM docs WHERE id > 1850");
    let stale = |db: &Database| -> Vec<i64> {
        support::shown(db, "SHOW VECTOR_PARTITIONS")
            .iter()
            .map(|partition| support::whole(partition, "tombstones"))
            .collect()
    };
    assert_eq!(stale(&db), [150, 150]);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");

    for ran in 1..=100 {
        let report = support::cycle(&db);
        db.verify().expect("every published regroup state is sound");
        if report.maintenance_vectors_remaining == Some(0) && report.remaining_partitions == Some(0)
        {
            break;
        }
        assert!(ran < 100, "regrouping must drain");
    }
    // Metadata counts the partition's record of 113 bytes, the IVF's (12 bytes, 8 for each place
    // a group begins or the last ends, and its reach of 16 levels) and the mean's (a count and 16
    // sums of 8 bytes), each under a key of 9, and
    // each of the 1,850 rows left its one slot: 12 bytes under its key of 18. Codes and
    // centroids are block bytes.
    let expected: u64 = support::shown(&db, "SHOW VECTOR_PARTITIONS")
        .iter()
        .map(|p| {
            let places = lists_of(p).unwrap() as u64 + 1;
            (9 + 113) + (9 + 12 + 8 * places + 4 * 16) + (9 + 8 + 8 * 16)
        })
        .sum::<u64>()
        + 1850 * 30;
    assert_eq!(
        db.verify().unwrap().tables[0].vectors,
        expected,
        "applied deletion records are reclaimed"
    );
    assert_eq!(stale(&db), [0, 0], "after the regrouping");
    let stored = support::stored(&db, support::DOCS);
    let query = gathered(60_002);
    for (ctx, rows) in [("a", 1000), ("b", 850)] {
        let wanted = stored.nearest(|row| row[1] == support::text(ctx), &query, 5000);
        assert_eq!(wanted.len(), rows);
        let sql = support::by_mode(Some(&format!("ctx = '{ctx}'")), "EXACT", 5000);
        support::assert_nearest(&db, &sql, &query, &wanted, ctx);
    }
}

#[test]
fn a_build_packs_each_slot_live_at_its_source_once_whatever_departs_after() {
    // Cases (row 1 leaves grouped slot S1 for S2 before the build begins, S2 is in a block well
    // before it begins, vectors done). A build takes every vector its rows have when it begins,
    // those that wait among them: the 17 rows never moved, the new slots of rows 2 and 3, and one
    // slot of row 1, which is S2 whether it waited or not, or S1 while row 1 has not moved. That
    // is one slot for each of the 20 rows. Row 1 is deleted while the build runs, which takes
    // nothing away. The case that moves row 1 after the build began writes S2 into a block beside
    // the build, one more vector done.
    let cases = [(true, true, 20), (true, false, 20), (false, false, 21)];
    for (n, (before, early, done)) in cases.into_iter().enumerate() {
        let name = format!("departed-in-build-{n}");
        let (_, db) = support::built(&name, GROUPED, "INDEXING_THRESHOLD 20", 20);
        let move_to = |id: i64| {
            let v = support::vector(61_000 + id, GROUPED);
            let sql = "UPDATE docs SET v = $v WHERE id = $id";
            db.execute(sql, &params! { "id" => id, "v" => v })
                .expect("move a vector");
        };
        let state = |db: &Database| state(db).0;
        before.then(|| move_to(1));
        if early {
            support::seal_all(&db);
            assert_eq!(state(&db), "idle", "case {n}");
        }
        [2, 3].into_iter().for_each(move_to);
        support::cycle(&db); // discover the build
        support::cycle(&db); // begin it with what waits
        assert_eq!(state(&db), "building", "case {n}");
        assert_eq!(waiting(&db), 0, "case {n}: the build took what waited");
        let mut packed = 0;
        if !before {
            move_to(1);
            support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
            packed += count(support::cycle(&db).maintenance_vectors_done);
        }
        support::run(&db, "DELETE FROM docs WHERE id = 1");
        for _ in 0..100 {
            packed += count(support::cycle(&db).maintenance_vectors_done);
            if state(&db) != "building" {
                break;
            }
        }
        assert_ne!(state(&db), "building", "case {n}: the build finishes");
        assert_eq!(
            packed, done,
            "case {n}: a build packs each slot live at its source once, and never a slot \
             that had departed by its source, whatever departs while it runs"
        );
        let stale = support::whole(&support::the_partition(&db), "tombstones");
        let wanted = if before { 1 } else { 2 }; // S2, and S1 when it was packed
        assert_eq!(stale, wanted, "case {n}: row 1's stale slots");
        db.verify().expect("the switched IVF is sound");
    }
}

#[test]
fn a_partition_is_grouped_again_only_when_its_changes_reach_the_declared_share() {
    let named = |state: &str, reason: &str| (state.to_owned(), reason.to_owned());
    let tombstones = |db: &Database| support::whole(&support::the_partition(db), "tombstones");

    // New vectors: 20 in 100 of the IVF's 100 slots when nothing is declared, and the
    // declared 50.
    for (name, clause, share) in [
        ("regroup-default", "", 20_i64),
        ("regroup-declared", " COMPACTION (CHANGE_PERCENT = 50)", 50),
    ] {
        let clauses = format!("INDEXING_THRESHOLD 50{clause}");
        let (_, db) = support::built(name, GROUPED, &clauses, 100);
        support::load_docs(&db, 101..=99 + share, "a", gathered);
        support::index_all(&db);
        assert_eq!(state(&db), named("idle", "none"), "{name}: one below");
        assert_eq!(lists(&db), Some(10), "{name}: one below");
        support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        support::load_docs(&db, 100 + share..=100 + share, "a", gathered);
        let was = (support::watermark(&db), state(&db));
        support::answer(&db, &support::by_mode(None, "INDEXED", 3), &gathered(1));
        let now = (support::watermark(&db), state(&db));
        assert_eq!(now, was, "{name}: a search starts no regrouping");
        support::cycle(&db);
        support::cycle(&db);
        assert_eq!(state(&db), named("building", "changes"), "{name}");
        assert_eq!(support::index_all(&db).0, 5, "{name}: no training rounds");
        assert_eq!(lists(&db), Some(10), "{name}: kept groups");
        support::load_docs(&db, 101 + share..=225, "a", gathered);
        assert!(support::index_all(&db).0 > 10, "{name}: trained anew");
        assert_eq!(lists(&db), Some(15), "{name}: a doubling");
        assert_eq!(
            state(&db),
            named("idle", "none"),
            "{name}: nothing retained"
        );
        assert_eq!(tombstones(&db), 0);
    }
    for (shares, reason) in [
        ("10, TOMBSTONE_PERCENT = 50", "changes"),
        ("50, TOMBSTONE_PERCENT = 10", "tombstones"),
    ] {
        let clauses = format!("INDEXING_THRESHOLD 50 COMPACTION (CHANGE_PERCENT = {shares})");
        let (_, db) = support::built(reason, GROUPED, &clauses, 100);
        support::run(&db, "DELETE FROM docs WHERE id <= 10");
        support::cycle(&db);
        support::cycle(&db);
        assert_eq!(state(&db), named("building", reason), "{shares}");
    }

    // Slots rows have left: 10 in 100.
    let (_, db) = support::built("regroup-tombstones", GROUPED, "INDEXING_THRESHOLD 50", 100);
    support::run(&db, "DELETE FROM docs WHERE id < 10");
    support::index_all(&db);
    assert_eq!(state(&db), named("idle", "none"), "9 slots left behind");
    support::run(&db, "DELETE FROM docs WHERE id = 10");
    support::cycle(&db);
    support::cycle(&db);
    assert_eq!(state(&db), named("building", "tombstones"));
    support::index_all(&db);
    for round in 0..2 {
        db.execute(
            "UPDATE docs SET v = $v",
            &params! { "v" => gathered(70000 + round) },
        )
        .expect("turn over the vectors");
        support::index_all(&db);
    }
    assert_eq!(lists(&db), Some(13), "turnover finds centroids anew");

    let (_, db) = support::built("regroup-mixed", GROUPED, "INDEXING_THRESHOLD 50", 100);
    support::load_docs(&db, 101..=115, "a", gathered);
    support::run(&db, "DELETE FROM docs WHERE id <= 4");
    support::index_all(&db);
    assert_eq!(state(&db), named("idle", "none"), "19 changes");
    support::run(&db, "DELETE FROM docs WHERE id = 5");
    support::cycle(&db);
    support::cycle(&db);
    assert_eq!(state(&db), named("building", "changes"), "20 changes");
    // Under COMPACTION NONE the first IVF stays, whatever changes.
    let clauses = "INDEXING_THRESHOLD 50 COMPACTION NONE";
    let (_, db) = support::built("regroup-none", GROUPED, clauses, 100);
    support::load_docs(&db, 101..=150, "a", gathered);
    support::run(&db, "DELETE FROM docs WHERE id <= 25");
    support::index_all(&db);
    assert_eq!(state(&db), named("idle", "none"));
    assert_eq!(lists(&db), Some(10));
    let partition = support::the_partition(&db);
    assert_eq!(support::whole(&partition, "tombstones"), 25);
    let (stored, query) = (support::stored(&db, support::DOCS), gathered(60_000));
    let result = support::answer(&db, &support::by_mode(None, "INDEXED", 10), &query);
    support::assert_sound(&result, &stored, |_| true, &query, 10, "NONE");
    support::run(
        &db,
        "ALTER TABLE docs ALTER COLUMN v SET COMPACTION DEFAULT",
    );
    support::index_all(&db);
    assert_eq!(state(&db), named("idle", "none"));
    assert_eq!(tombstones(&db), 0);
}

#[test]
fn a_cycle_under_a_tight_limit_records_the_stall_and_the_old_ivf_serves() {
    // A round over 22 centroids of 512 numbers takes 135,168 bytes for its sums and centroids;
    // the limit leaves 98,304 over what an open sets aside.
    const WIDE: usize = 512;
    let extra = support::limit_commit_bytes() + (96 << 10);
    let limit = support::opening::open_floor() + extra + extra / 15;
    let (folder, db) = support::built("stalled-build", WIDE, "INDEXING_THRESHOLD 200", 400);
    support::load_docs(&db, 401..=480, "a", |n| support::gathered(n, WIDE));
    // This cycle seals the 80 and begins the regrouping they make due.
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    assert_eq!(count(support::cycle(&db).maintenance_vectors_done), 80);
    let stored = support::stored(&db, support::DOCS);
    support::close(db);
    let db = support::open_limited(&folder, limit);
    support::cycle(&db);
    support::cycle(&db);
    let report = match db.finish_background_work() {
        Ok(report) => report.vector,
        Err(error) => panic!("a cycle whose step does not fit was refused: {error:?}"),
    };
    assert_eq!(
        (
            count(report.stalled_partitions),
            count(report.remaining_partitions)
        ),
        (1, 1)
    );
    let partition = support::the_partition(&db);
    assert_eq!(
        state_of(&partition),
        ("stalled".to_owned(), "memory_limit".to_owned())
    );
    assert_eq!(
        support::word(&partition, "recovery_action"),
        "raise the memory limit"
    );
    let index = support::shown(&db, "SHOW VECTOR_INDEXES").remove(0);
    assert_eq!(support::word(&index, "maintenance_state"), "stalled");
    assert_eq!(support::whole(&index, "stalled_partitions"), 1);
    assert_eq!(support::whole(&index, "live_partitions"), 1);
    let done = count(report.maintenance_vectors_done);
    assert!(done == 0, "a stalled step moves no vector");
    assert_eq!(
        support::word(&index, "recovery_action"),
        "raise the memory limit"
    );

    // The IVF in force still serves.
    assert_eq!(lists_of(&partition), Some(20));
    let query = support::gathered(60_003, WIDE);
    let result = support::answer(&db, &support::by_mode(None, "INDEXED", 10), &query);
    support::assert_sound(&result, &stored, |_| true, &query, 10, "while stalled");
    // A host's loop of cycles ends at its first cycle when all that is left is stalled.
    assert_eq!(
        support::index_all(&db).0,
        1,
        "cycles run while all left is stalled"
    );

    // The open's limit is the session's ceiling, so room is made by opening with more.
    support::close(db);
    let db = support::open_limited(&folder, 64 << 20);
    support::index_all(&db);
    let partition = support::the_partition(&db);
    assert_eq!(state_of(&partition), ("idle".to_owned(), "none".to_owned()));
    assert_eq!(lists_of(&partition), Some(20), "kept centroids");
    assert_eq!(count(support::cycle(&db).stalled_partitions), 0);
}

#[test]
fn vectors_an_index_is_due_with_go_into_blocks_below_the_limit() {
    // 200 more beside an index of 1,000 are the 20% that make the next one due, once they are in
    // blocks. No block is full and the limit is far off.
    let since_build = |db: &Database| -> String {
        let explained = db.explain(&support::by_mode(None, "INDEXED", 10)).unwrap();
        let mut lines = explained.lines().map(str::trim);
        let line = lines.find_map(|line| line.strip_prefix("vectors_since_build: "));
        line.expect("a partition is told").to_owned()
    };
    let at_rest = |db: &Database, what: &str| {
        let partition = support::the_partition(db);
        assert_eq!(
            state_of(&partition),
            ("idle".to_owned(), "none".to_owned()),
            "{what}: the store comes to rest"
        );
        assert_eq!(waiting(db), 0, "{what}: an index is due with what waits");
        assert_eq!(since_build(db), "0", "{what}: the index is built with them");
        assert_eq!(support::whole(&partition, "tombstones"), 0, "{what}");
    };
    let (folder, db) = support::built("due-with-waiting", GROUPED, AT_1000, 1000);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 5000");
    support::load_docs(&db, 1001..=1200, "a", gathered);
    assert_eq!(waiting(&db), 200, "the limit is 5,000");
    support::maintenance(&db);
    at_rest(&db, "200 vectors beside 1,000");

    // One statement gives every row another vector: 1,200 wait and no slot is live.
    let vector = params! { "v" => gathered(70_000) };
    db.execute("UPDATE docs SET v = $v", &vector).unwrap();
    assert_eq!(waiting(&db), 1200, "every row waits again");
    support::maintenance(&db);
    at_rest(&db, "every row changed");
    db.verify().unwrap();

    // The commit that makes an index due with what waits wakes the worker; no clock does.
    support::run(&db, "CREATE TABLE marks (id INTEGER PRIMARY KEY)");
    support::close(db);
    let (db, syncs) = open_with_worker(&folder, false, None);
    support::load_docs(&db, 1201..=1440, "a", gathered);
    until_rested(&db, &syncs, |db| {
        waiting(db) == 0 && state(db).0 == "idle" && since_build(db) == "0"
    });
    at_rest(&db, "240 vectors beside 1,200, by the worker");
    support::close(db);
}

#[test]
fn vectors_written_beside_a_build_wait_until_the_limit() {
    for (limit, left) in [(100, 40), (40, 0)] {
        let db = support::open(&support::folder(&format!("beside-a-build-{limit}")));
        support::declare_docs(&db, GROUPED, AT_1000);
        support::load_docs(&db, 1..=1000, "a", gathered);
        while state(&db).0 == "pending" {
            support::cycle(&db);
        }
        assert_eq!((state(&db).0.as_str(), waiting(&db)), ("building", 0));
        support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 100");
        support::load_docs(&db, 1001..=1040, "a", gathered);
        assert_eq!(waiting(&db), 40, "40 written beside a build are under 100");
        support::run(&db, &format!("SET UNINDEXED_VECTOR_LIMIT {limit}"));
        let mut beside = 0;
        while state(&db).0 != "idle" {
            support::cycle(&db);
            assert_eq!(
                waiting(&db),
                left,
                "a build under way takes no more vectors, so only a limit of {limit} decides"
            );
            beside += u32::from(state(&db).0 == "building");
            assert!(beside < 100, "the build ends");
        }
        assert!(beside > 0, "the build was still under way after a cycle");
        let groups = Some(32);
        assert_eq!(lists(&db), groups, "the square root of the 1,000 it began with");
        each_found_first(&db, 1001..=1040, gathered);
        db.verify().unwrap();
    }
}

#[test]
fn an_index_of_one_group_under_compaction_none_answers_indexed_with_the_rows_of_exact() {
    let db = support::open(&support::folder("one-group-kept-for-good"));
    support::declare_docs(&db, GROUPED, "INDEXING_THRESHOLD 1 COMPACTION NONE");
    support::load_docs(&db, 1..=1, "a", gathered);
    support::index_all(&db);
    assert_eq!(lists(&db), Some(1), "an index of one vector has one group");
    let same = |what: &str| {
        for query in [gathered(60_001), gathered(60_002)] {
            let rows = |mode: &str| {
                let sql = support::by_mode(None, mode, 10);
                support::answer(&db, &sql, &query).rows().to_vec()
            };
            assert_eq!(
                rows("INDEXED"),
                rows("EXACT"),
                "{what}: an index of one group is no index to choose from, so every vector is \
                 compared"
            );
        }
        let available = support::the_partition(&db)["indexed_available"].clone();
        assert_eq!(available, Value::Bool(true), "{what}: SHOW says the same");
    };
    support::load_docs(&db, 2..=11, "a", gathered);
    same("ten vectors wait beside it");
    support::cycle(&db);
    support::cycle(&db);
    same("after two cycles");
    support::load_docs(&db, 12..=3000, "a", gathered);
    support::index_all(&db);
    assert_eq!(lists(&db), Some(1), "COMPACTION NONE keeps the first index");
    same("3,000 times its vectors came since");
}

#[test]
fn a_build_refused_memory_for_its_first_step_says_stalled_until_the_limit_has_room() {
    // 80 vectors in blocks beside an index of 400 make the next one due. Its first step begins the
    // build, so there is no build yet for a report to find when that step is refused.
    const WIDE: usize = 512;
    let (folder, db) = support::built("no-first-step", WIDE, "INDEXING_THRESHOLD 200", 400);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 80");
    support::load_docs(&db, 401..=480, "a", |n| support::gathered(n, WIDE));
    assert_eq!((state(&db).0.as_str(), waiting(&db)), ("pending", 0));
    support::close(db);
    let floor = support::opening::open_floor() + support::limit_commit_bytes();
    let told = |folder: &Path, limit: usize| {
        let db = support::open_limited(folder, limit);
        // The first cycle finds the build that is due and the second takes its step.
        support::cycle(&db);
        support::cycle(&db);
        support::close(db);
        let partition = support::the_partition(&support::open(folder));
        let (state, reason) = state_of(&partition);
        let help = support::word(&partition, "recovery_action");
        [state, reason, help]
    };
    let stalled = ["stalled", "memory_limit", "raise the memory limit"];
    let building = ["building", "changes", "none"];
    let mut refused = Vec::new();
    // Each limit meets a store of its own, 8 KiB more each time until the first step fits.
    for room in (0..).step_by(8 << 10) {
        assert!(room < 64 << 20, "no limit had room for the first step");
        let copy = support::folder(&format!("no-first-step-{room}"));
        std::fs::create_dir_all(&copy).unwrap();
        std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
        let shown = told(&copy, floor + room);
        if shown == building {
            break;
        }
        assert_eq!(
            shown, stalled,
            "{room} bytes over the floor: a build is either under way or says what holds it"
        );
        refused.push(copy);
    }
    let first = refused.first().expect("the floor has no room for a step");
    assert_eq!(
        told(first, 64 << 20),
        building,
        "the same store goes on once the limit has room"
    );
}

/// A vector of which a block has room for 491.
const WIDE: usize = 512;

fn wide(n: i64) -> Vec<f32> {
    support::gathered(n, WIDE)
}

#[test]
fn a_build_takes_every_vector_that_waited_when_it_began() {
    // 1,100 vectors wait, more than two blocks of them, and make the first index due. Under
    // COMPACTION NONE it is the only one there will ever be, so what it leaves waits for good.
    let db = support::open(&support::folder("taken-over-several-blocks"));
    support::declare_docs(&db, WIDE, "INDEXING_THRESHOLD 1100 COMPACTION NONE");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 5000");
    support::load_docs(&db, 1..=1100, "a", wide);
    assert_eq!(waiting(&db), 1100, "the limit is 5,000");
    support::maintenance(&db);
    assert_eq!(state(&db), ("idle".to_owned(), "none".to_owned()));
    assert_eq!(waiting(&db), 0, "the build takes all that waits, over several blocks too");
    assert_eq!(lists(&db), Some(33), "the square root of all 1,100");
    each_found_first(&db, (1..=1100).step_by(100), wide);
    db.verify().unwrap();
}

/// One test for each of the phases of building an index, which gives `$check` its number.
macro_rules! in_phases {
    ($check:ident: $($name:ident $phase:literal,)*) => {$(
        #[test]
        fn $name() { $check($phase); }
    )*};
}
in_phases! {
    lost_build_is_made_again:
    a_build_whose_record_is_missing_when_training_is_damaged_and_made_again 0,
    a_build_whose_record_is_missing_when_assigning_is_damaged_and_made_again 1,
    a_build_whose_record_is_missing_when_writing_groups_is_damaged_and_made_again 2,
    a_build_whose_record_is_missing_when_measuring_the_gap_is_damaged_and_made_again 3,
    a_build_whose_record_is_missing_when_measuring_the_width_is_damaged_and_made_again 4,
    a_build_whose_record_is_missing_when_put_in_force_is_damaged_and_made_again 5,
    a_build_whose_record_is_missing_when_removing_departed_rows_is_damaged_and_made_again 6,
}
in_phases! {
    lost_build_is_deleted:
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_training 0,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_assigning 1,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_writing_groups 2,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_measuring_the_gap 3,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_measuring_the_width 4,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_put_in_force 5,
    a_delete_of_every_row_leaves_nothing_of_a_build_lost_when_removing_departed_rows 6,
}

fn lost_build_is_made_again(phase: u8) {
    let db = support::open(&support::build_without_record("missing-build-shown", phase));
    assert_eq!(
        state(&db),
        ("pending".to_owned(), "damaged".to_owned()),
        "the partition names a build of which there is no record"
    );
    support::maintenance(&db);
    assert_eq!(state(&db), ("idle".to_owned(), "none".to_owned()));
    assert_eq!(lists(&db), Some(24), "the index is built again");
    each_found_first(&db, (1..=600).step_by(100), wide);
    db.verify().expect("no block of the lost build is left");
}

fn lost_build_is_deleted(phase: u8) {
    let folder = support::build_without_record("missing-build-deleted", phase);
    let db = support::open(&folder);
    support::run(&db, "DELETE FROM docs");
    support::close(db);
    let left: Vec<_> = support::raw::vector_records(&folder).into_keys().collect();
    assert!(
        left.is_empty(),
        "a partition with no row keeps no record, nor does its lost build: {left:?}"
    );
    let db = support::open(&folder);
    db.verify().expect("an emptied store is sound");
}

/// `docs` with `rows` waiting vectors of `dimension` numbers, whose first index has just become
/// due. Under COMPACTION NONE it is the only one there will ever be.
fn due(db: &Database, dimension: usize, rows: i64) {
    let clauses = format!("INDEXING_THRESHOLD {rows} COMPACTION NONE");
    support::declare_docs(db, dimension, &clauses);
    support::run(db, "SET UNINDEXED_VECTOR_LIMIT 5000");
    support::load_docs(db, 1..=rows, "a", |n| support::gathered(n, dimension));
    assert_eq!(waiting(db), rows, "the limit is 5,000");
}

/// Code of the host that, once armed, stops the background work after each of its commits, where
/// other writers can proceed, until the test lets it go on.
struct StoppedCommits {
    armed: AtomicBool,
    told: mpsc::Sender<()>,
    go: Mutex<mpsc::Receiver<()>>,
    /// The commits of this thread go on.
    test: std::thread::ThreadId,
}

impl contextdb::DatabasePlugin for StoppedCommits {
    fn after_commit(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource) {
        let jobs = std::thread::current().id();
        if self.armed.load(Ordering::SeqCst) && self.test != jobs {
            self.told.send(()).unwrap();
            self.go.lock().unwrap().recv().unwrap();
        }
    }
}

/// A store where 800 vectors, more than a block of them, wait for a due index, and the background
/// work ran to its end with `act` done between the commit of the first block and the next commit.
fn acted_on(name: &str, act: fn(&Database)) -> Database {
    let ((told, committed), (let_go, go)) = (mpsc::channel(), mpsc::channel());
    let commits = Arc::new(StoppedCommits {
        armed: AtomicBool::new(false),
        told,
        go: Mutex::new(go),
        test: std::thread::current().id(),
    });
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(commits.clone());
    let db = support::open_with(&support::folder(name), options).unwrap();
    due(&db, WIDE, 800);
    commits.armed.store(true, Ordering::SeqCst);
    std::thread::scope(|scope| {
        let work = scope.spawn(|| db.finish_background_work());
        loop {
            committed.recv().unwrap();
            let first = waiting(&db) < 800;
            if first {
                commits.armed.store(false, Ordering::SeqCst);
                act(&db);
            }
            let_go.send(()).unwrap();
            if first {
                break;
            }
        }
        work.join().unwrap().unwrap();
    });
    db
}

/// The vectors of 512 numbers that a block takes: each has 8 bytes beside its numbers, a key of 9
/// and the 4 that say where the key ends, and the block has 4 for their count.
const IN_A_BLOCK: i64 = (262_144 - 4) / (WIDE as i64 + 8 + 9 + 4);

#[test]
fn an_index_build_begins_beside_a_writer_and_leaves_none_waiting_when_it_rests() {
    // 800 vectors wait, two blocks of them. After each step every vector is updated and 10 more
    // rows come.
    let db = support::open(&support::folder("due-under-steady-writes"));
    support::declare_docs(&db, WIDE, "INDEXING_THRESHOLD 800");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 5000");
    support::load_docs(&db, 1..=800, "a", wide);
    let blocks = (800 - 1) / IN_A_BLOCK + 1;
    let (mut rows, mut begun) = (800, false);
    for step in 1..=blocks + 1 {
        support::cycle(&db);
        begun |= state(&db).0 == "building";
        let write = db.transaction().unwrap();
        for id in 1..=rows {
            let new = params! { "id" => id, "v" => wide(id + step * 1000) };
            let update = "UPDATE docs SET v = $v WHERE id = $id";
            write.execute(update, &new).unwrap();
        }
        write.commit().unwrap();
        support::load_docs(&db, rows + 1..=rows + 10, "a", |n| wide(n + step * 1000));
        rows += 10;
        if begun {
            break;
        }
    }
    assert!(
        begun,
        "a build begins after as many steps as there were blocks waiting, {blocks}, and one"
    );
    support::maintenance(&db);
    assert_eq!(state(&db), ("idle".to_owned(), "none".to_owned()));
    assert_eq!(waiting(&db), 0, "the writer rests, and every vector is in a block");
    support::assert_nearest(
        &db,
        &support::by_mode(None, "INDEXED", 10),
        &wide(60_001),
        &support::stored(&db, support::DOCS).nearest(|_| true, &wide(60_001), 10),
        "after the writer came to rest",
    );
    db.verify().unwrap();
}

#[test]
fn an_alter_made_while_waiting_vectors_are_written_holds_for_the_build_that_follows() {
    let db = acted_on("altered-before-the-build", |db| {
        let raise = "ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD 900";
        support::run(db, raise);
    });
    assert_eq!(
        lists(&db),
        None,
        "800 rows are under the threshold of 900 that was committed before the build began"
    );
    assert_eq!(state(&db).0, "idle", "no build is due or under way");
    db.verify().unwrap();
}

#[test]
fn a_cancel_while_waiting_vectors_are_written_stops_after_the_commit_under_way() {
    let db = acted_on("cancelled-before-the-build", |db| db.cancel());
    assert_eq!(
        (state(&db).0.as_str(), waiting(&db)),
        ("pending", 800 - IN_A_BLOCK),
        "one block was committed when cancel() came, and nothing after it"
    );
    db.verify().unwrap();
    db.finish_background_work().unwrap();
    assert_eq!((state(&db).0.as_str(), waiting(&db)), ("idle", 0));
    assert_eq!(lists(&db), Some(28), "the square root of all 800");
}

#[test]
fn a_disk_refusal_while_waiting_vectors_are_written_is_shown_and_the_build_goes_on_with_room() {
    // 1,800 vectors of 1,024 numbers are eight blocks, and there is room for a few of them.
    let folder = support::folder("refused-before-the-build");
    let db = support::open(&folder);
    due(&db, 1024, 1800);
    // A reader keeps every page that is freed, so each block takes new room and nothing else
    // that works beside the build makes any.
    let reader = db.read_session(Default::default()).unwrap();
    let reader = reader.into_one_moment().unwrap();
    db.set_disk_limit(support::data_file(&folder) + (1 << 20))
        .unwrap();
    let refused = || {
        db.maintenance_jobs().unwrap().iter().any(|job| {
            matches!(job.job, JobName::Index { .. })
                && matches!(&job.state, JobState::Waits(on) if on.contains(&WaitsFor::DiskLimit))
        })
    };
    let mut steps = 0;
    while !refused() {
        db.step_background_work().unwrap();
        steps += 1;
        assert!(steps <= 9, "eight blocks do not fit into 1 MiB");
    }
    let left = waiting(&db);
    assert!(
        left > 0 && left < 1800,
        "some blocks fit under the limit, and not all: {left} wait"
    );
    let told = support::the_partition(&db);
    let words = ["maintenance_state", "maintenance_reason", "recovery_action"];
    assert_eq!(
        words.map(|name| support::word(&told, name)),
        ["stalled", "disk_limit", "raise the disk limit or free space"],
        "SHOW VECTOR_PARTITIONS says why the {left} still wait"
    );
    drop(reader);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    let mut steps = 0;
    while state(&db).0 != "building" {
        db.step_background_work().unwrap();
        steps += 1;
        assert!(steps <= 9, "with room the build begins after eight blocks at most");
    }
    assert_eq!(waiting(&db), 0, "with room the rest went into blocks");
    db.verify().unwrap();
}
