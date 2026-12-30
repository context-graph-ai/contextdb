//! The operations counted for the subject of `behaviour/vectors/maintenance.rs`.

use crate::support;
use crate::support::vecmaint;
use crate::support::vectors_maintenance::*;
use contextdb::{Database, DatabaseOpenOptions, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use support::{Run, count};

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
        db.execute("INSERT INTO docs VALUES ($id, $v)", &row)
            .unwrap();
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
