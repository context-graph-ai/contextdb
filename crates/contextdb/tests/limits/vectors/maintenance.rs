//! The memory and disk limits for the subject of `behaviour/vectors/maintenance.rs`.

use crate::support;
use crate::support::vectors_maintenance::*;
use contextdb::{Database, DatabaseOpenOptions, JobName, JobState, Value, WaitsFor, params};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use support::{Run, count};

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
    let left = support::whole(&partitions[0], "unindexed_vectors");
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
        let report = db.step_background_work().unwrap();
        expired += count(report.expired_rows);
        report.work_remaining == Some(false) && report.dropped_records_remain == Some(false)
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
            let cycle = db.step_background_work().unwrap();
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
        db.step_background_work().unwrap();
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
        support::run(&db, "VACUUM");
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
        [
            "stalled",
            "disk_limit",
            "raise the disk limit or free space"
        ],
        "SHOW VECTOR_PARTITIONS says why the {left} still wait"
    );
    drop(reader);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    let mut steps = 0;
    while state(&db).0 != "building" {
        db.step_background_work().unwrap();
        steps += 1;
        assert!(
            steps <= 9,
            "with room the build begins after eight blocks at most"
        );
    }
    assert_eq!(waiting(&db), 0, "with room the rest went into blocks");
    db.verify().unwrap();
}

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
