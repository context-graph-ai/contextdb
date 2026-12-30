//! Readers in other processes: they read while the one writer commits, each statement from one
//! moment, and a PURGE cuts off a reader that holds an older view. What a killed reader or writer
//! leaves is in `crash/readers/sessions.rs`.

use crate::support;
use crate::support::readers::*;
use contextdb::{
    Clock, Database, DatabaseOpenOptions, Error, ReadProgress, ReadProgressObserver, ReadSession,
    Value, params,
};
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::Child;

/// A store's clock and a read session's observer. Given a handle, the first clock read on the
/// test's thread after a statement has completed its work commits `PURGE FROM t` through that
/// handle and keeps its answer.
struct PurgeOnClock {
    test: ThreadId,
    db: Mutex<Option<Database>>,
    armed: AtomicBool,
    purged: Mutex<Option<contextdb::Result<()>>>,
}

impl ReadProgressObserver for PurgeOnClock {
    fn progress(&self, _: ReadProgress) {}
    fn completed(&self, _: ReadProgress) {
        let given = self.db.lock().unwrap().is_some();
        self.armed.store(given, Ordering::SeqCst);
    }
}

impl Clock for PurgeOnClock {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> SystemTime {
        if std::thread::current().id() == self.test && self.armed.swap(false, Ordering::SeqCst) {
            let db = self.db.lock().unwrap().take().unwrap();
            let purged = db.execute("PURGE FROM t", &params! {}).map(drop);
            *self.purged.lock().unwrap() = Some(purged);
        }
        UNIX_EPOCH + Duration::from_secs(1_700_000_000)
    }
}

#[test]
fn a_purge_cuts_off_a_reader_holding_an_older_view() {
    if let Some(role) = support::role() {
        let (reader, counting, reads) = support::reader_pausing(&role);
        counting.store(true, Ordering::SeqCst);
        let result = reader.execute("SELECT id, name FROM t ORDER BY id", &params! {});
        counting.store(false, Ordering::SeqCst);
        if role.number("pause_at") == 0 {
            assert_eq!(result.unwrap().rows().len(), ROWS as usize);
            support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
        } else {
            assert_eq!(format!("{:?}", result.unwrap_err()), "AuthoritativeErasure");
            let next = reader.execute("SELECT id FROM t", &params! {});
            assert!(next.unwrap().rows().is_empty());
            support::say("cut off");
        }
        return;
    }
    let test = "a_purge_cuts_off_a_reader_holding_an_older_view";
    for turn in [
        "",
        "PURGE FROM t",
        "SET DISK_LIMIT UNLIMITED",
        "commit",
        "CREATE TABLE other(id INT)",
        "maintenance",
        "DELETE FROM t WHERE id IN (SELECT id FROM t)",
        "open",
    ] {
        let folder = support::folder(&format!("purge-held-reader-{turn}"));
        let purging = Arc::new(PurgeOnClock {
            test: std::thread::current().id(),
            db: Mutex::default(),
            armed: AtomicBool::default(),
            purged: Mutex::default(),
        });
        let options = support::clock_options(purging.clone());
        let mut db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert_together(&db, 1..=ROWS);
        // The store's clock commits the purge inside the live cursor's first fetch, after its
        // page is built and before it is handed over; the session sets no time limit.
        let mut limits = contextdb::ReadLimits::default();
        (
            limits.statement_timeout,
            limits.cursor_idle,
            limits.cursor_lifetime,
        ) = (None, None, None);
        let r = db
            .read_session_with_progress(limits, purging.clone())
            .unwrap();
        // Frozen, so that the purge leaves its moment older than the newest commit.
        let r2 = db.read_session(Default::default()).unwrap();
        let r2 = r2.into_one_moment().unwrap();
        drop(r.open_cursor("SELECT id FROM t", &params! {}).unwrap()); // records the form
        let idle = support::memory_used(&r);
        let mut cursor = r.open_cursor("SELECT id FROM t", &params! {}).unwrap();
        let mut frozen = r2.open_cursor("SELECT id FROM t", &params! {}).unwrap();
        assert!(
            cursor.has_more(),
            "a cursor that has produced nothing yet has more to give"
        );
        let (_, mut reader) = support::stopped_halfway(test, "reader", &folder);
        let events = db.subscribe().unwrap();
        let primary = db.committed_watermark().unwrap().get() + 1;
        // A temporary file from before the purge. Where a turn is to finish the purge, a folder of
        // its name is in the way, so the purge fails once it is saved.
        let left = folder.join("spill/0-0-0");
        let rows = left.join("data");
        std::fs::create_dir_all(if turn.is_empty() { &left } else { &rows }).unwrap();
        if turn.is_empty() {
            std::fs::write(&rows, "erased rows").unwrap();
        }
        *purging.db.lock().unwrap() = Some(db.clone());
        let erased = |read: contextdb::Result<()>| format!("{:?}", read.unwrap_err());
        for cursor in [&mut cursor, &mut frozen] {
            assert_eq!(erased(cursor.fetch(None).map(drop)), "AuthoritativeErasure");
            let page = cursor.fetch(None).unwrap();
            assert!(page.rows().is_empty() && !cursor.has_more(), "finished");
        }
        let result = purging
            .purged
            .lock()
            .unwrap()
            .take()
            .expect("the clock purged");
        assert_eq!(result.is_ok(), turn.is_empty());
        assert!(result.is_ok() || matches!(result, Err(Error::RowsErasedPurgeUnfinished { .. })));
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 0);
        let after = support::memory_used(&r);
        assert!(after <= idle, "a cut-off cursor's charge is released");
        let stopped = r2.execute("SELECT id FROM t", &params! {}).unwrap_err();
        assert_eq!(
            stopped.help(),
            ["run it again; reopen a cursor or a one-moment session"]
        );
        assert_eq!(erased(Err(stopped)), "AuthoritativeErasure");
        let versions = r2.row_versions("t", &[Value::Int64(1)], 4).map(drop);
        assert_eq!(erased(versions), "AuthoritativeErasure");
        assert_eq!(erased(r2.store_id().map(drop)), "AuthoritativeErasure");
        if turn.is_empty() {
            // A read with no handoff after it checks the frozen view's own emptied file.
            let status = r2.event_bus_status().map(drop);
            assert_eq!(erased(status), "AuthoritativeErasure");
        }
        let event = events.try_recv().unwrap();
        assert_eq!(event.commit.get(), primary);
        assert_eq!(event.row_count, ROWS as usize);
        assert_eq!(event.tables_changed(), ["t"]);
        if !turn.is_empty() {
            std::fs::remove_dir(&rows).unwrap();
            std::fs::write(&rows, "erased rows").unwrap();
        }
        if turn == "open" {
            db = support::reopen(db, &folder);
        }
        match turn {
            "" | "open" => (),
            "commit" => db.transaction().unwrap().commit().map(drop).unwrap(),
            "maintenance" => db.finish_background_work().map(drop).unwrap(),
            sql => drop(support::run(&db, sql)),
        }
        let kept = std::fs::metadata(&rows).map_or(0, |file| file.len());
        assert_eq!(kept, 0, "a finished purge leaves no erased row in a file");
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 0);
        assert!(events.try_iter().all(|event| event.row_count == 0));
        reader.tell("go");
        reader.expect("cut off");
        reader.end();
        drop((cursor, frozen, r, r2));
        assert!(support::listing(&folder.join("readers")).is_empty());
    }
}

#[test]
fn a_purge_that_cannot_end_a_reader_is_refused_and_has_erased_nothing() {
    let folder = support::folder("purge-cannot-end-a-reader");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let readers = folder.join("readers");
    let before = support::listing(&readers);
    let frozen = support::snapshot_reader(&db);
    let mut own = support::listing(&readers);
    own.retain(|name| !before.contains(name));
    assert_eq!(own.len(), 1, "the held session leaves one file of its own");
    // A folder is where the file of the session was, so nothing can tell the session.
    let (path, aside) = (readers.join(&own[0]), folder.join("aside"));
    std::fs::rename(&path, &aside).unwrap();
    std::fs::create_dir(&path).unwrap();

    let purge = "PURGE FROM t WHERE id < 3";
    let refused = db.execute(purge, &params! {});
    assert!(
        matches!(refused, Err(Error::StoreIo { .. })),
        "a reader that goes on would answer with erased rows: {refused:?}"
    );
    let all = "SELECT id FROM t ORDER BY id";
    match frozen.execute(all, &params! {}) {
        Ok(read) => assert_eq!(read.rows().len(), 3, "never too few rows"),
        Err(ended) => assert!(matches!(ended, Error::AuthoritativeErasure), "{ended:?}"),
    }
    let other = support::open_reader(&folder, None);
    for ids in [support::ids(&db, all), support::ids(&other, all)] {
        assert_eq!(ids, [1, 2, 3], "a refused PURGE erases nothing");
    }

    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&aside, &path).unwrap();
    support::run(&db, purge);
    let status = frozen.event_bus_status().map(drop);
    assert!(
        matches!(status, Err(Error::AuthoritativeErasure)),
        "{status:?}"
    );
    assert_eq!(support::ids(&other, all), [3]);
}

#[test]
fn a_reader_in_another_process_reads_while_the_writer_commits() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test = "a_reader_in_another_process_reads_while_the_writer_commits";
    let folder = support::folder("reader-beside-writer");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);

    // Another store has its own lock: its writer and its reader are not held back by this one.
    let other = support::folder("reader-beside-writer-b");
    let b = support::open(&other);
    support::declare(&b);
    support::insert(&b, 1..=3);
    support::assert_rows_are(&support::open_reader(&other, None), 1..=3);

    // A reader opens the store while the writer holds it, and reads.
    let mut reader = Child::start(test, "reader", &folder);
    reader.expect("open");
    reader.ask("read", "rows 3");

    // The writer commits while that session is open, and the session's next statement sees it.
    support::insert(&db, 4..=4);
    reader.ask("read", "rows 4");

    // A reader that starts later sees the whole newer state.
    let mut later = Child::start(test, "reader", &folder);
    later.expect("open");
    later.ask("read", "rows 4");

    // With two sessions open the writer goes on committing, and both follow.
    support::insert(&db, 5..=6);
    for reader in [&mut reader, &mut later] {
        reader.ask("read", "rows 6");
        reader.end();
    }
    support::insert(&db, 7..=7);
    support::assert_rows_are(&db, 1..=7);
}

#[test]
fn a_statement_reads_one_moment_while_commits_land_under_it() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test = "a_statement_reads_one_moment_while_commits_land_under_it";
    // The writer is there from the start, or no writer exists until the statement is stopped.
    for absent in [false, true] {
        let folder = support::folder(&format!("statement-one-moment-{absent}"));
        let db = support::open_with_rows(&folder, 1..=ROWS);
        let db = Some(db).filter(|_| !absent);
        let mut reader = scanner_stopped_inside_its_scan(test, &folder, ROWS);
        let db = db.unwrap_or_else(|| support::open(&folder));

        // Under the stopped statement the writer adds rows, removes half of what the statement
        // has still to read or has read, and commits many times so that freed pages come up for
        // reuse.
        support::insert(&db, ROWS + 1..=ROWS + 100);
        support::run(&db, &format!("DELETE FROM t WHERE id <= {}", ROWS / 2));
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), ROWS / 2 + 100);
        if absent {
            support::close(db);
        }

        // Let go, the statement answers with the rows of the moment it began at, every one
        // whole; the session's next statement sees the store as it is now.
        reader.tell("go");
        reader.expect(&format!("scanned {ROWS}"));
        reader.until(&format!("now {}", ROWS / 2 + 100));
        reader.end();
    }
}

#[test]
fn a_row_its_vector_and_its_edge_changed_together_are_read_at_one_moment() {
    let db = support::open(&support::folder("one-moment-together"));
    support::declare_docs(&db, 4, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 4");
    support::load_docs(&db, 1..=10, "a", |n| support::vector(n, 4));
    support::run(
        &db,
        "CREATE TABLE edges (source_id UUID, target_id UUID, edge_type TEXT)",
    );
    let kept = db.read_session(Default::default()).unwrap();
    let kept = kept.into_one_moment().unwrap();
    let tx = db.transaction().unwrap();
    let moved = params! {"v" => Value::Vector(support::vector(99, 4))};
    tx.execute("UPDATE docs SET v = $v WHERE id = 1", &moved)
        .unwrap();
    support::run(
        &tx,
        "INSERT INTO edges VALUES ('00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'E')",
    );
    tx.commit().unwrap();
    let nearest = support::by_mode(None, "EXACT", 1);
    let walk = "SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[e]->(b) COLUMNS (b.id AS b_id))";
    let at = |sql: &str, moment: Option<&ReadSession>| {
        let q = params! {"q" => support::vector(1, 4)};
        let read = moment.map_or_else(|| db.execute(sql, &q), |m| m.execute(sql, &q));
        read.unwrap()
    };
    for (moment, kept_row, edges) in [(Some(&kept), true, 0), (None, false, 1)] {
        let first = at(&nearest, moment).rows()[0][0] == Value::Int64(1);
        let seen = (first, at(walk, moment).rows().len());
        assert_eq!(seen, (kept_row, edges), "one version");
    }
    // One statement over the edges and a vector search reads one moment: the kept view has no
    // edge, so no row; the newest has the edge and the moved vector, so its nearest is not row 1.
    let both = "SELECT d.id FROM docs d JOIN edges e ON e.edge_type = 'E' \
                ORDER BY d.v <=> $q USE VECTOR EXACT LIMIT 1";
    assert!(
        at(both, Some(&kept)).rows().is_empty(),
        "no edge at the kept moment"
    );
    assert_ne!(
        at(both, None).rows()[0][0],
        Value::Int64(1),
        "the moved vector, with the edge"
    );
    db.verify().unwrap();
    // The index changes after the kept moment, so the two views of it differ.
    support::index_all(&db);
    let shown = at("SHOW VECTOR_INDEXES", Some(&kept));
    assert_ne!(
        shown.rows(),
        at("SHOW VECTOR_INDEXES", None).rows(),
        "the build is after the moment"
    );
}

#[test]
fn opening_a_store_that_was_closed_ends_no_reader_of_another_program() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test = "opening_a_store_that_was_closed_ends_no_reader_of_another_program";
    let folder = support::folder("open-ends-no-reader");
    let db = support::open_with_rows(&folder, 1..=4);
    support::run(&db, "PURGE FROM t WHERE id = 4");
    support::close(db);
    let held = support::open_reader(&folder, None);
    let held = held.into_one_moment().unwrap();
    let limits = contextdb::ReadLimits {
        cursor_page_rows: 1,
        ..Default::default()
    };
    let mut options = support::reader_options(None);
    options.limits = limits;
    let paging = ReadSession::open_with_options(&folder, options).unwrap();
    let mut cursor = paging
        .open_cursor("SELECT id FROM t ORDER BY id", &params! {})
        .unwrap();
    let mut seen = cursor.fetch(None).unwrap().rows().to_vec();

    let mut writer = Child::start(test, "writer first=5 last=5 delete_to=1", &folder);
    writer.expect("committed 5");
    writer.end();

    support::assert_rows_are(&held, 1..=3);
    while cursor.has_more() {
        let page = cursor.fetch(None);
        let page = page.expect("the last writer left no PURGE unanswered, so no read is ended");
        seen.extend(page.rows().to_vec());
    }
    let wanted: Vec<_> = (1..=3).map(|id| vec![Value::Int64(id)]).collect();
    assert_eq!(seen, wanted, "the cursor goes on at its own moment");
}

#[test]
fn several_readers_read_at_once() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let folder = support::folder("several-readers");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=5);

    // Eight sessions, all open before any of them reads.
    let mut readers: Vec<Child> = (0..8)
        .map(|_| Child::start("several_readers_read_at_once", "reader", &folder))
        .collect();
    for reader in &mut readers {
        reader.expect("open");
    }
    for reader in &mut readers {
        reader.ask("read", "rows 5");
    }
    // The writer commits beside all eight, and all eight see it.
    support::insert(&db, 6..=6);
    for reader in &mut readers {
        reader.tell("read");
    }
    for reader in &mut readers {
        reader.expect("rows 6");
        reader.end();
    }
}

// ---- what the children do ----

// ---- a reader beside a build ----

const GROUPED: usize = 16;

/// The search of the two tests below, and the vector it asks for.
fn indexed_ten() -> String {
    support::by_mode(None, "INDEXED", 10)
}

fn asked() -> Vec<f32> {
    support::gathered(97_000, GROUPED)
}

/// A search's counted work and answer as one line: its distance evaluations, then each key
/// with the bits of its distance. Two searches of one commit give the same line.
fn told(result: &contextdb::QueryResult) -> String {
    let rows: Vec<String> = support::found(result, "the indexed search")
        .iter()
        .map(|near| format!("{:?}:{:016x}", near.key, near.distance.to_bits()))
        .collect();
    format!("{} {}", result.distance_evaluations(), rows.join(","))
}

#[test]
fn a_reader_sees_one_ivf_whole_while_the_writer_builds_and_switches() {
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "stepper" => stepper(&role),
            _ => searcher(&role),
        };
    }
    let test = "a_reader_sees_one_ivf_whole_while_the_writer_builds_and_switches";
    let (folder, db) = support::built(
        "reader-beside-build",
        GROUPED,
        "INDEXING_THRESHOLD 1000",
        2000,
    );
    let line = |db: &contextdb::Database| told(&support::answer(db, &indexed_ten(), &asked()));
    let first = line(&db);

    // One reader is stopped halfway through the storage reads of a search of the first
    // IVF.
    let (lines, mut held) = support::stopped_halfway(test, "searcher", &folder);
    assert_eq!(lines.first(), Some(&first), "a search nothing stopped");

    // The writer adds a fifth, and builds and switches to the IVF that makes due. The
    // switch removes every record of the IVF the reader is inside.
    support::load_docs(&db, 2001..=2400, "a", |n| support::gathered(n, GROUPED));
    support::index_all(&db);
    assert_eq!(
        support::field(&support::the_partition(&db), "lists"),
        &Value::Int64(45)
    );
    let second = line(&db);
    assert!(
        second != first,
        "the new IVF changed nothing a search tells"
    );

    // The stopped reader answers from the IVF it began in, whole; its next search, and
    // a reader that starts now, see the new one.
    held.tell("go");
    assert_eq!(
        held.line().as_ref(),
        Some(&first),
        "the search that was stopped"
    );
    assert!(held.line().is_some_and(|line| line.starts_with("reads ")));
    assert_eq!(
        held.line().as_ref(),
        Some(&second),
        "the stopped reader's next search"
    );
    held.end();
    let lines = Child::start(test, "searcher pause_at=0", &folder).end();
    assert_eq!(
        lines.first(),
        Some(&second),
        "a reader that starts after the switch"
    );

    // 500 more rows make a regrouping due. A writer in another process stops at the first
    // write of a build step, and a reader inspects the partition meanwhile: it answers, from
    // the IVF in force.
    support::load_docs(&db, 2401..=2900, "a", |n| support::gathered(n, GROUPED));
    support::close(db);
    let mut writer = Child::start(test, "stepper", &folder);
    writer.expect("writing");
    let inspected = support::the_partition(&support::open_reader(&folder, None));
    assert_eq!(
        support::field(&inspected, "lists"),
        &Value::Int64(45),
        "inside a build step"
    );
    writer.ask("go", "stepped");
    writer.end();
}

/// Runs cycles until a build is under way, then stops at the first storage write of the next
/// cycle, a build step, announcing `writing` until told to go on; announces `stepped` after.
fn stepper(role: &support::Role) {
    let writing = Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let writing = writing.clone();
        move |call| {
            if matches!(call, support::Call::Write(..)) && writing.swap(false, Ordering::SeqCst) {
                support::say("writing");
                support::hear();
            }
        }
    }));
    let db = support::open_with(&role.folder, options).expect("open the store for writing");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    for _ in 0..3 {
        if support::word(&support::the_partition(&db), "maintenance_state") == "building" {
            break;
        }
        support::cycle(&db);
    }
    let state = support::word(&support::the_partition(&db), "maintenance_state");
    assert_eq!(
        state, "building",
        "a regrouping due began within three cycles"
    );
    writing.store(true, Ordering::SeqCst);
    support::cycle(&db);
    support::say("stepped");
}

/// Opens the store for reading and searches once. At storage read number `pause_at` of that
/// search it announces `reading` and waits for a line; `pause_at` 0 never stops. Then it
/// announces the answer's line and `reads <n>`, searches once more and announces that line.
fn searcher(role: &support::Role) {
    let (reader, searching, reads) = support::reader_pausing(role);
    searching.store(true, Ordering::SeqCst);
    let result = support::search(&reader, &indexed_ten(), &asked())
        .expect("a reader is not refused because a build ran");
    searching.store(false, Ordering::SeqCst);
    support::say(told(&result));
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
    let next = support::search(&reader, &indexed_ten(), &asked()).expect("the next search");
    support::say(told(&next));
}

#[test]
fn a_new_process_searches_a_built_ivf_at_once() {
    if let Some(role) = support::role() {
        // Opens the store for writing and searches twice: each answer's line, then how far
        // the two searches moved the committed position.
        let db = support::open(&role.folder);
        let before = support::watermark(&db);
        for _ in 0..2 {
            support::say(told(&support::answer(&db, &indexed_ten(), &asked())));
        }
        support::say(format!(
            "moved {}",
            support::watermark(&db).get() - before.get()
        ));
        return;
    }
    let test = "a_new_process_searches_a_built_ivf_at_once";
    let (folder, db) = support::built("first-search", GROUPED, "INDEXING_THRESHOLD 1000", 2000);
    let wanted = told(&support::answer(&db, &indexed_ten(), &asked()));
    support::close(db);
    // The first search of a fresh process does the work of its second and of the process
    // that built the IVF: nothing is built or mended at open.
    let lines = Child::start(test, "first", &folder).end();
    assert_eq!(lines, [wanted.clone(), wanted, "moved 0".to_owned()]);
}

#[test]
fn a_continuous_writer_has_its_own_live_queries_answered_and_loses_no_commit() {
    const COMMITS: i64 = 30;
    let folder = support::folder("continuous-writer-own-queries");
    let db = support::open(&folder);
    support::declare(&db);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            for n in 1..=COMMITS {
                support::insert(&db, n..=n);
                assert_eq!(
                    support::int(&db, "SELECT COUNT(*) FROM t"),
                    n,
                    "after commit {n} the writer's own live query counts every commit so far"
                );
            }
        });
        writer.join().expect("the writer thread finished");
    });
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), COMMITS);
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t"),
        COMMITS,
        "no committed row is dropped across reopen"
    );
}

/// A store a later release raises under a running reader is refused at that reader's next read,
/// naming the release to install and never as damage, whether the storage library's read of the
/// raised commit fails or succeeds. The raise is made as a
/// later release makes it: line 1 written and synced, then a commit.
#[test]
fn a_store_raised_under_a_running_reader_is_refused_at_its_next_read_never_as_damage() {
    let folder = support::folder("raised-under-a-reader");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let count = "SELECT COUNT(*) FROM t";
    // Armed, a reader's storage door overwrites both commit slots in each read of the header.
    let open = |armed: &Arc<AtomicBool>| {
        let (armed, mut options) = (armed.clone(), support::reader_options(None));
        options.storage = Some(support::storage(move |call| match call {
            support::Call::Read(0, header)
                if armed.load(Ordering::SeqCst) && header.len() >= 320 =>
            {
                header[64..320].fill(0xff)
            }
            _ => {}
        }));
        let reader = ReadSession::open_with_options(&folder, options).unwrap();
        assert_eq!(support::int(&reader, count), 3);
        reader
    };
    let doors = [(); 3].map(|()| Arc::new(AtomicBool::new(false)));
    let readers = doors.each_ref().map(open);
    let refused = |reader: &ReadSession| reader.execute(count, &params! {}).map(drop).unwrap_err();
    doors[0].store(true, Ordering::SeqCst);
    let damaged = refused(&readers[0]);
    let said = format!("the armed door alone makes the read fail as damage: {damaged:?}");
    assert!(matches!(damaged, Error::StoreCorrupted { .. }), "{said}");
    support::write_format_line(&folder, 1, &support::format_line(2, "9.9.9"));
    support::insert(&db, 4..=4);
    doors[1].store(true, Ordering::SeqCst);
    for reader in &readers[1..] {
        let says = [
            "with store format 2",
            "not damaged",
            "install that release of contextdb",
        ];
        support::assert_format_refusal(&refused(reader), &says);
    }
    support::close(db);
}

/// A new folder that holds a copy of the `data` of a store with the rows 1 to 3, and nothing else.
fn folder_with_only_data(test: &str) -> std::path::PathBuf {
    let store = support::folder(&format!("{test}-store"));
    support::close(support::open_with_rows(&store, 1..=3));
    let copy = support::folder(test);
    std::fs::copy(store.join("data"), copy.join("data")).unwrap();
    copy
}

#[test]
fn a_session_opens_a_folder_that_holds_only_data() {
    let session = support::open_reader(&folder_with_only_data("only-data"), None);
    let ids = support::ids(&session, "SELECT id FROM t ORDER BY id");
    assert_eq!(ids, [1, 2, 3]);
}

#[test]
fn a_session_that_opened_only_data_reads_what_a_later_writer_saves() {
    let copy = folder_with_only_data("only-data-then-a-writer");
    let session = support::open_reader(&copy, None);
    let ids = || support::ids(&session, "SELECT id FROM t ORDER BY id");
    ids();
    let writer = support::open(&copy);
    support::run(&writer, "DELETE FROM t WHERE id = 1");
    assert_eq!(ids(), [2, 3]);
}

/// The files a sort keeps on the disk are held to the store's limit, which no writer has counted.
#[test]
fn a_sort_that_needs_the_disk_in_a_folder_with_only_data_says_what_to_do() {
    let store = support::folder("only-data-sort-store");
    let db = support::open(&store);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=96 {
        let row = params! { "id" => id, "body" => support::letters(id, 256 << 10) };
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    support::close(db);
    let copy = support::folder("only-data-sort");
    std::fs::copy(store.join("data"), copy.join("data")).unwrap();
    let session = support::open_reader(&copy, Some(16 << 20));
    let sorted = || support::refusal(&session, "SELECT id, body FROM notes ORDER BY id + 1 DESC");
    let refused = sorted();
    assert!(matches!(refused, Error::DiskUsageNotCounted), "{refused}");
    std::fs::create_dir(copy.join("disk_usage")).unwrap();
    let refused = sorted();
    assert!(matches!(refused, Error::StoreIo { .. }), "{refused}");
}

#[test]
fn a_session_that_may_not_make_the_readers_folder_says_what_to_do() {
    let copy = folder_with_only_data("only-data-read-only");
    let mode = |bits| std::fs::set_permissions(&copy, std::fs::Permissions::from_mode(bits));
    mode(0o555).unwrap();
    let refused = ReadSession::open(&copy, contextdb::ReadLimits::default()).map(drop);
    mode(0o755).unwrap();
    assert!(
        matches!(&refused, Err(Error::ReadersFolderMissing { path }) if *path == copy),
        "{refused:?}"
    );
    assert_eq!(support::listing(&copy), ["data"]);
}
