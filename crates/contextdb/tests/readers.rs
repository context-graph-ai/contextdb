//! Readers in other processes: they read while the one writer commits, each statement from one
//! moment; they outlive a killed writer and follow the next one; and what a killed reader or a
//! killed writer leaves in the folder is cleared by the next writer without anyone's help.

mod support;

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use contextdb::{
    Clock, Database, DatabaseOpenOptions, Error, ReadProgress, ReadProgressObserver, ReadSession,
    Value, params,
};

use support::Child;

/// Enough rows that one scan of the table reads many pages.
const ROWS: i64 = 2000;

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

/// The first read of the file after a PURGE is on the disk fails, and the program lives on.
#[test]
fn a_purge_that_fails_after_its_save_still_stops_the_transactions_of_its_own_program() {
    let folder = support::folder("purge-fails-after-save");
    // Given a handle, the sync that saves the next commit reads the table `big` through it, more
    // than the page cache holds, so that the next read goes to the file.
    let given: Arc<Mutex<Option<Database>>> = Arc::default();
    let refused = Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage({
        let (given, refused) = (given.clone(), refused.clone());
        let (header_written, fails) = (AtomicBool::new(false), AtomicBool::new(false));
        move |call| {
            match call {
                support::Call::Write(0, _) if given.lock().unwrap().is_some() => {
                    header_written.store(true, Ordering::SeqCst);
                }
                support::Call::Sync if header_written.swap(false, Ordering::SeqCst) => {
                    let db = given.lock().unwrap().take().unwrap();
                    let none = "SELECT id FROM big WHERE body = ''";
                    assert!(support::ids(&db, none).is_empty());
                    fails.store(true, Ordering::SeqCst);
                }
                support::Call::Read(..) if fails.swap(false, Ordering::SeqCst) => {
                    refused.store(true, Ordering::SeqCst);
                    return Err(std::io::Error::other("the disk failed"));
                }
                _ => (),
            }
            Ok(())
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    let filling = db.transaction().unwrap();
    for id in 1..=6000 {
        let row = params! { "id" => id, "body" => support::letters(id, 3500) };
        let insert = "INSERT INTO big VALUES ($id, $body)";
        filling.execute(insert, &row).unwrap();
    }
    filling.commit().unwrap();
    let open = db.transaction().unwrap();
    let erased = "SELECT id FROM t WHERE id = 1";
    assert_eq!(support::ids(&open, erased), [1]);
    *given.lock().unwrap() = Some(db.clone());
    let purged = db.execute("PURGE FROM t WHERE id = 1", &params! {});
    assert!(
        refused.load(Ordering::SeqCst),
        "a read after the save was to fail: {purged:?}"
    );
    let read = open.execute(erased, &params! {});
    assert!(
        matches!(read, Err(Error::AuthoritativeErasure)),
        "the PURGE is saved, so nothing answers with the row any more: {read:?}"
    );
    drop(open);
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [2, 3]);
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
fn a_purge_whose_save_fails_has_erased_nothing() {
    let folder = support::folder("purge-not-saved");
    let armed = Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage({
        let (armed, readers) = (armed.clone(), folder.join("readers"));
        move |call| {
            // The header makes a commit the newest. A PURGE writes it with this folder held alone.
            let header = matches!(call, support::Call::Write(0, _));
            if header && armed.load(Ordering::SeqCst) {
                let readers = std::fs::File::open(&readers).unwrap();
                if readers.try_lock_shared().is_err() {
                    armed.store(false, Ordering::SeqCst);
                    return Err(std::io::Error::other("the disk failed"));
                }
            }
            Ok(())
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    let session = support::open_reader(&folder, None);
    let held = session.into_one_moment().unwrap();
    armed.store(true, Ordering::SeqCst);
    db.execute("PURGE FROM t WHERE id < 3", &params! {})
        .expect_err("it was not saved");
    let all = "SELECT id FROM t ORDER BY id";
    match held.execute(all, &params! {}) {
        Ok(read) => assert_eq!(read.rows().len(), 3, "never too few rows"),
        Err(ended) => assert!(matches!(ended, Error::AuthoritativeErasure), "{ended:?}"),
    }
    let again = support::open_reader(&folder, None);
    assert_eq!(support::ids(&again, all), [1, 2, 3], "it reads all rows");
    drop((held, again, db));
    let db = support::open(&folder);
    assert_eq!(support::ids(&db, all), [1, 2, 3], "nothing was erased");
    support::close(db);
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
fn a_reader_does_the_same_counted_work_early_and_late_while_a_writer_never_stops() {
    let db = support::open(&support::folder("counted-early-late"));
    support::declare_docs(&db, 4, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 4");
    support::load_docs(&db, 1..=200, "a", |n| support::vector(n, 4));
    support::run(&db, "CREATE TABLE other (id INTEGER PRIMARY KEY)");
    let reader = db.read_session(Default::default()).unwrap();
    let sql = support::by_mode(None, "EXACT", 5);
    let q = params! {"q" => support::vector(3, 4)};
    let counted = || {
        let result = reader.execute(&sql, &q).unwrap();
        (result.rows_examined(), result.distance_evaluations())
    };
    let early = counted();
    let (writing, heard) = std::sync::mpsc::channel();
    let stop = AtomicBool::new(false);
    let late = std::thread::scope(|scope| {
        scope.spawn(|| {
            for id in 1.. {
                support::run(&db, &format!("INSERT INTO other VALUES ({id})"));
                if id == 20 {
                    writing.send(()).unwrap();
                }
                if stop.load(Ordering::SeqCst) {
                    break;
                }
            }
        });
        heard.recv().unwrap();
        let late = counted();
        stop.store(true, Ordering::SeqCst);
        late
    });
    assert_eq!(late, early, "counted work grows with commits");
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
fn pages_a_stopped_reader_retains_count_against_the_disk_limit_until_it_ends() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test = "pages_a_stopped_reader_retains_count_against_the_disk_limit_until_it_ends";
    let folder = support::folder("reader-retains-pages");
    // A write waits for a reader at work no longer than for a trigger's code: here not at all.
    let mut options = DatabaseOpenOptions::default();
    options.callback_wait = Some(Duration::ZERO);
    let db = support::open_with(&folder, options).unwrap();
    support::declare_current_only(&db);
    support::insert_together(&db, 1..=ROWS);
    let flip = |n: u32| format!("UPDATE t SET tag = tag {} 1", ["+", "-"][(n % 2) as usize]);
    (0..2).for_each(|n| drop(support::run(&db, &flip(n))));
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    (0..8).for_each(|n| drop(support::run(&db, &flip(n))));
    let mut reader = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    let refused = (0..8).find_map(|n| db.execute(&flip(n), &params! {}).err());
    let names_the_reader = "a reader on an older commit holds the freed space; end that reader or \
                            raise the disk limit";
    assert!(
        matches!(&refused, Some(Error::DiskLimitExceeded { help, .. }) if help.to_string() == names_the_reader),
        "a reader that stands still keeps its pages, so the write is refused and names it: \
         {refused:?}"
    );
    // The reader was told while it stood still: it gives no rows, and says why.
    reader.tell("go");
    reader.expect("ended for a write");
    reader.end();
    support::cycle(&db);
    support::run(&db, &flip(0));
}

#[test]
fn a_reader_keeps_answering_when_the_writer_is_killed_and_follows_the_restarted_writer() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test =
        "a_reader_keeps_answering_when_the_writer_is_killed_and_follows_the_restarted_writer";
    let folder = support::folder("reader-outlives-writer");
    support::close(support::open_with_rows(&folder, 1..=ROWS));

    // A writer in another process, and this process as a reader of its store.
    let mut writer = Child::start(
        test,
        &format!("writer first={} last={} delete_to=0", ROWS + 1, ROWS + 3),
        &folder,
    );
    writer.expect(&format!("committed {}", ROWS + 3));
    let reader = support::open_reader(&folder, None);
    support::assert_rows_are(&reader, 1..=ROWS + 3);
    // A second reader, stopped inside a statement.
    let mut working = scanner_stopped_inside_its_scan(test, &folder, ROWS + 3);

    // The writer is killed. The reader answers from what was last committed.
    writer.kill();
    support::assert_rows_are(&reader, 1..=ROWS + 3);

    // A new writer takes the store over and changes it. The same session follows it.
    let mut writer = Child::start(
        test,
        &format!(
            "writer first={} last={} delete_to={}",
            ROWS + 4,
            ROWS + 10,
            ROWS / 2
        ),
        &folder,
    );
    writer.expect(&format!("committed {}", ROWS + 10));
    support::assert_rows_are(&reader, ROWS / 2 + 1..=ROWS + 10);

    // The statement that was under way through all of it answers from its own moment, and the
    // session it belongs to then follows the new writer too.
    working.tell("go");
    working.expect(&format!("scanned {}", ROWS + 3));
    working.until(&format!("now {}", ROWS / 2 + 10));
    working.end();
    writer.end();
    support::assert_rows_are(&reader, ROWS / 2 + 1..=ROWS + 10);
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

#[test]
fn a_killed_reader_leaves_one_file_that_the_next_open_clears() {
    if let Some(role) = support::role() {
        if role.name == "worker-fail" {
            support::say("ready");
            assert_eq!(support::hear().as_deref(), Some("open"));
            let result = contextdb::Database::open_with_options(
                &role.folder,
                DatabaseOpenOptions::default(),
            );
            assert!(
                matches!(result, Err(Error::StoreIo { operation: "open", path, .. }) if path == role.folder)
            );
            support::say("refused");
            assert_eq!(support::hear().as_deref(), Some("restore"));
            contextdb::Database::open_with_options(&role.folder, DatabaseOpenOptions::default())
                .unwrap()
                .close()
                .unwrap();
            support::say("opened");
            return;
        }
        return child(role);
    }
    let test = "a_killed_reader_leaves_one_file_that_the_next_open_clears";
    let folder = support::folder("killed-reader");
    let readers = folder.join("readers");
    support::close(support::open_with_rows(&folder, 1..=ROWS));

    #[cfg(target_os = "linux")]
    {
        let mut child = Child::start(test, "worker-fail", &folder);
        child.expect("ready");
        let old = child.limit("nproc", "0");
        child.ask("open", "refused");
        child.limit("nproc", &old);
        child.ask("restore", "opened");
        child.end();
    }
    // Two readers, each stopped inside a statement: each holds one file.
    let mut killed = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    let mut living = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    assert_eq!(
        support::listing(&readers).len(),
        2,
        "one file for each reader in a statement"
    );

    // A kill leaves the dead reader's file where it was.
    killed.kill();
    assert_eq!(
        support::listing(&readers).len(),
        2,
        "a killed reader's file stays behind"
    );

    // The next writer clears it on opening, and leaves the living reader's file alone.
    let db = support::open(&folder);
    assert_eq!(
        support::listing(&readers).len(),
        1,
        "the dead reader's file, and only it, goes"
    );
    support::assert_rows_are(&db, 1..=ROWS);

    // The living reader finishes its statement and ends; a reader that ends leaves no file.
    living.tell("go");
    living.expect(&format!("scanned {ROWS}"));
    living.end();
    assert!(
        support::listing(&readers).is_empty(),
        "a reader that ended left its file behind"
    );
    support::run(&db, "PURGE FROM t WHERE id = 1");
    support::cycle(&db);

    // With `readers` replaced by a plain file a reader cannot make its file: it is refused as a
    // failure of the storage, before it has read a page of the store, and no row comes from it.
    std::fs::remove_dir(&readers).expect("the empty readers folder");
    std::fs::write(&readers, b"not a folder").expect("a plain file where readers was");
    let (door, bytes_read) = support::counting_bytes_read();
    let mut options = support::reader_options(None);
    options.storage = Some(door);
    let outcome = ReadSession::open_with_options(&folder, options)
        .and_then(|session| session.execute(support::SCAN, &params! {}));
    assert_eq!(
        bytes_read.load(Ordering::SeqCst),
        0,
        "a reader that cannot leave its file in readers read the store's pages first"
    );
    match outcome {
        Err(Error::StoreIo { .. }) => {}
        Err(other) => panic!("a reader beside a plain file named readers was refused as {other:?}"),
        Ok(result) => panic!(
            "a reader beside a plain file named readers returned {} rows",
            result.rows().len()
        ),
    }
    let rows = support::int(&db, "SELECT COUNT(*) FROM t");
    let purge = db.execute("PURGE FROM t", &params! {}).unwrap_err();
    assert!(
        matches!(&purge, Error::StoreIo { operation: "purge", path, .. } if *path == folder),
        "{purge:?}"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t"),
        rows,
        "a refused PURGE changed nothing"
    );
    support::insert(&db, ROWS + 1..=ROWS + 1);
    let compacted = db.finish_background_work().unwrap().compacted_pages;
    assert_eq!(
        compacted.unwrap_or(0),
        0,
        "files that cannot be read count every commit as held"
    );
    support::close(db);
    let result = contextdb::Database::open_with_options(&folder, DatabaseOpenOptions::default());
    assert!(matches!(result, Err(Error::StoreIo { path, .. }) if path == folder));
    std::fs::remove_file(&readers).unwrap();
    std::fs::create_dir(&readers).unwrap();
    support::close(support::open(&folder));

    // A reader killed while its sort is in `spill/` leaves that store, which the disk limit
    // counts while its owner lives, and the next writer open removes once it is dead.
    let folder = support::folder("killed-sorter");
    let (work, db) = (folder.join("spill"), support::open(&folder));
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 1..=48_i64 {
        let body = format!("{n:02}-{}", "x".repeat(1 << 19));
        let insert = "INSERT INTO big (id, body) VALUES ($id, $body)";
        db.execute(insert, &params! { "id" => n, "body" => body })
            .unwrap();
    }
    support::close(db);
    let lines = Child::start(test, "sorter pause_at=0", &folder).end();
    let reads = support::last_number(&lines, "reads").expect("the sorter announces its reads");
    let halfway = format!("sorter pause_at={}", reads.div_ceil(2));
    let mut sorter = Child::start(test, &halfway, &folder);
    sorter.expect("reading");
    assert_eq!(
        support::listing(&work).len(),
        1,
        "one store for the sort in spill/"
    );
    let used = |db: &contextdb::Database| match support::rows(db, "SHOW DISK_LIMIT")[0][3] {
        Value::Int64(n) => n as u64,
        ref other => panic!("SHOW DISK_LIMIT on_disk {other:?}"),
    };
    let db = support::open(&folder);
    let (data, held) = (support::data_file(&folder), used(&db));
    assert!(
        held > data,
        "the sort's store counts against the disk limit"
    );
    // Under a limit 2 MiB above what the folder holds, a purge cuts the store of the sort that
    // began before it to no bytes, and the writer has the bytes it gave back at once: a write
    // larger than the room left before the purge succeeds.
    db.set_disk_limit(held + (2 << 20)).unwrap();
    support::run(&db, "PURGE FROM big WHERE id = 48");
    assert_eq!(
        used(&db),
        support::data_file(&folder),
        "a purge left a sort's bytes"
    );
    let body = "x".repeat(((held - data) / 2) as usize);
    let insert = "INSERT INTO big (id, body) VALUES (49, $body)";
    db.execute(insert, &params! { "body" => body }).unwrap();
    db.set_disk_limit(u64::MAX).unwrap();
    // A sort killed holding its store leaves it. The live writer's next write removes it and
    // counts the folder again; so does the next writer open.
    sorter.kill();
    let mut sorter = Child::start(test, &halfway, &folder);
    sorter.expect("reading");
    sorter.kill();
    support::run(&db, "DELETE FROM big WHERE id = 49");
    assert!(
        support::listing(&work).is_empty(),
        "the live writer left a dead sort's store"
    );
    assert_eq!(used(&db), support::data_file(&folder));
    support::close(db);
    let db = support::open(&folder);
    assert!(
        support::listing(&work).is_empty(),
        "the dead sorter's store stays"
    );
    assert_eq!(used(&db), support::data_file(&folder));
    support::close(db);
}

#[test]
fn a_killed_writer_leaves_its_lock_files_and_the_next_writer_starts_at_once() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let folder = support::folder("killed-writer");
    let db = support::open(&folder);
    support::declare(&db);
    support::close(db);

    let mut writer = Child::start(
        "a_killed_writer_leaves_its_lock_files_and_the_next_writer_starts_at_once",
        "writer first=1 last=3 delete_to=0",
        &folder,
    );
    writer.expect("committed 3");
    let held = support::listing(&folder);
    assert_eq!(
        held,
        ["data", "disk_usage", "lock", "readers", "writer"],
        "a writer holds the store through its lock and its mark beside the data and its room"
    );
    writer.kill();
    assert_eq!(
        support::listing(&folder),
        held,
        "a kill removes nothing from the folder"
    );

    // The first open after the kill gets the store, with every commit that had returned.
    let db = match support::open_with(&folder, DatabaseOpenOptions::default()) {
        Ok(db) => db,
        Err(error) => panic!("the first open after a killed writer was refused: {error:?}"),
    };
    support::assert_rows_are(&db, 1..=3);
    support::insert(&db, 4..=4);
    support::assert_rows_are(&db, 1..=4);
}

// ---- what the children do ----

fn child(role: support::Role) {
    match role.name.as_str() {
        "reader" => reader(&role),
        "writer" => writer(&role),
        "scanner" => scanner(&role),
        "sorter" => sorter(&role),
        other => panic!("no role {other:?} in this file"),
    }
}

/// Opens the store for reading and keeps the one session. Each time it is told `read` it checks
/// that the table holds rows 1 to n, each whole, and announces `rows <n>`.
fn reader(role: &support::Role) {
    let reader = support::open_reader(&role.folder, None);
    support::say("open");
    while let Some(word) = support::hear() {
        assert_eq!(word, "read");
        let rows = support::int(&reader, "SELECT COUNT(*) FROM t");
        support::assert_rows_are(&reader, 1..=rows);
        support::say(format!("rows {rows}"));
    }
}

/// Opens the store for writing, commits rows `first` to `last` one commit each, deletes the rows
/// up to `delete_to`, announces `committed <last>` and holds the store until it is ended or
/// killed.
fn writer(role: &support::Role) {
    let db = support::open(&role.folder);
    let (first, last) = (role.number("first") as i64, role.number("last") as i64);
    support::insert(&db, first..=last);
    support::run(
        &db,
        &format!("DELETE FROM t WHERE id <= {}", role.number("delete_to")),
    );
    support::say(format!("committed {last}"));
    support::hear();
}

/// Opens the store for reading and scans the table once. At storage read number `pause_at` of
/// that scan it announces `reading` and waits for a line; with `pause_at=0` it never stops.
/// The scan must return rows 1 to `rows`, each whole. Then it announces `scanned <rows>`, how
/// many storage reads the scan took as `reads <n>`, and what the session's next statement
/// counts as `now <n>`.
fn scanner(role: &support::Role) {
    let rows = role.number("rows") as i64;
    let (reader, scanning, reads) = support::reader_pausing(role);
    scanning.store(true, Ordering::SeqCst);
    let seen = reader.execute(support::SCAN, &params! {});
    scanning.store(false, Ordering::SeqCst);
    if let Err(Error::ReadEndedForWrite {
        held: contextdb::HeldByRead::OldRows,
    }) = seen
    {
        return support::say("ended for a write");
    }
    let seen = seen.unwrap().rows().to_vec();
    let wanted: Vec<Vec<Value>> = (1..=rows).map(support::row).collect();
    support::assert_same_rows(&seen, &wanted, "the rows of the moment the scan began at");

    support::say(format!("scanned {rows}"));
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
    support::say(format!(
        "now {}",
        support::int(&reader, "SELECT COUNT(*) FROM t")
    ));
}

/// Opens the store for reading under 16 MiB and sorts the 48 half-mebibyte bodies of `big`,
/// which moves them to a store in `spill/`; at read number `pause_at` of `data` it announces
/// `reading` and waits. The sort must answer in order; then it announces `reads <n>`.
fn sorter(role: &support::Role) {
    let (door, counting, reads) = support::pausing_at_read(role.number("pause_at"));
    let mut options = support::reader_options(Some(16 << 20));
    options.storage = Some(door);
    let reader = ReadSession::open_with_options(&role.folder, options).unwrap();
    counting.store(true, Ordering::SeqCst);
    let ids = support::ids(&reader, "SELECT id FROM big ORDER BY body DESC");
    counting.store(false, Ordering::SeqCst);
    assert_eq!(ids, (1..=48).rev().collect::<Vec<i64>>());
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
}

/// A scanner of `rows` rows stopped halfway through the storage reads of its scan.
fn scanner_stopped_inside_its_scan(test: &str, folder: &Path, rows: i64) -> Child {
    support::stopped_halfway(test, &format!("scanner rows={rows}"), folder).1
}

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
fn a_replaced_grouping_is_freed_when_its_last_reader_goes() {
    // 1,000 vectors of 512 numbers, half a MiB of blocks at a byte a number, are grouped;
    // 500 more make a regrouping due, which replaces them. A reader holds the first IVF
    // through the switch while new searches use the second, and then lets go. The replaced
    // blocks are some twelfth of the file while held, more than the twentieth the bound
    // below allows to stay free, so a file that kept them would fail it.
    const DIMENSION: usize = 512;
    let folder = support::folder("replaced-ivf");
    let db = support::open(&folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::declare_docs(&db, DIMENSION, "INDEXING_THRESHOLD 1000");
    support::load_docs(&db, 1..=1000, "a", |n| support::gathered(n, DIMENSION));
    support::index_all(&db);
    let first = support::whole(&support::the_partition(&db), "durable_vector_bytes") as u64;
    let held = db.transaction().expect("a reader of the first IVF");
    support::load_docs(&db, 1001..=1500, "a", |n| support::gathered(n, DIMENSION));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let mut states = Vec::new();
    while states.len() < 100 && states.last().is_none_or(|state| state != "idle") {
        db.step_background_work().expect("one step");
        states.push(support::word(
            &support::the_partition(&db),
            "maintenance_state",
        ));
    }
    assert!(states.contains(&"building".to_owned()), "{states:?}");
    let indexed = support::by_mode(None, "INDEXED", 10);
    let q = support::gathered(97_000, DIMENSION);
    assert_eq!(support::answer(&db, &indexed, &q).rows().len(), 10);
    assert_eq!(support::int(&held, "SELECT COUNT(*) FROM docs"), 1000);
    let while_held = support::data_file(&folder);
    let newer = db.read_session(Default::default()).unwrap();
    drop(held);
    support::maintenance(&db);
    // The replaced IVF's blocks are free once the reader goes, and maintenance gives free
    // pages back until under a twentieth of the file is free (STOP_RATIO 0.05).
    let end = support::data_file(&folder);
    assert!(
        end + first <= while_held + while_held / 20,
        "the file went from {while_held} to {end} bytes after the reader of {first} bytes of \
         replaced blocks let go"
    );
    assert_eq!(support::int(&newer, "SELECT COUNT(*) FROM docs"), 1500);
}

#[test]
fn rows_deleted_under_a_reader_return_their_file_when_it_ends_cycle_after_cycle() {
    let folder = support::folder("freed-under-reader");
    let db = support::open(&folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::declare_current_only(&db);
    let mut ends = Vec::new();
    for _ in 0..5 {
        support::insert_together(&db, 1..=2000);
        let full = support::data_file(&folder);
        let held = db.transaction().expect("a reader of the full table");
        support::run(&db, "DELETE FROM t");
        drop(held);
        support::maintenance(&db);
        ends.push(support::data_file(&folder));
        assert!(
            ends[ends.len() - 1] < full / 2,
            "deleted rows keep their pages: {ends:?}"
        );
    }
    // 5%, or one page where 5% is under a page, within the section's 10% ceiling.
    let (first, grown) = (ends[0] / 4096, ends[4] / 4096);
    assert!(
        grown <= first + (first / 20).max(1) && grown <= first + first / 10,
        "the file grew {first} to {grown} pages: {ends:?}"
    );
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

/// A reader reads the format lines again only for a commit it has not checked them for: a raise
/// is synced before the first commit holding anything new, so views of a checked commit read no
/// format line, and each new commit costs one read.
#[test]
fn a_reader_reads_the_format_lines_once_for_each_commit_it_comes_to_see() {
    let folder = support::folder("format-lines-per-commit");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let lines = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut options = support::reader_options(None);
    options.storage = Some(support::storage({
        let lines = lines.clone();
        move |call| match call {
            support::Call::Read(at, bytes) if at < 4096 && at + bytes.len() as u64 > 3840 => {
                lines.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }));
    let reader = ReadSession::open_with_options(&folder, options).unwrap();
    let opened = lines.load(Ordering::SeqCst);
    assert!(opened > 0, "the open reads the lines");
    for (rows, said, read) in [
        (3, "five views of the first commit a reader sees", 1),
        (4, "five views after one new commit", 2),
    ] {
        if rows == 4 {
            support::insert(&db, 4..=4);
        }
        for _ in 0..5 {
            assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM t"), rows);
        }
        let reads = lines.load(Ordering::SeqCst) - opened;
        assert_eq!(
            reads, read,
            "{said} read the lines {read} times since the open"
        );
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
