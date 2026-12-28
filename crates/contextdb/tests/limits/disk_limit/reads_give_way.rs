//! What can be done again gives way to what would be lost: a write short of disk takes the room of
//! reads before it deletes a saved event, and is refused only when nothing is left that may go.

use crate::support::{self, Child, Run};
use contextdb::{
    Clock, Database, DatabaseOpenOptions, Error, HeldByRead, MemoryLimit, ReadLimits, params,
};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::ThreadId;
use std::time::{Duration, SystemTime};

/// Inserts the row `id` with a body of `len` letters into `t`.
fn insert_letters(on: &impl Run, id: i64, len: usize) -> contextdb::Result<contextdb::QueryResult> {
    let row = params! { "id" => id, "body" => support::letters(id, len) };
    on.run("INSERT INTO t VALUES ($id, $body)", &row)
}

/// Declares `big` with 320 rows of 3,500 letters, whose bodies together are more than the 1 MiB
/// after which an UPDATE or a DELETE is written in parts.
fn declare_big(db: &Database) {
    support::run(
        db,
        "CREATE TABLE big (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=320 {
        let row = params! { "id" => id, "body" => support::letters(id, 3500) };
        tx.execute("INSERT INTO big VALUES ($id, 0, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
}

/// Saves the events of 300 updates, which fill several pages.
fn save_old_events(db: &Database) {
    support::run(db, "CREATE TABLE old (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(db, "INSERT INTO old VALUES (1, 0)");
    for n in 1..=300 {
        support::run(db, &format!("UPDATE old SET n = {n}"));
    }
}

/// The commits saved since the commit `before`, each with its own commit event.
fn commits_since(db: &Database, before: contextdb::TxId) -> usize {
    let after = params! { "at" => before.get() as i64 };
    let sql = "SHOW EVENTS WHERE type = 'commit' AND commit > $at LIMIT 1000";
    db.execute(sql, &after).unwrap().rows().len()
}

// ---- which reads give way ----

#[test]
fn a_write_at_the_disk_limit_ends_a_session_held_at_one_moment_and_goes_in() {
    let folder = support::folder("write-ends-held-session");
    let db = support::open(&folder);
    let session = support::full_beside_a_session(&db, &folder, 0);
    insert_letters(&db, 1, 3000).expect("the write takes the room of the old rows");
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [1, 2]);
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

#[test]
fn a_write_at_the_disk_limit_ends_an_idle_cursor_and_goes_in() {
    let folder = support::folder("write-ends-idle-cursor");
    let db = support::open(&folder);
    let limits = ReadLimits {
        cursor_page_rows: 1,
        ..ReadLimits::default()
    };
    let session = db.read_session(limits).unwrap();
    let mut cursor = support::full_beside(&db, &folder, 0, support::NO_VERSIONS, || {
        session
            .open_cursor("SELECT id FROM t", &params! {})
            .unwrap()
    });
    let first = cursor.fetch(None).unwrap();
    assert_eq!(
        first.rows(),
        [[contextdb::Value::Int64(1)]],
        "the cursor keeps the rows deleted since it was opened"
    );
    insert_letters(&db, 1, 3000).expect("the write takes the room of the old rows");
    support::assert_ended_for_old_rows(cursor.fetch(None));
    support::close(db);
}

/// The second process's side: holds a session at one moment, says how many rows it reads there,
/// and when told to reads them again and says how that ended.
fn holds_one_moment(role: &support::Role) {
    let session = support::open_reader(&role.folder, None);
    let session = session.into_one_moment().unwrap();
    let count = "SELECT COUNT(*) FROM t";
    support::say(format!("reads {}", support::int(&session, count)));
    support::hear();
    support::say(format!("reads {}", support::int(&session, count)));
    support::hear();
    support::assert_ended_for_old_rows(session.execute(count, &params! {}));
    support::say("ended for a write");
}

#[test]
fn a_write_at_the_disk_limit_ends_the_held_session_of_another_program_and_goes_in() {
    if let Some(role) = support::role() {
        return holds_one_moment(&role);
    }
    let test = "reads_give_way::a_write_at_the_disk_limit_ends_the_held_session_of_another_program_and_goes_in";
    let folder = support::folder("write-ends-other-program");
    let db = support::open(&folder);
    let mut reader = support::full_beside(&db, &folder, 0, support::NO_VERSIONS, || {
        let mut reader = Child::start(test, "holder", &folder);
        reader.expect("reads 400");
        reader
    });
    reader.ask("again", "reads 400");
    insert_letters(&db, 1, 3000).expect("the write takes the room of the old rows");
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [1, 2]);
    reader.ask("again", "ended for a write");
    reader.end();
    support::close(db);
}

/// Fills `t` with 96 rows, and answers a session with a query that sorts them in `spill/`.
fn sorted_on_disk(db: &Database, folder: &Path) -> (contextdb::ReadSession, &'static str) {
    let tx = db.transaction().unwrap();
    // 24 MiB of rows, half as much again as the session may keep in memory.
    for id in 1..=96 {
        insert_letters(&tx, id, 256 << 10).unwrap();
    }
    tx.commit().unwrap();
    let sorted = "SELECT id, body FROM t ORDER BY id + 1 DESC";
    (support::open_reader(folder, Some(16 << 20)), sorted)
}

/// More letters than the free pages of the store of `t` can take. The store counts the bytes its
/// values take, and no more than the rest of its file can be free.
fn more_than_is_free(db: &Database, folder: &Path) -> usize {
    let held = db.verify().unwrap().tables[0].large_values;
    (support::data_file(folder) - held) as usize
}

fn assert_ended_for_temporary_files(fetched: contextdb::Result<()>) {
    assert!(
        matches!(
            fetched,
            Err(Error::ReadEndedForWrite {
                held: HeldByRead::TemporaryFiles
            })
        ),
        "the cursor says what took its rows, and gives no page as if it were at its end: \
         {fetched:?}"
    );
}

#[test]
fn a_write_takes_the_temporary_files_of_a_sort_and_deletes_no_saved_event() {
    let folder = support::folder("write-takes-temporary-files");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    let (reader, sorted) = sorted_on_disk(&db, &folder);
    let mut cursor = reader.open_cursor(sorted, &params! {}).unwrap();
    cursor.fetch(None).unwrap();
    let spilled = support::listing(&folder.join("spill"));
    assert_eq!(spilled.len(), 1, "the sort keeps its rows in spill/");
    let lock = folder.join("spill").join(&spilled[0]).join("lock");
    let marked = || std::fs::metadata(&lock).unwrap().len();
    let mark = marked();
    assert!(
        mark > 0,
        "a disk without a free block has none for it later"
    );
    db.set_disk_limit(support::used_bytes(&db)).unwrap();
    let before = support::saved_events(&db);

    insert_letters(&db, 97, more_than_is_free(&db, &folder))
        .expect("the write takes the room of the sort");
    assert_eq!(marked(), mark, "the sort is ended in the block it has");

    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 97);
    let after = support::saved_events(&db);
    assert_eq!(
        after[..before.len()],
        before,
        "a read can be run again and a saved event cannot be made again"
    );
    assert_ended_for_temporary_files(cursor.fetch(None).map(drop));
    support::close(db);
}

#[test]
fn a_write_the_room_of_old_rows_suffices_for_deletes_no_saved_event() {
    let folder = support::folder("reads-before-events");
    let db = support::open(&folder);
    save_old_events(&db);
    let session = support::full_beside_a_session(&db, &folder, 0);
    let before = support::saved_events(&db);
    assert!(before.len() > 300, "there are old events to delete");
    insert_letters(&db, 1, 64 << 10).expect("the write takes the room of the old rows");
    let after = support::saved_events(&db);
    assert_eq!(
        after[..before.len()],
        before,
        "the oldest events go only after the reads have given way"
    );
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

#[test]
fn a_transaction_of_the_writing_handle_is_not_ended_for_a_write() {
    let folder = support::folder("own-transaction-stays");
    let db = support::open(&folder);
    let held = support::pinned_at_the_limit(&db, &folder);
    support::assert_disk_refusal(insert_letters(&db, 1, 3000));
    assert_eq!(
        support::int(&held, "SELECT COUNT(*) FROM t"),
        400,
        "what a transaction changes is a write too, so it keeps its moment whole"
    );
    held.commit().unwrap();
    support::close(db);
}

// ---- a write that found no room runs again, and is saved once ----

#[test]
fn an_update_written_in_parts_goes_in_in_one_call_beside_a_held_session_and_is_saved_once() {
    let folder = support::folder("parts-beside-session-update");
    let db = support::open(&folder);
    declare_big(&db);
    // 16 free pages: too many to end the session before the statement starts, and too few for it.
    let session = support::full_beside_a_session(&db, &folder, 16);
    let before = support::watermark(&db);
    let body = params! { "body" => support::letters(7, 3500) };
    let update = "UPDATE big SET n = n + 1, body = $body";
    let done = db.execute(update, &body).expect("the update goes in");
    assert_eq!(done.rows_affected(), 320);
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM big WHERE n = 1"),
        320,
        "each row is changed once though the statement ran more than once"
    );
    assert_eq!(commits_since(&db, before), 1, "the update is one commit");
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

#[test]
fn a_delete_written_in_parts_goes_in_in_one_call_beside_a_held_session_and_is_saved_once() {
    let folder = support::folder("parts-beside-session-delete");
    let db = support::open(&folder);
    declare_small(&db);
    let session = support::full_beside_a_session(&db, &folder, 16);
    let before = support::watermark(&db);
    let done = db
        .execute("DELETE FROM small WHERE id % 2 = 0", &params! {})
        .expect("the delete goes in");
    assert_eq!(done.rows_affected(), 10_000);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM small"), 10_000);
    assert_eq!(commits_since(&db, before), 1, "the delete is one commit");
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

#[test]
fn a_transaction_goes_in_at_its_commit_beside_a_held_session_and_is_saved_once() {
    let folder = support::folder("transaction-beside-session");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let session = support::full_beside_a_session(&db, &folder, 16);
    let before = support::watermark(&db);
    let tx = db.transaction().unwrap();
    for id in 1..=64 {
        let row = params! { "id" => id, "body" => support::letters(id, 3500) };
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit()
        .expect("what the program staged comes before a read that can be run again");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 64);
    assert_eq!(
        commits_since(&db, before),
        1,
        "the transaction is one commit"
    );
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

/// A clock that stands still. It stops whoever reads the time of day at the gate that is last in
/// `gates`, or lets it pass where there is none, and tells which threads ask for the time passed:
/// a write in the line for saving asks for it while a trigger of another write runs.
#[derive(Default)]
struct Line {
    gates: Mutex<Vec<Option<Gate>>>,
    waits: Mutex<Option<mpsc::Sender<ThreadId>>>,
}

/// Says that somebody stands there, and hears when it may go on.
type Gate = (mpsc::Sender<()>, mpsc::Receiver<()>);

impl Clock for Line {
    fn now(&self) -> SystemTime {
        let gate = self.gates.lock().unwrap().pop().flatten();
        if let Some((stopped, go)) = gate {
            stopped.send(()).unwrap();
            go.recv().unwrap();
        }
        SystemTime::UNIX_EPOCH + Duration::from_secs(1 << 30)
    }
    fn monotonic(&self) -> Duration {
        if let Some(waits) = &*self.waits.lock().unwrap() {
            waits.send(std::thread::current().id()).unwrap();
        }
        Duration::ZERO
    }
}

/// Runs `first`, which finds too little room beside a held session, with the INSERT `queued`
/// waiting behind it. A third write holds both back in its trigger, until each stands in
/// the line. Both must go in, and `first` must have ended the session for its room.
fn with_an_insert_waiting_behind(name: &str, first: &str, queued: &str) -> Database {
    let clock = Arc::new(Line::default());
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(clock.clone());
    let folder = support::folder(name);
    let db = support::open_with(&folder, options).unwrap();
    declare_big(&db);
    declare_small(&db);
    db.run_all(&[
        "CREATE TABLE calls (id INTEGER PRIMARY KEY)",
        "CREATE TABLE stamps (id INTEGER PRIMARY KEY, made TIMESTAMP)",
        "CREATE FUNCTION stamp AS 'INSERT INTO stamps VALUES ($calls.id, NOW())'",
        "CREATE TRIGGER stamp AFTER INSERT ON calls FOR EACH ROW EXECUTE FUNCTION stamp()",
    ]);
    let session = support::full_beside_a_session(&db, &folder, 24);
    let (stopped, in_trigger) = mpsc::channel();
    let (go, held) = mpsc::channel();
    let (waits, line) = mpsc::channel();
    // The INSERT reads the time for itself, and then its trigger's function does.
    *clock.gates.lock().unwrap() = vec![Some((stopped, held)), None];
    *clock.waits.lock().unwrap() = Some(waits);
    std::thread::scope(|scope| {
        let holds = scope.spawn(|| db.execute("INSERT INTO calls VALUES (1)", &params! {}));
        in_trigger.recv().unwrap();
        let first = scope.spawn(|| db.execute(first, &params! {}));
        let ahead = line.recv().unwrap();
        let queued = scope.spawn(|| db.execute(queued, &params! {}));
        // The one ahead may look at the clock again.
        while line.recv().unwrap() == ahead {}
        go.send(()).unwrap();
        holds.join().unwrap().expect("the write with the trigger");
        let first = first.join().unwrap();
        first.expect("the statement takes the room of the session and goes in, in one call");
        let queued = queued.join().unwrap();
        queued.expect("the write behind it goes in after it");
    });
    *clock.waits.lock().unwrap() = None;
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    db
}

#[test]
fn a_delete_that_runs_again_deletes_no_row_of_the_write_that_waits_behind_it() {
    let (delete, insert) = ("DELETE FROM small", "INSERT INTO small VALUES (99999)");
    let db = with_an_insert_waiting_behind("delete-again-in-line", delete, insert);
    assert_eq!(
        support::ids(&db, "SELECT id FROM small"),
        [99999],
        "the row was saved after the DELETE was asked for, and its INSERT was told so"
    );
    support::close(db);
}

#[test]
fn an_update_that_runs_again_changes_no_row_of_the_write_that_waits_behind_it() {
    let update = "UPDATE big SET n = n + 1, body = 'after'";
    let insert = "INSERT INTO big VALUES (999, 0, 'queued')";
    let db = with_an_insert_waiting_behind("update-again-in-line", update, insert);
    assert_eq!(
        support::ids(&db, "SELECT id FROM big WHERE n = 0"),
        [999],
        "the UPDATE changes the 320 rows that were there and not the row inserted after it"
    );
    support::close(db);
}

/// What a user can count of a store after one more write to `e`.
#[derive(Debug, PartialEq)]
struct Counts {
    rows: Vec<i64>,
    events: Vec<contextdb::EventId>,
    sink: support::Shown,
}

/// Counts what `write` leaves in a store whose event retention deletes events that a sink waits
/// for, beside a held session. With `fails` the disk refuses the first growth of the file, so the
/// session is ended and the write goes to the disk a second time.
fn counts_after(name: &str, fails: bool, write: fn(&Database, &str)) -> Counts {
    let folder = support::folder(name);
    let (door, full) = support::disk_full_once(&folder);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).unwrap();
    db.run_all(&[
        "CREATE TABLE e (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE EVENT TYPE made WHEN INSERT ON e",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE r EVENT made TO out",
    ]);
    for id in 1..=5 {
        support::run(&db, &format!("INSERT INTO e VALUES ({id}, 'waiting')"));
    }
    let session = support::full_beside_a_session(&db, &folder, 0);
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    support::run(&db, "SET EVENT_RETENTION_SIZE 200");
    full.store(fails, SeqCst);
    write(&db, &support::letters(1, 1 << 20));
    let read = session.execute("SELECT id FROM t", &params! {});
    match fails {
        true => support::assert_ended_for_old_rows(read),
        false => assert_eq!(read.unwrap().rows().len(), 400, "nothing was short of room"),
    }
    db.verify()
        .expect("every count the store keeps is that of what it holds");
    let counts = Counts {
        rows: support::ids(&db, "SELECT id FROM e ORDER BY id"),
        events: support::saved_events(&db),
        sink: support::sink_row(&db, "out"),
    };
    support::close(db);
    counts
}

#[test]
fn an_insert_that_goes_to_the_disk_twice_leaves_every_count_as_one_that_went_once() {
    let write = |db: &Database, body: &str| {
        let row = params! { "body" => body.to_owned() };
        db.execute("INSERT INTO e VALUES (99, $body)", &row)
            .expect("the INSERT takes the room of the session");
    };
    assert_eq!(
        counts_after("insert-written-twice", true, write),
        counts_after("insert-written-once", false, write),
        "rows, saved events and what the sink waits for and missed"
    );
}

#[test]
fn a_transaction_that_goes_to_the_disk_twice_leaves_every_count_as_one_that_went_once() {
    let write = |db: &Database, body: &str| {
        let tx = db.transaction().unwrap();
        for id in [98, 99] {
            let row = params! { "id" => id, "body" => body.to_owned() };
            tx.execute("INSERT INTO e VALUES ($id, $body)", &row)
                .unwrap();
        }
        tx.commit()
            .expect("the transaction takes the room of the session");
    };
    assert_eq!(
        counts_after("transaction-written-twice", true, write),
        counts_after("transaction-written-once", false, write),
        "rows, saved events and what the sink waits for and missed"
    );
}

/// Declares `small` with 20,000 rows, whose events alone fill more than 1 MiB when they are
/// deleted.
fn declare_small(db: &Database) {
    let small = "CREATE TABLE small (id INTEGER PRIMARY KEY)";
    support::run(db, &format!("{small} {}", support::NO_VERSIONS));
    let tx = db.transaction().unwrap();
    for id in 1..=20_000 {
        tx.execute("INSERT INTO small VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn a_statement_that_runs_again_needs_no_more_memory_for_its_text() {
    // The text is most of what the statement keeps in memory.
    let sql = format!("DELETE FROM small{}", " ".repeat(4 << 20));
    let step = (sql.len() / 4) as u64;
    // The least memory it runs in where the disk has room, to within a quarter of its text.
    let roomy = support::open(&support::folder("text-with-room"));
    declare_small(&roomy);
    let mut limit = 0;
    let deleted = loop {
        limit += step;
        let set = roomy.set_memory_limit(MemoryLimit::Bytes(limit));
        match set.and_then(|_| roomy.execute(&sql, &params! {})) {
            Err(Error::MemoryLimitExceeded { .. }) => {}
            done => break done.unwrap().rows_affected(),
        }
    };
    assert_eq!(deleted, 20_000);
    support::close(roomy);

    let folder = support::folder("text-runs-again");
    let db = support::open(&folder);
    declare_small(&db);
    let session = support::full_beside_a_session(&db, &folder, 24);
    db.set_memory_limit(MemoryLimit::Bytes(limit + step))
        .unwrap();
    let deleted = db
        .execute(&sql, &params! {})
        .expect("it fits the memory once, so it fits when it runs again in the same call");
    assert_eq!(deleted.rows_affected(), 20_000);
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

/// Options whose trigger `name` counts its calls and writes 64 rows of a page each to `copies`.
fn copying_trigger(name: &str) -> (DatabaseOpenOptions, Arc<AtomicU64>) {
    let calls = Arc::new(AtomicU64::new(0));
    let called = calls.clone();
    let mut options = DatabaseOpenOptions::default();
    options.trigger(name, move |save, _| {
        called.fetch_add(1, SeqCst);
        for id in 1..=64 {
            let row = params! { "id" => id, "body" => support::letters(id, 3500) };
            save.execute("INSERT INTO copies VALUES ($id, $body)", &row)?;
        }
        Ok(())
    });
    (options, calls)
}

#[test]
fn an_insert_whose_trigger_ran_code_goes_in_beside_a_held_session_and_the_code_runs_once() {
    let folder = support::folder("insert-trigger-code");
    let (options, calls) = copying_trigger("copies");
    let db = support::open_with(&folder, options).unwrap();
    db.run_all(&[
        "CREATE TABLE watched (id INTEGER PRIMARY KEY)",
        "CREATE TABLE copies (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE TRIGGER copies ON watched WHEN INSERT",
    ]);
    let session = support::full_beside_a_session(&db, &folder, 16);
    db.execute("INSERT INTO watched VALUES (1)", &params! {})
        .expect("an INSERT comes before a read that can be run again");
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    assert_eq!(
        calls.load(SeqCst),
        1,
        "what the program's own code did once is not done twice for one call"
    );
    assert_eq!(support::ids(&db, "SELECT id FROM watched"), [1]);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM copies"), 64);
    support::close(db);
}

/// Updates all of `big` beside a held session, in one store after another. Each has more room than
/// the one before, so a later part of the UPDATE is the first to find none, until all of it has
/// room. `prepare` runs before the store is full, and `check` after the UPDATE.
fn update_with_ever_more_room(
    name: &str,
    options: impl Fn() -> DatabaseOpenOptions,
    prepare: impl Fn(&Database),
    check: impl Fn(&Database),
) {
    for spare_pages in (0..).step_by(40) {
        let folder = support::folder(&format!("{name}-{spare_pages}"));
        let db = support::open_with(&folder, options()).unwrap();
        declare_big(&db);
        prepare(&db);
        let session = support::full_beside_a_session(&db, &folder, spare_pages);
        let body = params! { "body" => support::letters(7, 3500) };
        db.execute(UPDATE_BIG, &body)
            .expect("an UPDATE that ran no code of the program runs again by itself");
        check(&db);
        let read = session.execute("SELECT id FROM t", &params! {});
        let had_room = read.is_ok();
        support::close(db);
        if had_room {
            assert!(spare_pages > 0, "the UPDATE found too little room at first");
            break;
        }
        support::assert_ended_for_old_rows(read);
    }
}

#[test]
fn code_registered_for_another_table_does_not_keep_an_update_from_running_again() {
    let calls = Arc::new(AtomicU64::new(0));
    let options = || {
        let (called, mut options) = (calls.clone(), DatabaseOpenOptions::default());
        options.trigger("copies", move |_, _| {
            called.fetch_add(1, SeqCst);
            Ok(())
        });
        options
    };
    let prepare = |db: &Database| {
        db.run_all(&[
            "CREATE TABLE watched (id INTEGER PRIMARY KEY)",
            "CREATE TRIGGER copies ON watched WHEN UPDATE",
        ])
    };
    update_with_ever_more_room("code-of-another-table", options, prepare, |db| {
        assert_eq!(calls.load(SeqCst), 0, "no row of its table was updated");
        let once = "SELECT COUNT(*) FROM big WHERE n = 1";
        assert_eq!(support::int(db, once), 320, "each row is updated once");
    });
}

#[test]
fn an_update_that_ran_again_counts_the_rows_it_changed_once() {
    update_with_ever_more_room(
        "statistics-of-an-update",
        Default::default,
        |_| (),
        |db| {
            let lines = support::shown(db, "SHOW STATEMENT_STATISTICS");
            let of_update =
                |line: &&support::Shown| support::word(line, "statement").starts_with("UPDATE big");
            let line = lines.iter().find(of_update).expect("the UPDATE's line");
            assert_eq!(
                support::whole(line, "rows"),
                320,
                "the first run was rolled back, so it changed no row"
            );
        },
    );
}

/// A store at its limit but for a page. A held session alone keeps the 18,000 rows that were
/// deleted, each of 3,000 letters.
fn many_old_rows_held(name: &str) -> (Database, contextdb::ReadSession) {
    let folder = support::folder(name);
    let mut options = DatabaseOpenOptions::default();
    // The session is idle, so there is nobody to wait for.
    options.callback_wait = Some(Duration::ZERO);
    let db = support::open_with(&folder, options).unwrap();
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)";
    support::run(&db, &format!("{table} {}", support::NO_VERSIONS));
    let tx = db.transaction().unwrap();
    for id in 1..=18_000 {
        insert_letters(&tx, id, 3000).unwrap();
    }
    tx.commit().unwrap();
    let session = db.read_session(ReadLimits::default()).unwrap();
    let session = session.into_one_moment().unwrap();
    support::run(&db, "DELETE FROM t");
    insert_letters(&db, 2, 750).unwrap();
    db.set_disk_limit(support::data_file(&folder) + 4096)
        .unwrap();
    (db, session)
}

#[test]
fn a_write_that_needs_more_than_one_batch_of_old_pages_goes_in_at_once() {
    let small = "UPDATE t SET body = 'small' WHERE id = 2";
    let read =
        |session: &contextdb::ReadSession| session.execute("SELECT id FROM t LIMIT 1", &params! {});
    // How many small writes go in before one ends the session to begin at all.
    let (twin, session) = many_old_rows_held("batches-counted");
    let mut before = 0;
    loop {
        support::run(&twin, small);
        if read(&session).is_err() {
            break;
        }
        before += 1;
    }
    support::close(twin);

    let (db, session) = many_old_rows_held("batches-needed");
    for _ in 0..before {
        support::run(&db, small);
    }
    read(&session).expect("nothing was short of room yet");
    // One batch gives back 16 MiB. The rows the session kept were of 54 million letters.
    insert_letters(&db, 1, 48_000_000)
        .expect("the room of the ended session is there, so the write does not come a second time");
    support::assert_ended_for_old_rows(read(&session));
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [1, 2]);
    support::close(db);
}

#[test]
fn a_refused_transaction_that_needs_more_than_one_batch_of_old_pages_goes_in_the_next_time() {
    let (db, session) = many_old_rows_held("batches-for-a-transaction");
    drop(session);
    let save = || {
        let tx = db.transaction().unwrap();
        for id in 3..14_000 {
            insert_letters(&tx, id, 3000).unwrap();
        }
        tx.commit()
    };
    support::assert_disk_refusal(save());
    save().expect("all the pages of the deleted rows are there");
    support::close(db);
}

#[test]
fn a_transaction_that_old_events_were_deleted_for_is_refused_says_so_and_goes_in_the_next_time() {
    let folder = support::folder("transaction-after-events");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    save_old_events(&db);
    db.set_disk_limit(support::data_file(&folder) + 16 * 4096)
        .unwrap();
    let before = support::saved_events(&db);
    let save = || {
        let tx = db.transaction().unwrap();
        for id in 1..=64 {
            let row = params! { "id" => id, "body" => support::letters(id, 3500) };
            tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
                .unwrap();
        }
        tx.commit()
    };
    let refused = save().unwrap_err();
    let run_again = "the oldest saved events were deleted to free the room it missed; run it again";
    assert!(
        matches!(&refused, Error::DiskLimitExceeded { help, .. } if help.to_string() == run_again),
        "what the transaction staged was made beside the events that are gone: {refused:?}"
    );
    assert!(
        !support::still_saved(&db, before[0]),
        "what the refusal says was done"
    );
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 0);
    save().expect("the room of the deleted events is there");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 64);
    support::close(db);
}

#[test]
fn a_write_does_not_wait_past_its_time_for_a_reader_stopped_as_it_takes_its_moment() {
    let folder = support::folder("readers-folder-held");
    let mut options = DatabaseOpenOptions::default();
    options.callback_wait = Some(Duration::ZERO);
    let db = support::open_with(&folder, options).unwrap();
    let session = support::full_beside_a_session(&db, &folder, 0);
    // A reader takes this lock for the moment it writes down which commit it reads.
    let stopped = std::fs::File::open(folder.join("readers")).unwrap();
    stopped.lock_shared().unwrap();
    support::assert_disk_refusal(insert_letters(&db, 1, 256 << 10));
    stopped.unlock().unwrap();
    insert_letters(&db, 1, 256 << 10).expect("the reader has gone on");
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    support::close(db);
}

#[test]
fn a_reader_that_was_stopped_when_a_write_gave_up_on_it_is_told_so_when_it_goes_on() {
    let folder = support::folder("told-after-a-timeout");
    let mut options = DatabaseOpenOptions::default();
    options.callback_wait = Some(Duration::ZERO);
    let db = support::open_with(&folder, options).unwrap();
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    let (reader, sorted) = sorted_on_disk(&db, &folder);
    let mut cursor = reader.open_cursor(sorted, &params! {}).unwrap();
    cursor.fetch(None).unwrap();
    db.set_disk_limit(support::used_bytes(&db)).unwrap();
    // The sort holds this lock during each step on its temporary files.
    let stopped = std::fs::File::open(folder.join("readers")).unwrap();
    stopped.lock_shared().unwrap();
    let len = more_than_is_free(&db, &folder);
    support::assert_disk_refusal(insert_letters(&db, 97, len));
    stopped.unlock().unwrap();
    assert_ended_for_temporary_files(cursor.fetch(None).map(drop));
    insert_letters(&db, 97, len).expect("the room of the ended sort is there");
    support::close(db);
}

#[test]
fn a_statement_whose_trigger_ran_code_is_refused_once_its_reads_are_ended_and_goes_in_the_next_time()
 {
    let folder = support::folder("trigger-code-beside-session");
    // The code writes 64 pages: more than the 16 that are free, fewer than the session holds.
    let (options, calls) = copying_trigger("copies");
    let db = support::open_with(&folder, options).unwrap();
    support::run(
        &db,
        "CREATE TABLE watched (id INTEGER PRIMARY KEY, n INTEGER)",
    );
    support::run(
        &db,
        "CREATE TABLE copies (id INTEGER PRIMARY KEY, body TEXT)",
    );
    support::run(&db, "INSERT INTO watched VALUES (1, 0)");
    support::run(&db, "CREATE TRIGGER copies ON watched WHEN UPDATE");
    let _session = support::full_beside_a_session(&db, &folder, 16);
    let update = "UPDATE watched SET n = n + 1";

    let refused = support::refusal(&db, update);
    let run_again = "a read that held the room it missed was ended; run it again";
    assert!(
        matches!(&refused, Error::DiskLimitExceeded { help, .. } if help.to_string() == run_again),
        "the program's own code is not run twice for one call, so the caller decides: {refused:?}"
    );
    assert_eq!(
        calls.load(SeqCst),
        1,
        "the code ran once in the refused call"
    );
    assert_eq!(support::int(&db, "SELECT n FROM watched"), 0);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM copies"), 0);

    support::run(&db, update);
    assert_eq!(
        calls.load(SeqCst),
        2,
        "the code ran once in the second call"
    );
    assert_eq!(support::int(&db, "SELECT n FROM watched"), 1);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM copies"), 64);
    support::close(db);
}

/// A write with a trigger holds the turn to save. Behind it stand a write that needs the pages it
/// frees, and then a step of a sink.
#[test]
fn a_write_goes_in_ahead_of_a_sink_that_waits_to_save_an_answer() {
    let clock = Arc::new(Line::default());
    let (stopped, in_trigger) = mpsc::channel();
    let (go, held) = mpsc::channel();
    let held = Mutex::new(held);
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(clock.clone());
    // One that waits in the line looks at the clock again and again.
    options.callback_wait = Some(Duration::ZERO);
    options.trigger("stop", move |_, _| {
        stopped.send(()).unwrap();
        held.lock().unwrap().recv().unwrap();
        Ok(())
    });
    let folder = support::folder("write-beside-sink-step");
    let db = support::open_with(&folder, options).unwrap();
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS");
    support::declare_out(&db);
    support::run(&db, "CREATE ROUTE to_out EVENT made TO out");
    let kept = format!(
        "(id INTEGER PRIMARY KEY, body TEXT) {}",
        support::NO_VERSIONS
    );
    support::run(&db, &format!("CREATE TABLE big {kept}"));
    support::run(&db, &format!("CREATE TABLE next {kept}"));
    support::run(&db, "CREATE TRIGGER stop ON big WHEN DELETE");
    let insert = |table: &str| {
        let row = params! { "body" => support::letters(1, 1 << 20) };
        db.execute(&format!("INSERT INTO {table} VALUES (1, $body)"), &row)
            .map(drop)
    };
    insert("big").unwrap();
    let (told, calls) = mpsc::channel();
    let code = db.connect_sink("out", None, move |_, _, answer| {
        told.send(answer).unwrap();
    });
    let _code = code.unwrap();
    db.finish_background_work().unwrap();
    db.set_disk_limit(support::data_file(&folder) + 40 * 4096)
        .unwrap();
    let elsewhere = more_than_is_free(&db, &folder) + 40 * 4096;
    assert!(elsewhere < 1 << 20, "only what `big` holds is room enough");
    support::run(&db, "INSERT INTO t VALUES (1)");
    db.finish_background_work().unwrap();
    let answer = calls.recv().unwrap();
    support::run(&db, "INSERT INTO t VALUES (2)");

    let (waits, line) = mpsc::channel();
    let written = std::thread::scope(|scope| {
        let frees = scope.spawn(|| support::run(&db, "DELETE FROM big"));
        in_trigger.recv().unwrap();
        *clock.waits.lock().unwrap() = Some(waits);
        let write = scope.spawn(|| insert("next"));
        let ahead = write.thread().id();
        while line.recv().unwrap() != ahead {}
        answer.success();
        let step = scope.spawn(|| db.finish_background_work());
        // A step itself asks for the time a few times. Who asks a hundred times has read what it
        // needs, and waits for its turn.
        let mut asked = std::collections::HashMap::new();
        for who in line.iter().filter(|who| *who != ahead) {
            let times: &mut u32 = asked.entry(who).or_default();
            *times += 1;
            if *times == 100 {
                break;
            }
        }
        *clock.waits.lock().unwrap() = None;
        go.send(()).unwrap();
        frees.join().unwrap();
        step.join().unwrap().unwrap();
        write.join().unwrap()
    });
    assert!(
        written.is_ok(),
        "the DELETE before it made the room, and nobody reads: {written:?}"
    );
    calls
        .recv()
        .expect("the sink goes on with its next event")
        .success();
}

// ---- when nothing is left that may give way ----

/// A store at its disk limit whose saved events all wait for a sink that is set to refuse writes.
fn events_kept_for_a_sink(name: &str) -> (std::path::PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::open(&folder);
    declare_big(&db);
    db.run_all(&[
        "CREATE TABLE seen (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON seen",
        "CREATE SINK archive MAX_WAITING_BYTES 1M OVERFLOW_POLICY 'refuse-writes'",
        "CREATE ROUTE all_made EVENT made TO archive",
    ]);
    for id in 0..300 {
        support::run(&db, &format!("INSERT INTO seen VALUES ({id})"));
    }
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    (folder, db)
}

const UPDATE_BIG: &str = "UPDATE big SET n = n + 1, body = $body";

#[test]
fn events_waiting_for_a_sink_that_refuses_writes_stay_and_the_write_is_refused() {
    let (_folder, db) = events_kept_for_a_sink("kept-for-sink");
    let body = params! { "body" => support::letters(7, 3500) };
    support::assert_disk_refusal(db.execute(UPDATE_BIG, &body));
    let sink = support::sink_row(&db, "archive");
    assert_eq!(
        (
            support::whole(&sink, "waiting"),
            support::whole(&sink, "missed_deliveries")
        ),
        (300, 0),
        "the sink is declared to refuse writes rather than miss an event"
    );
    support::close(db);
}

#[test]
fn a_write_refused_at_the_disk_limit_saves_no_part_of_itself_and_goes_in_once_there_is_room() {
    let (_folder, db) = events_kept_for_a_sink("refused-at-limit-whole");
    let body = params! { "body" => support::letters(7, 3500) };
    support::assert_disk_refusal(db.execute(UPDATE_BIG, &body));
    let untouched = "SELECT COUNT(*) FROM big WHERE n = 0";
    assert_eq!(support::int(&db, untouched), 320, "no row is half saved");
    db.verify().unwrap();
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    support::run(&db, "UPDATE big SET n = 5 WHERE id = 1");
    assert_eq!(support::int(&db, "SELECT n FROM big WHERE id = 1"), 5);
    support::close(db);
}

// ---- the disk of the machine is full ----

/// A store with `limit` whose events come from 300 updates, and the switch of its full disk.
fn on_a_full_disk(
    name: &str,
    limit: contextdb::DiskLimit,
) -> (
    std::path::PathBuf,
    Database,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let folder = support::folder(name);
    let (door, full) = support::full_disk(&folder);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).unwrap();
    save_old_events(&db);
    declare_big(&db);
    db.set_disk_limit(limit).unwrap();
    (folder, db, full)
}

#[test]
fn a_full_disk_below_the_disk_limit_refuses_the_write_with_every_number_and_keeps_the_events() {
    let limit = 1 << 30;
    let (_folder, db, full) = on_a_full_disk("disk-full-below-limit", limit.into());
    let before = support::saved_events(&db);
    let used = support::used_bytes(&db);
    full.store(true, SeqCst);
    let body = params! { "body" => support::letters(7, 3500) };
    let refused = db.execute(UPDATE_BIG, &body).unwrap_err();
    full.store(false, SeqCst);
    let Error::DiskFull {
        limit_bytes: Some(given),
        current_bytes: taken,
        free_bytes: left,
        ..
    } = refused
    else {
        panic!("the machine's disk is full, below the limit: {refused:?}");
    };
    assert_eq!(
        (given, taken),
        (limit, used),
        "the limit, and what the store takes"
    );
    let text = format!(
        "DISK_LIMIT gives this store {given} bytes and it takes {taken}, but the disk has {left} \
         bytes left; nothing was saved and nothing was deleted"
    );
    assert!(
        refused.to_string().contains(&text),
        "the room that was promised is not there: {refused}"
    );
    assert_eq!(
        support::saved_events(&db),
        before,
        "contextdb did not fill the disk, so no saved event is deleted for it"
    );
    support::close(db);
}

#[test]
fn a_full_disk_with_no_disk_limit_refuses_the_write_with_what_the_disk_has_left() {
    let unlimited = contextdb::DiskLimit::Unlimited;
    let (_folder, db, full) = on_a_full_disk("disk-full-no-limit", unlimited);
    let before = support::saved_events(&db);
    full.store(true, SeqCst);
    let body = params! { "body" => support::letters(7, 3500) };
    let refused = db.execute(UPDATE_BIG, &body).unwrap_err();
    full.store(false, SeqCst);
    let Error::DiskFull {
        limit_bytes: None,
        free_bytes: left,
        ..
    } = refused
    else {
        panic!("the machine's disk is full and no limit is set: {refused:?}");
    };
    let text = refused.to_string();
    let end = format!("the disk has {left} bytes left; nothing was saved and nothing was deleted");
    assert!(
        text.contains(&end) && !text.contains("DISK_LIMIT"),
        "{text}"
    );
    assert_eq!(support::saved_events(&db), before);
    let row = support::shown(&db, "SHOW DISK_LIMIT").remove(0);
    let available = support::whole(&row, "available") as u64;
    // Other programs write to this disk meanwhile.
    assert!(available.abs_diff(left) < left / 2, "{available} of {left}");
    support::close(db);
}

#[test]
fn a_write_refused_by_a_full_disk_saves_no_part_of_itself_and_goes_in_once_there_is_room() {
    let unlimited = contextdb::DiskLimit::Unlimited;
    let (_folder, db, full) = on_a_full_disk("disk-full-whole", unlimited);
    full.store(true, SeqCst);
    let body = params! { "body" => support::letters(7, 3500) };
    let refused = db.execute(UPDATE_BIG, &body).unwrap_err();
    assert!(matches!(refused, Error::DiskFull { .. }), "{refused:?}");
    full.store(false, SeqCst);
    let untouched = "SELECT COUNT(*) FROM big WHERE n = 0";
    assert_eq!(support::int(&db, untouched), 320, "no row is half saved");
    db.verify().unwrap();
    support::run(&db, "UPDATE big SET n = 5 WHERE id = 1");
    assert_eq!(support::int(&db, "SELECT n FROM big WHERE id = 1"), 5);
    support::close(db);
}

#[test]
fn a_write_refused_by_a_full_disk_says_so_when_old_events_were_deleted_for_it() {
    let folder = support::folder("disk-full-after-events");
    let (door, full) = support::full_disk(&folder);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).unwrap();
    support::run(
        &db,
        &format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT) {}",
            support::NO_VERSIONS
        ),
    );
    save_old_events(&db);
    // Less than the room kept for any write, so old events are deleted under the limit before
    // the file is asked to grow.
    db.set_disk_limit(support::data_file(&folder) + 4096)
        .unwrap();
    full.store(true, SeqCst);
    let end = "nothing was saved and the oldest saved events were deleted to make room under \
               DISK_LIMIT";
    let mut told = false;
    for id in 1.. {
        let before = support::saved_events(&db);
        if before.is_empty() {
            break;
        }
        let len = if id % 2 == 0 { 60_000 } else { 900 };
        let written = insert_letters(&db, id, len);
        let deleted = !support::still_saved(&db, before[0]);
        if let Err(refused @ Error::DiskFull { .. }) = &written {
            assert_eq!(
                refused.to_string().contains(end),
                deleted,
                "the refusal says whether saved events are gone: {refused}"
            );
            told |= deleted;
        }
    }
    assert!(told, "old events were deleted for a write the disk refused");
    support::close(db);
}

#[test]
fn the_error_of_a_full_disk_names_the_limit_of_a_store_whose_folder_was_renamed() {
    let folder = support::folder("renamed-full");
    let moved = support::folder("renamed-full-moved");
    let (door, full) = support::full_disk(&moved);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).unwrap();
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    db.set_disk_limit(1 << 30).unwrap();
    std::fs::rename(&folder, &moved).unwrap();
    full.store(true, SeqCst);
    let names_its_own = |when: &str| {
        let refused = insert_letters(&db, 1, 4 << 20).unwrap_err();
        // Only the door refuses growth here: the disk itself has room.
        assert!(
            matches!(
                refused,
                Error::DiskFull { limit_bytes: Some(limit), free_bytes: 1.., .. } if limit == 1 << 30
            ),
            "{when}, the numbers are those of the open store and its disk: {refused:?}"
        );
    };
    names_its_own("with nothing at the old path");
    let other = support::open(&folder);
    other.set_disk_limit(64 << 20).unwrap();
    names_its_own("with another store at the old path");
    support::close(other);
    support::close(db);
}

/// A write of 64 pages on a full disk, beside a session that keeps 400 pages of the store's file.
fn on_a_full_disk_beside_a_session(name: &str, limit: contextdb::DiskLimit) {
    let folder = support::folder(name);
    let (door, full) = support::full_disk(&folder);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).unwrap();
    let session = support::full_beside_a_session(&db, &folder, 0);
    db.set_disk_limit(limit).unwrap();
    full.store(true, SeqCst);
    let written = insert_letters(&db, 1, 256 << 10);
    full.store(false, SeqCst);
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM t", &params! {}));
    written.expect("the write takes the room of the read that was ended for it");
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [1, 2]);
    support::close(db);
}

#[test]
fn a_session_gives_way_to_a_write_when_the_disk_is_full_below_the_disk_limit() {
    let limit = (1 << 30).into();
    on_a_full_disk_beside_a_session("disk-full-ends-session-limit", limit);
}

#[test]
fn a_session_gives_way_to_a_write_when_the_disk_is_full_and_no_disk_limit_is_set() {
    let unlimited = contextdb::DiskLimit::Unlimited;
    on_a_full_disk_beside_a_session("disk-full-ends-session", unlimited);
}
