//! A cancel or a time limit that comes while a statement walks its rows; a SQL script has neither.
//!
//! Every row walked is named by its number, and the store is opened again before the walk, so
//! its storage door sees each page of rows as the walk reaches it.
use crate::support;
use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, Value, WrapStorage, params};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use support::{Call, Run, acl, context, run};

const ROWS: i64 = 5000;

/// The act comes at this row, far enough in that no other row read before the walk shares its page.
const ACT: i64 = 500;

/// A walk ends within 1,024 rows or 64 KiB of the act, far from this row.
const LATE: i64 = 4000;

type Act = Box<dyn FnOnce() + Send>;

/// What a storage door saw of one walk over the rows `1..=ROWS`.
#[derive(Default)]
struct Walk {
    /// Runs when the page of row `ACT` has been read.
    act: Mutex<Option<Act>>,
    acted: AtomicBool,
    came_to_late_row: AtomicBool,
}

impl Walk {
    fn watched() -> (Arc<Walk>, WrapStorage) {
        let walk = Arc::new(Walk::default());
        // The statement reads on the thread that runs it; a read of background work is not its own.
        let (seen, statement) = (walk.clone(), std::thread::current().id());
        let storage = support::storage(move |call| {
            let Call::Read(_, bytes) = call else { return };
            if std::thread::current().id() != statement {
                return;
            }
            let holds = |n: i64| {
                let name = format!("row-{n:07}");
                bytes.windows(name.len()).any(|at| at == name.as_bytes())
            };
            if seen.acted.load(SeqCst) {
                seen.came_to_late_row.fetch_or(holds(LATE), SeqCst);
            } else if holds(ACT) {
                let act = seen.act.lock().unwrap().take();
                if let Some(act) = act {
                    seen.acted.store(true, SeqCst);
                    act();
                }
            }
        });
        (walk, storage)
    }

    /// The store opened for writing with this walk's door.
    fn writer(folder: &std::path::Path) -> (Arc<Walk>, Arc<Database>) {
        let (walk, storage) = Walk::watched();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        let db = Arc::new(support::open_with(folder, options).expect("open the store"));
        (walk, db)
    }

    fn act_on_the_way(&self, act: impl FnOnce() + Send + 'static) {
        *self.act.lock().unwrap() = Some(Box::new(act));
    }

    fn assert_stopped_early(&self, what: &str) {
        assert!(self.acted.load(SeqCst), "{what}: it came");
        assert!(
            !self.came_to_late_row.load(SeqCst),
            "{what}: ended within 1,024 rows or 64 KiB of row {ACT}, so row {LATE} is not read"
        );
    }
}

/// Runs `sql` on `on`, a handle of `db`, with a cancel at row `ACT` of its walk.
fn cancelled(walk: &Walk, db: &Arc<Database>, on: &impl Run, sql: &str) {
    let cancelling = db.clone();
    walk.act_on_the_way(move || cancelling.cancel());
    let answer = on.run(sql, &params! {});
    assert!(walk.acted.load(SeqCst), "{sql}: the cancel came");
    assert!(
        matches!(answer, Err(Error::QueryCanceled)),
        "{sql}: a cancel before its commit ends it as cancelled, and it gave {answer:?}"
    );
}

/// Runs `insert` for each row, with its number as `$id` and its name as `$name`.
fn fill(db: &Database, insert: &str) {
    let tx = db.transaction().unwrap();
    for id in 1..=ROWS {
        let values = params! { "id" => id, "name" => format!("row-{id:07}") };
        tx.execute(insert, &values).unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn a_cancelled_purge_erases_no_row() {
    let folder = support::folder("cancel-purge");
    support::close(support::open_with_rows(&folder, 1..=ROWS));
    let (walk, db) = Walk::writer(&folder);
    cancelled(&walk, &db, &*db, "PURGE FROM t WHERE tag >= 0");
    support::assert_rows_are(&*db, 1..=ROWS);
}

/// The saved events are read newest first, and those of one commit are saved in the order of their
/// keys, so the keys of `noise` run against its names.
#[test]
fn a_cancelled_purge_stops_reading_saved_events_and_erases_none() {
    let folder = support::folder("cancel-purge-events");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE wanted (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE noise (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE EVENT TYPE wanted_in WHEN INSERT ON wanted",
        "CREATE EVENT TYPE noise_in WHEN INSERT ON noise",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE r1 EVENT wanted_in TO out",
        "CREATE ROUTE r2 EVENT noise_in TO out",
        "INSERT INTO wanted VALUES (1, 'kept')",
    ]);
    fill(&db, "INSERT INTO noise VALUES (0 - $id, $name)");
    support::close(db);
    let (walk, db) = Walk::writer(&folder);
    cancelled(&walk, &db, &*db, "PURGE FROM wanted WHERE id = 1");
    walk.assert_stopped_early("a cancel among the saved events");
    assert_eq!(
        support::rows(&*db, "SELECT name FROM wanted"),
        [vec![support::text("kept")]],
        "a cancelled PURGE erases nothing"
    );
}

#[test]
fn a_cancelled_create_index_leaves_no_index() {
    let folder = support::folder("cancel-create-index");
    support::close(support::open_with_rows(&folder, 1..=ROWS));
    for on in ["(name)", "USING words (name)"] {
        let (walk, db) = Walk::writer(&folder);
        let create = format!("CREATE INDEX t_by ON t {on}");
        cancelled(&walk, &db, &*db, &create);
        let table = db.table_meta("t").unwrap();
        assert!(
            table.indexes.iter().all(|index| index.name != "t_by"),
            "{on}: a cancelled CREATE INDEX leaves the table without the index"
        );
        db.verify().expect("a sound store after the cancel");
        support::close(Arc::into_inner(db).expect("the one handle"));
        let records = support::word_records(&folder);
        assert!(records.is_empty(), "{on}: it leaves records of no index");
        let db = support::open(&folder);
        run(&db, &create);
        db.verify()
            .expect("the same statement then makes the index");
        run(&db, "DROP INDEX t_by ON t");
        support::close(db);
    }
}

/// A cancel, and then the time limit, meets a session at row `ACT` of a walk.
fn a_session_is_stopped_early(
    folder: &std::path::Path,
    narrow: fn(&mut contextdb::ReadSessionOptions),
    sql: &str,
) {
    for by_time in [false, true] {
        let (walk, storage) = Walk::watched();
        let now = Arc::new(AtomicU64::new(1));
        let mut options = support::reader_options(None);
        narrow(&mut options);
        options.limits.statement_timeout = Some(Duration::from_secs(1));
        options.clock = Some(Arc::new(support::Millis(now.clone())));
        options.storage = Some(storage);
        let session = Arc::new(ReadSession::open_with_options(folder, options).unwrap());
        let reading = session.clone();
        walk.act_on_the_way(move || match by_time {
            true => now.store(60_000, SeqCst),
            false => reading.cancel(),
        });
        let error = support::refusal(&*session, sql);
        assert!(
            match by_time {
                true => matches!(error, Error::StatementTimeout),
                false => matches!(error, Error::QueryCanceled),
            },
            "by_time={by_time}: {error:?}"
        );
        walk.assert_stopped_early(if by_time { "a time limit" } else { "a cancel" });
    }
}

#[test]
fn a_session_walking_rows_it_may_not_see_ends_at_a_cancel_and_at_its_time_limit() {
    let folder = support::folder("cancel-hidden-rows");
    let db = support::open(&folder);
    run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, name TEXT)",
    );
    let theirs = context(2);
    fill(
        &db,
        &format!("INSERT INTO notes VALUES ($id, '{theirs}', $name)"),
    );
    support::close(db);
    let narrow = |options: &mut contextdb::ReadSessionOptions| {
        options.contexts = Some(support::context_set(&[1]));
    };
    a_session_is_stopped_early(&folder, narrow, "SELECT id FROM notes");
}

#[test]
fn a_read_that_walks_the_grants_ends_at_a_cancel_and_at_its_time_limit() {
    let folder = support::folder("cancel-grants");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE grants (id INTEGER PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID, name TEXT)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, acl_id UUID ACL REFERENCES grants(acl_id))",
    ]);
    // No grant is this agent's and no index names one, so each is read to look for it.
    let other = acl(2);
    fill(
        &db,
        &format!("INSERT INTO grants VALUES ($id, 'agent', 'other', '{other}', $name)"),
    );
    let wanted = params! { "acl" => acl(1) };
    db.execute("INSERT INTO notes VALUES (1, $acl)", &wanted)
        .unwrap();
    support::close(db);
    let narrow = |options: &mut contextdb::ReadSessionOptions| {
        options.principal = Some(support::agent("reader"));
    };
    a_session_is_stopped_early(&folder, narrow, "SELECT id FROM notes");
}

#[test]
fn a_cancelled_update_changes_no_row_that_follows_it() {
    let folder = support::folder("cancel-followers");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE projects (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, status TEXT NOT NULL) \
         STATE MACHINE (status: active -> [archived])",
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, status TEXT NOT NULL, name TEXT, \
         project_id INTEGER REFERENCES projects(id) ON STATE archived PROPAGATE SET invalidated) \
         STATE MACHINE (status: active -> [invalidated])",
    ]);
    let mine = context(1);
    run(
        &db,
        &format!("INSERT INTO projects VALUES (1, '{mine}', 'active')"),
    );
    fill(
        &db,
        &format!("INSERT INTO tasks VALUES ($id, '{mine}', 'active', $name, 1)"),
    );
    support::close(db);
    let (walk, db) = Walk::writer(&folder);
    let narrowed = support::in_contexts(&db, &[1]);
    cancelled(
        &walk,
        &db,
        &narrowed,
        "UPDATE projects SET status = 'archived' WHERE id = 1",
    );
    walk.assert_stopped_early("following");
    for (table, rows) in [("projects", 1), ("tasks", ROWS)] {
        let active = format!("SELECT COUNT(*) FROM {table} WHERE status = 'active'");
        assert_eq!(
            support::int(&*db, &active),
            rows,
            "{table}: all as before the UPDATE"
        );
    }
}

#[test]
fn a_cancel_after_a_save_took_hold_does_not_tell_the_statement_as_cancelled() {
    let folder = support::folder("cancel-after-save");
    support::close(support::open_with_rows(&folder, 1..=3));
    let (db, armed) = support::cancelling(&folder, DatabaseOpenOptions::default());
    for sql in [
        "INSERT INTO t VALUES (4, 'row-0000004', 4)",
        "SET DISK_LIMIT 16M",
    ] {
        armed.store(true, SeqCst);
        run(&*db, sql); // panics when it is told as refused
        assert!(!armed.load(SeqCst), "{sql}: the cancel came at its save");
    }
    support::assert_rows_are(&*db, 1..=4);
    let limit = support::rows(&*db, "SHOW DISK_LIMIT")[0][0].clone();
    assert_eq!(limit, Value::Int64(16 << 20), "the limit saved");
}

/// Counts how often a session asks for the time, and cancels it at one of them.
struct Looks {
    seen: AtomicU64,
    cancel_at: u64,
    session: Mutex<Weak<ReadSession>>,
}

impl contextdb::Clock for Looks {
    fn monotonic(&self) -> Duration {
        support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        let seen = self.seen.fetch_add(1, SeqCst) + 1;
        if seen == self.cancel_at {
            self.session.lock().unwrap().upgrade().unwrap().cancel();
        }
        std::time::UNIX_EPOCH
    }
}

#[test]
fn a_cancel_ends_a_statement_inside_one_long_text() {
    let folder = support::folder("cancel-long-text");
    let db = support::open(&folder);
    let create = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)";
    run(&db, create);
    let body = support::large_text(support::Kind::Words, 1, 2 << 20);
    let values = params! { "body" => body };
    db.execute("INSERT INTO notes VALUES (1, $body)", &values)
        .unwrap();
    support::close(db);
    // The answer, and how often the time was asked for.
    let looks = |condition: &str, cancel_at: u64| {
        let clock = Arc::new(Looks {
            seen: AtomicU64::new(0),
            cancel_at,
            session: Mutex::default(),
        });
        let mut options = support::reader_options(None);
        options.limits.statement_timeout = Some(Duration::from_secs(1));
        options.clock = Some(clock.clone());
        let session = Arc::new(ReadSession::open_with_options(&folder, options).unwrap());
        *clock.session.lock().unwrap() = Arc::downgrade(&session);
        clock.seen.store(0, SeqCst);
        let sql = format!("SELECT id FROM notes WHERE body {condition}");
        let answer = session.execute(&sql, &params! {});
        (answer, clock.seen.load(SeqCst))
    };
    // What reads the text and not its words looks this often, so a look beyond is inside the words.
    let (compared, reading) = looks("= 'refund'", u64::MAX);
    assert!(compared.is_ok_and(|answer| answer.rows().is_empty()));
    let (answer, seen) = looks("@@ 'refund'", reading + 2);
    assert!(
        matches!(answer, Err(Error::QueryCanceled)),
        "the cancel ends the statement among the words of the text: {answer:?}"
    );
    assert!(
        seen <= reading + 4,
        "the rest of two megabytes is not read: {seen} looks, {reading} without the words"
    );
}
