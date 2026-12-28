//! Shared by `behaviour/group_commit.rs`, `crash/group_commit.rs`, `limits/group_commit.rs` and
//! `operation_counts/group_commit.rs`.
//!
//! No test there waits for time to pass. A test stops a thread at the disk, at a clock or in the
//! program's code, and goes on when all other threads sleep.

use crate::support;
use contextdb::{
    Clock, Database, DatabaseOpenOptions, Error, SinkConnection, SinkEvent, SinkResponse,
    StorageBackend, Value, WrapStorage, params,
};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::{Builder, Scope, ScopedJoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::{Call, Run, all_others_wait, folder, ids, runs};

/// The test's side of a place where one thread is stopped once.
pub struct Stop {
    pub reached: Receiver<()>,
    pub go: Sender<()>,
}

/// Stops the first thread that calls it until the test lets it go on.
pub fn stop() -> (impl Fn() + Send + Sync + 'static, Stop) {
    let ((told, reached), (go, let_go)) = (channel(), channel());
    let (once, let_go) = (AtomicBool::new(true), Mutex::new(let_go));
    let here = move || {
        if once.swap(false, SeqCst) {
            told.send(()).ok();
            let_go.lock().unwrap().recv().ok();
        }
    };
    (here, Stop { reached, go })
}

pub type Watch = Arc<dyn Fn(&Call<'_>) -> io::Result<()> + Send + Sync>;

/// The disk under a store, as the test sees it.
#[derive(Clone, Default)]
pub struct Disk {
    /// Told of every call before it.
    pub watch: Arc<Mutex<Option<Watch>>>,
    /// The waits for the disk so far.
    pub waits: Arc<AtomicU64>,
    /// The function whose next commits find no room, and how many of them.
    pub without_room: Arc<Mutex<(Functions, u64)>>,
    /// Called before each of them is refused.
    pub at_refusal: Arc<Mutex<Option<Act>>>,
}

pub type Act = Arc<dyn Fn() + Send + Sync>;

/// Functions of the engine, by their names.
pub type Functions = &'static [&'static str];

impl Disk {
    pub fn watch(&self, watch: impl Fn(&Call<'_>) -> io::Result<()> + Send + Sync + 'static) {
        *self.watch.lock().unwrap() = Some(Arc::new(watch));
    }

    /// Stops the next thread that waits for the disk.
    pub fn stop_at_wait(&self) -> Stop {
        let (here, stop) = stop();
        self.watch(move |call| {
            if matches!(call, Call::Sync) {
                here();
            }
            Ok(())
        });
        stop
    }

    /// The disk ends at its next wait, which the test holds until it has seen it.
    pub fn fail_at_wait(&self) -> Stop {
        let (here, stop) = stop();
        self.watch(move |call| match call {
            Call::Sync => {
                here();
                Err(io::Error::other("the disk is gone"))
            }
            _ => Ok(()),
        });
        stop
    }

    /// So many commits that only save a group find no room from now on.
    pub fn without_room(&self, commits: u64) {
        self.without_room_in(&["save_unsaved_commits"], commits);
    }

    /// The same for the commits that any of these functions makes.
    pub fn without_room_in(&self, functions: Functions, commits: u64) {
        *self.without_room.lock().unwrap() = (functions, commits);
    }

    pub fn at_refusal(&self, act: impl Fn() + Send + Sync + 'static) {
        *self.at_refusal.lock().unwrap() = Some(Arc::new(act));
    }

    /// The waits for the disk since the last time this was asked.
    pub fn waits(&self) -> u64 {
        self.waits.swap(0, SeqCst)
    }

    pub fn storage(&self) -> WrapStorage {
        let (disk, without_room) = (self.clone(), self.without_room.clone());
        let at_refusal = self.at_refusal.clone();
        let door: WrapStorage = Arc::new(move |data| {
            Ok(Box::new(ShortOfRoom {
                file: support::Plain(data),
                without_room: without_room.clone(),
                at_refusal: at_refusal.clone(),
            }))
        });
        support::watched(door, move |call| {
            if matches!(call, Call::Sync) {
                disk.waits.fetch_add(1, SeqCst);
            }
            let watch = disk.watch.lock().unwrap().clone();
            watch.map_or(Ok(()), |watch| watch(&call))
        })
    }
}

/// A data file with no room for the commits that `without_room` names. A wait for the disk is only
/// watched, so no test takes longer on a slow drive.
pub struct ShortOfRoom {
    pub file: support::Plain,
    pub without_room: Arc<Mutex<(Functions, u64)>>,
    pub at_refusal: Arc<Mutex<Option<Act>>>,
}

impl std::fmt::Debug for ShortOfRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.file.fmt(f)
    }
}

impl StorageBackend for ShortOfRoom {
    fn len(&self) -> io::Result<u64> {
        let (functions, left) = &mut *self.without_room.lock().unwrap();
        if *left > 0 && functions.iter().any(|function| runs(&[function])) {
            *left -= 1;
            let act = self.at_refusal.lock().unwrap().clone();
            act.iter().for_each(|act| act());
            return Err(support::raw::no_room());
        }
        self.file.len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.file.read(offset, out)
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn sync_data(&self) -> io::Result<()> {
        Ok(())
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.file.write(offset, data)
    }
    fn close(&self) -> io::Result<()> {
        self.file.close()
    }
}

/// `notes` with row 1, and `aside`, whose one write holds the line up.
pub fn open_with(name: &str, mut options: DatabaseOpenOptions) -> (PathBuf, Database, Disk) {
    let disk = Disk::default();
    options.storage = Some(disk.storage());
    let folder = folder(name);
    let db = Database::open_with_options(&folder, options).unwrap();
    db.run_all(&[
        "CREATE TABLE notes (id INT PRIMARY KEY, n INT)",
        "CREATE TABLE aside (id INT PRIMARY KEY)",
        "INSERT INTO notes VALUES (1, 0)",
    ]);
    (folder, db, disk)
}

/// The same with no background work, whose own commits would count as waits.
pub fn open(name: &str) -> (PathBuf, Database, Disk) {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    open_with(name, options)
}

/// The rows a write changed, or why it was refused.
pub type Answer = contextdb::Result<u64>;

pub type Asked<'s> = ScopedJoinHandle<'s, Answer>;

/// `say` or `say_commit`.
pub type Say = for<'s> fn(&'s Scope<'s, '_>, &'s Database, &'s str) -> Asked<'s>;

/// Runs `write` in a thread of this name. When this returns, it stands in the line or is answered.
pub fn ask<'s>(
    scope: &'s Scope<'s, '_>,
    name: &str,
    write: impl FnOnce() -> Answer + Send + 's,
) -> Asked<'s> {
    let thread = Builder::new().name(name.into());
    let asked = thread.spawn_scoped(scope, write).unwrap();
    all_others_wait();
    asked
}

pub fn say<'s>(scope: &'s Scope<'s, '_>, db: &'s Database, sql: &'s str) -> Asked<'s> {
    ask(scope, sql, move || {
        db.execute(sql, &params! {})
            .map(|done| done.rows_affected())
    })
}

/// The same between `BEGIN` and `COMMIT`.
pub fn say_commit<'s>(scope: &'s Scope<'s, '_>, db: &'s Database, sql: &'s str) -> Asked<'s> {
    ask(scope, sql, move || {
        let transaction = db.transaction()?;
        let done = transaction.execute(sql, &params! {})?.rows_affected();
        transaction.commit().map(|()| done)
    })
}

/// One write is stopped at its wait for the disk, and these stand in the line behind it, in this
/// order. Waits are counted from here.
pub fn in_line<'s>(
    scope: &'s Scope<'s, '_>,
    db: &'s Database,
    disk: &Disk,
    all: &[&'s str],
) -> (Vec<Asked<'s>>, Stop) {
    let stop = disk.stop_at_wait();
    let mut asked = vec![say(scope, db, "INSERT INTO aside VALUES (1)")];
    stop.reached.recv().unwrap();
    disk.waits();
    asked.extend(all.iter().map(|sql| say(scope, db, sql)));
    (asked, stop)
}

/// Every one of these changed its one row.
pub fn all_saved(asked: Vec<Asked<'_>>) {
    for asked in asked {
        assert_eq!(asked.join().unwrap().unwrap(), 1);
    }
}

pub fn answers(asked: Vec<Asked<'_>>) -> Vec<std::thread::Result<Answer>> {
    asked.into_iter().map(|asked| asked.join()).collect()
}

/// The numbers in `notes`.
pub fn notes(db: &Database) -> Vec<i64> {
    ids(db, "SELECT id FROM notes ORDER BY id")
}

/// Opens the store again as it is and answers the numbers in `notes`.
pub fn notes_after_opening_again(db: Database, folder: &std::path::Path) -> Vec<i64> {
    // A writer whose disk ended, or whose commit unwound, says so when it closes.
    drop(db);
    let mut options = DatabaseOpenOptions::default();
    options.without_code();
    let db = Database::open_with_options(folder, options).unwrap();
    db.verify().unwrap();
    notes(&db)
}

/// A write of a group that could not be saved is told that it did not finish, or what the disk
/// answered.
pub fn assert_not_finished(answer: &std::thread::Result<Answer>) {
    assert!(
        matches!(
            answer,
            Ok(Err(Error::CommitNotFinished { .. } | Error::StoreIo { .. }))
        ),
        "{answer:?}"
    );
}

/// `notes` with a sink of the program: each call it gets, to be answered by the test.
pub fn with_sink(db: &Database) -> (Receiver<(SinkEvent, SinkResponse)>, SinkConnection) {
    db.run_all(&[
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK s",
        "CREATE ROUTE r EVENT added TO s",
    ]);
    let (told, calls) = channel();
    let connected = db.connect_sink("s", None, move |_, event, response| {
        told.send((event, response)).ok();
    });
    (calls, connected.unwrap())
}

pub fn row_of(event: &SinkEvent) -> &Value {
    match &event.payload {
        contextdb::SinkPayload::Row { values, .. } => &values["id"],
        other => panic!("a row, not {other:?}"),
    }
}

/// A clock that stands still. `at` is told of each look at it.
pub struct Still<F>(pub F);

impl<F: Fn() + Send + Sync + 'static> Clock for Still<F> {
    fn now(&self) -> SystemTime {
        (self.0)();
        UNIX_EPOCH + Duration::from_secs(1_000)
    }
    fn monotonic(&self) -> Duration {
        (self.0)();
        Duration::from_secs(1_000)
    }
}

pub fn in_thread(name: &str) -> bool {
    std::thread::current().name() == Some(name)
}

/// A write that shares with nobody stands behind one that shares: `coded` has a trigger. The commit
/// that saves the first finds no room, as often as `without_room` says.
pub fn group_before_one_alone<'s>(
    scope: &'s Scope<'s, '_>,
    db: &'s Database,
    disk: &Disk,
    without_room: u64,
) -> (Asked<'s>, Asked<'s>) {
    let all = [
        "INSERT INTO notes VALUES (2, 0)",
        "INSERT INTO coded VALUES (1)",
    ];
    let (asked, stop) = in_line(scope, db, disk, &all);
    disk.without_room(without_room);
    stop.go.send(()).unwrap();
    let [aside, of_group, alone] = asked.try_into().unwrap();
    aside.join().unwrap().unwrap();
    (of_group, alone)
}

pub fn open_with_coded(name: &str) -> (PathBuf, Database, Disk) {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    options.trigger("coded", |_, _| Ok(()));
    let (folder, db, disk) = open_with(name, options);
    db.run_all(&[
        "CREATE TABLE coded (id INT PRIMARY KEY)",
        "CREATE TRIGGER coded ON coded WHEN INSERT",
    ]);
    (folder, db, disk)
}

/// A group that finds no room, and one behind it that is refused for that.
pub fn without_room(db: &Database, disk: &Disk) {
    std::thread::scope(|scope| {
        let (of_group, alone) = group_before_one_alone(scope, db, disk, u64::MAX);
        let answer = of_group.join().unwrap();
        assert!(
            matches!(answer, Err(Error::CommitNotFinished { .. })),
            "{answer:?}"
        );
        let answer = alone.join().unwrap();
        assert!(
            matches!(answer, Err(Error::DiskLimitExceeded { .. })),
            "{answer:?}"
        );
    });
    assert_eq!(notes(db), [1], "nobody reads what is not on the disk");
}

/// The clock of a store, for the writes of threads named `closer` and `other`. A write of these has
/// the commit lock when `at_turn` is called, and no row yet. It goes away where that says so: its
/// clock panics.
pub fn turns(at_turn: impl Fn() -> bool + Send + Sync + 'static) -> DatabaseOpenOptions {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    options.clock = Some(Arc::new(Still(move || {
        let of_a_turn = in_thread("closer") || in_thread("other");
        if of_a_turn && runs(&["run_checked"]) && at_turn() {
            panic!("the clock breaks");
        }
    })));
    options.trigger("coded", |_, _| Ok(()));
    options
}

/// What came of a row that waits for the disk while the one that is to save it does not.
pub struct WhileOthersCome {
    pub db: Database,
    pub disk: Disk,
    /// The answer to the writer of the row.
    pub answer: Answer,
    pub of_closer: std::thread::Result<Answer>,
    /// The threads that waited for the disk since then.
    pub waited: Vec<String>,
}

/// The row 2 waits for the disk, and the one behind it, which is to save it, runs `closer`. From then
/// on somebody always has the line and somebody stands in it, until the writer of the row has its
/// answer, and none of them saves: each goes away once the next one and that writer stand in the line.
pub fn while_others_come(name: &str, closer: &str, without_room: u64) -> WhileOthersCome {
    let (next, come): (Vec<_>, Vec<_>) = (0..2).map(|_| channel()).unzip();
    let (answered, answer) = channel();
    let (turn, answer) = (AtomicUsize::new(0), Mutex::new(answer));
    let next_comes = Arc::new(move || {
        if let Some(next) = next.get(turn.fetch_add(1, SeqCst)) {
            all_others_wait(); // the writer of the row may be on its way to the line
            next.send(()).unwrap();
            all_others_wait();
        } else {
            answer.lock().unwrap().recv().unwrap();
        }
    });
    let at_refusal = next_comes.clone();
    let goes_away = closer == GOES_AWAY;
    let options = turns(move || {
        next_comes();
        in_thread("other") || goes_away
    });
    let (_, db, disk) = open_with(name, options);
    db.run_all(&[
        "CREATE TABLE coded (id INT PRIMARY KEY)",
        "CREATE TRIGGER coded ON coded WHEN INSERT",
    ]);
    disk.at_refusal(move || {
        if in_thread("closer") {
            at_refusal();
        }
    });
    let waited = Arc::new(Mutex::new(Vec::new()));
    let (answer, of_closer) = std::thread::scope(|scope| {
        let db = &db;
        let (_aside, stop) = in_line(scope, db, &disk, &[]);
        let write = |sql| {
            db.execute(sql, &params! {})
                .map(|done| done.rows_affected())
        };
        let row = ask(scope, "row", move || {
            let answer = write("INSERT INTO notes VALUES (2, 0)");
            answered.send(()).unwrap();
            answer
        });
        let closer = ask(scope, "closer", move || write(closer));
        let others = come.into_iter().map(|come| {
            ask(scope, "other", move || {
                come.recv().unwrap();
                write(GOES_AWAY)
            })
        });
        let others: Vec<_> = others.collect();
        all_others_wait();
        let waits = waited.clone();
        disk.watch(move |call| {
            if matches!(call, Call::Sync) {
                let thread = std::thread::current().name().unwrap().to_string();
                waits.lock().unwrap().push(thread);
            }
            Ok(())
        });
        disk.without_room(without_room);
        stop.go.send(()).unwrap();
        for other in others {
            other.join().unwrap_err();
        }
        (row.join().unwrap(), closer.join())
    });
    let waited = std::mem::take(&mut *waited.lock().unwrap());
    WhileOthersCome {
        db,
        disk,
        answer,
        of_closer,
        waited,
    }
}

/// The write of one that goes away.
pub const GOES_AWAY: &str = "INSERT INTO aside VALUES (9)";
