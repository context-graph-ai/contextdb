//! Shared by `behaviour/background_jobs.rs` and `operation_counts/background_jobs.rs` and `limits/background_jobs.rs` and `crash/background_jobs.rs`.

use crate::support;
use contextdb::{
    Database, DatabaseOpenOptions, Error, JobName, JobState, MaintenanceJob, SinkEvent,
    SinkResponse, Transaction, Value, WaitsFor, params,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use support::*;

/// An event a sink's code was given, with the answer the test gives for it.
pub type Given = (SinkEvent, SinkResponse);

/// Longer than any test runs: no job is looked at because time has passed.
pub const NO_POLL: &str = "SET MAINTENANCE_POLL_INTERVAL 86400 SECONDS";

/// A store whose jobs start by themselves, as a program's do.
pub fn working(name: &str, options: DatabaseOpenOptions) -> (PathBuf, Database) {
    let folder = folder(name);
    let db = Database::open_with_options(&folder, options).expect("open the store");
    (folder, db)
}

/// A store whose jobs run only while [`finish`] is in.
pub fn held(name: &str, mut options: DatabaseOpenOptions) -> (PathBuf, Database) {
    options.hold_background_work();
    working(name, options)
}

/// A clock that stands still at 1,000 seconds until the test moves it, and options that use it.
pub fn still_clock() -> (Arc<AtomicU64>, DatabaseOpenOptions) {
    let now = Arc::new(AtomicU64::new(1_000));
    (now.clone(), clock_options(Arc::new(At(now))))
}

/// Lets the jobs go on until none can.
pub fn finish(db: &Database) {
    db.finish_background_work().expect("the jobs come to rest");
}

/// Declares table `fed` and these sinks, each given every row inserted into `fed`.
pub fn feed(db: &Database, sinks: &[&str]) {
    run(db, "CREATE TABLE fed (id INT PRIMARY KEY)");
    run(db, "CREATE EVENT TYPE added WHEN INSERT ON fed");
    for sink in sinks {
        run(db, &format!("CREATE SINK {sink}"));
        run(db, &format!("CREATE ROUTE to_{sink} EVENT added TO {sink}"));
    }
}

/// The names of a hundred sinks.
pub fn hundred() -> Vec<String> {
    (0..100).map(|n| format!("sink_{n:02}")).collect()
}

pub fn insert_row(db: &Database, table: &str, id: i64) {
    run(db, &format!("INSERT INTO {table} VALUES ({id})"));
}

/// Connects code to `sink` that hands each call to the test and returns before it is answered.
pub fn asking(db: &Database, sink: &str) -> Receiver<Given> {
    let (told, calls) = channel();
    let connected = db.connect_sink(sink, None, move |_, event, response| {
        told.send((event, response)).ok();
    });
    connected.expect("connect code that hands its calls to the test");
    calls
}

/// Tell the test first. Success lets the next delivery start before this callback returns.
pub fn answering(db: &Database, sink: &str) -> Receiver<SinkEvent> {
    let (told, events) = channel();
    let connected = db.connect_sink(sink, None, move |_, event, response| {
        told.send(event).ok();
        response.success();
    });
    connected.expect("connect code that answers at once");
    events
}

pub fn id_of(event: &SinkEvent) -> i64 {
    match event.values()["id"] {
        Value::Int64(id) => id,
        ref other => panic!("a row id, not {other:?}"),
    }
}

/// The next call of a sink's code, which must be for row `id`.
pub fn call_for(calls: &Receiver<Given>, id: i64, why: &str) -> Given {
    let call = calls.recv().expect("the sink's code is connected");
    assert_eq!(id_of(&call.0), id, "{why}");
    call
}

pub fn sink(name: &str) -> JobName {
    JobName::Sink { sink: name.into() }
}

pub fn job(db: &Database, name: &JobName) -> MaintenanceJob {
    let jobs = db
        .maintenance_jobs()
        .expect("a handle that sees everything");
    let found = jobs.iter().find(|job| job.job == *name).cloned();
    found.unwrap_or_else(|| panic!("{name:?} is among {:?}", *jobs))
}

pub fn waits_for(db: &Database, name: &JobName) -> Vec<WaitsFor> {
    match job(db, name).state {
        JobState::Waits(what) => what,
        other => panic!("{name:?} waits, and is not {other:?}"),
    }
}

/// The row of `SHOW SINKS` or `SHOW SCHEDULES` for `name`.
pub fn shown_as(db: &Database, kind: &str, name: &str) -> Shown {
    let rows = shown(db, &format!("SHOW {kind}"));
    let row = rows.into_iter().find(|row| row["name"] == text(name));
    row.unwrap_or_else(|| panic!("SHOW {kind} lists {name}"))
}

pub fn failures(db: &Database, kind: &str, name: &str) -> i64 {
    whole(&shown_as(db, kind, name), "failures_in_a_row")
}

/// A storage door that, once armed, stops the next background job at its first call of the kind
/// asked for: `reached` hears of it, and it goes on when `go` is told. `syncs` has the thread of
/// each sync.
pub struct StoppedSave {
    pub armed: Arc<AtomicBool>,
    pub reached: Receiver<()>,
    pub go: Sender<()>,
    pub syncs: Arc<Mutex<Vec<std::thread::ThreadId>>>,
    pub peak: Arc<AtomicU64>,
}

#[cfg(target_os = "linux")]
impl StoppedSave {
    /// Lets the saves go on from call to call, until `write` has its answer or no save is left.
    pub fn step_until_answered<T>(&self, write: &std::thread::ScopedJoinHandle<'_, T>) {
        loop {
            self.armed.store(true, SeqCst);
            self.go.send(()).unwrap();
            all_others_wait();
            if write.is_finished() || self.reached.try_recv().is_err() {
                return;
            }
        }
    }
}

pub fn stopping(at: fn(&support::Call<'_>) -> bool) -> (StoppedSave, DatabaseOpenOptions) {
    let ((told, reached), (go, let_go)) = (channel(), channel());
    let (armed, syncs) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let save = StoppedSave {
        armed,
        reached,
        go,
        syncs,
        peak: Arc::default(),
    };
    let peak = save.peak.clone();
    let (armed, syncs) = (save.armed.clone(), save.syncs.clone());
    let (test, let_go) = (std::thread::current().id(), Mutex::new(let_go));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage(move |call| {
        let me = std::thread::current().id();
        if let Call::Resize(bytes) = call {
            peak.fetch_max(bytes, SeqCst);
        }
        if at(&call) && me != test && armed.swap(false, SeqCst) {
            told.send(()).ok();
            let_go.lock().unwrap().recv().ok();
        }
        if matches!(call, support::Call::Sync) {
            syncs.lock().unwrap().push(me);
        }
    }));
    (save, options)
}

/// Opens a transaction that keeps every page freed from now on, at a disk limit that leaves no room
/// for the smallest save. To save the limit makes the file grow once more: one-letter rows use
/// up what that leaves.
pub fn no_room_on_disk<'a>(db: &'a Database, folder: &std::path::Path) -> Transaction<'a> {
    run(db, "CREATE TABLE small (id INT PRIMARY KEY, body TEXT)");
    let reader = pinned_at_the_limit(db, folder);
    let refused = fill_until_refused(db, "small", 1, 1025);
    assert!(
        matches!(refused, Error::DiskLimitExceeded { .. }),
        "{refused:?}"
    );
    reader
}

/// 400 rows of 3,000 bytes in `table`.
pub fn fill_table(db: &Database, table: &str) {
    let insert = format!("INSERT INTO {table} VALUES ($id, $body)");
    let tx = db.transaction().unwrap();
    for id in 1..=400 {
        let row = params! {"id" => id, "body" => letters(id, 3000)};
        tx.execute(&insert, &row).unwrap();
    }
    tx.commit().unwrap();
}

/// Seal one block and reopen cold so the storage hook sees the build read it.
pub fn cold_build(name: &str) -> (PathBuf, StoppedSave, DatabaseOpenOptions) {
    let (folder, db) = held(name, still_clock().1);
    declare_docs(&db, 1024, "INDEXING_THRESHOLD 20");
    load_docs(&db, 1..=40, "a", |n| vector(n, 1024));
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    db.step_background_work().unwrap();
    db.set_memory_limit((opening::open_floor() + (3 << 20)) as u64)
        .unwrap();
    close(db);

    let (block, mut options) =
        stopping(|call| matches!(call, Call::Read(_, bytes) if bytes.len() > 32 << 10));
    options.clock = still_clock().1.clock;
    (folder, block, options)
}

#[cfg(target_os = "linux")]
pub fn recording_sink(db: &Database) {
    feed(db, &[]);
    db.run_all(&[
        "CREATE TABLE seen (id INT PRIMARY KEY)",
        "CREATE TRIGGER look ON seen WHEN INSERT",
        "CREATE FUNCTION record AS 'INSERT INTO seen VALUES ($fed.id)'",
        "CREATE SINK busy FUNCTION record",
        "CREATE ROUTE to_busy EVENT added TO busy",
    ]);
}

/// Leave one build due for each partition, with no job running.
pub fn two_builds_due(db: &Database, dimension: usize) {
    declare_docs(db, dimension, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 20");
    let tx = db.transaction().unwrap();
    insert_docs(&tx, 1..=40, dimension, |n| format!("p{}", n % 2));
    tx.commit().unwrap();
    run(db, "SET UNINDEXED_VECTOR_LIMIT 1");
    db.step_background_work().unwrap(); // seal the first partition
    let step = db.step_background_work().unwrap();
    assert_eq!(step.vector.remaining_partitions, Some(2));
}

pub fn built_indexes(on: &impl Run) -> usize {
    shown(on, "SHOW VECTOR_PARTITIONS FOR docs.v")
        .iter()
        .filter(|p| p["lists"] != Value::Null)
        .count()
}
