//! The work a commit leaves for afterwards: events go to sinks, schedules run, expired and
//! dropped rows go, indexes are built and free space is given back. Each piece of it is a job.
//! These tests hold what a program may rely on whatever the jobs are doing: code is called with
//! nothing held, one job in need stops no other, no answer and no wake is lost, and a write
//! never waits for a queue of them.
mod support;

#[cfg(target_os = "linux")]
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use contextdb::{
    Database, DatabaseOpenOptions, DiskLimit, Error, JobName, JobState, MaintenanceJob, ReadLimits,
    ReadSession, SinkError, SinkEvent, SinkPayload, SinkResponse, Transaction, Value, WaitsFor,
    WrapStorage, params,
};
use support::*;

/// An event a sink's code was given, with the answer the test gives for it.
type Given = (SinkEvent, SinkResponse);

/// Longer than any test runs: no job is looked at because time has passed.
const NO_POLL: &str = "SET MAINTENANCE_POLL_INTERVAL 86400 SECONDS";

// ---- the stores and the code of the sinks ----

/// A store whose jobs start by themselves, as a program's do.
fn working(name: &str, options: DatabaseOpenOptions) -> (PathBuf, Database) {
    let folder = folder(name);
    let db = Database::open_with_options(&folder, options).expect("open the store");
    (folder, db)
}

/// A store whose jobs run only while [`finish`] is in.
fn held(name: &str, mut options: DatabaseOpenOptions) -> (PathBuf, Database) {
    options.hold_background_work();
    working(name, options)
}

/// A clock that stands still at 1,000 seconds until the test moves it, and options that use it.
fn still_clock() -> (Arc<AtomicU64>, DatabaseOpenOptions) {
    let now = Arc::new(AtomicU64::new(1_000));
    (now.clone(), clock_options(Arc::new(At(now))))
}

/// A clock that calls the test on each thread that asks for the time, which is in seconds.
struct Asked<F>(F);

impl<F: Fn() -> u64 + Send + Sync + 'static> contextdb::Clock for Asked<F> {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs((self.0)())
    }
}

/// A clock like [`still_clock`]'s that, while `closed`, stops every run of a job each time it
/// asks for the time: `reached` hears `true` of each, one goes on when `go` is told, and all do
/// when it is dropped.
struct StoppedRuns {
    now: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
    told: Sender<bool>,
    reached: Receiver<bool>,
    go: Sender<()>,
}

fn stopping_runs() -> (StoppedRuns, DatabaseOpenOptions) {
    let ((told, reached), (go, let_go)) = (channel(), channel::<()>());
    let runs = StoppedRuns {
        now: Arc::new(AtomicU64::new(1_000)),
        closed: Arc::default(),
        told: told.clone(),
        reached,
        go,
    };
    let (now, closed) = (runs.now.clone(), runs.closed.clone());
    let (test, let_go) = (std::thread::current().id(), Mutex::new(let_go));
    // The worker is the first to ask beside the test: it looks at the clock before it starts a run.
    let worker = std::sync::OnceLock::new();
    let clock = Asked(move || {
        let me = std::thread::current().id();
        if me != test && *worker.get_or_init(|| me) != me && closed.load(SeqCst) {
            told.send(true).ok();
            let_go.lock().unwrap().recv().ok();
        }
        now.load(SeqCst)
    });
    (runs, clock_options(Arc::new(clock)))
}

/// Lets the jobs go on until none can.
fn finish(db: &Database) {
    db.finish_background_work().expect("the jobs come to rest");
}

/// Declares table `fed` and these sinks, each given every row inserted into `fed`.
fn feed(db: &Database, sinks: &[&str]) {
    run(db, "CREATE TABLE fed (id INT PRIMARY KEY)");
    run(db, "CREATE EVENT TYPE added WHEN INSERT ON fed");
    for sink in sinks {
        run(db, &format!("CREATE SINK {sink}"));
        run(db, &format!("CREATE ROUTE to_{sink} EVENT added TO {sink}"));
    }
}

/// The names of a hundred sinks.
fn hundred() -> Vec<String> {
    (0..100).map(|n| format!("sink_{n:02}")).collect()
}

fn insert_row(db: &Database, table: &str, id: i64) {
    run(db, &format!("INSERT INTO {table} VALUES ({id})"));
}

/// Connects code to `sink` that hands each call to the test and returns before it is answered.
fn asking(db: &Database, sink: &str) -> Receiver<Given> {
    let (told, calls) = channel();
    let connected = db.connect_sink(sink, None, move |_, event, response| {
        told.send((event, response)).ok();
    });
    connected.expect("connect code that hands its calls to the test");
    calls
}

/// Tell the test first. Success lets the next delivery start before this callback returns.
fn answering(db: &Database, sink: &str) -> Receiver<SinkEvent> {
    let (told, events) = channel();
    let connected = db.connect_sink(sink, None, move |_, event, response| {
        told.send(event).ok();
        response.success();
    });
    connected.expect("connect code that answers at once");
    events
}

fn id_of(event: &SinkEvent) -> i64 {
    match event.values()["id"] {
        Value::Int64(id) => id,
        ref other => panic!("a row id, not {other:?}"),
    }
}

/// The next call of a sink's code, which must be for row `id`.
fn call_for(calls: &Receiver<Given>, id: i64, why: &str) -> Given {
    let call = calls.recv().expect("the sink's code is connected");
    assert_eq!(id_of(&call.0), id, "{why}");
    call
}

fn sink(name: &str) -> JobName {
    JobName::Sink { sink: name.into() }
}

fn schedule(name: &str) -> JobName {
    JobName::Schedule {
        schedule: name.into(),
    }
}

fn job(db: &Database, name: &JobName) -> MaintenanceJob {
    let jobs = db
        .maintenance_jobs()
        .expect("a handle that sees everything");
    let found = jobs.iter().find(|job| job.job == *name).cloned();
    found.unwrap_or_else(|| panic!("{name:?} is among {:?}", *jobs))
}

fn waits_for(db: &Database, name: &JobName) -> Vec<WaitsFor> {
    match job(db, name).state {
        JobState::Waits(what) => what,
        other => panic!("{name:?} waits, and is not {other:?}"),
    }
}

/// The row of `SHOW SINKS` or `SHOW SCHEDULES` for `name`.
fn shown_as(db: &Database, kind: &str, name: &str) -> Shown {
    let rows = shown(db, &format!("SHOW {kind}"));
    let row = rows.into_iter().find(|row| row["name"] == text(name));
    row.unwrap_or_else(|| panic!("SHOW {kind} lists {name}"))
}

fn failures(db: &Database, kind: &str, name: &str) -> i64 {
    whole(&shown_as(db, kind, name), "failures_in_a_row")
}

/// Asserts that `SHOW MAINTENANCE_JOBS` prints the jobs that `maintenance_jobs` returns.
fn assert_printed(db: &Database) {
    let jobs = db.maintenance_jobs().unwrap();
    let printed = shown(db, "SHOW MAINTENANCE_JOBS");
    assert_eq!(printed.len(), jobs.len(), "one row for each job");
    for (job, row) in jobs.iter().zip(&printed) {
        let state = match &job.state {
            JobState::MoreToDo => "more_to_do",
            JobState::Done => "done",
            JobState::Waits(_) => "waits",
            JobState::Failed(_) => "failed",
            other => panic!("a state no page names: {other:?}"),
        };
        assert_eq!(word(row, "state"), state, "{job:?}");
        let name = match &job.job {
            JobName::Sink { sink } => Some(format!("sink {sink}")),
            JobName::Schedule { schedule } => Some(format!("schedule {schedule}")),
            JobName::ExpiredRows { table } => Some(format!("expired rows {table}")),
            _ => None,
        };
        if let Some(name) = name {
            assert_eq!(word(row, "job"), name, "{job:?}");
        }
        let waits = matches!(job.state, JobState::Waits(_));
        assert_eq!(row["waits_for"] != Value::Null, waits, "{job:?}: {row:?}");
        let failure = job.last_failure.as_deref().map_or(Value::Null, text);
        assert_eq!(row["last_failure"], failure, "{job:?}");
        let counts = (whole(row, "overtaken"), whole(row, "finished"));
        assert_eq!(counts, (job.overtaken.into(), job.finished as i64));
    }
}

/// A storage door that, once armed, stops the next background job at its first call of the kind
/// asked for: `reached` hears of it, and it goes on when `go` is told. `syncs` has the thread of
/// each sync.
struct StoppedSave {
    armed: Arc<AtomicBool>,
    reached: Receiver<()>,
    go: Sender<()>,
    syncs: Arc<Mutex<Vec<std::thread::ThreadId>>>,
    peak: Arc<AtomicU64>,
}

fn stopping_a_save() -> (StoppedSave, DatabaseOpenOptions) {
    stopping(|call| matches!(call, support::Call::Write(..) | support::Call::Sync))
}

fn stopping(at: fn(&support::Call<'_>) -> bool) -> (StoppedSave, DatabaseOpenOptions) {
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

// ---- code that is called, and its answers ----

#[cfg(target_os = "linux")]
#[test]
fn a_job_never_has_two_steps_at_once() {
    let (save, options) = stopping_a_save();
    let (_, db) = working("one-step-at-once", options);
    feed(&db, &["asked"]);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    run(&db, "CREATE EVENT TYPE put_aside WHEN INSERT ON aside");
    run(&db, "CREATE SINK other");
    run(&db, "CREATE ROUTE to_other EVENT put_aside TO other");
    let (calls, other) = (asking(&db, "asked"), asking(&db, "other"));
    insert_row(&db, "aside", 1);
    let (_, wake) = call_for(&other, 1, "the only row of aside");
    finish(&db);

    save.armed.store(true, SeqCst);
    insert_row(&db, "fed", 1);
    save.reached.recv().unwrap(); // the step that hands out row 1 is at its save
    wake.success();
    all_others_wait(); // the worker has looked at every job since
    save.go.send(()).unwrap();
    finish(&db);
    let given: Vec<_> = calls.try_iter().map(|call| id_of(&call.0)).collect();
    assert_eq!(
        given,
        [1],
        "a second step of the sink, begun while its first is at its save, gives the event again"
    );
}

/// While the code of a sink or of a schedule is in, other threads write, declare, purge and ask
/// how the jobs stand. If the code held a lock or the turn to save, this test would not end.
#[test]
fn code_is_called_with_nothing_held() {
    let (now, mut options) = still_clock();
    let (told, inside) = channel();
    let (go_schedule, schedule_goes) = channel::<()>();
    let (tell, schedule_goes) = (told.clone(), Mutex::new(schedule_goes));
    options.schedule("tidy", move |save| {
        save.execute("INSERT INTO tidied VALUES (1)", &params! {})?;
        tell.send(None).ok();
        schedule_goes.lock().unwrap().recv().ok();
        Ok(())
    });
    let (_, db) = working("nothing-held", options);
    feed(&db, &["asked"]);
    run(&db, "CREATE TABLE tidied (id INT PRIMARY KEY)");
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    run(
        &db,
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
    );
    let (go_sink, sink_goes) = channel::<()>();
    let sink_goes = Mutex::new(sink_goes);
    let code = db.connect_sink("asked", None, move |_, event, response| {
        told.send(Some(event.event_id)).ok();
        sink_goes.lock().unwrap().recv().ok();
        response.success();
    });
    drop(code.unwrap());

    insert_row(&db, "fed", 1);
    let event_id = inside.recv().unwrap().expect("the sink's code is in");
    insert_row(&db, "aside", 1);
    run(&db, "CREATE SINK more");
    drop(asking(&db, "more"));
    run(&db, "DROP SINK more");
    run(&db, "PURGE FROM aside");
    assert_eq!(
        waits_for(&db, &sink("asked")),
        [WaitsFor::Response { event_id }],
        "no step of the sink is under way while its code is in"
    );
    drop(go_sink);
    finish(&db);
    assert_eq!(job(&db, &sink("asked")).finished, 1, "its answer counted");

    now.fetch_add(10, SeqCst);
    insert_row(&db, "aside", 2); // a change, at which the worker reads the clock
    assert_eq!(inside.recv().unwrap(), None, "the schedule's code is in");
    insert_row(&db, "aside", 3);
    assert_eq!(
        waits_for(&db, &schedule("tidy")),
        [WaitsFor::EndOfCode],
        "no step of the schedule is under way while its code is in"
    );
    assert!(
        ids(&db, "SELECT id FROM tidied").is_empty(),
        "what the code wrote is saved only when it has returned"
    );
    drop(go_schedule);
    finish(&db);
    assert_eq!(ids(&db, "SELECT id FROM tidied"), [1]);
    assert_eq!(
        ids(&db, "SELECT id FROM aside ORDER BY id"),
        [2, 3],
        "the writes made while the code was in stay"
    );
}

/// Code that never answers holds up its own sink alone, until the event is skipped, the sink is
/// sent elsewhere, new code is connected, or the sink is dropped and made again. What the old
/// call answers after that does nothing.
#[test]
fn code_that_hangs_holds_up_nothing_else() {
    for (way, next) in [
        ("skip", 2),
        ("seek", 2),
        ("seek-in-sql", 2),
        ("new-code", 1),
        ("drop", 3),
    ] {
        let (_, db) = working(&format!("hangs-{way}"), DatabaseOpenOptions::default());
        feed(&db, &["other", "stuck"]);
        let other = answering(&db, "other");
        let ((hang, hangs), (told, mut calls)) = (channel::<()>(), channel());
        let (hangs, first) = (Mutex::new(hangs), AtomicBool::new(true));
        let code = db.connect_sink("stuck", None, move |_, event, response| {
            told.send((event, response)).ok();
            if first.swap(false, SeqCst) {
                hangs.lock().unwrap().recv().ok();
            }
        });
        drop(code.unwrap());
        insert_row(&db, "fed", 1);
        insert_row(&db, "fed", 2);
        let (event, late) = call_for(&calls, 1, "the oldest event comes first");
        for id in [1, 2] {
            let given = id_of(&other.recv().unwrap());
            assert_eq!(given, id, "{way}: the other sink goes on");
        }

        match way {
            "skip" => {
                let id = event.event_id;
                run(&db, &format!("ALTER SINK stuck SKIP EVENT '{id}'"));
            }
            "seek" => {
                let second = insert_events(&db)[1];
                db.seek_sink("stuck", Some(second)).unwrap();
            }
            "seek-in-sql" => {
                let second = insert_events(&db)[1];
                run(&db, &format!("ALTER SINK stuck SEEK '{second}'"));
            }
            "new-code" => calls = asking(&db, "stuck"),
            _ => {
                run(&db, "DROP ROUTE to_stuck");
                run(&db, "DROP SINK stuck");
                run(&db, "CREATE SINK stuck");
                run(&db, "CREATE ROUTE to_stuck EVENT added TO stuck");
                calls = asking(&db, "stuck");
            }
        }
        insert_row(&db, "fed", 3);
        let (event, response) = call_for(&calls, next, way);
        late.success();
        drop(hang);
        finish(&db);
        let event_id = event.event_id;
        assert_eq!(
            waits_for(&db, &sink("stuck")),
            [WaitsFor::Response { event_id }],
            "{way}: the answer of the call that was given up does nothing"
        );
        response.success();
        finish(&db);
        let after: Vec<_> = calls.try_iter().map(|call| id_of(&call.0)).collect();
        let expected: Vec<_> = (next + 1..=3).take(1).collect();
        assert_eq!(after, expected, "{way}: only the call that was out counted");
    }
}

#[test]
fn an_answer_counts_once() {
    let (folder, db) = held("answer-counts-once", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    let calls = asking(&db, "asked");
    for id in 1..=3 {
        insert_row(&db, "fed", id);
    }
    finish(&db);
    let (_, response) = call_for(&calls, 1, "the oldest event comes first");
    assert!(
        calls.try_recv().is_err(),
        "one event of a sink is out at a time"
    );

    // The answer finds no room to be saved: a transaction holds every free page under the limit.
    let reader = no_room_on_disk(&db, &folder);
    response.success();
    finish(&db);
    let waits = waits_for(&db, &sink("asked"));
    assert!(waits.contains(&WaitsFor::DiskLimit), "{waits:?}");
    assert_eq!(
        failures(&db, "SINKS", "asked"),
        0,
        "no room is no failure of the code"
    );
    assert!(calls.try_recv().is_err(), "the code is not asked again");
    db.set_disk_limit(DiskLimit::Unlimited).unwrap();
    drop(reader);
    finish(&db);
    let (_, response) = call_for(&calls, 2, "the answer for row 1 was kept, and counts now");
    response.success();
    finish(&db);
    let (_, last) = call_for(&calls, 3, "one answer moves the sink on by one event");
    drop(last);
    assert_eq!(job(&db, &sink("asked")).finished, 2);
}

/// Between a sink's two events stand 12 MiB of others, more than the 8 MiB the cache holds. The
/// answer for the first reads them to find the second; the answer for the second does not.
#[test]
fn the_events_between_two_deliveries_are_read_once() {
    let (storage, bytes) = counting_bytes_read();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    let (_, db) = held("events-between-deliveries", options);
    feed(&db, &["asked"]);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    let calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    let long_name = named(&db, agent(&"x".repeat(96 << 10)));
    for id in 1..=128 {
        run(&long_name, &format!("INSERT INTO aside VALUES ({id})"));
    }
    insert_row(&db, "fed", 2);
    finish(&db);
    let [first, second] = [1, 2].map(|id| {
        let (_, response) = call_for(&calls, id, "the events come in order");
        bytes.store(0, SeqCst);
        response.success();
        finish(&db);
        bytes.load(SeqCst)
    });
    assert!(
        first >= 4 << 20 && second < 1 << 20,
        "the first answer reads {first} bytes, the second {second}"
    );
}

/// An answer waits to be saved behind a write and a seek that sends the sink to the same event
/// once more. The seek is saved first, so the answer is one to a call that was given up.
#[cfg(target_os = "linux")]
#[test]
fn a_seek_saved_before_an_answer_makes_it_void() {
    let (save, options) = stopping_a_save();
    let (_, db) = working("seek-before-answer", options);
    feed(&db, &["asked"]);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    let calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    insert_row(&db, "fed", 2);
    let (event, response) = call_for(&calls, 1, "the oldest event comes first");
    finish(&db);
    std::thread::scope(|scope| {
        save.armed.store(true, SeqCst);
        scope.spawn(|| insert_row(&db, "aside", 1));
        save.reached.recv().unwrap(); // this write has the turn to save
        scope.spawn(|| db.seek_sink("asked", Some(event.event_id)).unwrap());
        all_others_wait(); // the seek stands in line
        response.success();
        all_others_wait(); // and the answer behind it
        save.go.send(()).unwrap();
    });
    finish(&db);
    call_for(&calls, 1, "the sink was sent to this event again");
    assert_eq!(job(&db, &sink("asked")).finished, 0);
}

/// The sink drops its oldest event for want of room while its code has that event.
#[test]
fn an_event_dropped_while_its_code_is_out_brings_no_second_call() {
    let (_, db) = held("dropped-while-out", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    insert_row(&db, "fed", 1);
    hold_one_event(&db, "asked", "drop-oldest");
    let calls = asking(&db, "asked");
    finish(&db);
    let (_, response) = call_for(&calls, 1, "the only event");
    for id in 2..=4 {
        insert_row(&db, "fed", id);
        finish(&db);
        assert!(
            calls.try_recv().is_err(),
            "the code still has row 1 when row {id} drops the event before it"
        );
    }
    let lost = db.sink_metrics("asked").unwrap().missed_deliveries;
    assert_eq!(lost, 3, "there is room for the newest event alone");
    response.success();
    finish(&db);
    let (_, last) = call_for(&calls, 4, "the answer for a dropped event moves nothing");
    last.success();
    finish(&db);
    assert!(calls.try_recv().is_err(), "every event is done with");
}

/// Two routes bring each row to one sink, and one of them is skipped while the code has the
/// other.
#[test]
fn skipping_another_route_leaves_the_call_that_is_out() {
    let (_, db) = held("skip-other-route", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    run(&db, "CREATE ROUTE also_asked EVENT added TO asked");
    let calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    insert_row(&db, "fed", 2);
    finish(&db);
    let (event, response) = call_for(&calls, 1, "the oldest event comes first");
    let routes = ["to_asked", "also_asked"];
    let other = routes.into_iter().find(|route| *route != event.route);
    let (id, other) = (event.event_id, other.unwrap());
    run(
        &db,
        &format!("ALTER SINK asked SKIP EVENT '{id}' ROUTE {other}"),
    );
    finish(&db);
    assert!(calls.try_recv().is_err(), "route {other} was not out");
    response.success();
    finish(&db);
    call_for(&calls, 2, "the answer counts, and row 1 has no route left");
}

/// What moves a sink is refused inside its code: it would give up the very call that asks for it.
#[test]
fn a_sinks_code_cannot_move_its_own_sink() {
    let (_, db) = held("moves-itself", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    let (told, events) = channel();
    let first = AtomicBool::new(true);
    let code = db.connect_sink("asked", None, move |db, event, response| {
        let mut answers = Vec::new();
        if first.swap(false, SeqCst) {
            db.execute("ALTER SINK asked RESUME", &params! {}).unwrap();
            answers.push(("seek".to_owned(), db.seek_sink("asked", None).err()));
            for sql in [
                &format!("ALTER SINK asked SKIP EVENT '{}'", event.event_id),
                "ALTER SINK asked SEEK OLDEST",
                "REGENERATE STORE_ID",
            ] {
                answers.push((sql.to_owned(), db.execute(sql, &params! {}).err()));
            }
        }
        told.send((id_of(&event), answers)).ok();
        response.success();
    });
    drop(code.unwrap());
    insert_row(&db, "fed", 1);
    finish(&db);
    let (_, answers) = events.try_recv().expect("the code is called");
    for (asked, answer) in answers {
        assert!(
            matches!(answer, Some(Error::StatementInSink { .. })),
            "{asked}: {answer:?}"
        );
    }
    assert!(events.try_recv().is_err(), "the event comes once");
}

/// The list names every table and quotes what other code said: `SHOW MAINTENANCE_JOBS` and
/// `maintenance_jobs` are for a handle that sees everything.
#[test]
fn a_named_persons_handle_sees_no_jobs() {
    let (_, db) = held("no-jobs-for-ann", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    let (told, answers) = channel();
    let code = db.connect_sink("asked", Some(human("ann")), move |db, _, response| {
        let printed = db.execute("SHOW MAINTENANCE_JOBS", &params! {}).err();
        told.send([printed, db.maintenance_jobs().err()]).ok();
        response.success();
    });
    drop(code.unwrap());
    insert_row(&db, "fed", 1);
    finish(&db);
    for answer in answers.try_recv().expect("the code is called") {
        assert!(
            matches!(answer, Some(Error::AdminRequired { .. })),
            "{answer:?}"
        );
    }
}

/// Code that has a last word for the store when it is let go of.
struct WritesAtTheEnd(Database, i64);

impl Drop for WritesAtTheEnd {
    fn drop(&mut self) {
        insert_row(&self.0, "ended", self.1);
    }
}

/// Code that is refused, replaced or disconnected may write to the store as it goes.
#[test]
fn code_that_is_let_go_of_may_write() {
    let (_, db) = working("writes-at-the-end", DatabaseOpenOptions::default());
    run(&db, "CREATE TABLE ended (id INT PRIMARY KEY)");
    feed(&db, &["asked"]);
    let connect = |sink: &str, id| {
        let last_word = WritesAtTheEnd(db.clone(), id);
        db.connect_sink(sink, None, move |_, _, response| {
            let _ = &last_word;
            response.success();
        })
    };
    assert!(connect("nowhere", 1).is_err(), "no sink has that name");
    drop(connect("asked", 2).unwrap());
    connect("asked", 3).unwrap().disconnect();
    finish(&db);
    assert_eq!(ids(&db, "SELECT id FROM ended ORDER BY id"), [1, 2, 3]);
}

/// A sink and a schedule that are suspended at the third failure in a row, over reopens: each
/// step is an open of its own, in which each code runs at most once with the word given for it.
#[test]
fn only_what_the_code_reports_counts() {
    let folder = folder("reported-failures");
    let (now, options) = still_clock();
    let words = Arc::new(Mutex::new(("", "")));
    let (told, given) = channel();
    let open = || {
        let mut options = options.clone();
        let schedule_words = words.clone();
        options.schedule("tidy", move |save| {
            save.execute("UPDATE runs SET n = n + 1", &params! {})?;
            let word = schedule_words.lock().unwrap().1;
            match word {
                "success" => Ok(()),
                "failure" => Err(Error::Raised {
                    message: "nothing to tidy with".into(),
                }),
                _ => panic!("tidy went wrong"),
            }
        });
        options.hold_background_work();
        let db = Database::open_with_options(&folder, options).unwrap();
        let (words, told) = (words.clone(), told.clone());
        if !shown(&db, "SHOW SINKS").is_empty() {
            let code = db.connect_sink("asked", None, move |_, event, response| {
                told.send(id_of(&event)).ok();
                let word = words.lock().unwrap().0;
                match word {
                    "success" => response.success(),
                    "skip" => response.skip("nothing to do"),
                    "failure" => response.failure(SinkError::Transient("model is down".into())),
                    "dropped" => drop(response),
                    _ => panic!("asked went wrong"),
                }
            });
            drop(code.unwrap());
        }
        db
    };
    let db = open();
    db.run_all(&[
        "SET MAINTENANCE_POLL_INTERVAL 10 SECONDS",
        "CREATE TABLE fed (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE added WHEN INSERT ON fed",
        "CREATE SINK asked SUSPEND_AFTER_FAILURES 3",
        "CREATE ROUTE to_asked EVENT added TO asked",
        "CREATE TABLE runs (id INT PRIMARY KEY, n INT)",
        "INSERT INTO runs VALUES (1, 0)",
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy SUSPEND_AFTER_FAILURES 3",
        "CREATE SINK pager",
        "CREATE EVENT TYPE asked_stopped WHEN SINK asked SUSPENDED",
        "CREATE EVENT TYPE tidy_stopped WHEN SCHEDULE tidy SUSPENDED",
        "CREATE ROUTE asked_to_pager EVENT asked_stopped TO pager",
        "CREATE ROUTE tidy_to_pager EVENT tidy_stopped TO pager",
    ]);
    close(db);

    // What the sink's code says, the row it is given and its failures in a row after; what the
    // schedule's code does and its failures in a row after.
    let mut settled = true;
    for (word, row, sink_failures, run_ends, schedule_failures) in [
        ("failure", 1, 1, "failure", 1),
        ("skip", 1, 1, "success", 0),
        ("success", 2, 0, "failure", 1),
        ("failure", 3, 1, "failure", 2),
        ("dropped", 3, 2, "panic", 3),
        ("panic", 3, 3, "not called", 3),
    ] {
        *words.lock().unwrap() = (word, run_ends);
        now.fetch_add(10, SeqCst);
        let db = open();
        if settled {
            insert_row(&db, "fed", row);
        }
        settled = matches!(word, "success" | "skip");
        finish(&db);
        let step = format!("the sink's code: {word}; the schedule's: {run_ends}");
        let calls: Vec<_> = given.try_iter().collect();
        assert_eq!(calls, [row], "{step}: one call, for the event it is at");
        let counted = (
            failures(&db, "SINKS", "asked"),
            failures(&db, "SCHEDULES", "tidy"),
        );
        let expected = (sink_failures, schedule_failures);
        assert_eq!(
            counted, expected,
            "{step}: a success starts anew, a skip leaves the count, a reopen too"
        );
        assert_printed(&db);
        close(db);
    }

    let db = open();
    let pager = answering(&db, "pager");
    now.fetch_add(100, SeqCst);
    finish(&db);
    for (kind, name, job) in [
        ("SINKS", "asked", sink("asked")),
        ("SCHEDULES", "tidy", schedule("tidy")),
    ] {
        assert_eq!(word(&shown_as(&db, kind, name), "state"), "suspended");
        assert_eq!(waits_for(&db, &job), [WaitsFor::Resume]);
    }
    assert!(given.try_recv().is_err(), "a suspended sink is not called");
    assert_eq!(int(&db, "SELECT n FROM runs"), 1, "one run ended well");
    let told: Vec<_> = pager.try_iter().map(|event| event.payload).collect();
    let (failures_in_a_row, asked, tidy) = (3, "asked".to_owned(), "tidy".to_owned());
    assert_eq!(
        told,
        [
            SinkPayload::ScheduleSuspended {
                schedule: tidy,
                failures: failures_in_a_row
            },
            SinkPayload::SinkSuspended {
                sink: asked,
                failures: failures_in_a_row
            },
        ],
        "each suspension is one event, in the order they came"
    );

    *words.lock().unwrap() = ("success", "success");
    run(&db, "ALTER SINK asked RESUME");
    run(&db, "ALTER SCHEDULE tidy RESUME");
    finish(&db);
    let calls: Vec<_> = given.try_iter().collect();
    assert_eq!(calls, [3], "the sink goes on with the event it stopped at");
    assert_eq!(
        int(&db, "SELECT n FROM runs"),
        2,
        "'skip' makes one run for all that were missed"
    );
    assert_eq!(failures(&db, "SINKS", "asked"), 0);
    assert_eq!(failures(&db, "SCHEDULES", "tidy"), 0);
}

/// What a call says can quote a row it read before a PURGE. It counts, and its text is kept
/// nowhere.
#[test]
fn what_a_call_says_after_a_purge_is_not_kept() {
    let (_, db) = working("said-after-a-purge", DatabaseOpenOptions::default());
    feed(&db, &["failing", "skipping"]);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    insert_row(&db, "aside", 1);
    let (failing, skipping) = (asking(&db, "failing"), asking(&db, "skipping"));
    insert_row(&db, "fed", 1);
    let (_, fails) = call_for(&failing, 1, "the only event");
    let (_, skips) = call_for(&skipping, 1, "the only event");
    run(&db, "PURGE FROM aside");
    let words = "blue heron";
    fails.failure(SinkError::Transient(words.into()));
    skips.skip(words);
    finish(&db);
    assert_eq!(failures(&db, "SINKS", "failing"), 1);
    assert_eq!(whole(&shown_as(&db, "SINKS", "skipping"), "skipped"), 1);
    for list in ["SHOW SINKS", "SHOW MAINTENANCE_JOBS"] {
        let shown = format!("{:?}", shown(&db, list));
        assert!(!shown.contains(words), "{list}: {shown}");
    }
}

/// A sink is dropped while a run of its job reads the row for its function.
#[cfg(target_os = "linux")]
#[test]
fn a_dropped_sink_leaves_the_list_when_its_run_ends() {
    let (folder, db) = held("dropped-in-a-run", DatabaseOpenOptions::default());
    db.run_all(&[
        "CREATE TABLE fed (id INT PRIMARY KEY, secret TEXT NOT IN EVENTS)",
        "CREATE TABLE copied (id INT PRIMARY KEY, secret TEXT)",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($fed.id, $fed.secret)'",
        "CREATE EVENT TYPE added WHEN INSERT ON fed",
        "CREATE SINK copying FUNCTION copy",
        "CREATE ROUTE to_copying EVENT added TO copying",
        "INSERT INTO fed VALUES (1, 'not in the event')",
        "CREATE TABLE more (id INT PRIMARY KEY, body TEXT)",
    ]);
    fill_table(&db, "more"); // the open reads other pages than the row's
    close(db);

    let ((told, inside), (go, goes)) = (channel(), channel::<()>());
    let (first, goes) = (AtomicBool::new(true), Mutex::new(goes));
    let test = std::thread::current().id();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage(move |call| {
        let job = std::thread::current().id() != test;
        if job && matches!(call, support::Call::Read(..)) && first.swap(false, SeqCst) {
            told.send(()).ok();
            goes.lock().unwrap().recv().ok();
        }
    }));
    let db = Database::open_with_options(&folder, options).unwrap();
    inside.recv().unwrap();
    assert_eq!(job(&db, &sink("copying")).finished, 0);
    run(&db, "DROP ROUTE to_copying");
    run(&db, "DROP SINK copying");
    all_others_wait(); // the worker has seen that the sink is gone
    go.send(()).unwrap();
    finish(&db);
    let jobs = db.maintenance_jobs().unwrap();
    assert!(
        jobs.iter().all(|stands| stands.job != sink("copying")),
        "no sink is there: {jobs:?}"
    );
}

/// A run whose save another write came before leaves nothing, and is made again with what that
/// write saved: both changed one row, the write changed the row the code guarded, or both
/// inserted one key. That a trigger is still to insert the parent of the run's row changes nothing.
#[test]
fn a_schedules_run_that_another_write_overtook_is_made_again() {
    let (now, mut options) = still_clock();
    let (told, inside) = channel();
    let (go, goes) = channel::<()>();
    let goes = Mutex::new(goes);
    options.schedule("total", move |save| {
        let read = save.execute("SELECT n FROM source WHERE id = 1", &params! {})?;
        let n = read.rows()[0][0].clone();
        save.guard_row_conditions("source", "id", &Value::Int64(1), &[("n".into(), n.clone())])?;
        save.execute("UPDATE copy SET n = $n", &params! {"n" => n})?;
        save.execute("UPDATE counter SET n = n + 1", &params! {})?;
        for insert in ["child VALUES (1, 5)", "taken VALUES (9)"] {
            let insert = format!("INSERT INTO {insert} ON CONFLICT (id) DO NOTHING");
            save.execute(&insert, &params! {})?;
        }
        told.send(()).ok();
        goes.lock().unwrap().recv().ok();
        save.execute("SELECT id FROM aside", &params! {})?;
        Ok(())
    });
    options.trigger("adopt", |save, _| {
        let parent = "INSERT INTO parent VALUES (5) ON CONFLICT (id) DO NOTHING";
        save.execute(parent, &params! {}).map(drop)
    });
    let (_, db) = working("overtaken-run", options);
    for table in ["source", "copy", "counter"] {
        run(
            &db,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, n INT)"),
        );
        run(&db, &format!("INSERT INTO {table} VALUES (1, 0)"));
    }
    db.run_all(&[
        "CREATE TABLE aside (id INT PRIMARY KEY)",
        "INSERT INTO aside VALUES (1)",
        "CREATE TABLE taken (id INT PRIMARY KEY)",
        "CREATE TABLE parent (id INT PRIMARY KEY)",
        "CREATE TABLE child (id INT PRIMARY KEY, parent INT REFERENCES parent(id))",
        "CREATE TRIGGER adopt ON child WHEN INSERT",
        "CREATE SCHEDULE total EVERY '10 seconds' EXECUTE CALLBACK total",
    ]);
    now.fetch_add(10, SeqCst);
    run(&db, "CREATE TABLE woken (id INT PRIMARY KEY)"); // a change: the worker reads the clock
    inside.recv().unwrap();
    // A write to a row that the run changes too, one to the row it only guards, and one that
    // inserts a key the run inserts.
    for (overtaken, write) in [
        (1, "UPDATE counter SET n = 100"),
        (2, "UPDATE source SET n = 7"),
        (3, "INSERT INTO taken VALUES (9)"),
    ] {
        run(&db, write);
        go.send(()).unwrap();
        inside.recv().unwrap(); // the code runs again
        let stands = job(&db, &schedule("total"));
        assert_eq!(stands.overtaken, overtaken, "after {write}");
        assert_eq!(failures(&db, "SCHEDULES", "total"), 0, "after {write}");
    }
    run(&db, "PURGE FROM aside WHERE id = 1"); // the run's next read is refused
    drop(go);
    finish(&db);
    assert_eq!(
        failures(&db, "SCHEDULES", "total"),
        0,
        "a PURGE overtakes a run, which is made again"
    );
    assert_eq!(
        int(&db, "SELECT n FROM counter"),
        101,
        "the run counted once, on what the other write saved"
    );
    assert_eq!(
        int(&db, "SELECT n FROM copy"),
        7,
        "and copied what it guarded"
    );
    assert_eq!(ids(&db, "SELECT id FROM child"), [1]);
    assert_eq!(job(&db, &schedule("total")).overtaken, 0);
}

#[test]
fn a_run_that_fails_does_not_count_for_the_schedule_declared_in_its_place() {
    let (now, mut options) = still_clock();
    let ((told, inside), (go, goes)) = (channel(), channel::<()>());
    let goes = Mutex::new(goes);
    options.schedule("report", move |_| {
        told.send(()).ok();
        goes.lock().unwrap().recv().ok();
        Err(contextdb::Error::Raised {
            message: "no printer".into(),
        })
    });
    let (_, db) = working("declared-in-its-place", options);
    let declare = "CREATE SCHEDULE report EVERY '10 seconds' EXECUTE CALLBACK report";
    run(&db, declare);
    now.fetch_add(10, SeqCst);
    run(&db, "CREATE TABLE woken (id INT PRIMARY KEY)"); // a change: the worker reads the clock
    inside.recv().unwrap();
    run(&db, "DROP SCHEDULE report");
    run(&db, declare);
    go.send(()).unwrap();
    finish(&db);
    assert_eq!(failures(&db, "SCHEDULES", "report"), 0);
}

/// A run's row refers to a row that another write deletes meanwhile: the run is made again. The
/// second run writes that reference with nothing to refer to, and that is its own failure,
/// whatever else is written meanwhile.
#[test]
fn a_run_that_breaks_a_reference_by_itself_has_failed() {
    let (now, mut options) = still_clock();
    let ((told, inside), (go, goes)) = (channel(), channel::<()>());
    let goes = Mutex::new(goes);
    options.schedule("adopt", move |save| {
        save.execute("INSERT INTO child VALUES (1, 5)", &params! {})?;
        told.send(()).ok();
        goes.lock().unwrap().recv().ok();
        Ok(())
    });
    let (_, db) = working("own-reference", options);
    db.run_all(&[
        "CREATE TABLE parent (id INT PRIMARY KEY)",
        "INSERT INTO parent VALUES (5)",
        "CREATE TABLE child (id INT PRIMARY KEY, parent INT REFERENCES parent(id))",
        "CREATE SCHEDULE adopt EVERY '10 seconds' EXECUTE CALLBACK adopt SUSPEND_AFTER_FAILURES 1",
    ]);
    now.fetch_add(10, SeqCst);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)"); // a change: the worker reads the clock
    inside.recv().unwrap();
    run(&db, "DELETE FROM parent");
    go.send(()).unwrap();
    inside.recv().unwrap(); // the code runs again
    assert_eq!(job(&db, &schedule("adopt")).overtaken, 1);
    assert_eq!(
        failures(&db, "SCHEDULES", "adopt"),
        0,
        "the other write broke it"
    );
    insert_row(&db, "aside", 1);
    drop(go);
    finish(&db);
    assert_eq!(inside.try_iter().count(), 0, "a failed run waits its turn");
    assert_eq!(failures(&db, "SCHEDULES", "adopt"), 1);
    assert_eq!(waits_for(&db, &schedule("adopt")), [WaitsFor::Resume]);
}

/// A clock set back by an hour holds up a schedule for one poll interval and one of its own.
#[test]
fn a_clock_set_back_does_not_stop_schedules() {
    let (now, mut options) = still_clock();
    now.store(10_000, SeqCst);
    options.schedule("tidy", |_| Ok(()));
    let (_, db) = held("clock-back", options);
    run(&db, "SET MAINTENANCE_POLL_INTERVAL 1 SECONDS");
    run(&db, "CREATE SCHEDULE tick EVERY '10 seconds'");
    run(
        &db,
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
    );
    let runs = || ["tick", "tidy"].map(|name| job(&db, &schedule(name)).finished);
    now.fetch_add(10, SeqCst);
    finish(&db);
    assert_eq!(runs(), [1, 1]);
    now.fetch_sub(3_600, SeqCst);
    finish(&db);
    for seconds in [1, 10] {
        assert_eq!(runs(), [1, 1], "no interval has passed");
        now.fetch_add(seconds, SeqCst);
        finish(&db);
    }
    assert_eq!(runs(), [2, 2], "11 seconds after the clock was set back");
}

/// Code that reads a row, works on it and then saves under a guard reads the row again when it
/// changed meanwhile, and that is no failure.
#[test]
fn a_sinks_code_reads_again_a_row_that_changed_while_it_worked() {
    let (_, db) = working("row-changed-meanwhile", DatabaseOpenOptions::default());
    db.run_all(&[
        "CREATE TABLE turns (id TEXT PRIMARY KEY, text TEXT NOT NULL)",
        "CREATE TABLE lengths (turn_id TEXT PRIMARY KEY REFERENCES turns(id), n INT)",
        "CREATE EVENT TYPE turn_saved WHEN INSERT ON turns",
        "CREATE SINK embed SUSPEND_AFTER_FAILURES 1",
        "CREATE ROUTE to_embed EVENT turn_saved TO embed",
    ]);
    let ((told, inside), (go, goes)) = (channel(), channel::<()>());
    let goes = Mutex::new(goes);
    let measure = move |db: &Database, id: &Value| -> contextdb::Result<bool> {
        loop {
            let id = params! {"id" => id.clone()};
            let read = db.execute("SELECT text FROM turns WHERE id = $id", &id)?;
            let Value::Text(text) = read.rows()[0][0].clone() else {
                panic!("a turn has a text")
            };
            if text == "OK" {
                return Ok(false);
            }
            told.send(text.clone()).ok();
            goes.lock().unwrap().recv().ok();
            let tx = db.transaction()?;
            let read = [("text".to_owned(), Value::Text(text.clone()))];
            if !tx.guard_row_conditions("turns", "id", &id["id"], &read)? {
                continue;
            }
            let row = params! {"id" => id["id"].clone(), "n" => text.len() as i64};
            tx.execute("INSERT INTO lengths VALUES ($id, $n)", &row)?;
            match tx.commit() {
                Ok(()) => return Ok(true),
                Err(Error::ConditionalUpdateConflict { .. }) => {}
                Err(error) => return Err(error),
            }
        }
    };
    let code = db.connect_sink("embed", None, move |db, event, response| {
        match measure(&db, &event.values()["id"]) {
            Ok(true) => response.success(),
            Ok(false) => response.skip("nothing to embed"),
            Err(error) => response.failure(SinkError::Transient(error.to_string())),
        }
    });
    drop(code.unwrap());
    run(&db, "INSERT INTO turns VALUES ('t-1', 'book a table')");
    assert_eq!(inside.recv().unwrap(), "book a table");
    run(&db, "UPDATE turns SET text = 'four seats' WHERE id = 't-1'");
    drop(go);
    assert_eq!(inside.recv().unwrap(), "four seats", "it reads again");
    run(&db, "INSERT INTO turns VALUES ('t-2', 'OK')");
    finish(&db);
    assert_eq!(
        rows(&db, "SELECT turn_id, n FROM lengths"),
        [[text("t-1"), Value::Int64("four seats".len() as i64)]],
        "what was saved is of the text that is there"
    );
    let shown = sink_row(&db, "embed");
    assert_eq!(whole(&shown, "failures_in_a_row"), 0);
    assert_eq!(whole(&shown, "skipped"), 1);
    assert_eq!(word(&shown, "last_skip_reason"), "nothing to embed");
}

// ---- what wakes a job, and what stands in its way ----

/// No time passes for the worker, and the test only waits for what each change has to bring: a
/// wake that is lost leaves it waiting.
#[test]
fn no_wake_is_lost() {
    let (_, options) = still_clock();
    let (folder, db) = working("no-wake-lost", options);
    run(&db, NO_POLL);
    feed(&db, &["asked"]);
    let calls = asking(&db, "asked");
    finish(&db);
    insert_row(&db, "fed", 1); // a commit wakes
    let (_, first) = call_for(&calls, 1, "a commit wakes the sink");
    insert_row(&db, "fed", 2);
    finish(&db);
    first.success();
    let (_, second) = call_for(&calls, 2, "an answer wakes the sink");

    run(&db, "CREATE OR REPLACE SINK asked SUSPEND_AFTER_FAILURES 1");
    second.failure(SinkError::Transient("down".into()));
    finish(&db);
    assert_eq!(waits_for(&db, &sink("asked")), [WaitsFor::Resume]);
    run(&db, "ALTER SINK asked RESUME");
    let (_, second) = call_for(&calls, 2, "RESUME wakes the sink");
    insert_row(&db, "fed", 3);

    // A row of `kept` is an event for `full`, which has room for one: the second waits for the
    // first to be done, and code for `full` comes last.
    db.run_all(&[
        "CREATE TABLE kept (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE put WHEN INSERT ON kept",
        "CREATE SINK full",
        "CREATE ROUTE to_full EVENT put TO full",
        "INSERT INTO kept VALUES (1)",
        "CREATE TABLE more (id INT PRIMARY KEY)",
        "CREATE FUNCTION keep AS 'INSERT INTO kept VALUES ($more.id)'",
        "CREATE EVENT TYPE came WHEN INSERT ON more",
        "CREATE SINK keeping FUNCTION keep",
        "CREATE ROUTE to_keeping EVENT came TO keeping",
    ]);
    hold_one_event(&db, "full", "refuse-writes");
    insert_row(&db, "more", 2);
    finish(&db);
    assert_eq!(
        waits_for(&db, &sink("keeping")),
        [WaitsFor::RoomInSink {
            sink: "full".into()
        }]
    );
    let full = answering(&db, "full");
    for id in [1, 2] {
        let given = id_of(&full.recv().unwrap());
        assert_eq!(given, id, "code for a sink and room in a sink wake");
    }
    finish(&db);

    let reader = no_room_on_disk(&db, &folder);
    second.success();
    finish(&db);
    assert!(calls.try_recv().is_err(), "the answer found no room");
    db.set_disk_limit(DiskLimit::Unlimited).unwrap();
    let (_, third) = call_for(&calls, 3, "room on the disk wakes the sink");
    third.success();
    drop(reader);

    // Commits and answers that cross each other in every order there is time for.
    let quick = answering(&db, "asked");
    for id in 10..110 {
        insert_row(&db, "fed", id);
        assert_eq!(id_of(&quick.recv().unwrap()), id);
    }
}

/// Asking for a step wakes every job, even one whose interval has not passed.
/// Connecting a sink wakes the worker without asking for compaction.
#[cfg(target_os = "linux")]
#[test]
fn the_worker_checks_compaction_on_time_after_the_clock_is_set_back() {
    let clock = Arc::new(TwoClocks::default());
    clock.wall.store(100_000, SeqCst);
    let (_, db) = working("compaction-recheck", clock_options(clock.clone()));
    // Start the first window before the writes grow the file. Otherwise a
    // pass can be due at the next check and wait for the sink's reader.
    finish(&db);
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 60 SECONDS");
    feed(&db, &["asked"]);
    insert_row(&db, "fed", 1);
    finish(&db);
    let waiting = || waits_for(&db, &JobName::Compaction);
    assert_eq!(waiting(), [WaitsFor::Interval { ms: 60_000 }]);
    clock.wall.store(130_000, SeqCst);
    clock.elapsed.store(30_000, SeqCst);
    finish(&db);
    assert_eq!(waiting(), [WaitsFor::Interval { ms: 30_000 }]);

    // The last thirty seconds pass with a fifteen-second correction in the middle.
    clock.wall.store(145_000, SeqCst);
    clock.elapsed.store(60_000, SeqCst);
    let calls = asking(&db, "asked");
    let (_, response) = call_for(&calls, 1, "the worker has looked at the jobs");
    all_others_wait();
    assert_eq!(
        waiting(),
        [WaitsFor::Interval { ms: 60_000 }],
        "a new interval began"
    );
    response.success();
    finish(&db);
}

/// The space a DELETE frees is looked at when the interval is over.
#[cfg(target_os = "linux")]
#[test]
fn a_delete_leaves_compaction_waiting_for_its_interval() {
    let clock = Arc::new(TwoClocks::default());
    let (_, db) = working("delete-at-rest", clock_options(clock.clone()));
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 60 SECONDS");
    feed(&db, &["asked"]);
    insert_row(&db, "fed", 1);
    finish(&db);
    clock.elapsed.store(30_000, SeqCst);
    run(&db, "DELETE FROM fed");
    let calls = asking(&db, "asked");
    let (_, response) = call_for(&calls, 1, "the worker has looked at the jobs");
    all_others_wait();
    assert_eq!(
        waits_for(&db, &JobName::Compaction),
        [WaitsFor::Interval { ms: 60_000 }],
        "as the last pass left it"
    );
    response.success();
    finish(&db);
}

/// What a DELETE frees in a store at its disk limit is given back at once.
#[cfg(target_os = "linux")]
#[test]
fn a_delete_in_a_full_store_does_not_wait_for_the_interval() {
    let (folder, db) = working(
        "delete-in-a-full-store",
        clock_options(Arc::<TwoClocks>::default()),
    );
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 60 SECONDS");
    run(
        &db,
        &format!("CREATE TABLE big (id INT PRIMARY KEY, body TEXT) {NO_VERSIONS}"),
    );
    let tx = db.transaction().unwrap();
    for id in 0..200 {
        let row = params! { "id" => id, "body" => letters(id, 6_000) };
        tx.execute("INSERT INTO big VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    run(&db, "VACUUM");
    let full = data_file(&folder);
    db.set_disk_limit(full).unwrap();
    all_others_wait();
    run(&db, "DELETE FROM big WHERE id < 150");
    all_others_wait();
    let left = data_file(&folder);
    assert!(
        left < full / 2,
        "{left} of {full} bytes with a quarter of the rows"
    );
    close(db);
}

/// A step of compaction that found no room inside the file is tried again once a DELETE frees some.
#[cfg(target_os = "linux")]
#[test]
fn a_delete_after_a_refused_compaction_step_does_not_wait_for_the_poll_interval() {
    let options = clock_options(Arc::<TwoClocks>::default());
    let (folder, db) = working("delete-after-a-refused-step", options);
    // The worker rests after each statement, so its steps come at the same places in every run.
    let settled = |sql: &str| {
        run(&db, sql);
        all_others_wait();
    };
    settled("SET MAINTENANCE_POLL_INTERVAL 1 HOURS");
    settled("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    // Sixty rows of nearly a page are measured: the few pages that ten of them free are too few
    // for the step and its own commit.
    for id in 1..=60 {
        let row = params! { "id" => id, "body" => letters(id, 3_500) };
        db.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    all_others_wait();
    settled("VACUUM");
    let limit_with_room = data_file(&folder) + (1 << 20);
    db.set_disk_limit(limit_with_room).unwrap();
    all_others_wait();
    for set in [
        "MIN_INTERVAL 0 SECONDS",
        "STOP_RATIO 0.0001",
        "START_RATIO 0.001",
    ] {
        settled(&format!("SET STORAGE_COMPACTION {set}"));
    }
    settled("DELETE FROM t WHERE id <= 10");
    let hour = WaitsFor::Interval { ms: 3_600_000 };
    assert_eq!(waits_for(&db, &JobName::Compaction), [hour], "refused");
    settled("DELETE FROM t WHERE id <= 20");
    let state = job(&db, &JobName::Compaction).state;
    assert!(matches!(state, JobState::Done), "{state:?}");
    close(db);
}

/// The rows of an answer that a reader keeps on the disk count against the limit too.
#[test]
fn a_store_that_a_kept_answer_fills_is_compacted_before_its_interval_is_over() {
    let (folder, db) = held(
        "filled-by-an-answer",
        clock_options(Arc::<TwoClocks>::default()),
    );
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 60 SECONDS");
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    for id in 0..60 {
        let row = params! { "id" => id, "body" => "x".repeat(500_000) };
        db.execute("INSERT INTO big VALUES ($id, $body)", &row)
            .unwrap();
    }
    finish(&db);
    run(&db, "DELETE FROM big WHERE id < 20");
    let moved = || db.finish_background_work().unwrap().compacted_pages;
    assert_eq!(moved(), Some(0), "there is room");
    let reader = open_reader(&folder, Some(16 << 20));
    let all = "SELECT body FROM big ORDER BY id + 1";
    let mut answer = reader.open_cursor(all, &params! {}).unwrap();
    answer.fetch(None).unwrap();
    db.set_disk_limit(used_bytes(&db)).unwrap();
    assert!(moved() > Some(0));
}

#[test]
fn a_failed_delivery_waits_one_poll_interval_by_elapsed_time() {
    let clock = Arc::new(TwoClocks::default());
    clock.wall.store(100_000, SeqCst);
    let (_, db) = held("delivery-elapsed", clock_options(clock.clone()));
    run(&db, "SET MAINTENANCE_POLL_INTERVAL 10 SECONDS");
    feed(&db, &["asked"]);
    let calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    finish(&db);
    let (_, response) = call_for(&calls, 1, "the only event");
    response.failure(SinkError::Transient("down".into()));
    finish(&db);
    clock.wall.store(109_999, SeqCst);
    clock.elapsed.store(9_999, SeqCst);
    finish(&db);
    assert!(matches!(
        calls.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    clock.wall.store(105_000, SeqCst);
    clock.elapsed.store(10_000, SeqCst);
    finish(&db);
    let (event, response) = calls.try_recv().expect("the poll interval is over");
    assert_eq!(id_of(&event), 1);
    response.success();
    finish(&db);
}

#[test]
fn moving_the_clock_forward_does_not_retry_a_failed_sql_sink_early() {
    let clock = Arc::new(TwoClocks::default());
    clock.wall.store(100_000, SeqCst);
    let (_, db) = held("sql-sink-elapsed", clock_options(clock.clone()));
    db.run_all(&[
        "SET MAINTENANCE_POLL_INTERVAL 10 SECONDS",
        "CREATE TABLE fed (id INT PRIMARY KEY)",
        "CREATE TABLE copied (id INT PRIMARY KEY)",
        "INSERT INTO copied VALUES (1)",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($fed.id)'",
        "CREATE EVENT TYPE added WHEN INSERT ON fed",
        "CREATE SINK copying FUNCTION copy SUSPEND_AFTER_FAILURES 3",
        "CREATE ROUTE to_copy EVENT added TO copying",
        "INSERT INTO fed VALUES (1)",
    ]);
    let attempts = || failures(&db, "SINKS", "copying");
    finish(&db);
    assert_eq!(attempts(), 1, "the key is already in copied");
    clock.wall.store(120_000, SeqCst);
    clock.elapsed.store(9_999, SeqCst);
    finish(&db);
    assert_eq!(attempts(), 1, "one millisecond short");
    clock.elapsed.store(10_000, SeqCst);
    finish(&db);
    assert_eq!(attempts(), 2, "the retry is due");
}

/// The clock stands still after a failure the code reported: a new event leaves the sink to its
/// interval, and each thing a person does about it lets it go on at once.
#[test]
fn a_reported_failure_waits_until_someone_acts() {
    let (_, options) = still_clock();
    let (_, db) = held("someone-acts", options);
    feed(&db, &["asked"]);
    let mut calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    finish(&db);
    let (_, mut response) = call_for(&calls, 1, "the only event");
    for (id, way) in (2..).zip(["code", "resume", "seek", "declare"]) {
        response.failure(SinkError::Transient("down".into()));
        finish(&db);
        insert_row(&db, "fed", id);
        finish(&db);
        assert!(
            calls.try_recv().is_err(),
            "{way}: an event alone wakes nothing"
        );
        match way {
            "code" => calls = asking(&db, "asked"),
            "resume" => drop(run(&db, "ALTER SINK asked RESUME")),
            "seek" => db.seek_sink("asked", None).unwrap(),
            _ => drop(run(
                &db,
                "CREATE OR REPLACE SINK asked SUSPEND_AFTER_FAILURES 9",
            )),
        }
        finish(&db);
        let call = calls.try_recv();
        let (event, next) = call.unwrap_or_else(|_| panic!("{way}: the sink goes on at once"));
        assert_eq!(id_of(&event), 1, "{way}: with the event that failed");
        response = next;
    }

    // The new code comes before the failure is saved.
    response.failure(SinkError::Transient("down".into()));
    let calls = asking(&db, "asked");
    finish(&db);
    let (event, _) = calls.try_recv().expect("new code is called at once");
    assert_eq!(id_of(&event), 1, "with the event that failed");
}

#[test]
fn disconnect_wakes_a_failed_sink_before_its_retry_is_due() {
    let (_, options) = still_clock();
    let (_, db) = held("disconnect-wakes", options);
    feed(&db, &["asked"]);
    let (send, responses) = channel();
    let connection = db
        .connect_sink("asked", None, move |_, _, response| {
            send.send(response).unwrap();
        })
        .unwrap();
    insert_row(&db, "fed", 1);
    db.step_background_work().unwrap();
    responses
        .recv()
        .unwrap()
        .failure(SinkError::Transient("down".into()));
    db.step_background_work().unwrap();
    let failed = || {
        let state = job(&db, &sink("asked")).state;
        assert!(
            matches!(state, JobState::Failed(contextdb::Failure::Reported(_))),
            "{state:?}"
        );
    };
    failed();
    // A general request to take a step leaves a reported failure alone.
    db.step_background_work().unwrap();
    failed();
    connection.disconnect();
    db.step_background_work().unwrap();
    assert_eq!(waits_for(&db, &sink("asked")), [WaitsFor::Code]);
}

/// Opens a transaction that keeps every page freed from now on, at a disk limit that leaves no room
/// for the smallest save. To save the limit makes the file grow once more: one-letter rows use
/// up what that leaves.
fn no_room_on_disk<'a>(db: &'a Database, folder: &std::path::Path) -> Transaction<'a> {
    run(db, "CREATE TABLE small (id INT PRIMARY KEY, body TEXT)");
    let reader = pinned_at_the_limit(db, folder);
    let refused = fill_until_refused(db, "small", 1, 1025);
    assert!(
        matches!(refused, Error::DiskLimitExceeded { .. }),
        "{refused:?}"
    );
    reader
}

/// Gives `sink`, which has one event waiting, room for that one and no other, and says what
/// becomes of the next.
fn hold_one_event(db: &Database, sink: &str, overflow: &str) {
    let one = whole(&sink_row(db, sink), "waiting_bytes");
    assert!(one > 0, "{sink} has an event waiting");
    let bytes = one * 3 / 2;
    run(
        db,
        &format!(
            "CREATE OR REPLACE SINK {sink} MAX_WAITING_BYTES {bytes} \
             OVERFLOW_POLICY '{overflow}'"
        ),
    );
}

/// A hundred sinks wait for an answer and one for code. None of them has a thread, or a view of
/// the store that would keep the pages of deleted rows from being given back.
#[test]
fn a_job_that_waits_holds_only_its_call() {
    let (_, db) = working("a-waiting-job", DatabaseOpenOptions::default());
    let names = hundred();
    let mut sinks: Vec<_> = names.iter().map(String::as_str).collect();
    sinks.push("no_code");
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    feed(&db, &sinks);
    let calls: Vec<_> = names.iter().map(|name| asking(&db, name)).collect();
    insert_row(&db, "fed", 1);
    let out: Vec<_> = calls
        .iter()
        .map(|calls| call_for(calls, 1, "the only event"))
        .collect();
    finish(&db);
    assert_eq!(waits_for(&db, &sink("no_code")), [WaitsFor::Code]);
    #[cfg(target_os = "linux")]
    {
        all_others_wait();
        let threads = std::fs::read_dir("/proc/self/task").unwrap().count();
        assert!(
            threads < names.len(),
            "{threads} threads while {} calls are out whose code has returned",
            names.len()
        );
    }
    run(&db, "DELETE FROM big");
    let answer = shown(&db, "VACUUM").remove(0);
    assert_eq!(answer["waits_for"], Value::Null, "no reader is left");
    assert!(whole(&answer, "given_back_bytes") > 0, "{answer:?}");
    drop(out);
}

/// 400 rows of 3,000 bytes in `table`.
fn fill_table(db: &Database, table: &str) {
    let insert = format!("INSERT INTO {table} VALUES ($id, $body)");
    let tx = db.transaction().unwrap();
    for id in 1..=400 {
        let row = params! {"id" => id, "body" => letters(id, 3000)};
        tx.execute(&insert, &row).unwrap();
    }
    tx.commit().unwrap();
}

/// A sink with no room for one event more stops the jobs that would save it one, and no other:
/// they wait, without a failure, and go on when the sink is done with its event.
#[test]
fn one_job_in_need_stops_no_other() {
    let (now, mut options) = still_clock();
    options.schedule("fill", |save| {
        save.execute("INSERT INTO kept VALUES (100)", &params! {})
            .map(drop)
    });
    options.schedule("tidy", |save| {
        save.execute("INSERT INTO tidied VALUES (1)", &params! {})
            .map(drop)
    });
    let (_, db) = held("one-in-need", options);
    feed(&db, &["free"]);
    db.run_all(&[
        "CREATE TABLE kept (id INT PRIMARY KEY)",
        "CREATE TABLE tidied (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE put WHEN INSERT ON kept",
        "CREATE SINK full",
        "CREATE ROUTE to_full EVENT put TO full",
        "INSERT INTO kept VALUES (1)",
        "CREATE FUNCTION keep AS 'INSERT INTO kept VALUES ($fed.id)'",
        "CREATE SINK keeping FUNCTION keep",
        "CREATE ROUTE to_keeping EVENT added TO keeping",
        "CREATE TABLE gone (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "CREATE EVENT TYPE went WHEN DELETE ON gone",
        "CREATE ROUTE gone_to_full EVENT went TO full",
        "CREATE TABLE older (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "INSERT INTO gone VALUES (1)",
        "INSERT INTO older VALUES (1)",
        "CREATE SCHEDULE fill EVERY '10 seconds' EXECUTE CALLBACK fill",
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
    ]);
    hold_one_event(&db, "full", "refuse-writes");
    let free = answering(&db, "free");
    insert_row(&db, "fed", 2);
    now.fetch_add(10, SeqCst);
    finish(&db);
    let expired = |table: &str| JobName::ExpiredRows {
        table: table.into(),
    };
    let full = WaitsFor::RoomInSink {
        sink: "full".into(),
    };
    for name in [sink("keeping"), schedule("fill"), expired("gone")] {
        let waits = waits_for(&db, &name);
        assert!(waits.contains(&full), "{name:?} waits for {waits:?}");
    }
    assert_eq!(failures(&db, "SINKS", "keeping"), 0);
    assert_eq!(failures(&db, "SCHEDULES", "fill"), 0);
    assert_printed(&db);
    let count = |table: &str| int(&db, &format!("SELECT COUNT(*) FROM {table}"));
    assert_eq!(id_of(&free.recv().unwrap()), 2, "another sink goes on");
    assert_eq!(count("tidied"), 1, "and another schedule");
    assert_eq!(
        (count("older"), count("gone")),
        (0, 1),
        "and other old rows"
    );
    assert_eq!(ids(&db, "SELECT id FROM kept"), [1]);

    let full = answering(&db, "full");
    finish(&db);
    assert_eq!(ids(&db, "SELECT id FROM kept ORDER BY id"), [1, 2, 100]);
    assert_eq!(count("gone"), 0);
    assert_eq!(full.try_iter().count(), 4, "three rows put, and one gone");
}

/// Inserts come without a pause, and every one gives each of a hundred sinks one event more, so
/// no sink ever has nothing to do. The test ends when each has gone past its first event.
#[test]
fn every_sink_gets_its_turn() {
    let mut options = DatabaseOpenOptions::default();
    let limit = (opening::open_floor() + (32 << 20)) as u64;
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit);
    let (_, db) = working("every-sink", options);
    let names = hundred();
    feed(&db, &names.iter().map(String::as_str).collect::<Vec<_>>());
    let events: Vec<_> = names.iter().map(|name| answering(&db, name)).collect();
    let mut given = vec![0; names.len()];
    for id in 1.. {
        insert_row(&db, "fed", id);
        for (given, events) in given.iter_mut().zip(&events) {
            *given += events.try_iter().count();
        }
        if given.iter().all(|&given| given > 1) {
            break;
        }
    }
}

/// There is memory for one run at a time, and every sink has several events for its function. A
/// sink gives its place to those that wait for memory after each event, not after its last.
#[cfg(target_os = "linux")]
#[test]
fn a_sink_with_more_to_do_gives_up_its_place() {
    turns_of_three_sinks("gives-up-its-place", 1);
}

/// All three runs would fit in memory. Two busy SQL sinks must yield to the third.
#[cfg(target_os = "linux")]
#[test]
fn a_sink_waiting_for_a_run_gets_a_turn_before_the_others_drain_their_backlogs() {
    turns_of_three_sinks("waiting-for-a-run", 32);
}

#[cfg(target_os = "linux")]
fn turns_of_three_sinks(name: &str, extra_mib: usize) {
    let mut options = DatabaseOpenOptions::default();
    let order = Arc::new(Mutex::new(Vec::new()));
    let sinks = ["a", "b", "c"];
    for sink in sinks {
        let order = order.clone();
        options.trigger(sink, move |_, context| {
            let id = context.values["id"].clone();
            let mut order = order.lock().unwrap();
            order.push((sink, id));
            all_others_wait(); // the worker has considered the other two sinks
            Ok(())
        });
    }
    let (_, db) = held(name, options);
    feed(&db, &[]);
    for sink in sinks {
        db.run_all(&[
            &format!("CREATE TABLE got_{sink} (id INT PRIMARY KEY)"),
            &format!("CREATE TRIGGER {sink} ON got_{sink} WHEN INSERT"),
            &format!("CREATE FUNCTION to_{sink} AS 'INSERT INTO got_{sink} VALUES ($fed.id)'"),
            &format!("CREATE SINK {sink} FUNCTION to_{sink}"),
            &format!("CREATE ROUTE to_{sink} EVENT added TO {sink}"),
        ]);
    }
    for id in 1..=5 {
        insert_row(&db, "fed", id);
    }
    db.set_memory_limit((opening::open_floor() + (extra_mib << 20)) as u64)
        .unwrap();
    finish(&db);
    let order = order.lock().unwrap();
    assert_eq!(order.len(), 15, "every sink got every event: {order:?}");
    let done = order.iter().position(|(_, id)| *id == Value::Int64(5));
    let begun: HashSet<_> = order[..done.unwrap()]
        .iter()
        .map(|(sink, _)| sink)
        .collect();
    assert_eq!(
        begun.len(),
        3,
        "each sink has had an event before one has had its last: {order:?}"
    );
}

/// A hundred answers have come when a row is inserted. The save under way is let go only once
/// the insert stands in line, and the insert is saved right after it.
#[cfg(target_os = "linux")]
#[test]
fn a_write_waits_for_one_background_save() {
    let (save, options) = stopping_a_save();
    let (_, db) = working("one-background-save", options);
    run(&db, NO_POLL);
    let names = hundred();
    feed(&db, &names.iter().map(String::as_str).collect::<Vec<_>>());
    db.run_all(&[
        "CREATE TABLE aside (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE put_aside WHEN INSERT ON aside",
        "CREATE SINK lone",
        "CREATE ROUTE to_lone EVENT put_aside TO lone",
    ]);
    let lone = asking(&db, "lone");
    let calls: Vec<_> = names.iter().map(|name| asking(&db, name)).collect();
    insert_row(&db, "aside", 1);
    insert_row(&db, "fed", 1);
    finish(&db);

    // How many syncs one answer's save takes.
    save.syncs.lock().unwrap().clear();
    call_for(&lone, 1, "the only row of aside").1.success();
    finish(&db);
    let one_save = std::mem::take(&mut *save.syncs.lock().unwrap()).len();
    assert!(one_save > 0, "an answer is saved");

    save.armed.store(true, SeqCst);
    for calls in &calls {
        call_for(calls, 1, "the only row of fed").1.success();
    }
    save.reached.recv().unwrap();
    all_others_wait(); // the others that have answered wait for their turn
    let writer = std::thread::scope(|scope| {
        let write = scope.spawn(|| {
            insert_row(&db, "fed", 2);
            std::thread::current().id()
        });
        all_others_wait(); // the insert stands in line
        save.go.send(()).unwrap();
        write.join().unwrap()
    });
    let syncs = save.syncs.lock().unwrap();
    let before = syncs.iter().position(|&thread| thread == writer);
    let before = before.expect("the insert is synced");
    assert!(
        before <= one_save,
        "{before} syncs before the insert's; one background save makes {one_save}"
    );
}

/// A large write saves its rows and then deletes old events in two more saves. An insert that
/// stands in line behind the first deletion is saved before the second.
#[cfg(target_os = "linux")]
#[test]
fn a_write_is_saved_between_two_batches_of_old_events_another_write_deletes() {
    let (save, options) = stopping(|call| matches!(call, support::Call::Sync));
    let (_, db) = held("old-events-between-batches", options);
    feed(&db, &["out"]);
    let large = |from: i64| {
        let rows: Vec<_> = (from..from + 1500).map(|id| format!("({id})")).collect();
        run(&db, &format!("INSERT INTO fed VALUES {}", rows.join(", ")));
    };
    large(0);
    run(&db, "SET EVENT_RETENTION_SIZE 4K");

    save.syncs.lock().unwrap().clear();
    save.armed.store(true, SeqCst);
    let writers = std::thread::scope(|scope| {
        let write = scope.spawn(|| large(2000));
        save.reached.recv().unwrap(); // the large write is at the save of its rows
        save.armed.store(true, SeqCst);
        save.go.send(()).unwrap();
        save.reached.recv().unwrap(); // it is at its first deletion
        let behind = scope.spawn(|| insert_row(&db, "fed", 1999));
        all_others_wait(); // the insert stands in line
        save.go.send(()).unwrap();
        let writers = [write.thread().id(), behind.thread().id()];
        write.join().unwrap();
        behind.join().unwrap();
        writers
    });
    let syncs = save.syncs.lock().unwrap().clone();
    let [last_batch, insert] =
        writers.map(|writer| syncs.iter().rposition(|&thread| thread == writer));
    assert!(
        insert.is_some() && insert < last_batch,
        "the insert's last sync is {insert:?}, the large write's {last_batch:?}"
    );
}

/// The first events are too large for the memory left, and the last is not. It waits behind
/// them: a sink's events come in the order they were saved.
#[test]
fn events_too_large_for_a_while_keep_their_order() {
    let (_, db) = working("large-events-in-order", DatabaseOpenOptions::default());
    run(&db, NO_POLL);
    let large = 4 << 20;
    let db = queue_sizes_on(db, [large, large, large, large, 8]);
    let saved = insert_events(&db);
    db.set_memory_limit((opening::open_floor() + (3 << 20)) as u64)
        .unwrap();
    let events = answering(&db, "outgoing");
    finish(&db);
    let waits = waits_for(&db, &sink("outgoing"));
    assert!(matches!(waits[..], [WaitsFor::Memory { .. }]), "{waits:?}");
    assert!(events.try_recv().is_err(), "no later event goes ahead");
    assert_eq!(failures(&db, "SINKS", "outgoing"), 0);

    let other = refusal(
        &db,
        &format!("ALTER SINK outgoing SKIP EVENT '{}'", saved[1]),
    );
    let at = saved[0];
    assert!(
        matches!(&other, Error::SinkNotAtEvent { event_id, at: Some(stands), .. }
            if *event_id == saved[1] && *stands == at),
        "only the event the sink stands at can be skipped: {other:?}"
    );
    run(&db, &format!("ALTER SINK outgoing SKIP EVENT '{at}'"));
    db.set_memory_limit(128 << 20).unwrap();
    for id in 2..=5 {
        let given = id_of(&events.recv().unwrap());
        assert_eq!(
            given, id,
            "room in memory wakes the sink, and the order stays"
        );
    }
}

/// A chain of sinks that wake each other goes on for as long as it likes, and an event of
/// another sink arrives meanwhile. A sink that wakes itself is called again only when the call
/// that woke it has ended.
#[test]
fn sinks_that_wake_each_other_hold_up_nobody() {
    let (_, db) = working("sinks-wake-each-other", DatabaseOpenOptions::default());
    let stop = Arc::new(AtomicBool::new(false));
    let (told, chain) = channel();
    for (table, sink) in [("ping", "on_ping"), ("pong", "on_pong"), ("own", "on_own")] {
        run(&db, &format!("CREATE TABLE {table} (id INT PRIMARY KEY)"));
        run(
            &db,
            &format!("CREATE EVENT TYPE {table}_put WHEN INSERT ON {table}"),
        );
        run(&db, &format!("CREATE SINK {sink}"));
        run(
            &db,
            &format!("CREATE ROUTE to_{sink} EVENT {table}_put TO {sink}"),
        );
    }
    for (sink, next) in [("on_ping", "pong"), ("on_pong", "ping")] {
        let (stop, told) = (stop.clone(), told.clone());
        let code = db.connect_sink(sink, None, move |db, event, response| {
            let id = id_of(&event);
            if !stop.load(SeqCst) {
                insert_row(&db, next, id + 1);
            }
            told.send(id).ok();
            response.success();
        });
        drop(code.unwrap());
    }
    let (inside, own) = (AtomicBool::new(false), Arc::new(Mutex::new(Vec::new())));
    let calls = own.clone();
    let code = db.connect_sink("on_own", None, move |db, event, response| {
        let alone = !inside.swap(true, SeqCst);
        let id = id_of(&event);
        if id < 3 {
            insert_row(&db, "own", id + 1);
        }
        calls.lock().unwrap().push((id, alone));
        inside.store(false, SeqCst);
        response.success();
    });
    drop(code.unwrap());

    insert_row(&db, "ping", 1);
    // Longer than CASCADE_DEPTH_LIMIT, which counts triggers alone.
    while chain.recv().unwrap() < 40 {}
    feed(&db, &["bystander"]);
    let bystander = answering(&db, "bystander");
    insert_row(&db, "fed", 1);
    assert_eq!(id_of(&bystander.recv().unwrap()), 1);
    stop.store(true, SeqCst);
    insert_row(&db, "own", 1);
    finish(&db);
    assert_eq!(
        *own.lock().unwrap(),
        [(1, true), (2, true), (3, true)],
        "each event of the sink's own comes when it is done with the one before"
    );
}

/// The code of a sink, of a schedule and of a trigger in the save of an SQL sink panics. Each
/// is the failure of that job alone, says so, saves nothing, and is tried again.
#[test]
fn a_panic_is_the_state_of_one_job() {
    let (now, mut options) = still_clock();
    let broken = Arc::new(AtomicBool::new(true));
    let (schedule_broken, trigger_broken) = (broken.clone(), broken.clone());
    options.schedule("tidy", move |save| {
        save.execute("INSERT INTO tidied VALUES (1)", &params! {})?;
        assert!(!schedule_broken.load(SeqCst), "tidy went wrong");
        Ok(())
    });
    options.trigger("guard", move |_, _| {
        assert!(!trigger_broken.load(SeqCst), "guard went wrong");
        Ok(())
    });
    let (_, db) = held("a-panic", options);
    run(&db, "SET MAINTENANCE_POLL_INTERVAL 10 SECONDS");
    feed(&db, &["asked", "other"]);
    db.run_all(&[
        "CREATE TABLE tidied (id INT PRIMARY KEY)",
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
        "CREATE TABLE copied (id INT PRIMARY KEY)",
        "CREATE TRIGGER guard ON copied WHEN INSERT",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($fed.id)'",
        "CREATE SINK copying FUNCTION copy",
        "CREATE ROUTE to_copying EVENT added TO copying",
    ]);
    let sink_broken = broken.clone();
    let code = db.connect_sink("asked", None, move |_, _, response| {
        assert!(!sink_broken.load(SeqCst), "asked went wrong");
        response.success();
    });
    drop(code.unwrap());
    let other = answering(&db, "other");
    insert_row(&db, "fed", 1);
    now.fetch_add(10, SeqCst);
    let events = saved_events(&db);
    finish(&db);
    for (name, says) in [
        (sink("asked"), "asked went wrong"),
        (schedule("tidy"), "tidy went wrong"),
        (sink("copying"), "guard went wrong"),
    ] {
        let stands = job(&db, &name);
        assert!(matches!(stands.state, JobState::Failed(_)), "{stands:?}");
        let said = stands.last_failure.unwrap_or_default();
        assert!(said.contains(says), "{name:?} says {said:?}");
    }
    assert_printed(&db);
    let count = |table: &str| int(&db, &format!("SELECT COUNT(*) FROM {table}"));
    assert_eq!(
        (count("tidied"), count("copied")),
        (0, 0),
        "nothing is saved"
    );
    assert_eq!(saved_events(&db), events, "and no event");
    assert_eq!(id_of(&other.recv().unwrap()), 1, "another sink goes on");
    insert_row(&db, "fed", 2);

    broken.store(false, SeqCst);
    now.fetch_add(10, SeqCst);
    finish(&db);
    assert_eq!((count("tidied"), count("copied")), (1, 2), "tried again");
    assert_eq!(job(&db, &sink("asked")).finished, 2);
    assert_eq!(job(&db, &sink("copying")).finished, 2);
}

// ---- the end of the program, and the next open ----

/// The last `Database` goes while a sink's code and a schedule's code hang and a save of an SQL
/// sink is in a trigger's code. The end waits for that trigger alone.
#[cfg(target_os = "linux")]
#[test]
fn letting_go_waits_for_saves_and_for_no_code() {
    let (now, mut options) = still_clock();
    let (told, inside) = channel();
    let (go_trigger, trigger_goes) = channel::<()>();
    let (go_code, code_goes) = channel::<()>();
    let (trigger_goes, code_goes) = (Mutex::new(trigger_goes), Arc::new(Mutex::new(code_goes)));
    let (tell, schedule_goes) = (told.clone(), code_goes.clone());
    options.schedule("tidy", move |save| {
        save.execute("INSERT INTO tidied VALUES (1)", &params! {})?;
        tell.send(()).ok();
        schedule_goes.lock().unwrap().recv().ok();
        Ok(())
    });
    let tell = told.clone();
    options.trigger("slow", move |_, _| {
        tell.send(()).ok();
        trigger_goes.lock().unwrap().recv().ok();
        Ok(())
    });
    let (folder, db) = working("letting-go", options.clone());
    run(&db, "CREATE TABLE tidied (id INT PRIMARY KEY)");
    run(
        &db,
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
    );
    now.fetch_add(10, SeqCst);
    feed(&db, &["stuck"]);
    inside.recv().unwrap(); // the schedule's code is in
    let due = field(&shown_as(&db, "SCHEDULES", "tidy"), "due").clone();
    let (kept, keeps) = channel();
    let goes = code_goes.clone();
    let code = db.connect_sink("stuck", None, move |db, _, response| {
        kept.send((db, response)).ok();
        told.send(()).ok();
        goes.lock().unwrap().recv().ok();
    });
    drop(code.unwrap());
    insert_row(&db, "fed", 1);
    inside.recv().unwrap(); // the sink's code is in
    db.run_all(&[
        "CREATE TABLE copied (id INT PRIMARY KEY)",
        "CREATE TRIGGER slow ON copied WHEN INSERT",
        "CREATE TABLE source (id INT PRIMARY KEY)",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($source.id)'",
        "CREATE EVENT TYPE came WHEN INSERT ON source",
        "CREATE SINK copying FUNCTION copy",
        "CREATE ROUTE to_copying EVENT came TO copying",
    ]);
    insert_row(&db, "source", 1);
    inside.recv().unwrap(); // the trigger's code is in, inside the save of `copying`

    let gone = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            drop(db);
            gone.store(true, SeqCst);
        });
        all_others_wait();
        assert!(
            !gone.load(SeqCst),
            "the save with the trigger in it is finished first"
        );
        drop(go_trigger);
    }); // and here the end has come, with the two other codes still in

    options.hold_background_work();
    let db = Database::open_with_options(&folder, options).expect("open it again at once");
    assert_eq!(ids(&db, "SELECT id FROM copied"), [1], "that save is whole");
    assert!(
        ids(&db, "SELECT id FROM tidied").is_empty(),
        "what the schedule's code wrote is not saved"
    );
    let still_due = shown_as(&db, "SCHEDULES", "tidy");
    assert_eq!(field(&still_due, "due"), &due, "and its run is still due");
    let (old, response) = keeps.recv().unwrap();
    let refused = refusal(&old, "SELECT id FROM copied");
    assert!(matches!(refused, Error::StoreClosed { .. }), "{refused:?}");
    response.success();
    drop(go_code);
    let calls = asking(&db, "stuck");
    finish(&db);
    call_for(&calls, 1, "the event that was out comes again");
    assert_eq!(ids(&db, "SELECT id FROM tidied"), [1]);
}

/// The sink reads as an agent. Its answer to event 1 is saved in the step that reads the grants to
/// see whether event 2 is for it, and the store begins to close while it reads them.
#[cfg(target_os = "linux")]
#[test]
fn an_answer_given_before_the_store_closes_is_kept() {
    const GRANTS: i64 = 5000;
    let folder = folder("answer-at-close");
    let db = open(&folder);
    db.run_all(&[
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID, name TEXT)",
        "CREATE TABLE notes (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES grants(acl_id))",
        "CREATE EVENT TYPE noted WHEN INSERT ON notes",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE to_out EVENT noted TO out",
    ]);
    let tx = db.transaction().unwrap();
    for id in 0..GRANTS {
        let subject = if id == 0 { "a" } else { "other" };
        let grant = params! { "id" => id, "subject" => subject, "acl" => acl(1), "name" => format!("grant-{id:04}") };
        tx.execute(
            "INSERT INTO grants VALUES ($id, 'agent', $subject, $acl, $name)",
            &grant,
        )
        .unwrap();
    }
    tx.commit().unwrap();
    for id in [1_i64, 2] {
        let note = params! { "id" => id, "acl" => acl(id as u128) };
        db.execute("INSERT INTO notes VALUES ($id, $acl)", &note)
            .unwrap();
    }
    close(db);

    let calls = Arc::new(Mutex::new(Vec::new()));
    let connect = |db: &Database| {
        let calls = calls.clone();
        let code = move |_, event: SinkEvent, response: SinkResponse| {
            calls.lock().unwrap().push(id_of(&event));
            response.success();
        };
        drop(db.connect_sink("out", Some(agent("a")), code).unwrap());
    };
    let (reads, among_grants) = channel();
    let reads = Mutex::new(Some(reads));
    let answered = calls.clone();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage(move |call| {
        let Call::Read(_, bytes) = call else { return };
        let middle = b"grant-0500";
        if answered.lock().unwrap().is_empty()
            || !bytes.windows(middle.len()).any(|at| at == middle)
        {
            return;
        }
        if let Some(reads) = reads.lock().unwrap().take() {
            reads.send(()).unwrap();
            all_others_wait(); // the close has begun and waits for this step
        }
    }));
    let db = Database::open_with_options(&folder, options).unwrap();
    connect(&db);
    among_grants.recv().unwrap();
    close(db);

    let db = open(&folder);
    connect(&db);
    finish(&db);
    assert_eq!(
        *calls.lock().unwrap(),
        [1],
        "the sink answered event 1 before the close, so it is not called for it again, and event 2 is not for it"
    );
}

/// A transaction and a read session of a sink's `db` and the code of a schedule are still there
/// when the store has been let go of and opened again. Their end leaves the new writer's store
/// alone.
#[cfg(target_os = "linux")]
#[test]
fn what_outlives_the_store_does_not_touch_it() {
    for way in ["close", "drop"] {
        let (now, mut options) = still_clock();
        let ((told, inside), (go, goes)) = (channel(), channel::<()>());
        let goes = Arc::new(Mutex::new(goes));
        let (tell, schedule_goes) = (told.clone(), goes.clone());
        options.schedule("tidy", move |save| {
            save.execute("INSERT INTO kept VALUES (-1, '')", &params! {})?;
            tell.send(None).ok();
            schedule_goes.lock().unwrap().recv().ok();
            Ok(())
        });
        let (folder, db) = working(&format!("outlives-{way}"), options);
        run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
        fill_table(&db, "kept");
        let every = "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy";
        run(&db, every);
        now.fetch_add(10, SeqCst);
        feed(&db, &["asked"]);
        assert!(
            inside.recv().unwrap().is_none(),
            "the schedule's code is in"
        );
        let (ended, end) = channel();
        let code = db.connect_sink("asked", None, move |db, _, _| {
            let session = db.read_session(ReadLimits::default()).unwrap();
            let session = session.into_one_moment().unwrap();
            let tx = db.transaction().unwrap();
            tx.execute("INSERT INTO kept VALUES (-2, '')", &params! {})
                .unwrap();
            told.send(Some(session)).ok();
            goes.lock().unwrap().recv().ok();
            ended.send(tx.commit().is_err()).ok();
        });
        drop(code.unwrap());
        insert_row(&db, "fed", 1);
        let session = inside.recv().unwrap().expect("the sink's code is in");

        match way {
            "close" => close(db),
            _ => drop(db),
        }
        let again = || {
            let mut options = DatabaseOpenOptions::default();
            options.schedule("tidy", |_| Ok(()));
            Database::open_with_options(&folder, options).expect("open it again")
        };
        let db = again();
        for id in 1_000..2_000 {
            let row = params! {"id" => id, "body" => letters(id, 150)};
            db.execute("INSERT INTO kept VALUES ($id, $body)", &row)
                .unwrap();
        }
        drop(go);
        assert!(
            end.recv().unwrap(),
            "{way}: nothing of the old open is saved"
        );
        drop(session);
        all_others_wait(); // the schedule's code is gone too
        insert_row(&db, "fed", 2);
        close(db);
        let db = again();
        db.verify().expect("the store is sound");
        let kept: Vec<_> = (1..=400).chain(1_000..2_000).collect();
        assert_eq!(ids(&db, "SELECT id FROM kept ORDER BY id"), kept, "{way}");
        assert_eq!(ids(&db, "SELECT id FROM fed ORDER BY id"), [1, 2], "{way}");
    }
}

/// The program's last `Database` is in the code of a sink, and another sink's code replaces that
/// code: the store is let go of when the statement that did it ends.
#[test]
fn the_last_database_may_go_inside_a_statement() {
    let (folder, db) = working("goes-inside", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    run(&db, "CREATE SINK holder");
    let last = db.clone();
    let code = db.connect_sink("holder", None, move |_, _, _| drop(last.clone()));
    drop(code.unwrap());
    let ((go, goes), (told, ended)) = (channel::<()>(), channel());
    let goes = Mutex::new(goes);
    let code = db.connect_sink("asked", None, move |db, _, _| {
        goes.lock().unwrap().recv().ok();
        drop(db.connect_sink("holder", None, |_, _, _| ()));
        told.send(()).ok();
    });
    drop(code.unwrap());
    insert_row(&db, "fed", 1);
    drop(db);
    drop(go);
    ended.recv().expect("the statement ends");
    assert_eq!(ids(&open(&folder), "SELECT id FROM fed"), [1]);
}

/// The store is let go of while a sink's or a schedule's code reads what would take days. The
/// read is waited for and ends, and the store can be opened again at once.
#[cfg(target_os = "linux")]
#[test]
fn letting_go_ends_a_long_read() {
    const DAYS: &str = "SELECT COUNT(*) FROM long a JOIN long b ON a.id <> b.id \
                        JOIN long c ON b.id <> c.id JOIN long d ON c.id <> d.id";
    for (code, way) in [
        ("sink", "drop"),
        ("schedule", "drop"),
        ("schedule", "close"),
    ] {
        let folder = folder(&format!("long-read-{code}-{way}"));
        let db = open(&folder);
        run(&db, "CREATE TABLE long (id INT PRIMARY KEY, body TEXT)");
        fill_table(&db, "long");
        feed(&db, &["asked"]);
        close(db);

        // The thread that is about to read: its first read of the file is stopped.
        let (reads, (told, inside)) = (Arc::new(Mutex::new(None)), channel());
        let (go, goes) = channel::<()>();
        let goes = Mutex::new(goes);
        let (starts, schedule_starts) = (reads.clone(), reads.clone());
        let (answered, answer) = channel();
        let schedule_answered = answered.clone();
        let (now, mut options) = still_clock();
        options.storage = Some(storage(move |call| {
            let me = Some(std::thread::current().id());
            let read = matches!(call, support::Call::Read(..));
            if read
                && reads
                    .lock()
                    .unwrap()
                    .take_if(|reads| Some(*reads) == me)
                    .is_some()
            {
                told.send(()).ok();
                goes.lock().unwrap().recv().ok();
            }
        }));
        options.schedule("tidy", move |save| {
            *schedule_starts.lock().unwrap() = Some(std::thread::current().id());
            let refused = save.execute(DAYS, &params! {}).err();
            schedule_answered.send(refused).ok();
            Ok(())
        });
        let db = Database::open_with_options(&folder, options).unwrap();
        if code == "sink" {
            let code = db.connect_sink("asked", None, move |db, _, _| {
                *starts.lock().unwrap() = Some(std::thread::current().id());
                answered.send(db.execute(DAYS, &params! {}).err()).ok();
            });
            drop(code.unwrap());
        } else {
            let every = "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy";
            run(&db, every);
            now.fetch_add(10, SeqCst);
        }
        insert_row(&db, "fed", 1);
        inside.recv().unwrap(); // the read has begun
        std::thread::scope(|scope| {
            scope.spawn(move || match way {
                "close" => close(db),
                _ => drop(db),
            });
            all_others_wait(); // the store is let go of while the read is under way
            go.send(()).unwrap();
        });
        let mut options = DatabaseOpenOptions::default();
        options.schedule("tidy", |_| Ok(()));
        let db = Database::open_with_options(&folder, options)
            .unwrap_or_else(|e| panic!("{code}, {way}: open it again at once: {e}"));
        assert_eq!(ids(&db, "SELECT id FROM fed"), [1]);
        let answer = answer.recv().unwrap();
        assert!(
            matches!(answer, Some(Error::QueryCanceled)),
            "{code}, {way}: {answer:?}"
        );
    }
}

/// Three rows for the sink `asked`, and then a run of the schedule `count`. The clock goes on to
/// the time of that run, and is there already with `due`.
fn killed_program(folder: &std::path::Path, storage: Option<WrapStorage>, due: bool) -> Vec<i64> {
    let (now, mut options) = still_clock();
    let first_run = now.load(SeqCst) + 10;
    if due {
        now.store(first_run, SeqCst);
    }
    options.schedule("count", |save| {
        save.execute("UPDATE counter SET n = n + 1", &params! {})
            .map(drop)
    });
    options.storage = storage;
    options.hold_background_work();
    let db = Database::open_with_options(folder, options).unwrap();
    if shown(&db, "SHOW SINKS").is_empty() {
        run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS");
        feed(&db, &["asked"]);
        for id in 1..=3 {
            insert_row(&db, "fed", id);
        }
        run(&db, "CREATE TABLE counter (id INT PRIMARY KEY, n INT)");
        run(&db, "INSERT INTO counter VALUES (1, 0)");
        let every = "CREATE SCHEDULE count EVERY '10 seconds' EXECUTE CALLBACK count";
        run(&db, every);
        close(db);
        return Vec::new();
    }
    let given = Arc::new(Mutex::new(Vec::new()));
    let ids = given.clone();
    let code = db.connect_sink("asked", None, move |_, event, response| {
        say(format!("given {}", id_of(&event)));
        ids.lock().unwrap().push(id_of(&event));
        response.success();
    });
    drop(code.unwrap());
    finish(&db);
    say("due");
    now.store(first_run, SeqCst);
    finish(&db);
    assert_eq!(
        int(&db, "SELECT n FROM counter"),
        1,
        "the run that was due is saved once"
    );
    db.verify().expect("the store is sound");
    close(db);
    let given = given.lock().unwrap();
    given.clone()
}

/// A program is killed before each write and each sync that handing out three events and making
/// one run take. The next one gives each event that was not saved as done, and no other.
#[test]
fn a_kill_between_two_saves_loses_nothing() {
    let test = "a_kill_between_two_saves_loses_nothing";
    if let Some(role) = role() {
        let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
        killed_program(&role.folder, Some(storage), false);
        say(format!("calls {}", calls.load(SeqCst)));
        return;
    }
    let made = |name: &str| {
        let folder = folder(name);
        killed_program(&folder, None, false);
        folder
    };
    let (_, calls, _) = learned(test, "program", &made("kill-count"), None);
    let source = made("kill-source");
    for_each_stop(test, "program", 1..=calls, source, |k, folder, lines| {
        let before = lines.iter().filter_map(|line| line.strip_prefix("given "));
        let mut given: Vec<i64> = before.map(|id| id.parse().unwrap()).collect();
        let last = given.last().copied();
        let due = lines.iter().any(|line| line == "due");
        let again = killed_program(folder, None, due);
        assert!(
            again
                .first()
                .is_none_or(|&first| last.is_none_or(|last| first >= last)),
            "killed at call {k}: only the event that was out comes again: {given:?}, {again:?}"
        );
        given.extend(again);
        given.dedup();
        assert_eq!(given, [1, 2, 3], "killed at call {k}: every event has come");
    });
}

/// A run is due when the store is opened with a definition that has to be saved. The open fails
/// at each write and sync it makes in turn, and then goes through: the code has run once.
#[test]
fn an_open_that_fails_has_run_no_code() {
    let folder = folder("failed-opens");
    let (now, mut options) = still_clock();
    let runs = Arc::new(AtomicU64::new(0));
    let count = runs.clone();
    options.schedule("tidy", move |_| {
        count.fetch_add(1, SeqCst);
        Ok(())
    });
    let mut first = options.clone();
    first.hold_background_work();
    let db = Database::open_with_options(&folder, first).unwrap();
    run(
        &db,
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
    );
    close(db);
    now.fetch_add(10, SeqCst);
    options.definition("more.sql", "CREATE TABLE more (id INT PRIMARY KEY);");
    let test = std::thread::current().id();
    let mut failed = 0;
    let db = loop {
        let calls = AtomicU64::new(0);
        let mut options = options.clone();
        options.storage = Some(failing_storage(move |call| {
            let saves = matches!(call, support::Call::Write(..) | support::Call::Sync);
            // Only what the open itself saves, on this thread, can fail.
            if saves && std::thread::current().id() == test && calls.fetch_add(1, SeqCst) == failed
            {
                return Err(std::io::Error::other("the drive failed"));
            }
            Ok(())
        }));
        match Database::open_with_options(&folder, options) {
            Ok(db) => break db,
            Err(_) => failed += 1,
        }
    };
    assert!(failed > 0, "the open saves its definition");
    finish(&db);
    assert_eq!(
        runs.load(SeqCst),
        1,
        "of {failed} opens that failed and one that did not, only that one runs the code"
    );
}

/// A program was killed when its store was full. The first write after it finds no room, and is
/// not refused while the search for the free pages is at work.
#[cfg(target_os = "linux")]
#[test]
fn a_write_waits_for_the_job_at_work() {
    let (full, db) = held("full-before-the-kill", DatabaseOpenOptions::default());
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    // The search has more pages to look at than one step does.
    for id in 1..=10 {
        let row = params! {"id" => id, "body" => letters(id, 4 << 20)};
        db.execute("INSERT INTO big VALUES ($id, $body)", &row)
            .unwrap();
    }
    run(&db, "DROP TABLE big");
    db.set_disk_limit(data_file(&full)).unwrap();
    let killed = folder("full-after-the-kill");
    std::fs::copy(full.join("data"), killed.join("data")).unwrap();

    let (save, options) = stopping(|call| matches!(call, support::Call::Read(..)));
    save.armed.store(true, SeqCst);
    let db = Database::open_with_options(&killed, options).unwrap();
    save.reached.recv().unwrap(); // the search has begun
    std::thread::scope(|scope| {
        let written = scope.spawn(|| {
            let row = params! {"body" => letters(1, 3000)};
            db.execute("INSERT INTO kept VALUES (1, $body)", &row)
                .map(drop)
        });
        all_others_wait(); // the write waits, or was refused
        save.go.send(()).unwrap();
        let written = written.join().unwrap();
        assert!(
            written.is_ok(),
            "the search can still find the room: {written:?}"
        );
    });
}

/// A program was killed when its store was full, and the next one allows it less.
#[test]
fn a_full_store_opens_after_a_kill_with_a_lower_limit() {
    const LIMIT: u64 = 8 << 20;
    let (full, db) = held("full", DatabaseOpenOptions::default());
    let sizes = [20_000, 2_000, 200, 1];
    for size in sizes {
        run(
            &db,
            &format!("CREATE TABLE of_{size} (id INT PRIMARY KEY, body TEXT)"),
        );
    }
    db.set_disk_limit(DiskLimit::Bytes(LIMIT)).unwrap();
    for size in sizes {
        let refused = fill_until_refused(&db, &format!("of_{size}"), size, 10_000);
        assert!(
            matches!(refused, Error::DiskLimitExceeded { .. }),
            "{refused:?}"
        );
    }
    let killed = folder("full-and-killed");
    std::fs::copy(full.join("data"), killed.join("data")).unwrap();
    let mut options = DatabaseOpenOptions::default();
    options.disk_limit = Some(DiskLimit::Bytes(LIMIT - (64 << 10)));
    let opened = Database::open_with_options(&killed, options).expect("the open answers");
    for size in sizes {
        let count = format!("SELECT COUNT(*) FROM of_{size}");
        assert_eq!(int(&opened, &count), int(&db, &count), "every row is there");
    }
}

/// Leave a build due on disk, every vector in one of ten blocks, then pause it in the first block
/// it reads.
#[cfg(target_os = "linux")]
fn paused_build(name: &str) -> (PathBuf, Database, Sender<()>, Arc<AtomicU64>) {
    const WIDE: usize = 4096;
    let (folder, db) = held(name, DatabaseOpenOptions::default());
    declare_docs(&db, WIDE, "INDEXING_THRESHOLD 500");
    // Nothing waits, so the first step of the build that writes is one that reads blocks.
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    load_docs(&db, 1..=600, "a", |n| vector(n, WIDE));
    db.step_background_work().unwrap();
    assert!(whole(&the_partition(&db), "durable_vector_bytes") > 0);
    close(db);

    let ((told, reached), (go, let_go)) = (channel(), channel::<()>());
    let (blocks, let_go) = (Arc::new(AtomicU64::new(0)), Mutex::new(let_go));
    let (read, test) = (blocks.clone(), std::thread::current().id());
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage(move |call| {
        if matches!(call, support::Call::Read(_, bytes) if bytes.len() > 128 << 10)
            && std::thread::current().id() != test
            && read.fetch_add(1, SeqCst) == 0
        {
            told.send(()).ok();
            let_go.lock().unwrap().recv().ok();
        }
    }));
    let db = Database::open_with_options(&folder, options).unwrap();
    reached.recv().unwrap();
    (folder, db, go, blocks)
}

/// The first call waits for a build, and compaction for the moment it reads. Once a call says
/// that no work is left, no page is moved.
#[cfg(target_os = "linux")]
#[test]
fn a_compaction_that_waits_for_a_build_has_work_left() {
    let (folder, block, options) = cold_build("work-left-behind-a-build");
    block.armed.store(true, SeqCst);
    let db = Database::open_with_options(&folder, options).unwrap();
    block.reached.recv().unwrap();
    db.set_memory_limit(64 << 20).unwrap();
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    let left = std::thread::scope(|s| {
        let first = s.spawn(|| db.finish_background_work().unwrap());
        all_others_wait();
        let state = job(&db, &JobName::Compaction).state;
        // The build goes on before anything is asserted: a failure here must end, not hang.
        block.go.send(()).unwrap();
        assert!(
            matches!(&state, JobState::Waits(on) if on[..] == [WaitsFor::Readers]),
            "the build still reads the pages: {state:?}"
        );
        first.join().unwrap().work_remaining
    });
    no_page_is_moved_once_no_work_is_left(&db, left);
}

/// The same behind a transaction of the program, which each call finds still open.
#[test]
fn a_compaction_that_waits_for_a_transaction_has_work_left() {
    let (_, db) = held("work-left-behind-a-transaction", still_clock().1);
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    fill_table(&db, "kept");
    run(&db, "DROP TABLE big");
    finish(&db);
    let reader = db.transaction().unwrap();
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    let mut left = None;
    for look in 1..=3 {
        left = db.finish_background_work().unwrap().work_remaining;
        assert_eq!(left, Some(true));
        assert_eq!(
            waits_for(&db, &JobName::Compaction),
            [WaitsFor::Readers],
            "the transaction still holds the pages at look {look}, and ending it is what helps"
        );
    }
    drop(reader);
    no_page_is_moved_once_no_work_is_left(&db, left);
}

/// The transaction holds the pages of rows that are deleted after it began. Small commits follow
/// the deletion before it ends, so the last commit is not the one that made the room.
#[test]
fn the_room_a_transaction_held_comes_back_once_it_ends_though_rows_were_written_meanwhile() {
    let (folder, db) = held("room-after-a-transaction", still_clock().1);
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    for table in ["big", "kept"] {
        run(
            &db,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, body TEXT) {NO_VERSIONS}"),
        );
        fill_table(&db, table);
    }
    finish(&db);
    let full = data_file(&folder);
    let reader = db.transaction().unwrap();
    run(&db, "DELETE FROM big");
    for id in 1001..=1005 {
        run(&db, &format!("INSERT INTO kept VALUES ({id}, 'small')"));
        finish(&db);
    }
    drop(reader);
    finish(&db);
    let left = data_file(&folder);
    assert!(
        left < full * 3 / 4,
        "one of two equal tables is empty and nobody reads its old rows: {left} bytes of {full} are left"
    );
    let state = job(&db, &JobName::Compaction).state;
    assert!(matches!(state, JobState::Done), "{state:?}");
    assert_eq!(int(&db, "SELECT COUNT(*) FROM kept"), 405);
}

#[test]
fn compaction_is_done_when_the_reader_has_gone_and_too_little_is_free() {
    let (_, db) = held("too-little-is-free", still_clock().1);
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    run(&db, "SET STORAGE_COMPACTION START_RATIO 0.95");
    let kept = format!("CREATE TABLE kept (id INT PRIMARY KEY, body TEXT) {NO_VERSIONS}");
    run(&db, &kept);
    fill_table(&db, "kept");
    finish(&db);
    let reader = db.transaction().unwrap();
    for id in 1..=8 {
        run(&db, &format!("DELETE FROM kept WHERE id = {id}"));
    }
    finish(&db);
    assert_eq!(waits_for(&db, &JobName::Compaction), [WaitsFor::Readers]);
    drop(reader);
    for look in 1..=3 {
        finish(&db);
        let state = job(&db, &JobName::Compaction).state;
        assert!(
            matches!(state, JobState::Done),
            "at look {look} nobody reads, and eight rows of 400 are not worth a pass: {state:?}"
        );
    }
}

/// With MIN_INTERVAL 0 and a START_RATIO of next to nothing, every write makes a pass due.
#[test]
fn a_pass_that_makes_the_file_no_shorter_ends_and_the_next_write_starts_another() {
    let (_, db) = held("pass-for-nothing", still_clock().1);
    run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    run(&db, "SET STORAGE_COMPACTION STOP_RATIO 0");
    run(&db, "SET STORAGE_COMPACTION START_RATIO 0.001");
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "kept");
    run(&db, "DELETE FROM kept WHERE id <= 200");
    let look = || db.step_background_work().unwrap();
    let comes_to_rest = || {
        let mut n = 0;
        while look().work_remaining == Some(true) {
            n += 1;
            assert!(
                n < 2000,
                "400 rows are moved in far fewer steps: compaction goes on for nothing"
            );
        }
        let idle = look();
        let read = (idle.compaction_pages_read, idle.compacted_pages);
        assert_eq!(read, (Some(0), Some(0)), "a store left alone is not read");
        let state = job(&db, &JobName::Compaction).state;
        assert!(matches!(state, JobState::Done), "{state:?}");
    };
    comes_to_rest();
    run(&db, "DELETE FROM kept WHERE id <= 300");
    let moved = look().compaction_pages_read;
    assert!(
        moved > Some(0),
        "a write is a reason to look again: {moved:?}"
    );
    comes_to_rest();
}

fn no_page_is_moved_once_no_work_is_left(db: &Database, mut left: Option<bool>) {
    while left == Some(true) {
        left = db.finish_background_work().unwrap().work_remaining;
    }
    let idle = db.finish_background_work().unwrap();
    assert_eq!(idle.compacted_pages, Some(0));
}

#[cfg(target_os = "linux")]
fn stop_during_build(db: Database, go: Sender<()>) {
    std::thread::scope(|s| {
        s.spawn(|| close(db));
        all_others_wait(); // close is waiting for the paused read
        go.send(()).unwrap();
    });
}

#[cfg(target_os = "linux")]
#[test]
fn closing_stops_an_index_step_at_the_current_block() {
    let (_, db, go, blocks) = paused_build("stop-in-an-index-step");
    stop_during_build(db, go);
    assert_eq!(blocks.load(SeqCst), 1, "blocks read of the build's ten");
}

#[cfg(target_os = "linux")]
#[test]
fn a_stopped_index_step_saves_none_of_its_work() {
    let (folder, db, go, _) = paused_build("close-in-an-index-step");
    let before = folder.join("before");
    db.export_snapshot(&before).unwrap();
    stop_during_build(db, go);
    assert!(
        vector_records(&before) == vector_records(&folder),
        "an interrupted step changed the vector records"
    );
    let db = open(&folder);
    let partition = the_partition(&db);
    assert_eq!(whole(&partition, "maintenance_vectors_done"), 0);
    assert_eq!(partition["lists"], Value::Null);
    db.verify().unwrap();
    close(db);
}

#[cfg(target_os = "linux")]
#[test]
fn an_index_step_takes_no_sinks_place() {
    let (_, db, go, _) = paused_build("deliver-beside-build");
    feed(&db, &["free"]);
    let events = answering(&db, "free");
    insert_row(&db, "fed", 1);
    all_others_wait();
    let delivered = events.try_recv();
    go.send(()).unwrap();
    assert_eq!(
        id_of(&delivered.expect("delivery while the build is stopped")),
        1
    );
}

// ---- background work under a small memory limit ----

/// Seal one block and reopen cold so the storage hook sees the build read it.
fn cold_build(name: &str) -> (PathBuf, StoppedSave, DatabaseOpenOptions) {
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

fn answer_during_read(db: &Database, block: &StoppedSave, bytes: usize) -> contextdb::QueryResult {
    block.reached.recv().unwrap();
    let result = db.execute("SELECT $body", &params! {"body" => "y".repeat(bytes)});
    block.go.send(()).unwrap();
    result.unwrap()
}

#[test]
fn a_lone_build_leaves_half_the_room_for_a_statement() {
    let (folder, block, options) = cold_build("lone-share");
    let db = open_with(&folder, options).unwrap();
    // Find the partition and start its build. The next round reads the block.
    for _ in 0..3 {
        db.step_background_work().unwrap();
    }
    block.armed.store(true, SeqCst);
    std::thread::scope(|s| {
        s.spawn(|| db.step_background_work().unwrap());
        // Of the 3 MiB above opening, the answer needs just under half.
        let answer = answer_during_read(&db, &block, 1400 << 10);
        assert_eq!(answer.rows().len(), 1);
    });
}

#[test]
fn a_build_saves_in_the_room_a_writer_frees_beside_it() {
    let (folder, block, options) = cold_build("disk-beside-writer");
    let db = open_with(&folder, options).unwrap();
    run(&db, "CREATE TABLE log (id INT PRIMARY KEY, body TEXT)");
    run(&db, "INSERT INTO log VALUES (1, '')");
    let write = |n| {
        let body = params! {"body" => letters(n, 1 << 10)};
        db.execute("UPDATE log SET body = $body WHERE id = 1", &body)
    };
    // Find the partition and start its build. The next round reads the block.
    for _ in 0..3 {
        db.step_background_work().unwrap();
    }
    block.armed.store(true, SeqCst);
    std::thread::scope(|s| {
        let step = s.spawn(|| db.step_background_work().unwrap());
        block.reached.recv().unwrap();
        // Each write frees the pages of the one before, and the build's view still holds them.
        db.set_disk_limit(4 << 20).unwrap();
        let refused = (0..).find_map(|n| write(n).err()).unwrap();
        block.go.send(()).unwrap();
        step.join().unwrap();
        assert!(matches!(refused, Error::DiskLimitExceeded { .. }));
    });
    let index = JobName::Index {
        table: "docs".into(),
        column: "v".into(),
        partition: vec![],
    };
    for n in 0.. {
        let state = job(&db, &index).state;
        assert!(!matches!(state, JobState::Waits(_)), "{state:?}");
        if built_indexes(&db) == 1 {
            break;
        }
        write(n).unwrap();
        db.step_background_work().unwrap();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_build_resumes_when_an_answer_is_dropped() {
    let (folder, block, mut options) = cold_build("lone-need");
    // Hold the worker at its first clock reading until the first answer
    // occupies the shared half. The build must start on its own stack.
    struct Start {
        caller: std::thread::ThreadId,
        ready: std::sync::OnceLock<()>,
    }
    impl contextdb::Clock for Start {
        fn now(&self) -> SystemTime {
            if std::thread::current().id() != self.caller {
                self.ready.wait();
            }
            UNIX_EPOCH + Duration::from_secs(1_000)
        }
        fn monotonic(&self) -> Duration {
            Duration::ZERO
        }
    }
    let start = Arc::new(Start {
        caller: std::thread::current().id(),
        ready: Default::default(),
    });
    options.clock = Some(start.clone());
    let db = Database::open_with_options(&folder, options).unwrap();
    let earlier = db.execute("SELECT $body", &params! {"body" => "x".repeat(1800 << 10)});
    block.armed.store(true, SeqCst);
    start.ready.set(()).unwrap();
    let _earlier = earlier.unwrap();
    // The second answer arrives during the step and leaves too little for its commit.
    let answer = answer_during_read(&db, &block, 1000 << 10);
    all_others_wait();
    let index = JobName::Index {
        table: "docs".into(),
        column: "v".into(),
        partition: vec![],
    };
    assert!(matches!(
        waits_for(&db, &index)[..],
        [WaitsFor::Memory { .. }]
    ));
    // Only returning the second answer may wake the build. Driving the
    // worker explicitly would make it reconsider every job.
    drop(answer);
    all_others_wait();
    assert_eq!(built_indexes(&db), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_job_refused_twice_waits_for_more_room() {
    let mut options = still_clock().1;
    options.memory_limit =
        contextdb::MemoryLimit::Bytes((opening::open_floor() + (6 << 20)) as u64);
    let (ask, requests) = channel();
    let (tell, attempts) = channel();
    options.trigger("look", move |save, _| {
        let (send, receive) = channel::<contextdb::QueryResult>();
        // Once the ten short answers have ended, the sink can run without one.
        drop(ask.send(send));
        let _short = receive.recv().ok();
        let result = save.execute("SELECT $body", &params! {"body" => "x".repeat(2 << 20)});
        tell.send(matches!(result, Err(Error::MemoryLimitExceeded { .. })))
            .unwrap();
        result.map(drop)
    });
    let (_, db) = working("lone-twice", options);
    recording_sink(&db);
    finish(&db);
    // The sink has room for 2 MiB until the program takes another MiB
    // after the sink starts. Each short answer lasts through one attempt.
    let earlier = db
        .execute("SELECT $body", &params! {"body" => "x".repeat(3200 << 10)})
        .unwrap();
    insert_row(&db, "fed", 1);
    for _ in 0..10 {
        all_others_wait();
        let short = db
            .execute("SELECT $body", &params! {"body" => "x".repeat(1 << 20)})
            .unwrap();
        if let Ok(send) = requests.try_recv() {
            send.send(short).unwrap();
        }
    }
    drop(requests);
    all_others_wait();
    assert_eq!(attempts.try_iter().collect::<Vec<_>>(), [true, true]);
    assert!(matches!(
        waits_for(&db, &sink("busy"))[..],
        [WaitsFor::Memory { .. }]
    ));
    drop(earlier);
    all_others_wait();
    assert_eq!(ids(&db, "SELECT id FROM seen"), [1]);
}

#[cfg(target_os = "linux")]
fn recording_sink(db: &Database) {
    feed(db, &[]);
    db.run_all(&[
        "CREATE TABLE seen (id INT PRIMARY KEY)",
        "CREATE TRIGGER look ON seen WHEN INSERT",
        "CREATE FUNCTION record AS 'INSERT INTO seen VALUES ($fed.id)'",
        "CREATE SINK busy FUNCTION record",
        "CREATE ROUTE to_busy EVENT added TO busy",
    ]);
}

#[cfg(target_os = "linux")]
#[test]
fn a_build_chosen_to_run_alone_keeps_its_turn() {
    let (folder, db) = held("build-alone", still_clock().1);
    declare_docs(&db, 4096, "INDEXING_THRESHOLD 20");
    load_docs(&db, 1..=64, "a", |n| vector(n, 4096));
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    for _ in 0..3 {
        db.step_background_work().unwrap();
    }
    db.set_memory_limit((opening::open_floor() + (5 << 20)) as u64)
        .unwrap();
    close(db);

    let (block, mut options) =
        stopping(|call| matches!(call, Call::Read(_, bytes) if bytes.len() > 32 << 10));
    options.clock = still_clock().1.clock;
    let save = paused_job(&mut options);
    let pause = save.clone();
    options.trigger("look", move |_, _| {
        pause.armed.store(true, SeqCst);
        Ok(())
    });
    let db = open_with(&folder, options).unwrap();
    recording_sink(&db);
    db.step_background_work().unwrap();
    insert_row(&db, "fed", 1);

    // The answer leaves no room for a second stack during the first delivery.
    let kept = db
        .execute("SELECT $body", &params! {"body" => "y".repeat(1 << 20)})
        .unwrap();
    let index = JobName::Index {
        table: "docs".into(),
        column: "v".into(),
        partition: vec![],
    };
    block.armed.store(true, SeqCst);
    let (before, early) = std::thread::scope(|s| {
        s.spawn(|| finish(&db));
        save.meet.wait();
        all_others_wait();
        let before = job(&db, &index);
        save.meet.wait();
        block.reached.recv().unwrap();
        drop(kept);
        all_others_wait();
        // Wake the worker during the cold read, before the build asks for its centroids.
        insert_row(&db, "fed", 2);
        all_others_wait();
        let early = ids(&db, "SELECT id FROM seen ORDER BY id");
        block.go.send(()).unwrap();
        all_others_wait();
        save.meet.wait();
        save.meet.wait();
        (before, early)
    });
    assert!(
        matches!(before.state, JobState::Waits(w) if matches!(w[..], [WaitsFor::Memory { .. }]))
    );
    assert_eq!(early, [1]);
    assert_eq!(built_indexes(&db), 1);
    assert_eq!(ids(&db, "SELECT id FROM seen ORDER BY id"), [1, 2]);
}

/// Two SQL sinks get the same event. Stop the first just after its commit and
/// the second while it holds the result (or refusal) of a 9 MiB query.
/// Of the 14 MiB above opening, the jobs together can take 7 MiB.
/// The query fits when one sink runs alone.
#[cfg(target_os = "linux")]
fn two_sinks<T>(
    name: &str,
    during: impl FnOnce(&Database, &PausedJob, Sender<()>) -> T,
) -> (T, Vec<bool>, Database) {
    let mut options = still_clock().1;
    let first = paused_job(&mut options);
    let (tell, attempts) = channel();
    let (go, wait) = channel();
    let wait = Mutex::new(wait);
    let pause = first.clone();
    let calls = AtomicU64::new(0);
    options.trigger("look", move |save, _| {
        let call = calls.fetch_add(1, SeqCst);
        if call == 0 {
            wait.lock().unwrap().recv().unwrap(); // the original insert has returned
            pause.armed.store(true, SeqCst);
            return Ok(());
        }
        if call == 1 {
            all_others_wait(); // only the two sinks should still need their stacks
        }
        let result = save.execute("SELECT $body", &params! {"body" => "x".repeat(9 << 20)});
        tell.send(result.is_ok()).unwrap();
        if call == 1 {
            wait.lock().unwrap().recv().unwrap();
        }
        result.map(drop)
    });
    // Set the ceiling before the declarations can start jobs and lease their stacks.
    options.memory_limit =
        contextdb::MemoryLimit::Bytes((opening::open_floor() + (14 << 20)) as u64);
    let (_, db) = working(name, options);
    feed(&db, &["later"]);
    db.run_all(&[
        "CREATE TABLE seen (id INT PRIMARY KEY)",
        "CREATE TRIGGER look ON seen WHEN INSERT",
        "CREATE FUNCTION one AS 'INSERT INTO seen VALUES ($fed.id)'",
        "CREATE FUNCTION two AS 'INSERT INTO seen VALUES ($fed.id + 1)'",
        "CREATE SINK a FUNCTION one",
        "CREATE SINK b FUNCTION two",
        "CREATE ROUTE to_a EVENT added TO a",
        "CREATE ROUTE to_b EVENT added TO b",
    ]);
    finish(&db);
    insert_row(&db, "fed", 1);
    go.send(()).unwrap();
    first.meet.wait();
    let mut results = vec![attempts.recv().unwrap()];
    let observed = during(&db, &first, go);
    all_others_wait();
    results.extend(attempts.try_iter());
    (observed, results, db)
}

#[cfg(target_os = "linux")]
#[test]
fn parallel_jobs_leave_half_the_room_for_a_statement() {
    let (answer, _, _) = two_sinks("jobs-and-statement", |db, first, go| {
        let answer = db
            .execute("SELECT $body", &params! {"body" => "x".repeat(6 << 20)})
            .map(|result| result.rows().len());
        first.meet.wait();
        go.send(()).unwrap();
        answer
    });
    assert_eq!(answer.unwrap(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_step_refused_beside_another_runs_alone_even_if_the_other_has_ended() {
    let (_, attempts, db) = two_sinks("refused-beside", |_, first, go| {
        first.meet.wait();
        all_others_wait(); // the first run ends before the second reports its refusal
        go.send(()).unwrap();
    });
    assert_eq!(attempts, [false, true]);
    assert_eq!(ids(&db, "SELECT id FROM seen ORDER BY id"), [1, 2]);
}

#[cfg(target_os = "linux")]
#[test]
fn a_job_that_needs_more_than_half_gets_its_turn_before_new_arrivals() {
    let ((early, events), attempts, _) = two_sinks("needs-more-than-half", |db, first, go| {
        go.send(()).unwrap();
        all_others_wait(); // the large step has been refused, its peer is still running
        let events = answering(db, "later");
        all_others_wait();
        let early = events.try_recv();
        first.meet.wait();
        (early, events)
    });
    assert_eq!(attempts, [false, true]);
    assert!(matches!(early, Err(std::sync::mpsc::TryRecvError::Empty)));
    assert_eq!(id_of(&events.try_recv().unwrap()), 1);
}

/// Leave one build due for each partition, with no job running.
fn two_builds_due(db: &Database, dimension: usize) {
    declare_docs(db, dimension, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 20");
    let tx = db.transaction().unwrap();
    insert_docs(&tx, 1..=40, dimension, |n| format!("p{}", n % 2));
    tx.commit().unwrap();
    run(db, "SET UNINDEXED_VECTOR_LIMIT 1");
    db.step_background_work().unwrap(); // seal the first partition
    let step = db.step_background_work().unwrap();
    assert_eq!(step.vector.remaining_partitions, Some(2));
}

#[test]
fn refused_builds_wait_for_the_room_they_need_and_then_all_finish() {
    let (_, db) = held("builds-need", still_clock().1);
    two_builds_due(&db, 1024);
    db.set_memory_limit((opening::open_floor() + (3 << 20)) as u64)
        .unwrap();
    // The answer leaves less than the room for a build to save its step.
    let kept = db
        .execute("SELECT $body", &params! {"body" => "x".repeat(2700 << 10)})
        .unwrap();
    db.step_background_work().unwrap();
    let step = db.step_background_work().unwrap();
    assert_eq!(step.memory_refused, Some(true));
    let waiting = db
        .maintenance_jobs()
        .unwrap()
        .iter()
        .filter(|j| {
            matches!(j.job, JobName::Index { .. })
                && matches!(&j.state, JobState::Waits(w) if matches!(w[..], [WaitsFor::Memory { .. }]))
        })
        .count();
    assert_eq!(waiting, 2);
    assert_eq!(step.work_remaining, Some(false));
    drop(kept);
    let done = db.finish_background_work().unwrap();
    assert_eq!(done.vector.remaining_partitions, Some(0));
    assert_eq!(built_indexes(&db), 2);
}

fn built_indexes(on: &impl Run) -> usize {
    shown(on, "SHOW VECTOR_PARTITIONS FOR docs.v")
        .iter()
        .filter(|p| p["lists"] != Value::Null)
        .count()
}

#[cfg(target_os = "linux")]
#[test]
fn small_indexes_are_built_while_a_sink_still_has_events() {
    let mut options = still_clock().1;
    let (tell, observed) = channel();
    options.trigger("look", move |save, _| {
        all_others_wait(); // the worker has considered the builds before this delivery ends
        tell.send(built_indexes(save)).unwrap();
        Ok(())
    });
    let (_, db) = held("sink-and-builds", options);
    recording_sink(&db);
    db.set_memory_limit((opening::open_floor() + (6 << 20)) as u64)
        .unwrap();
    two_builds_due(&db, 16);
    for id in 1..=48 {
        insert_row(&db, "fed", id);
    }
    // Each job fits in the shared 3 MiB. Keep enough of it in use that a
    // second stack (2 MiB) cannot start alongside the sink.
    let _kept = db
        .execute("SELECT $body", &params! {"body" => "x".repeat(1536 << 10)})
        .unwrap();
    finish(&db);
    let builds: Vec<_> = observed.try_iter().collect();
    assert_eq!(builds.len(), 48);
    assert_eq!(builds[0], 0);
    assert_eq!(builds[47], 2);
}

// ---- memory, disk and what a user reads ----

#[test]
fn a_write_without_room_is_answered() {
    let (folder, db) = working("write-without-room", DatabaseOpenOptions::default());
    run(&db, NO_POLL);
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    run(&db, "DROP TABLE big");
    db.set_disk_limit(data_file(&folder)).unwrap();
    let refused = fill_until_refused(&db, "kept", 3000, 1025);
    let rows = int(&db, "SELECT COUNT(*) FROM kept");
    assert!(
        rows > 200,
        "the writes waited for the 400 rows dropped before: {rows} went in, then {refused:?}"
    );

    let (folder, db) = working("write-behind-a-reader", DatabaseOpenOptions::default());
    run(&db, NO_POLL);
    let reader = pinned_at_the_limit(&db, &folder);
    let row = params! {"body" => letters(1, 3000)};
    let refused = db.execute("INSERT INTO t VALUES (1, $body)", &row);
    assert!(
        matches!(&refused, Err(Error::DiskLimitExceeded { help, .. }) if help.to_string().contains("reader")),
        "no job can free what an open transaction reads, and the answer says so: {refused:?}"
    );
    drop(reader);
    db.execute("INSERT INTO t VALUES (1, $body)", &row)
        .expect("the transaction has ended");
}

/// A hundred sinks, a schedule, a removal and an index build with too little memory, and with
/// no room on the disk: none goes over the limit, and all end once there is room.
#[test]
fn background_work_stays_inside_memory_and_disk() {
    for need in ["memory", "disk"] {
        let (now, mut options) = still_clock();
        options.schedule("tidy", |save| {
            save.execute("INSERT INTO tidied VALUES (1)", &params! {})
                .map(drop)
        });
        let longest = Arc::new(AtomicU64::new(0));
        let seen = longest.clone();
        options.storage = Some(storage(move |call| {
            if let support::Call::Resize(len) = call {
                seen.fetch_max(len, SeqCst);
            }
        }));
        let (folder, db) = held(&format!("inside-{need}"), options);
        let names = hundred();
        feed(&db, &names.iter().map(String::as_str).collect::<Vec<_>>());
        run(&db, "CREATE TABLE tidied (id INT PRIMARY KEY)");
        let every = "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy";
        run(&db, every);
        declare_docs(&db, 64, "INDEXING_THRESHOLD 1000");
        load_docs(&db, 1..=4000, "a", |n| gathered(n, 64));
        run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
        fill_table(&db, "big");
        run(&db, "DROP TABLE big");
        insert_row(&db, "fed", 1);
        let most = Arc::new(AtomicU64::new(0));
        for name in &names {
            let most = most.clone();
            let code = db.connect_sink(name, None, move |db, _, response| {
                most.fetch_max(used(&db) as u64, SeqCst);
                response.success();
            });
            drop(code.unwrap());
        }

        now.fetch_add(10, SeqCst);
        let memory = (opening::open_floor() + (1 << 20)) as u64;
        let reader = (need == "disk").then(|| no_room_on_disk(&db, &folder));
        let disk = data_file(&folder);
        longest.store(0, SeqCst);
        if need == "memory" {
            db.set_memory_limit(memory).unwrap();
        }
        finish(&db);
        let waiting = |db: &Database| {
            let jobs = db.maintenance_jobs().unwrap();
            let short = |wait: &WaitsFor| match wait {
                WaitsFor::Memory { .. } => need == "memory",
                WaitsFor::DiskLimit => need == "disk",
                _ => false,
            };
            let states = jobs.iter().map(|job| &job.state);
            states
                .filter(|state| matches!(state, JobState::Waits(what) if what.iter().any(short)))
                .count()
        };
        assert!(waiting(&db) > 0, "{need}: too little for all of them");
        if need == "disk" {
            assert!(longest.load(SeqCst) <= disk, "the file grew past its limit");
        } else {
            let most = most.load(SeqCst);
            assert!(most <= memory, "{most} bytes in use of {memory}");
        }

        drop(reader);
        db.set_disk_limit(DiskLimit::Unlimited).unwrap();
        db.set_memory_limit(256 << 20).unwrap();
        let counts = db.finish_background_work().unwrap();
        assert_eq!(waiting(&db), 0, "{need}: there is room for all");
        for name in &names {
            assert_eq!(job(&db, &sink(name)).finished, 1, "{need}: {name}");
            assert_eq!(failures(&db, "SINKS", name), 0, "{need}: {name}");
        }
        assert_eq!(ids(&db, "SELECT id FROM tidied"), [1], "{need}");
        assert_eq!(counts.dropped_records_remain, Some(false), "{need}");
        assert_eq!(counts.vector.remaining_partitions, Some(0), "{need}");
    }
}

/// Less is free than the share at which contextdb gives space back by itself. `VACUUM` gives it
/// all back, also after one that was cancelled.
#[test]
fn vacuum_gives_back_what_lies_under_the_share() {
    let (save, options) = stopping_a_save();
    let (folder, db) = working("vacuum-under-the-share", options);
    run(&db, "SET STORAGE_COMPACTION START_RATIO 0.95");
    for table in ["big", "kept"] {
        run(
            &db,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, body TEXT)"),
        );
        fill_table(&db, table);
    }
    run(&db, "DROP TABLE big");
    finish(&db);
    save.armed.store(true, SeqCst);
    let cancelled = std::thread::scope(|scope| {
        let vacuum = scope.spawn(|| refusal(&db, "VACUUM"));
        save.reached.recv().unwrap(); // the first pages are moved
        db.cancel();
        save.go.send(()).unwrap();
        vacuum.join().unwrap()
    });
    assert!(
        cancelled
            .to_string()
            .contains("canceling statement due to user request"),
        "{cancelled}"
    );

    let before = data_file(&folder);
    let answer = shown(&db, "VACUUM").remove(0);
    let after = data_file(&folder);
    assert_eq!(answer["waits_for"], Value::Null);
    assert_eq!(whole(&answer, "given_back_bytes") as u64, before - after);
    assert!(
        after < before * 3 / 4,
        "one of two equal tables is dropped, and {after} bytes of {before} are left"
    );
    assert_eq!(int(&db, "SELECT COUNT(*) FROM kept"), 400);
}

/// After a kill contextdb looks for the free pages first. `cancel` ends that search, and the next
/// `VACUUM` makes it again.
#[cfg(target_os = "linux")]
#[test]
fn vacuum_goes_on_after_a_cancelled_search_for_free_pages() {
    let (full, db) = held("before-the-kill", DatabaseOpenOptions::default());
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    let killed = folder("cancelled-search");
    std::fs::copy(full.join("data"), killed.join("data")).unwrap();

    let (save, mut options) = stopping(|call| matches!(call, support::Call::Read(..)));
    options.clock = still_clock().1.clock; // nothing is tried again because time has passed
    // Open wakes recovery again when it admits the store. Start the search
    // after both wakes, so only VACUUM can restart it after cancellation.
    let db = open_with(&killed, options).unwrap();
    all_others_wait();
    save.armed.store(true, SeqCst);
    std::thread::scope(|scope| {
        scope.spawn(|| finish(&db));
        save.reached.recv().unwrap();
        db.cancel();
        save.go.send(()).unwrap();
    });
    let search = job(&db, &JobName::FreePageRecovery).state;
    assert!(
        matches!(&search, JobState::Failed(contextdb::Failure::Other(e)) if matches!(**e, Error::QueryCanceled)),
        "{search:?}"
    );

    let answer = db.execute("VACUUM", &params! {}).map(drop);
    assert!(
        answer.is_ok(),
        "a cancelled search is made again: {answer:?}"
    );
    let search = job(&db, &JobName::FreePageRecovery).state;
    assert!(matches!(search, JobState::Done), "{search:?}");
}

/// Half the file is free, and another thread saves a row before each step of `VACUUM`: when a
/// step saves, the writer already waits for its turn.
#[cfg(target_os = "linux")]
#[test]
fn vacuum_answers_beside_a_thread_that_writes() {
    let mut options = DatabaseOpenOptions::default();
    let beside = Arc::new(AtomicBool::new(false));
    let writing = beside.clone();
    options.storage = Some(storage(move |call| {
        let writer = std::thread::current().name() == Some("writer");
        if matches!(call, support::Call::Sync) && !writer && writing.load(SeqCst) {
            all_others_wait();
        }
    }));
    let (folder, db) = working("vacuum-beside-writes", options);
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    fill_table(&db, "kept");
    run(&db, "DROP TABLE big");
    finish(&db);
    let file = std::fs::metadata(folder.join("data")).unwrap().len();
    let answer = std::thread::scope(|scope| {
        beside.store(true, SeqCst);
        let writer = std::thread::Builder::new().name("writer".into());
        let writes = writer.spawn_scoped(scope, || {
            for n in (1..=50).cycle().take_while(|_| beside.load(SeqCst)) {
                let row = params! {"id" => n, "body" => letters(n, 800)};
                db.execute("UPDATE kept SET body = $body WHERE id = $id", &row)
                    .unwrap();
            }
        });
        let answer = shown(&db, "VACUUM").remove(0);
        beside.store(false, SeqCst);
        writes.unwrap().join().unwrap();
        answer
    });
    assert!(
        whole(&answer, "given_back_bytes") as u64 > file / 4,
        "most of the free half goes back to the disk: {answer:?} of {file} bytes"
    );
}

/// `VACUUM` waits while the program holds nearly all the memory, and `cancel` ends it.
#[cfg(target_os = "linux")]
#[test]
fn a_vacuum_that_waits_for_memory_can_be_cancelled() {
    let (_, db) = working("vacuum-without-memory", DatabaseOpenOptions::default());
    run(&db, NO_POLL);
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    finish(&db);
    db.set_memory_limit((opening::open_floor() + (3 << 20)) as u64)
        .unwrap();
    // Large results until none fits, then small ones.
    let mut kept = Vec::new();
    for query in ["SELECT * FROM big", "SELECT id FROM big WHERE id < 20"] {
        while let Ok(result) = db.execute(query, &params! {}) {
            kept.push(result);
        }
    }
    let answer = std::thread::scope(|scope| {
        let vacuum = scope.spawn(|| db.execute("VACUUM", &params! {}).map(drop));
        all_others_wait();
        let waits = waits_for(&db, &JobName::Compaction);
        db.cancel();
        all_others_wait(); // it has ended, or waits on
        kept.clear();
        let answer = vacuum.join().unwrap();
        assert!(matches!(waits[..], [WaitsFor::Memory { .. }]), "{waits:?}");
        answer
    });
    assert!(matches!(answer, Err(Error::QueryCanceled)), "{answer:?}");
}

/// The records of a dropped table are being removed: their job is not done.
#[test]
fn a_job_at_work_is_not_done() {
    let (save, options) = stopping_a_save();
    let (_, db) = working("at-work", options);
    run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    fill_table(&db, "big");
    finish(&db);
    save.armed.store(true, SeqCst);
    run(&db, "DROP TABLE big");
    save.reached.recv().unwrap(); // the first of them are at their save
    let at_work = job(&db, &JobName::DroppedRecords).state;
    save.go.send(()).unwrap();
    assert!(matches!(at_work, JobState::MoreToDo), "{at_work:?}");
    finish(&db);
    let after = job(&db, &JobName::DroppedRecords).state;
    assert!(matches!(after, JobState::Done), "{after:?}");
}

/// A row deleted from a table that declares `RETAIN` leaves no version: a job removes those it
/// had, with no other statement.
#[cfg(target_os = "linux")]
#[test]
fn a_deleted_rows_versions_are_removed_by_themselves() {
    let (_, options) = still_clock();
    let (_, db) = working("deleted-versions", options);
    run(
        &db,
        "CREATE TABLE kept (id INT PRIMARY KEY, n INT) RETAIN 2 DAYS",
    );
    run(&db, "INSERT INTO kept VALUES (1, 0)");
    run(&db, "UPDATE kept SET n = 1");
    all_others_wait(); // `finish` could leave a wake for every job behind
    let removed = || job(&db, &JobName::DroppedRecords).finished;
    assert_eq!(removed(), 0);
    run(&db, "DELETE FROM kept");
    all_others_wait();
    assert_ne!(removed(), 0);
}

/// Nothing has happened since the last look when a job looks again. Its state is what a person and
/// the file for other programs show, and a look that finds nothing leaves it alone.
#[test]
fn a_look_that_finds_nothing_is_no_work() {
    let (runs, mut options) = stopping_runs();
    options.hold_background_work();
    let (_, db) = working("idle-look", options);
    run(&db, "CREATE TABLE kept (id INT PRIMARY KEY)");
    for _ in 0..2 {
        finish(&db);
        runs.now.fetch_add(100_000, SeqCst);
    }
    let looks = |db: &Database| {
        let jobs = db.maintenance_jobs().unwrap();
        let rests = |job: &&MaintenanceJob| matches!(&job.state, JobState::Waits(on) if matches!(on[..], [WaitsFor::Interval { .. }]));
        jobs.iter().filter(rests).count()
    };
    let before = looks(&db);
    assert!(before > 0, "a job looks again after an interval");
    runs.closed.store(true, SeqCst);
    std::thread::scope(|scope| {
        let (db, reached, go) = (&db, runs.reached, runs.go);
        scope.spawn(move || {
            while reached.recv().unwrap() {
                let during = looks(db);
                go.send(()).unwrap();
                assert_eq!(during, before, "a job that only looks shows as work");
            }
        });
        db.step_background_work().unwrap();
        runs.told.send(false).unwrap();
    });
}

#[test]
fn show_schedules_and_show_sinks_refuse_a_writer_report_over_the_memory_limit() {
    if let Some(role) = role() {
        let db = open(&role.folder);
        run(&db, "CREATE SCHEDULE beat EVERY 60 SECONDS");
        run(&db, "CREATE SINK audit TYPE callback");
        // Expiry jobs enlarge the report without adding rows to either SHOW.
        for n in 0..32 {
            let table = format!("archive_{n}_{}", "a".repeat(48));
            run(
                &db,
                &format!("CREATE TABLE {table} (id INT PRIMARY KEY) RETAIN 1 SECONDS"),
            );
        }
        finish(&db);
        say("published");
        hear();
        close(db);
        return;
    }
    let path = folder("job-report-memory");
    let mut writer = Child::start(
        "show_schedules_and_show_sinks_refuse_a_writer_report_over_the_memory_limit",
        "writer",
        &path,
    );
    writer.expect("published");
    let limit = opening::reader_charge(&path, None) + (20 << 10);
    let tight = open_reader(&path, Some(limit));
    let roomy = open_reader(&path, None);
    let Error::MemoryLimitExceeded {
        requested_bytes: report_bytes,
        ..
    } = refusal(&tight, "SHOW MAINTENANCE_JOBS")
    else {
        panic!("expected a memory refusal reading the job report");
    };
    let reports = [
        ("SHOW SCHEDULES", "running"),
        ("SHOW SINKS", "waiting_for_code"),
    ];
    for (sql, state) in reports {
        assert_eq!(shown(&roomy, sql)[0]["state"], text(state), "{sql}");
        let error = refusal(&tight, sql);
        let Error::MemoryLimitExceeded {
            limit_bytes,
            requested_bytes,
            available_bytes,
            help: hint,
            ..
        } = &error
        else {
            panic!("{sql}: {error:?}");
        };
        assert_eq!(*requested_bytes, report_bytes, "{sql}: {error}");
        assert_eq!(*limit_bytes, limit as u64, "{sql}");
        assert!(requested_bytes > available_bytes, "{sql}: {error}");
        assert!(
            hint.to_string().contains("ReadLimits::memory"),
            "{sql}: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains(&limit.to_string()) && message.contains(&hint.to_string()),
            "{sql}: {message}"
        );
    }
    writer.end();
    // The same reader has room for both answers without the writer's report.
    for (sql, _) in reports {
        assert_eq!(shown(&tight, sql)[0]["state"], text("unknown"), "{sql}");
    }
}

/// The program beside the shell: one sink waits for an answer, and the code of another has said
/// what must not outlive a PURGE.
fn watched_program(folder: &std::path::Path) {
    let db = Database::open(folder).unwrap();
    let calls = asking(&db, "asked");
    let first = AtomicBool::new(true);
    let code = db.connect_sink("quoting", None, move |_, _, response| {
        if first.swap(false, SeqCst) {
            response.failure(SinkError::Transient("no answer for blue heron".into()));
        } else {
            response.success();
        }
    });
    drop(code.unwrap());
    insert_row(&db, "fed", 1);
    let (event, _out) = call_for(&calls, 1, "the only event");
    say(event.event_id);
    hear();
    run(&db, "PURGE FROM fed");
    wait_to_be_killed("purged");
}

#[test]
fn a_shell_beside_the_program_sees_its_jobs() {
    if let Some(role) = role() {
        return watched_program(&role.folder);
    }
    let (folder, db) = held("shell-beside", DatabaseOpenOptions::default());
    feed(&db, &["asked", "quoting"]);
    close(db);
    let shell = ReadSession::open(&folder, ReadLimits::default()).unwrap();
    let nobody_runs = |when: &str| {
        let refused = refusal(&shell, "SHOW MAINTENANCE_JOBS");
        assert!(
            matches!(refused, Error::JobsUnknown { .. }),
            "{when}: {refused:?}"
        );
    };
    nobody_runs("before a program has the store open");
    let mut program = Child::start(
        "a_shell_beside_the_program_sees_its_jobs",
        "program",
        &folder,
    );
    let event_id = program.line().expect("the event that is out");
    let words = "blue heron";
    // The program writes how its jobs stand after they have changed: look until it has.
    loop {
        let jobs = shown(&shell, "SHOW MAINTENANCE_JOBS");
        let told = |sink: &str, column: &str, says: &str| {
            let row = jobs.iter().find(|row| word(row, "job") == sink);
            row.is_some_and(|row| matches!(&row[column], Value::Text(text) if text.contains(says)))
        };
        if told(
            "sink asked",
            "waits_for",
            &format!("response to {event_id}"),
        ) && told("sink quoting", "last_failure", words)
        {
            break;
        }
        std::thread::yield_now();
    }
    let file = || std::fs::read(folder.join("jobs")).unwrap();
    let quoted = |bytes: Vec<u8>| String::from_utf8_lossy(&bytes).contains(words);
    assert!(quoted(file()), "the file holds what the code said");
    program.ask("purge", "purged");
    assert!(!quoted(file()), "a PURGE answers when the words are gone");
    program.kill();
    nobody_runs("after the program was killed");
}

/// A folder in the place of the report refuses every write of it.
#[test]
fn a_purge_leaves_a_report_that_names_no_value_as_it_is() {
    let (folder, db) = held("report-without-values", DatabaseOpenOptions::default());
    feed(&db, &["asked"]);
    insert_row(&db, "fed", 1);
    std::fs::create_dir(folder.join("jobs")).unwrap();
    finish(&db);
    run(&db, "PURGE FROM fed");
    close(db);
}

/// A run of a SQL sink stops with its read open, and a PURGE ends that read.
#[cfg(target_os = "linux")]
#[test]
fn a_sql_delivery_whose_read_a_purge_ends_is_made_again() {
    let (runs, options) = stopping_runs();
    let (_, db) = working("purge-ends-a-delivery", options);
    db.run_all(&[
        "CREATE TABLE aside (id INT PRIMARY KEY)",
        "CREATE TABLE fed (id INT PRIMARY KEY)",
        "CREATE TABLE copied (id INT PRIMARY KEY)",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($fed.id)'",
        "CREATE EVENT TYPE added WHEN INSERT ON fed",
        "CREATE SINK copying FUNCTION copy",
        "CREATE ROUTE to_copying EVENT added TO copying",
        "INSERT INTO aside VALUES (1)",
    ]);
    finish(&db);
    runs.closed.store(true, SeqCst);
    insert_row(&db, "fed", 1);
    runs.reached.recv().unwrap(); // only the sink has work
    runs.closed.store(false, SeqCst);
    run(&db, "PURGE FROM aside");
    drop(runs.go);
    all_others_wait();
    assert_eq!(ids(&db, "SELECT id FROM copied"), [1]);
    close(db);
}

/// A DELETE while the pass of a VACUUM runs may free pages behind it.
#[cfg(target_os = "linux")]
#[test]
fn a_delete_during_a_vacuum_is_looked_at_after_it() {
    let (runs, options) = stopping_runs();
    let (_, db) = working("delete-during-vacuum", options);
    run(&db, "CREATE TABLE fed (id INT PRIMARY KEY)");
    insert_row(&db, "fed", 1);
    for _ in 0..2 {
        run(&db, "VACUUM"); // two leave the next one nothing to move
        finish(&db);
    }
    runs.closed.store(true, SeqCst);
    std::thread::scope(|scope| {
        let (db, closed, reached, go) = (&db, runs.closed, runs.reached, runs.go);
        scope.spawn(move || {
            reached.recv().unwrap();
            closed.store(false, SeqCst);
            run(db, "DELETE FROM fed");
            all_others_wait(); // the worker has heard of the DELETE
            drop(go);
        });
        run(db, "VACUUM");
    });
    all_others_wait();
    let waits = waits_for(&db, &JobName::Compaction);
    assert!(
        matches!(waits[..], [WaitsFor::Interval { .. }]),
        "{waits:?}"
    );
    close(db);
}

/// Every way into the store that takes more than one lock is gone once, with jobs under way. A
/// lock taken out of order panics in this build: here, or in a job, which then says `failed`.
#[test]
fn locks_are_taken_in_one_order() {
    let (now, mut options) = still_clock();
    options.schedule("tidy", |save| {
        save.execute("INSERT INTO tidied VALUES (1)", &params! {})
            .map(drop)
    });
    // The code writes another store too, whose locks have an order of their own.
    let (_, other) = working("lock-order-beside", DatabaseOpenOptions::default());
    run(&other, "CREATE TABLE log (id INT PRIMARY KEY)");
    let other = Arc::new(other);
    let log = other.clone();
    options.trigger("seen", move |save, context| {
        let row = params! {"id" => context.values["id"].clone()};
        let tx = log.transaction()?;
        tx.execute(
            "INSERT INTO log VALUES ($id) ON CONFLICT (id) DO NOTHING",
            &row,
        )?;
        tx.commit()?;
        save.execute("UPDATE counter SET n = n + 1", &params! {})
            .map(drop)
    });
    let (_, db) = working("lock-order", options);
    run(&db, "CREATE TABLE counter (id INT PRIMARY KEY, n INT)");
    run(&db, "INSERT INTO counter VALUES (1, 0)");
    feed(&db, &["asked"]);
    db.run_all(&[
        "CREATE TRIGGER seen ON fed WHEN INSERT",
        "CREATE TABLE tidied (id INT PRIMARY KEY)",
        "CREATE SCHEDULE tidy EVERY '10 seconds' EXECUTE CALLBACK tidy",
        "CREATE TABLE copied (id INT PRIMARY KEY) RETAIN 1 SECONDS",
        "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($fed.id)'",
        "CREATE SINK copying FUNCTION copy",
        "CREATE ROUTE to_copying EVENT added TO copying",
    ]);
    let calls = asking(&db, "asked");
    let tx = db.transaction().unwrap();
    for id in 1..=4 {
        let row = params! {"id" => id};
        tx.execute("INSERT INTO fed VALUES ($id)", &row).unwrap();
    }
    db.maintenance_jobs().unwrap(); // with staged work beside it
    tx.commit().unwrap();
    call_for(&calls, 1, "in order").1.success();
    call_for(&calls, 2, "in order").1.skip("nothing to do");
    let (third, _) = call_for(&calls, 3, "in order");
    let id = third.event_id;
    run(&db, &format!("ALTER SINK asked SKIP EVENT '{id}'"));
    call_for(&calls, 4, "past the event that was skipped");
    db.seek_sink("asked", Some(id)).unwrap();
    call_for(&calls, 3, "where it was sent");
    now.fetch_add(10, SeqCst);
    let connection = db.connect_sink("asked", None, |_, _, response| response.success());
    db.set_memory_limit(256 << 20).unwrap();
    db.set_disk_limit(1 << 30).unwrap();
    finish(&db);
    for statement in [
        "SHOW SINKS",
        "SHOW SCHEDULES",
        "SHOW MAINTENANCE_JOBS",
        "ALTER SINK asked RESUME",
        "ALTER SCHEDULE tidy RESUME",
        "DELETE FROM fed WHERE id = 1",
        "VACUUM",
        "PURGE FROM fed",
        "DROP ROUTE to_asked",
        "DROP SINK asked",
        "DROP SCHEDULE tidy",
        "DROP TABLE tidied",
    ] {
        run(&db, statement);
    }
    connection.unwrap().disconnect();
    finish(&db);
    let jobs = db.maintenance_jobs().unwrap();
    let failed: Vec<_> = jobs
        .iter()
        .filter(|job| matches!(job.state, JobState::Failed(_)))
        .collect();
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(int(&db, "SELECT n FROM counter"), 4, "one for each row fed");
    assert_eq!(
        int(&*other, "SELECT COUNT(*) FROM log"),
        4,
        "in both stores"
    );
    close(db);
}

#[test]
fn an_unreadable_report_names_the_running_writer() {
    if let Some(role) = role() {
        let reader = ReadSession::open(&role.folder, ReadLimits::default()).unwrap();
        let error = refusal(&reader, "SHOW MAINTENANCE_JOBS");
        assert!(matches!(error, Error::JobsNotWritten { .. }), "{error}");
        assert_eq!(error.note().as_deref(), Some("the drive may be full"));
        say("report refused");
        return;
    }
    let (folder, db) = held("broken-report", DatabaseOpenOptions::default());
    std::fs::write(folder.join("jobs"), b"{").unwrap();
    let mut reader = Child::start(
        "an_unreadable_report_names_the_running_writer",
        "reader",
        &folder,
    );
    reader.expect("report refused");
    reader.end();
    close(db);
}

/// All hundred deliveries become ready together. While the first save is stopped, the
/// others get a chance to pin its pages. Count growth at each resize, before compaction.
#[cfg(target_os = "linux")]
#[test]
fn a_hundred_ready_sinks_do_not_pin_a_hundred_saves() {
    let (save, options) = stopping_a_save();
    let peak = &save.peak;
    let (folder, db) = held("ready-sinks", options);
    let names = hundred();
    feed(&db, &names.iter().map(String::as_str).collect::<Vec<_>>());
    let events: Vec<_> = names.iter().map(|name| answering(&db, name)).collect();
    insert_row(&db, "fed", 1);
    let before = data_file(&folder);
    peak.store(before, SeqCst);
    save.armed.store(true, SeqCst);
    let examined = std::thread::scope(|scope| {
        scope.spawn(|| finish(&db));
        save.reached.recv().unwrap();
        all_others_wait();
        let read = db
            .event_bus_status()
            .unwrap()
            .sinks
            .iter()
            .filter_map(|sink| sink.metrics.entries_examined)
            .sum::<u64>();
        save.go.send(()).unwrap();
        read
    });
    assert_eq!(
        examined, 2,
        "each examined entry needs a view until its turn to save"
    );
    for event in events {
        assert_eq!(id_of(&event.try_recv().unwrap()), 1);
    }
    let pages = (peak.load(SeqCst) - before) / 4096;
    assert!(
        pages < 512,
        "{pages} extra pages for one row sent to a hundred sinks"
    );
}

/// One backlog, one wake per answer. Asking for a new maintenance pass between
/// answers would wake every unrelated job too, and they may take the idle threads.
#[cfg(target_os = "linux")]
fn delivery_threads(name: &str) -> (usize, usize) {
    let (save, options) = stopping_a_save();
    let (_, db) = working(name, options);
    run(&db, NO_POLL);
    feed(&db, &["copying"]);
    let (tell, calls) = channel();
    db.connect_sink("copying", None, move |_, event, response| {
        tell.send((id_of(&event), std::thread::current().id(), response))
            .unwrap();
    })
    .unwrap();
    let (mut writers, mut callbacks) = (HashSet::new(), HashSet::new());
    let main = std::thread::current().id();
    run(
        &db,
        "INSERT INTO fed VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12)",
    );
    for id in 1..=12 {
        all_others_wait();
        let (given, thread, response) = calls.try_recv().expect("one call after each wake");
        assert_eq!(given, id);
        callbacks.insert(thread);
        let writer = save.syncs.lock().unwrap().drain(..).rfind(|&t| t != main);
        writers.insert(writer.expect("saved the delivery"));
        response.success();
    }
    finish(&db);
    assert_eq!(db.sink_metrics("copying").unwrap().delivered, Some(12));
    (writers.len(), callbacks.len())
}

#[cfg(target_os = "linux")]
#[test]
fn a_sink_reuses_threads_to_save_its_deliveries() {
    let (writers, _) = delivery_threads("reuse-saves");
    assert!(writers < 12, "a fresh thread for every save");
}

#[cfg(target_os = "linux")]
#[test]
fn a_sink_reuses_threads_to_call_the_program() {
    let (_, calls) = delivery_threads("reuse-calls");
    assert!(calls < 12, "a fresh thread for every call");
}

#[cfg(target_os = "linux")]
#[test]
fn idle_delivery_threads_end_with_the_store() {
    // A thread keeps its sender until its thread-local storage is destroyed.
    thread_local! {
        static HERE: std::cell::OnceCell<Sender<()>> = const { std::cell::OnceCell::new() };
    }
    let (run, saves) = channel();
    let (call, calls) = channel();
    let main = std::thread::current().id();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage(move |access| {
        if matches!(access, Call::Sync) && std::thread::current().id() != main {
            HERE.with(|here| {
                here.get_or_init(|| run.clone());
            });
            run.send(()).unwrap();
        }
    }));
    let (_, db) = held("idle-threads", options);
    feed(&db, &["copying"]);
    db.connect_sink("copying", None, move |_, _, response| {
        HERE.with(|here| {
            here.get_or_init(|| call.clone());
        });
        call.send(()).unwrap();
        response.success();
    })
    .unwrap();
    insert_row(&db, "fed", 1);
    finish(&db);
    assert!(saves.try_iter().count() > 0);
    calls.try_recv().unwrap();
    close(db);
    all_others_wait();
    for heard in [saves, calls] {
        assert_eq!(
            heard.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
    }
}

/// The first sink returned without answering. The program hands its response
/// to another sink, whose code unwinds on the thread the first sink used.
#[cfg(target_os = "linux")]
#[test]
fn a_response_dropped_during_another_sinks_panic_counts_as_dropped() {
    let (_, db) = held("drop-during-another-panic", still_clock().1);
    feed(&db, &["first", "second"]);
    let first = asking(&db, "first");
    insert_row(&db, "fed", 1);
    finish(&db);
    all_others_wait();
    let (_, response) = first.try_recv().unwrap();
    let pending = Mutex::new(Some(response));
    db.connect_sink("second", None, move |_, _, _response| {
        let _earlier = pending.lock().unwrap().take().unwrap();
        panic!("the second sink failed");
    })
    .unwrap();
    finish(&db);
    assert_eq!(failures(&db, "SINKS", "second"), 1);
    assert_eq!(failures(&db, "SINKS", "first"), 1);
    assert_eq!(db.sink_metrics("first").unwrap().uncertain, 1);
}

/// Fill both places if callbacks are wrongly counted as runs. A sink connected
/// only after both calls have started must still get its entire backlog.
#[cfg(target_os = "linux")]
#[test]
fn calls_that_never_return_take_no_places_from_ready_sinks() {
    let (_, db) = working("calls-without-places", DatabaseOpenOptions::default());
    run(&db, NO_POLL);
    feed(&db, &["left", "right", "free"]);
    let (started, inside) = channel();
    let (go, wait) = channel::<()>();
    let wait = Arc::new(Mutex::new(wait));
    for name in ["left", "right"] {
        let (started, wait) = (started.clone(), wait.clone());
        db.connect_sink(name, None, move |_, _, response| {
            started.send(name).unwrap();
            wait.lock().unwrap().recv().ok();
            response.success();
        })
        .unwrap();
    }
    insert_row(&db, "fed", 1);
    all_others_wait();
    let mut hung = inside.try_iter().collect::<Vec<_>>();
    hung.sort_unstable();
    assert_eq!(hung, ["left", "right"]);
    let free = answering(&db, "free");
    insert_row(&db, "fed", 2);
    all_others_wait();
    let delivered: Vec<_> = free.try_iter().map(|event| id_of(&event)).collect();
    drop(go);
    finish(&db);
    assert_eq!(delivered, [1, 2]);
}

#[test]
fn another_program_sees_a_suspended_schedule_in_both_reports() {
    if let Some(role) = role() {
        let reader = open_reader(&role.folder, None);
        assert_eq!(
            shown(&reader, "SHOW SCHEDULES")[0]["state"],
            text("suspended")
        );
        assert_eq!(
            reader.event_bus_status().unwrap().schedules[0].state,
            contextdb::ScheduleState::Suspended
        );
        return;
    }
    let (now, mut options) = still_clock();
    options.schedule("advance", |_| {
        Err(Error::Raised {
            message: "down".into(),
        })
    });
    let (path, db) = held("suspended-schedule", options);
    run(
        &db,
        "CREATE SCHEDULE beat EVERY 10 SECONDS EXECUTE CALLBACK advance SUSPEND_AFTER_FAILURES 1",
    );
    now.fetch_add(10, SeqCst);
    finish(&db);
    assert_eq!(waits_for(&db, &schedule("beat")), [WaitsFor::Resume]);
    Child::start(
        "another_program_sees_a_suspended_schedule_in_both_reports",
        "reader",
        &path,
    )
    .end();
}
