//! The memory and disk limits for the subject of `behaviour/background_jobs.rs`.

use crate::support;
use crate::support::background_jobs::*;
use contextdb::{
    Database, DatabaseOpenOptions, DiskLimit, Error, JobName, JobState, WaitsFor, params,
};
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
#[cfg(target_os = "linux")]
use std::sync::mpsc::{Sender, channel};
#[cfg(target_os = "linux")]
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::*;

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
