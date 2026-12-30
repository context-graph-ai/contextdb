//! Kills, failed writes and damaged files for the subject of `behaviour/background_jobs.rs`.

use crate::support;
use crate::support::background_jobs::*;
use contextdb::{Database, WrapStorage, params};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};
use support::*;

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
