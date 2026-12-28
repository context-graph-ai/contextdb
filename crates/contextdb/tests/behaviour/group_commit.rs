//! Writes that stand in the line together share one wait for the disk, and each has the answer it
//! would have had alone.

use crate::support;
use crate::support::group_commit::*;
use contextdb::{Database, DatabaseOpenOptions, Error, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc::{TryRecvError, channel};
use support::{Call, Run, all_others_wait, ids, run, runs};

/// A `COMMIT` of many rows is checked, which may take long, once those before it have their answer.
/// The check refuses this one, for the first has taken its key.
#[test]
fn a_large_commit_is_checked_after_those_before_it_are_saved() {
    let (_, db, disk) = open("group-large");
    let many: Vec<_> = (2..103).map(|id| format!("({id}, 0)")).collect();
    let many = format!("INSERT INTO notes VALUES {}", many.join(", "));
    let checked_first = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let first = "INSERT INTO notes VALUES (2, 0)";
        let (mut asked, stop) = in_line(scope, &db, &disk, &[first]);
        let large = say_commit(scope, &db, &many);
        let checked = checked_first.clone();
        disk.watch(move |call| {
            if matches!(call, Call::Sync) && runs(&["refusal_once_saved"]) {
                checked.store(true, SeqCst);
            }
            Ok(())
        });
        stop.go.send(()).unwrap();
        let refused = large.join().unwrap();
        assert!(
            matches!(refused, Err(Error::UniqueViolation { .. })),
            "{refused:?}"
        );
        all_saved(std::mem::take(&mut asked));
    });
    assert!(!checked_first.load(SeqCst));
}

/// The code of a trigger is still at work, and all the writes before it in the line have their answers.
#[test]
fn no_write_waits_for_the_code_of_the_trigger_of_another() {
    let (code, in_code) = stop();
    let mut options = DatabaseOpenOptions::default();
    options.trigger("slow", move |_, _| {
        code();
        Ok(())
    });
    let (_, db, disk) = open_with("group-code", options);
    db.run_all(&[
        "CREATE TABLE coded (id INT PRIMARY KEY)",
        "CREATE TRIGGER slow ON coded WHEN INSERT",
    ]);
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (3, 0)",
            "INSERT INTO notes VALUES (4, 0)",
            "INSERT INTO coded VALUES (1)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        in_code.reached.recv().unwrap();
        all_others_wait();
        let answered = asked[1..4].iter().all(|asked| asked.is_finished());
        in_code.go.send(()).unwrap();
        all_saved(asked);
        assert!(answered);
    });
}

/// The first of two changes a row and the second finds it so. The second, asked for by `say`, has
/// no answer before the first is on the disk.
fn answer_once_saved(name: &str, [first, second]: [&str; 2], say_second: Say) -> Answer {
    let (_, db, disk) = open(name);
    std::thread::scope(|scope| {
        let (mut asked, stop) = in_line(scope, &db, &disk, &[first]);
        let second = say_second(scope, &db, second);
        let shared = disk.stop_at_wait();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap(); // the first is not on the disk yet
        all_others_wait();
        let early = second.is_finished();
        shared.go.send(()).unwrap();
        all_saved(std::mem::take(&mut asked));
        let answer = second.join().unwrap();
        assert!(!early, "told before what it rests on was saved: {answer:?}");
        answer
    })
}

#[test]
fn a_write_that_finds_no_row_waits_for_the_delete_it_saw() {
    let writes = [
        "DELETE FROM notes WHERE id = 1",
        "UPDATE notes SET n = 5 WHERE id = 1",
    ];
    let answer = answer_once_saved("group-no-row", writes, say);
    assert_eq!(answer.unwrap(), 0);
}

#[test]
fn a_refusal_waits_for_the_row_it_saw() {
    let writes = [
        "INSERT INTO notes VALUES (2, 0)",
        "INSERT INTO notes VALUES (2, 1)",
    ];
    let answer = answer_once_saved("group-refusal", writes, say);
    assert!(matches!(answer, Err(Error::UniqueViolation { .. })));
}

#[test]
fn a_commit_is_refused_for_a_row_that_still_waits() {
    let writes = [
        "INSERT INTO notes VALUES (2, 0)",
        "INSERT INTO notes VALUES (2, 1)",
    ];
    let answer = answer_once_saved("group-commit-refusal", writes, say_commit);
    assert!(matches!(answer, Err(Error::UniqueViolation { .. })));
}

/// The runs of `INSERT INTO notes` that `SHOW STATEMENT_STATISTICS` counts, and their rows.
fn inserts_counted(db: &Database) -> [Value; 2] {
    let shown = db
        .execute("SHOW STATEMENT_STATISTICS", &params! {})
        .unwrap();
    let of_notes = |row: &&Vec<Value>| matches!(&row[0], Value::Text(form) if form.starts_with("INSERT INTO notes"));
    let found = shown.rows().iter().find(of_notes);
    found.map_or([0, 0].map(Value::Int64), |row| {
        [row[1].clone(), row[2].clone()]
    })
}

#[test]
fn a_write_is_counted_once_it_is_on_the_disk() {
    let (_, db, disk) = open("group-counted");
    run(&db, "RESET STATEMENT_STATISTICS");
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (3, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        let shared = disk.stop_at_wait();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap();
        all_others_wait();
        let counted = inserts_counted(&db);
        shared.go.send(()).unwrap();
        all_saved(asked);
        assert_eq!(counted, [0, 0].map(Value::Int64));
    });
    assert_eq!(inserts_counted(&db), [2, 2].map(Value::Int64));
}

/// The call is counted, as that of any statement that is refused.
#[test]
fn the_rows_of_a_write_that_is_not_saved_are_not_counted() {
    let (_, db, disk) = open_with_coded("group-not-counted");
    run(&db, "RESET STATEMENT_STATISTICS");
    without_room(&db, &disk);
    assert_eq!(inserts_counted(&db), [1, 0].map(Value::Int64));
}

/// A delivery waits for the disk when `PURGE` of its row stands in the line. Once `PURGE` has
/// answered, the code of the sink is not called with that row.
#[test]
fn an_erased_row_is_not_handed_out() {
    let (_, db, disk) = open_with("group-erased", DatabaseOpenOptions::default());
    db.run_all(&[
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK s",
        "CREATE ROUTE r EVENT added TO s",
    ]);
    let purged = Arc::new(AtomicBool::new(false));
    let (told, calls) = channel();
    let seen = purged.clone();
    let connected = db.connect_sink("s", None, move |_, event, response| {
        told.send((row_of(&event).clone(), seen.load(SeqCst), response))
            .ok();
    });
    let _connected = connected.unwrap();
    run(&db, "INSERT INTO notes VALUES (2, 0), (3, 0)");
    let (_, _, first) = calls.recv().unwrap();
    all_others_wait();
    std::thread::scope(|scope| {
        let (asked, stop) = in_line(scope, &db, &disk, &["UPDATE notes SET n = 1 WHERE id = 1"]);
        first.success();
        all_others_wait(); // the delivery of row 3 stands in the line
        let delivery = disk.stop_at_wait();
        stop.go.send(()).unwrap();
        delivery.reached.recv().unwrap();
        let (db, purged) = (&db, &purged);
        let purge = ask(scope, "purge", move || {
            let erased = db.execute("PURGE FROM notes WHERE id = 3", &params! {})?;
            purged.store(true, SeqCst);
            Ok(erased.rows_affected())
        });
        delivery.go.send(()).unwrap();
        assert_eq!(purge.join().unwrap().unwrap(), 1);
        all_saved(asked);
        all_others_wait();
        for (row, after_purge, _) in calls.try_iter() {
            assert!(
                !after_purge,
                "the code was called with the erased row {row:?}"
            );
        }
    });
}

#[test]
fn nobody_hears_of_a_write_that_waits_for_the_disk() {
    let (_, db, disk) = open_with("group-early", DatabaseOpenOptions::default());
    let (calls, _connected) = with_sink(&db);
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (3, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        let shared = disk.stop_at_wait();
        let notices = db.subscribe().unwrap();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap();
        all_others_wait();
        let early = (
            notes(&db),
            notices.try_iter().count(),
            calls.try_recv().map(drop),
        );
        shared.go.send(()).unwrap();
        all_saved(asked);
        // The notice is that of the write that held the line up.
        assert_eq!(early, (vec![1], 1, Err(TryRecvError::Empty)));
        assert_eq!(*row_of(&calls.recv().unwrap().0), Value::Int64(2));
    });
}

#[test]
fn the_notice_of_a_write_is_there_with_its_answer() {
    let (_, db, disk) = open("group-notice");
    std::thread::scope(|scope| {
        let (mut asked, stop) = in_line(scope, &db, &disk, &[]);
        let notices = db.subscribe().unwrap();
        let db = &db;
        asked.push(ask(scope, "first", move || {
            let done = db.execute("INSERT INTO notes VALUES (2, 0)", &params! {})?;
            // Its own, behind that of the write that held the line up.
            assert_eq!(notices.try_iter().take(2).count(), 2);
            Ok(done.rows_affected())
        }));
        asked.push(say(scope, db, "INSERT INTO notes VALUES (3, 0)"));
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
}

#[test]
fn the_writes_of_a_group_are_told_in_the_order_of_their_commits() {
    let (_, db, disk) = open("group-notices");
    let notices = db.subscribe().unwrap();
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "UPDATE notes SET n = 1 WHERE id = 1",
            "DELETE FROM notes WHERE id = 2",
            "INSERT INTO notes VALUES (3, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    let commits: Vec<_> = notices.try_iter().map(|notice| notice.commit).collect();
    assert_eq!(commits.len(), 5);
    assert!(commits.is_sorted_by(|one, next| one < next), "{commits:?}");
}

/// Eight groups of two, with a write between them that is saved alone.
#[test]
fn groups_one_behind_the_other_are_told_in_the_order_of_their_commits() {
    let (_, db, disk) = open_with_coded("group-notices-of-groups");
    let notices = db.subscribe().unwrap();
    let all: Vec<_> = (1..=8)
        .flat_map(|round| {
            [
                format!("INSERT INTO notes VALUES ({}, 0)", 2 * round),
                format!("INSERT INTO notes VALUES ({}, 0)", 2 * round + 1),
                format!("INSERT INTO coded VALUES ({round})"),
            ]
        })
        .collect();
    std::thread::scope(|scope| {
        let all: Vec<_> = all.iter().map(String::as_str).collect();
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 16);
    let commits: Vec<_> = notices.try_iter().map(|notice| notice.commit).collect();
    assert_eq!(commits.len(), 25);
    assert!(commits.is_sorted_by(|one, next| one < next), "{commits:?}");
}

#[test]
fn a_row_that_has_expired_is_deleted_once_it_is_saved() {
    let (_, db, _) = open_with("group-expired", DatabaseOpenOptions::default());
    db.run_all(&[
        // Only a commit wakes the job that deletes it.
        "SET MAINTENANCE_POLL_INTERVAL 86400 SECONDS",
        "CREATE TABLE seen (id INT PRIMARY KEY, until TIMESTAMP EXPIRES) RETAIN 1 DAYS",
    ]);
    db.finish_background_work().unwrap();
    run(&db, "INSERT INTO seen VALUES (1, '2001-01-01T00:00:00Z')");
    all_others_wait();
    assert_eq!(ids(&db, "SELECT id FROM seen"), [0_i64; 0]);
}

#[test]
fn the_sink_of_a_write_saved_late_hears_of_it() {
    let mut options = DatabaseOpenOptions::default();
    options.trigger("coded", |_, _| Ok(()));
    let (_, db, disk) = open_with("group-late", options);
    db.run_all(&[
        // Only a commit wakes the sink.
        "SET MAINTENANCE_POLL_INTERVAL 86400 SECONDS",
        "CREATE TABLE coded (id INT PRIMARY KEY)",
        "CREATE TRIGGER coded ON coded WHEN INSERT",
    ]);
    let (calls, _connected) = with_sink(&db);
    without_room(&db, &disk);
    all_others_wait();
    assert_eq!(calls.try_recv().map(drop), Err(TryRecvError::Empty));
    disk.without_room(0);
    run(&db, "INSERT INTO aside VALUES (2)");
    assert_eq!(*row_of(&calls.recv().unwrap().0), Value::Int64(2));
}

/// Nothing says that somebody else saves the row, so its writer does.
#[test]
fn a_row_is_saved_though_others_come_and_go_for_ever() {
    let came = while_others_come("group-others-come", GOES_AWAY, 0);
    assert_eq!(came.answer.unwrap(), 1);
    assert_eq!(came.waited, ["row"]);
    assert_eq!(notes(&came.db), [1, 2]);
}

/// The one refused for a reason of its own waits for the row too, and one of the two saves it.
#[test]
fn a_row_is_saved_though_others_are_refused_for_ever() {
    let taken = "INSERT INTO notes VALUES (2, 1)";
    let came = while_others_come("group-others-refused", taken, 0);
    assert_eq!(came.answer.unwrap(), 1);
    let refused = came.of_closer.unwrap();
    assert!(
        matches!(refused, Err(Error::UniqueViolation { .. })),
        "{refused:?}"
    );
    assert_eq!(came.waited.len(), 1, "one tries for all: {:?}", came.waited);
    assert_eq!(notes(&came.db), [1, 2]);
}
