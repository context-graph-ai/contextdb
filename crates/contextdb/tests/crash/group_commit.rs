//! Power cuts, failed waits for the disk and panics for the subject of `behaviour/group_commit.rs`.

use crate::support;
use crate::support::group_commit::*;
use contextdb::{Database, DatabaseOpenOptions, params};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use support::{Call, Run, all_others_wait, folder, runs};

/// The file as the disk is sure to have it when the power goes during a wait, and the rows told
/// saved by then.
type Cut = (Vec<u8>, BTreeSet<i64>);

/// The power goes during each wait for the disk of writes that share them. What was told saved by
/// then is in the file that the wait before had put on the disk.
#[test]
fn a_power_cut_during_any_wait_keeps_every_row_told_saved() {
    let (folder_of_store, db, disk) = open("group-power");
    let told = Arc::new(Mutex::new(BTreeSet::<i64>::new()));
    let cuts = Arc::new(Mutex::new(Vec::<Cut>::new()));
    let (told_by_now, cut) = (told.clone(), cuts.clone());
    let (data, on_disk) = (folder_of_store.join("data"), Mutex::new(Vec::new()));
    disk.watch(move |call| {
        if matches!(call, Call::Sync) {
            let told = told_by_now.lock().unwrap().clone();
            let now = std::fs::read(&data)?;
            let before = std::mem::replace(&mut *on_disk.lock().unwrap(), now);
            if !told.is_empty() {
                cut.lock().unwrap().push((before, told));
            }
        }
        Ok(())
    });
    std::thread::scope(|scope| {
        for writer in 1..7_i64 {
            let (db, told) = (&db, &told);
            let writes = move || {
                for id in (0..15).map(|n| writer * 100 + n) {
                    let row = params! {"id" => id};
                    let sql = "INSERT INTO notes VALUES ($id, 0)";
                    db.execute(sql, &row).unwrap();
                    told.lock().unwrap().insert(id);
                }
            };
            scope.spawn(writes);
        }
    });
    let cuts = std::mem::take(&mut *cuts.lock().unwrap());
    assert!(cuts.len() < 90, "no two of 90 writes shared a wait");
    for (at, (file, told)) in cuts.into_iter().enumerate() {
        let folder = folder(&format!("group-power-{at}"));
        std::fs::write(folder.join("data"), file).unwrap();
        let after = Database::open(&folder).unwrap();
        let found = BTreeSet::from_iter(notes(&after));
        let lost: Vec<_> = told.difference(&found).collect();
        assert!(lost.is_empty(), "wait {at}: told saved and lost: {lost:?}");
    }
}

/// The first of two changes a row, the second finds it so, and the first is not saved.
#[test]
fn an_answer_that_rests_on_a_lost_write_is_not_told() {
    let taken = [
        "INSERT INTO notes VALUES (2, 0)",
        "INSERT INTO notes VALUES (2, 1)",
    ];
    let gone = [
        "DELETE FROM notes WHERE id = 1",
        "UPDATE notes SET n = 5 WHERE id = 1",
    ];
    let cases: [(_, _, Say); 3] = [
        ("group-lost-row", gone, say),
        ("group-lost-key", taken, say),
        ("group-lost-commit", taken, say_commit),
    ];
    for (name, [first, second], say_second) in cases {
        let (_, db, disk) = open(name);
        std::thread::scope(|scope| {
            let (mut asked, stop) = in_line(scope, &db, &disk, &[first]);
            asked.push(say_second(scope, &db, second));
            let shared = disk.fail_at_wait();
            stop.go.send(()).unwrap();
            shared.reached.recv().unwrap();
            shared.go.send(()).unwrap();
            answers(asked)[1..].iter().for_each(assert_not_finished);
        });
    }
}

/// A write leaves the wait for the disk to the one behind it, and that one goes away without
/// having written: its clock panics. The first has its answer, and its row is saved.
#[test]
fn a_write_whose_successor_goes_away_is_saved() {
    let behind = "DELETE FROM notes WHERE id = 1";
    let ((at_clock, clock), (code, in_code)) = (stop(), stop());
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(Arc::new(Still(move || {
        if in_thread(behind) {
            at_clock();
            panic!("the clock breaks");
        }
    })));
    options.trigger("slow", move |_, _| {
        code();
        Ok(())
    });
    let (_, db, _disk) = open_with("group-orphan", options);
    db.run_all(&[
        "CREATE TABLE coded (id INT PRIMARY KEY)",
        "CREATE TRIGGER slow ON coded WHEN INSERT",
    ]);
    std::thread::scope(|scope| {
        // Who stands in the line while a trigger's code runs looks at the clock.
        let coded = say(scope, &db, "INSERT INTO coded VALUES (1)");
        in_code.reached.recv().unwrap();
        let first = say(scope, &db, "INSERT INTO notes VALUES (2, 0)");
        let behind = say(scope, &db, behind);
        clock.reached.recv().unwrap();
        in_code.go.send(()).unwrap();
        coded.join().unwrap().unwrap();
        all_others_wait();
        let waited_itself = first.is_finished();
        clock.go.send(()).unwrap();
        behind.join().unwrap_err();
        assert_eq!(first.join().unwrap().unwrap(), 1);
        assert!(!waited_itself);
    });
    assert_eq!(notes(&db), [1, 2]);
}

/// The second of three panics before anything of it is in storage.
#[test]
fn a_panic_while_a_write_is_checked_loses_nobody_elses_row() {
    let second = "INSERT INTO notes VALUES (3, 0)";
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(Arc::new(Still(move || {
        if in_thread(second) && runs(&["stage_events_of_commit"]) {
            panic!("the clock breaks");
        }
    })));
    let (folder, db, disk) = open_with("group-panic-check", options);
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            second,
            "INSERT INTO notes VALUES (4, 0)",
        ];
        let (mut asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        asked.remove(2).join().unwrap_err();
        all_saved(asked);
    });
    assert_eq!(notes_after_opening_again(db, &folder), [1, 2, 4]);
}

/// The second of three panics while its row goes into storage, at a page it has not read before. The
/// third, which reads nothing of its table, is refused.
#[test]
fn a_panic_while_a_write_goes_into_storage_loses_nobody_elses_row() {
    let (folder, db, _) = open("group-panic-storage");
    db.run_all(&[
        "CREATE TABLE cold (id INT PRIMARY KEY, n INT)",
        "CREATE INDEX cold_n ON cold (n)",
        "CREATE TABLE lines (n INT)",
    ]);
    let transaction = db.transaction().unwrap();
    for id in 0..3_000_i64 {
        let sql = "INSERT INTO cold VALUES ($id, $id)";
        transaction.execute(sql, &params! {"id" => id}).unwrap();
    }
    transaction.commit().unwrap();
    db.close().unwrap();
    let (disk, mut options) = (Disk::default(), DatabaseOpenOptions::default());
    options.storage = Some(disk.storage());
    options.hold_background_work();
    let db = Database::open_with_options(&folder, options).unwrap();
    std::thread::scope(|scope| {
        let second = "INSERT INTO cold VALUES (3000, 1500)";
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            second,
            "INSERT INTO lines VALUES (3)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        disk.watch(move |call| {
            let reads = matches!(call, Call::Read(..)) && in_thread(second);
            assert!(
                !(reads && runs(&["store::write::write"])),
                "the disk breaks"
            );
            Ok(())
        });
        stop.go.send(()).unwrap();
        let answers = answers(asked);
        assert!(matches!(answers[1], Ok(Ok(1))), "{answers:?}");
        assert!(answers[2].is_err(), "{answers:?}");
        assert_not_finished(&answers[3]);
    });
    assert_eq!(notes_after_opening_again(db, &folder), [1, 2]);
}

/// The last of three panics inside the commit of the storage library, which then takes no more
/// writes. The two before it wait for that commit.
#[test]
fn a_panic_in_the_librarys_commit_is_told_to_those_who_wait() {
    let (folder, db, disk) = open("group-panic-library");
    std::thread::scope(|scope| {
        let last = "INSERT INTO notes VALUES (4, 0)";
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (3, 0)",
            last,
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        disk.watch(move |call| {
            let writes = matches!(call, Call::Write(..)) && in_thread(last);
            assert!(!writes, "the disk breaks");
            Ok(())
        });
        stop.go.send(()).unwrap();
        let answers = answers(asked);
        assert_not_finished(&answers[1]);
        assert_not_finished(&answers[2]);
        assert!(answers[3].is_err(), "{answers:?}");
    });
    assert_eq!(notes_after_opening_again(db, &folder), [1]);
}

/// The disk ends at the wait of three that stand in the line, and `behind` more join it while
/// that wait goes on.
fn after_a_failed_wait(
    name: &str,
    behind: &[&str],
) -> (PathBuf, Database, Vec<std::thread::Result<Answer>>, u64) {
    let (folder, db, disk) = open(name);
    let answers = std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "UPDATE notes SET n = 1 WHERE id = 2",
            "INSERT INTO notes VALUES (3, 0)",
        ];
        let (mut asked, stop) = in_line(scope, &db, &disk, &all);
        let shared = disk.fail_at_wait();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap();
        asked.extend(behind.iter().map(|sql| say(scope, &db, sql)));
        shared.go.send(()).unwrap();
        answers(asked)
    });
    (folder, db, answers, disk.waits())
}

#[test]
fn a_failed_wait_is_told_to_all_who_shared_it() {
    let (_, _db, answers, _) = after_a_failed_wait("group-disk", &[]);
    assert!(matches!(answers[0], Ok(Ok(1))), "{answers:?}");
    answers[1..].iter().for_each(assert_not_finished);
    // Who waited for the disk knows what it said.
    let last = answers[3].as_ref().unwrap().as_ref().unwrap_err();
    assert!(last.to_string().contains("the disk is gone"), "{last}");
}

#[test]
fn after_a_failed_wait_all_of_a_group_is_there_or_none() {
    let (folder, db, _, _) = after_a_failed_wait("group-disk-rows", &[]);
    let there = notes_after_opening_again(db, &folder);
    assert!(there == [1] || there == [1, 2, 3], "{there:?}");
}

#[test]
fn after_a_failed_wait_those_behind_are_refused() {
    let behind = [
        "INSERT INTO notes VALUES (4, 0)",
        "INSERT INTO notes VALUES (5, 0)",
    ];
    let (_, _db, answers, waits) = after_a_failed_wait("group-disk-behind", &behind);
    answers[4..].iter().for_each(assert_not_finished);
    assert_eq!(waits, 1, "nobody tries the disk again");
}
