//! Memory and disk limits for the subject of `behaviour/group_commit.rs`.

use crate::support;
use crate::support::group_commit::*;
use contextdb::{Database, DatabaseOpenOptions, DiskLimit, Error, JobName, ReadLimits, params};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use support::{Call, Run, all_others_wait, ids, letters, run, runs};

/// A `COMMIT` that is refused for a row that still waits holds nothing of its own while it waits.
#[test]
fn a_refused_commit_lets_go_of_its_work_before_it_waits() {
    let (_, db, disk) = open("group-memory");
    run(&db, "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT)");
    std::thread::scope(|scope| {
        let first = "INSERT INTO notes VALUES (2, 0)";
        let (mut asked, stop) = in_line(scope, &db, &disk, &[first]);
        let (db, before) = (&db, db.memory_used().unwrap());
        let refused = ask(scope, "second", move || {
            let transaction = db.transaction()?;
            transaction.execute("INSERT INTO notes VALUES (2, 1)", &params! {})?;
            let page = params! {"body" => letters(1, 400_000)};
            transaction.execute("INSERT INTO pages VALUES (1, $body)", &page)?;
            transaction.commit().map(|()| 1)
        });
        let shared = disk.stop_at_wait();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap();
        all_others_wait();
        let held = db.memory_used().unwrap().saturating_sub(before);
        shared.go.send(()).unwrap();
        let refused = refused.join().unwrap();
        assert!(
            matches!(refused, Err(Error::UniqueViolation { .. })),
            "{refused:?}"
        );
        all_saved(std::mem::take(&mut asked));
        assert!(held < 200_000, "{held} bytes");
    });
}

#[test]
fn a_write_lets_go_of_its_work_before_it_waits() {
    let (_, db, disk) = open("group-memory-saved");
    run(&db, "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT)");
    let page = params! {"body" => letters(1, 400_000)};
    std::thread::scope(|scope| {
        let (mut asked, stop) = in_line(scope, &db, &disk, &[]);
        let (db, before) = (&db, db.memory_used().unwrap());
        asked.push(ask(scope, "first", || {
            let sql = "INSERT INTO pages VALUES (1, $body)";
            db.execute(sql, &page).map(|done| done.rows_affected())
        }));
        asked.push(say(scope, db, "INSERT INTO notes VALUES (2, 0)"));
        let shared = disk.stop_at_wait();
        stop.go.send(()).unwrap();
        shared.reached.recv().unwrap();
        all_others_wait();
        let held = db.memory_used().unwrap().saturating_sub(before);
        shared.go.send(()).unwrap();
        all_saved(asked);
        assert!(held < 200_000, "{held} bytes");
    });
    assert_eq!(disk.waits(), 1);
}

/// What makes the delivery that follows an answer of the sink's code save nothing.
#[derive(Clone, Copy, PartialEq)]
enum OvertakenBy {
    /// Other code is connected while it stands in the line.
    OtherCode,
    /// The event that the code answers was deleted, as an old one.
    OldEvent,
    /// The write before it in the line deletes the events it is for, as old ones.
    WriteBefore,
}

/// The delivery stands behind a write, and has nothing to save itself. It waits for that write, whose
/// answer this is, and has to save it, which finds no room so often. The job of the sink after that.
fn saved_by_a_delivery(
    db: &Database,
    disk: &Disk,
    overtaken: OvertakenBy,
    without_room: u64,
) -> (Answer, contextdb::MaintenanceJob) {
    let (calls, _first_code) = with_sink(db);
    run(db, "INSERT INTO notes VALUES (2, 0), (3, 0)");
    let (_, call) = calls.recv().unwrap();
    let many: Vec<_> = (100..200).map(|id| format!("({id}, 0)")).collect();
    let many = format!("INSERT INTO notes VALUES {}", many.join(", "));
    if overtaken != OvertakenBy::OtherCode {
        run(db, "SET EVENT_RETENTION_SIZE 4K");
    }
    if overtaken == OvertakenBy::OldEvent {
        run(db, &many);
    }
    all_others_wait();
    std::thread::scope(|scope| {
        let write = match overtaken {
            OvertakenBy::WriteBefore => &many,
            _ => "INSERT INTO notes VALUES (4, 0)",
        };
        let (mut asked, stop) = in_line(scope, db, disk, &[write]);
        // The delivery comes again after a refusal, and has a commit of its own then.
        disk.without_room_in(&["save_unsaved_commits", "commit_call"], without_room);
        call.success();
        all_others_wait(); // the delivery stands in the line
        let (never_answered, _calls) = channel();
        let connect = || {
            db.connect_sink("s", None, move |_, _, response| {
                never_answered.send(response).ok();
            })
        };
        let second_code = (overtaken == OvertakenBy::OtherCode).then(connect);
        let _second_code = second_code.transpose().unwrap();
        stop.go.send(()).unwrap();
        let answer = asked.pop().unwrap().join().unwrap();
        all_others_wait();
        let sink = JobName::Sink { sink: "s".into() };
        let jobs = db.maintenance_jobs().unwrap();
        let job = jobs.iter().find(|job| job.job == sink).unwrap();
        (answer, job.clone())
    })
}

#[test]
fn a_delivery_that_saw_a_lost_row_is_an_error() {
    for (name, overtaken) in [
        ("group-delivery-code", OvertakenBy::OtherCode),
        ("group-delivery-event", OvertakenBy::OldEvent),
        ("group-delivery-events", OvertakenBy::WriteBefore),
    ] {
        let (_, db, disk) = open_with(name, DatabaseOpenOptions::default());
        let (answer, job) = saved_by_a_delivery(&db, &disk, overtaken, u64::MAX);
        assert_not_finished(&Ok(answer));
        assert!(job.last_failure.is_some() && job.overtaken == 0, "{job:?}");
    }
}

/// Nothing waits for the sink whose code is connected, so there is nothing to save. But the delivery
/// saw the write before it, and has to save that one.
#[test]
fn a_delivery_with_nothing_to_save_that_saw_a_lost_row_is_an_error() {
    let (_, db, disk) = open_with("group-delivery-nothing", DatabaseOpenOptions::default());
    let (calls, code) = with_sink(&db);
    run(&db, "INSERT INTO notes VALUES (2, 0)");
    calls.recv().unwrap().1.success();
    db.finish_background_work().unwrap();
    code.disconnect();
    all_others_wait();
    std::thread::scope(|scope| {
        let write = "INSERT INTO aside VALUES (2)";
        let (mut asked, stop) = in_line(scope, &db, &disk, &[write]);
        disk.without_room(u64::MAX);
        let connected = db.connect_sink("s", None, |_, _, response| response.success());
        let _connected = connected.unwrap();
        all_others_wait(); // the delivery stands in the line
        stop.go.send(()).unwrap();
        assert_not_finished(&asked.pop().unwrap().join());
        all_others_wait();
        let sink = JobName::Sink { sink: "s".into() };
        let jobs = db.maintenance_jobs().unwrap();
        let job = jobs.iter().find(|job| job.job == sink).unwrap();
        assert!(job.last_failure.is_some(), "{job:?}");
    });
}

/// A job ends no read for itself, but the write of a user waits for this one.
#[test]
fn a_delivery_ends_reads_for_the_write_it_saves() {
    let (_, db, disk) = open_with("group-delivery-reads", DatabaseOpenOptions::default());
    let (session, notices) = (session_with_old_rows(&db), db.subscribe().unwrap());
    let (answer, _) = saved_by_a_delivery(&db, &disk, OvertakenBy::OtherCode, 1);
    assert_eq!(answer.unwrap(), 1);
    // That of the rows 2 and 3, and that of row 4: nobody commits after it.
    let of_notes = |notice: &contextdb::CommitEvent| notice.tables_changed() == ["notes"];
    assert_eq!(notices.try_iter().filter(of_notes).count(), 2);
    support::assert_ended_for_old_rows(session.execute("SELECT id FROM notes", &params! {}));
}

/// Of two that share, the first deletes a text of 1.5 MB, and the second writes one of 1.2 MB,
/// which goes in only where the first one was.
#[test]
fn a_write_short_of_disk_goes_in_once_those_before_it_are_saved() {
    let (folder, db, disk) = open("group-short");
    let pages = "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT)";
    run(&db, &format!("{pages} {}", support::NO_VERSIONS));
    let sql = "INSERT INTO pages VALUES ($id, $body)";
    let page = params! {"id" => 1, "body" => letters(1, 1_500_000)};
    db.execute(sql, &page).unwrap();
    db.finish_background_work().unwrap();
    db.set_disk_limit(support::data_file(&folder) + 280 * 4096)
        .unwrap();
    std::thread::scope(|scope| {
        let (mut asked, stop) = in_line(scope, &db, &disk, &["DELETE FROM pages WHERE id = 1"]);
        let db = &db;
        asked.push(ask(scope, "second", move || {
            let page = params! {"id" => 2, "body" => letters(2, 1_200_000)};
            db.execute(sql, &page).map(|done| done.rows_affected())
        }));
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(ids(&db, "SELECT id FROM pages"), [2]);
}

/// Eight writers change their own rows on a store with this limit, more often than its events fit.
struct Busy {
    db: Database,
    /// The last change of each writer that was told saved.
    last: Vec<i64>,
    /// The changes that were told saved.
    saves: u64,
    waits: u64,
}

fn busy_on_a_full_disk(name: &str, limit: u64) -> Busy {
    let (_, db, disk) = open_with(name, DatabaseOpenOptions::default());
    db.run_all(&[
        "CREATE TABLE tasks (id INT PRIMARY KEY, n INT, body TEXT)",
        "CREATE EVENT TYPE changed WHEN UPDATE ON tasks",
        "CREATE SINK s",
        "CREATE ROUTE r EVENT changed TO s",
        "INSERT INTO tasks VALUES (0, 0, ''), (1, 0, ''), (2, 0, ''), (3, 0, ''), (4, 0, ''), \
         (5, 0, ''), (6, 0, ''), (7, 0, '')",
    ]);
    db.set_disk_limit(DiskLimit::Bytes(limit)).unwrap();
    disk.waits();
    let write = |id: i64| {
        let (mut last, mut saves) = (0, 0);
        for n in 1..=500_i64 {
            let set = params! {"n" => n, "id" => id, "body" => letters(n, 900)};
            let sql = "UPDATE tasks SET n = $n, body = $body WHERE id = $id";
            match db.execute(sql, &set) {
                Ok(_) => (last, saves) = (n, saves + 1),
                Err(Error::DiskLimitExceeded { .. }) => {}
                Err(other) => panic!("{other}"),
            }
        }
        (last, saves)
    };
    let done: Vec<(i64, u64)> = std::thread::scope(|scope| {
        let write = &write;
        let writers = Vec::from_iter((0..8).map(|id| scope.spawn(move || write(id))));
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let kept = support::listed(&db, "row.update") as u64;
    let saves = done.iter().map(|(_, saves)| saves).sum();
    assert!(kept < saves, "old events were deleted: {kept} are left");
    let waits = disk.waits();
    let last = done.iter().map(|(last, _)| *last).collect();
    Busy {
        db,
        last,
        saves,
        waits,
    }
}

#[test]
fn groups_on_a_full_disk_are_refused_for_room_alone() {
    let busy = busy_on_a_full_disk("group-full", 3_000_000);
    assert!(busy.waits < busy.saves, "no two shared a wait");
}

#[test]
fn on_a_full_disk_every_write_told_saved_is_there() {
    let busy = busy_on_a_full_disk("group-full-rows", 3_000_000);
    assert_eq!(ids(&busy.db, "SELECT n FROM tasks ORDER BY id"), busy.last);
    busy.db.verify().unwrap();
}

/// A group needs 1 MB free for the commit that saves it.
#[test]
fn where_no_room_can_be_kept_each_write_waits_itself() {
    let busy = busy_on_a_full_disk("group-full-small", 800_000);
    assert!(busy.waits >= busy.saves, "{} of {}", busy.waits, busy.saves);
}

/// A read session that holds old rows, which a write short of disk ends.
fn session_with_old_rows(db: &Database) -> contextdb::ReadSession {
    let session = db.read_session(ReadLimits::default()).unwrap();
    let session = session.into_one_moment().unwrap();
    assert_eq!(ids(&session, "SELECT id FROM notes"), [1]);
    run(db, "UPDATE notes SET n = 0 WHERE id = 1");
    session
}

/// What the reads held is given back by a commit, and that one saves the group: it is not tried
/// again, so it does not matter that it would find no room again.
#[test]
fn a_group_short_of_room_ends_reads_and_is_saved() {
    for refusals in [1, 2] {
        let (_, db, disk) = open_with_coded(&format!("group-reads-{refusals}"));
        let session = session_with_old_rows(&db);
        std::thread::scope(|scope| {
            let (of_group, alone) = group_before_one_alone(scope, &db, &disk, refusals);
            assert_eq!(of_group.join().unwrap().unwrap(), 1);
            assert_eq!(alone.join().unwrap().unwrap(), 1);
        });
        assert_eq!(disk.waits(), 2);
        support::assert_ended_for_old_rows(session.execute("SELECT id FROM notes", &params! {}));
    }
}

/// The commit that gives back what the reads held finds no room either. With room for the next, that
/// one saves the group; without, the write behind the group is refused and the group is saved later.
#[test]
fn a_give_back_without_room_loses_no_group() {
    for refusals in [2, 3] {
        let (_, db, disk) = open_with_coded(&format!("group-no-give-back-{refusals}"));
        let _session = session_with_old_rows(&db);
        std::thread::scope(|scope| {
            let all = [
                "INSERT INTO notes VALUES (2, 0)",
                "INSERT INTO coded VALUES (1)",
            ];
            let (asked, stop) = in_line(scope, &db, &disk, &all);
            disk.without_room_in(&["save_unsaved_commits", "reclaim_freed_pages"], refusals);
            stop.go.send(()).unwrap();
            let answers = answers(asked);
            assert!(matches!(answers[1], Ok(Ok(1))), "{answers:?}");
            let refused = matches!(answers[2], Ok(Err(Error::DiskLimitExceeded { .. })));
            assert_eq!(refused, refusals == 3, "{answers:?}");
        });
        assert_eq!(disk.without_room.lock().unwrap().1, 0);
        assert_eq!(notes(&db), [1, 2]);
    }
}

/// Each time a commit finds no room, one more query has sorted its rows on the disk, and gives way.
fn with_sorts(name: &str, test: impl FnOnce(&Database, &Disk)) {
    let (folder, db, disk) = open_with_coded(name);
    run(&db, "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT)");
    let transaction = db.transaction().unwrap();
    for id in 1..=96_i64 {
        let page = params! {"id" => id, "body" => letters(id, 256 << 10)};
        let sql = "INSERT INTO pages VALUES ($id, $body)";
        transaction.execute(sql, &page).unwrap();
    }
    transaction.commit().unwrap();
    db.set_disk_limit(1 << 30).unwrap();
    let (sort, asked_for) = channel();
    let (sorted, is_sorted) = channel();
    let is_sorted = Mutex::new(is_sorted);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let sql = "SELECT id, body FROM pages ORDER BY id + 1 DESC";
            let mut held = None;
            for () in asked_for {
                drop(held.take());
                let reader = support::open_reader(&folder, Some(16 << 20));
                let mut cursor = reader.open_cursor(sql, &params! {}).unwrap();
                cursor.fetch(None).unwrap();
                held = Some((cursor, reader));
                sorted.send(()).unwrap();
            }
        });
        disk.at_refusal(move || {
            sort.send(()).unwrap();
            is_sorted.lock().unwrap().recv().unwrap();
        });
        test(&db, &disk);
        *disk.at_refusal.lock().unwrap() = None;
    });
}

#[test]
fn a_group_without_room_does_not_end_reads_for_ever() {
    with_sorts("group-sorts", |db, disk| {
        std::thread::scope(|scope| {
            let (of_group, alone) = group_before_one_alone(scope, db, disk, 20);
            let alone = alone.join().unwrap();
            assert!(
                matches!(alone, Err(Error::DiskLimitExceeded { .. })),
                "{alone:?}"
            );
            assert_not_finished(&of_group.join());
        });
        // Four times by the write behind it, once for each thing that can give way, and four times by
        // the one that steps in.
        assert_eq!(disk.without_room.lock().unwrap().1, 20 - 2 * 4);
    });
}

/// Each of three reads that end one after the other may give the room.
#[test]
fn a_group_is_tried_again_after_each_read_that_gives_way() {
    with_sorts("group-three-sorts", |db, disk| {
        std::thread::scope(|scope| {
            let (of_group, alone) = group_before_one_alone(scope, db, disk, 3);
            assert_eq!(of_group.join().unwrap().unwrap(), 1);
            assert_eq!(alone.join().unwrap().unwrap(), 1);
        });
    });
}

#[test]
fn a_commit_goes_in_again_after_each_read_that_gives_way() {
    with_sorts("group-commit-sorts", |db, disk| {
        let transaction = db.transaction().unwrap();
        let sql = "INSERT INTO notes VALUES (2, 0)";
        transaction.execute(sql, &params! {}).unwrap();
        disk.without_room_in(&["commit_to_store"], 3);
        transaction.commit().unwrap();
        assert_eq!(notes(db), [1, 2]);
    });
}

/// Whenever a write is refused, the next one stands behind it already, so the line is never empty.
/// The first closes the group. The one who waits comes to the line behind the second or the third.
#[test]
fn a_group_without_room_is_answered_while_others_keep_coming() {
    let (_, db, disk) = open_with_coded("group-crowd");
    let refused_write = || {
        let refused = db.execute("INSERT INTO coded VALUES (1)", &params! {});
        assert!(refused.is_err(), "{refused:?}");
    };
    let (answered, answer) = channel();
    let (next, come): (Vec<_>, Vec<_>) = (0..3).map(|_| channel()).unzip();
    let (refusals, answer) = (AtomicUsize::new(0), Mutex::new(answer));
    disk.at_refusal(move || {
        if in_thread("waits") {
            return;
        }
        if let Some(next) = next.get(refusals.fetch_add(1, SeqCst)) {
            next.send(()).unwrap();
            all_others_wait();
        } else {
            answer.lock().unwrap().recv().unwrap();
        }
    });
    std::thread::scope(|scope| {
        let (_aside, stop) = in_line(scope, &db, &disk, &[]);
        let waits = ask(scope, "waits", || {
            let answer = db.execute("INSERT INTO notes VALUES (2, 0)", &params! {});
            answered.send(()).unwrap();
            answer.map(|done| done.rows_affected())
        });
        scope.spawn(refused_write);
        for come in come {
            scope.spawn(move || {
                come.recv().unwrap();
                refused_write();
            });
        }
        all_others_wait();
        disk.without_room(u64::MAX);
        stop.go.send(()).unwrap();
        assert_not_finished(&waits.join());
    });
}

/// It stood in the line when the group began to wait. The write between them is refused.
#[test]
fn a_higher_disk_limit_in_the_line_saves_a_group_without_room() {
    let (folder, db, disk) = open_with_coded("group-limit-in-line");
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO coded VALUES (1)",
            "SET DISK_LIMIT 40M",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        disk.without_room(u64::MAX);
        stop.go.send(()).unwrap();
        let answers = answers(asked);
        assert!(matches!(answers[1], Ok(Ok(1))), "{answers:?}");
        assert!(matches!(answers[2], Ok(Err(_))), "{answers:?}");
        assert!(matches!(answers[3], Ok(Ok(_))), "{answers:?}");
    });
    assert_eq!(notes_after_opening_again(db, &folder), [1, 2]);
}

/// A panic in the try of one who waits, and in no other. The rest have their answer, and so has who
/// comes later: the store answers no more calls.
#[test]
fn a_panic_while_a_group_is_tried_again_leaves_nobody_waiting() {
    let (folder, db, disk) = open_with_coded("group-panic-try");
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (3, 0)",
            "INSERT INTO coded VALUES (1)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        // The try of the last one finds no room. Then those who wait try themselves.
        disk.without_room(1);
        let once = AtomicBool::new(true);
        disk.watch(move |_| {
            let breaks = runs(&["ensure_group_saved", "release_freed"]) && once.swap(false, SeqCst);
            assert!(!breaks, "the program's storage panics");
            Ok(())
        });
        stop.go.send(()).unwrap();
        let answers = answers(asked);
        let of_group = &answers[1..3];
        let panics = |answer: &&std::thread::Result<Answer>| answer.is_err();
        assert_eq!(of_group.iter().filter(panics).count(), 1, "{answers:?}");
        let mut others = of_group.iter().filter(|answer| answer.is_ok());
        assert_not_finished(others.next().unwrap());
    });
    for sql in ["INSERT INTO notes VALUES (4, 0)", "SELECT id FROM notes"] {
        let later = db.execute(sql, &params! {});
        assert!(
            matches!(later, Err(Error::CommitNotFinished { .. })),
            "{later:?}"
        );
    }
    assert_eq!(notes_after_opening_again(db, &folder), [1]);
}

/// The commit that gives back what the reads held saves the group, and nobody commits after it.
#[test]
fn a_group_saved_by_a_give_back_is_told_and_seen() {
    let (_, db, disk) = open("group-give-back");
    let _session = session_with_old_rows(&db);
    let notices = std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO notes VALUES (2, 1)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        let notices = db.subscribe().unwrap();
        disk.without_room(1);
        stop.go.send(()).unwrap();
        let answers = answers(asked);
        assert!(matches!(answers[1], Ok(Ok(1))), "{answers:?}");
        notices
    });
    assert_eq!(
        disk.without_room.lock().unwrap().1,
        0,
        "it had room at once"
    );
    // That of the write that held the line up, and that of row 2.
    assert_eq!(notices.try_iter().count(), 2);
    assert_eq!(notes(&db), [1, 2]);
}

/// What the reads held is given back 16 MiB in a commit. The first of these saves the group, and all
/// is told before the second begins.
#[test]
fn a_group_saved_by_the_first_give_back_is_told_before_the_second() {
    let (_, db, disk) = open_with_coded("group-give-backs");
    let pages = "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT)";
    run(&db, &format!("{pages} {}", support::NO_VERSIONS));
    for id in 1..=20_i64 {
        let page = params! {"id" => id, "body" => letters(id, 1_200_000)};
        let sql = "INSERT INTO pages VALUES ($id, $body)";
        db.execute(sql, &page).unwrap();
    }
    let session = db.read_session(ReadLimits::default()).unwrap();
    let session = session.into_one_moment().unwrap();
    assert_eq!(ids(&session, "SELECT COUNT(*) FROM pages"), [20]);
    run(&db, "DELETE FROM pages");
    let notices = db.subscribe().unwrap();
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "INSERT INTO coded VALUES (1)",
        ];
        let (mut asked, stop_line) = in_line(scope, &db, &disk, &all);
        disk.without_room(1);
        let ((here, second), waits) = (stop(), AtomicU64::new(0));
        disk.watch(move |call| {
            let gives_back = matches!(call, Call::Sync) && runs(&["reclaim_freed_pages"]);
            if gives_back && waits.fetch_add(1, SeqCst) == 1 {
                here();
            }
            Ok(())
        });
        stop_line.go.send(()).unwrap();
        second.reached.recv().unwrap();
        // The write itself has its answer.
        assert_eq!(asked.remove(1).join().unwrap().unwrap(), 1);
        let told = notices
            .try_iter()
            .map(|notice| notice.tables_changed().to_vec());
        assert_eq!(told.collect::<Vec<_>>(), [["aside"], ["notes"]]);
        assert_eq!(notes(&db), [1, 2]);
        second.go.send(()).unwrap();
        all_saved(asked);
    });
}

/// The first try of the `UPDATE` finds no room, and a read that ends gives it some.
#[test]
fn an_update_changes_no_row_of_a_write_behind_it() {
    let (_, db, disk) = open("group-again");
    let _session = session_with_old_rows(&db);
    std::thread::scope(|scope| {
        let all = [
            "UPDATE notes SET n = 1 WHERE n = 0",
            "INSERT INTO notes VALUES (2, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        disk.without_room_in(&["commit_to_store"], 1);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(
        disk.without_room.lock().unwrap().1,
        0,
        "it had room at once"
    );
    assert_eq!(ids(&db, "SELECT n FROM notes ORDER BY id"), [1, 0]);
}

#[test]
fn a_group_without_room_does_not_close_the_store() {
    let (folder, db, disk) = open_with_coded("group-no-room");
    without_room(&db, &disk);
    disk.without_room(0);
    run(&db, "INSERT INTO notes VALUES (3, 0)");
    assert_eq!(notes(&db), [1, 2, 3]);
    assert_eq!(notes_after_opening_again(db, &folder), [1, 2, 3]);
}

#[test]
fn a_group_without_room_is_saved_by_a_higher_disk_limit() {
    let (folder, db, disk) = open_with_coded("group-higher-limit");
    db.set_disk_limit(DiskLimit::Bytes(20_000_000)).unwrap();
    without_room(&db, &disk);
    db.set_disk_limit(DiskLimit::Bytes(40_000_000)).unwrap();
    assert_eq!(notes(&db), [1, 2]);
    assert_eq!(notes_after_opening_again(db, &folder), [1, 2]);
}

/// The rows are erased, and the commit that ends the `PURGE` finds no room. The next write makes that
/// commit first, and the one after it has nothing left to do.
#[test]
fn the_next_write_ends_a_purge() {
    let (_, db, disk) = open("group-purge");
    let after_the_first = disk.clone();
    disk.watch(move |call| {
        if matches!(call, Call::Sync) {
            after_the_first.without_room_in(&["commit_by"], 1);
        }
        Ok(())
    });
    let purge = db.execute("PURGE FROM notes WHERE id = 1", &params! {});
    assert!(
        matches!(purge, Err(Error::RowsErasedPurgeUnfinished { .. })),
        "{purge:?}"
    );
    *disk.watch.lock().unwrap() = None;
    for waits in [2, 1] {
        disk.waits();
        run(
            &db,
            "INSERT INTO aside VALUES (7) ON CONFLICT (id) DO UPDATE SET id = 7",
        );
        assert_eq!(disk.waits(), waits);
    }
}

/// The refusal of the one that was to save the row is not told to its writer: that one tries itself,
/// and hears of its own. Nor is it told to those who come once there is room. They save the row too.
#[test]
fn a_row_without_room_is_answered_though_others_come_for_ever() {
    let saves_first = "INSERT INTO coded VALUES (1)";
    let came = while_others_come("group-others-without-room", saves_first, u64::MAX);
    let (db, disk) = (&came.db, &came.disk);
    let refused = came.of_closer.unwrap();
    assert!(
        matches!(refused, Err(Error::DiskLimitExceeded { .. })),
        "{refused:?}"
    );
    assert_not_finished(&Ok(came.answer));
    let tries = u64::MAX - disk.without_room.lock().unwrap().1;
    assert_eq!(tries, 2, "that of the closer, and one for all");
    assert_eq!(notes(db), [1]);
    disk.without_room(0);
    std::thread::scope(|scope| {
        let all = ["INSERT INTO aside VALUES (2)"];
        let stop = disk.stop_at_wait();
        let mut asked = vec![say(scope, db, "INSERT INTO aside VALUES (3)")];
        stop.reached.recv().unwrap();
        asked.extend(all.map(|sql| say(scope, db, sql)));
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(notes(db), [1, 2]);
}

/// The one that was to save the row 2 goes away, and there is no room. The next one is refused for that
/// row and waits for it too.
#[test]
fn one_try_is_for_all_who_wait_at_its_turn() {
    let (at_turn, turn) = stop();
    let options = turns(move || {
        if in_thread("closer") {
            at_turn();
        } else {
            all_others_wait(); // the writer of the row stands in the line again
        }
        in_thread("closer")
    });
    let (_, db, disk) = open_with("group-one-try", options);
    std::thread::scope(|scope| {
        let write = |sql| {
            let db = &db;
            move || {
                db.execute(sql, &params! {})
                    .map(|done| done.rows_affected())
            }
        };
        let (mut asked, stop) = in_line(scope, &db, &disk, &["INSERT INTO notes VALUES (2, 0)"]);
        let closer = ask(scope, "closer", write(GOES_AWAY));
        disk.without_room(u64::MAX);
        stop.go.send(()).unwrap();
        turn.reached.recv().unwrap();
        asked.push(ask(
            scope,
            "other",
            write("INSERT INTO notes VALUES (2, 1)"),
        ));
        turn.go.send(()).unwrap();
        closer.join().unwrap_err();
        answers(asked)[1..].iter().for_each(assert_not_finished);
    });
    assert_eq!(u64::MAX - disk.without_room.lock().unwrap().1, 1);
}

/// What the disk refuses rests on no row. The next one has the line until the refusal is told, and
/// the row 2 waits for the disk all the while.
#[test]
fn who_finds_no_room_hears_it_at_once() {
    let ((at_closer, closer), (at_next, next)) = (stop(), stop());
    let options = turns(move || {
        match in_thread("closer") {
            true => at_closer(),
            false => at_next(),
        }
        false
    });
    let (_, db, disk) = open_with("group-no-room-at-once", options);
    std::thread::scope(|scope| {
        let write = |sql| {
            let db = &db;
            move || {
                db.execute(sql, &params! {})
                    .map(|done| done.rows_affected())
            }
        };
        let (mut asked, stop) = in_line(scope, &db, &disk, &["INSERT INTO notes VALUES (2, 0)"]);
        let refused = ask(scope, "closer", write("INSERT INTO notes VALUES (3, 0)"));
        stop.go.send(()).unwrap();
        closer.reached.recv().unwrap();
        disk.without_room_in(&["commit_to_store", "save_unsaved_commits"], u64::MAX);
        asked.push(ask(
            scope,
            "other",
            write("INSERT INTO notes VALUES (4, 0)"),
        ));
        closer.go.send(()).unwrap();
        next.reached.recv().unwrap();
        let refused = refused.join().unwrap();
        assert!(
            matches!(refused, Err(Error::DiskLimitExceeded { .. })),
            "{refused:?}"
        );
        assert!(!asked[1].is_finished(), "the row 2 still waits");
        disk.without_room(0);
        next.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(notes(&db), [1, 2, 4]);
}
