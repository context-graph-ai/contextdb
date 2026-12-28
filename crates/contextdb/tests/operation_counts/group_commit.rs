//! How many waits for the disk the writes in the line take, and which of them share one, for the
//! subject of `behaviour/group_commit.rs`.

use crate::support;
use crate::support::group_commit::*;
use contextdb::{Database, DatabaseOpenOptions, Value, params};
use std::sync::{Arc, Mutex};
use std::thread::Scope;
use support::{Call, Run, all_others_wait, letters, run, runs};

#[test]
fn writes_in_the_line_share_one_wait_for_the_disk() {
    let (_, db, disk) = open("group-shared");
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
    assert_eq!(disk.waits(), 1);
}

#[test]
fn commits_in_the_line_share_one_wait_for_the_disk() {
    let (_, db, disk) = open("group-commits");
    std::thread::scope(|scope| {
        let (mut asked, stop) = in_line(scope, &db, &disk, &[]);
        asked.extend(
            [
                "INSERT INTO notes VALUES (2, 0)",
                "UPDATE notes SET n = 1 WHERE id = 1",
                "INSERT INTO notes VALUES (3, 0)",
            ]
            .map(|sql| say_commit(scope, &db, sql)),
        );
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 1);
}

/// The delivery is on the disk before the code is called, though a write stands behind it.
#[test]
fn the_next_delivery_of_a_sink_is_saved_in_one_wait_with_the_write_before_it() {
    let (_, db, disk) = open_with("group-sink", DatabaseOpenOptions::default());
    let (calls, _connected) = with_sink(&db);
    run(&db, "INSERT INTO notes VALUES (2, 0), (3, 0)");
    let (_, first) = calls.recv().unwrap();
    all_others_wait();
    std::thread::scope(|scope| {
        let (mut asked, stop) =
            in_line(scope, &db, &disk, &["UPDATE notes SET n = 1 WHERE id = 1"]);
        first.success();
        all_others_wait(); // the delivery of row 3 stands in the line
        asked.push(say(scope, &db, "INSERT INTO aside VALUES (2)"));
        stop.go.send(()).unwrap();
        let (_, second) = calls.recv().unwrap();
        all_saved(asked);
        assert_eq!(disk.waits(), 2);
        second.success();
    });
}

/// What a setting changes is in force once it is saved, so it leaves its wait to nobody.
#[test]
fn a_set_is_saved_in_one_wait_with_the_write_before_it() {
    let (_, db, disk) = open("group-set");
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO notes VALUES (2, 0)",
            "SET MAINTENANCE_POLL_INTERVAL 3600 SECONDS",
            "INSERT INTO notes VALUES (3, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        for answer in answers(asked) {
            answer.unwrap().unwrap();
        }
    });
    assert_eq!(disk.waits(), 2);
}

#[test]
fn at_most_64_writes_share_one_wait() {
    let (_, db, disk) = open("group-64");
    let all: Vec<_> = (2..72)
        .map(|id| format!("INSERT INTO notes VALUES ({id}, 0)"))
        .collect();
    std::thread::scope(|scope| {
        let all: Vec<_> = all.iter().map(String::as_str).collect();
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 2);
}

/// The group is for those who stand in the line when it begins: with the first of two at its
/// commit, a third that comes then waits for the disk on its own.
#[test]
fn who_comes_after_a_group_began_is_not_in_it() {
    let second = "INSERT INTO notes VALUES (3, 0)";
    let (at_clock, clock) = stop();
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    options.clock = Some(Arc::new(Still(move || {
        if in_thread(second) && runs(&["stage_events_of_commit"]) {
            at_clock();
        }
    })));
    let (_, db, disk) = open_with("group-closed", options);
    std::thread::scope(|scope| {
        let all = ["INSERT INTO notes VALUES (2, 0)", second];
        let (mut asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        clock.reached.recv().unwrap();
        asked.push(say(scope, &db, "INSERT INTO notes VALUES (4, 0)"));
        clock.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 2);
}

/// A store with a table for each kind of write that may take long.
fn open_with_kinds(name: &str) -> (Database, Disk) {
    let (_, db, disk) = open_with_coded(name);
    let book: Vec<_> = (1..250).map(|id| format!("({id}, 'a page')")).collect();
    db.run_all(&[
        "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, \
         edge_type TEXT, n INT) DAG('NEXT')",
        "INSERT INTO edges VALUES (1, '00000000-0000-0000-0000-000000000001', \
         '00000000-0000-0000-0000-000000000002', 'NEXT', 0)",
        "CREATE INDEX edges_n ON edges (n)",
        "CREATE TABLE pages (id INT PRIMARY KEY, body TEXT, place UUID CONTEXT_ID, n INT)",
        "CREATE INDEX pages_words ON pages USING words (body) WITH (language = 'english')",
        "INSERT INTO pages VALUES (1, 'a page', '00000000-0000-0000-0000-000000000001', 0)",
        // One more builds a block of its word index.
        "CREATE TABLE book (id INT PRIMARY KEY, body TEXT)",
        "CREATE INDEX book_words ON book USING words (body) WITH (language = 'english')",
        &format!("INSERT INTO book VALUES {}", book.join(", ")),
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)",
        "CREATE TABLE sheets (id INT PRIMARY KEY, body TEXT, data JSON, v VECTOR(2), n INT)",
        "INSERT INTO sheets VALUES (1, 'a page', '{}', [1.0, 0.0], 0)",
        "CREATE TABLE projects (id INT PRIMARY KEY, status TEXT NOT NULL) \
         STATE MACHINE (status: active -> [archived])",
        "CREATE TABLE tasks (id INT PRIMARY KEY, status TEXT NOT NULL, \
         project_id INT REFERENCES projects(id) ON STATE archived PROPAGATE SET invalidated) \
         STATE MACHINE (status: active -> [invalidated])",
        "INSERT INTO projects VALUES (1, 'active')",
        "INSERT INTO tasks VALUES (1, 'active', 1)",
        // It follows no state of a note.
        "CREATE TABLE replies (id INT PRIMARY KEY, note INT REFERENCES notes(id))",
    ]);
    (db, disk)
}

/// How a write that stands between two small ones is saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Saved {
    /// All three share one wait for the disk.
    Together,
    /// Each of the three waits itself.
    Alone,
    /// The other two wait, each for itself, and it has changed no row.
    AloneWithNothingToSave,
}

use Saved::{Alone, AloneWithNothingToSave, Together};

fn saved_between_two(name: &str, sql: &str, say_between: Say) -> Saved {
    let (db, disk) = open_with_kinds(name);
    std::thread::scope(|scope| {
        let first = "INSERT INTO notes VALUES (2, 0)";
        let (mut asked, stop) = in_line(scope, &db, &disk, &[first]);
        asked.push(say_between(scope, &db, sql));
        asked.push(say(scope, &db, "INSERT INTO notes VALUES (3, 0)"));
        stop.go.send(()).unwrap();
        for answer in answers(asked) {
            answer.unwrap().unwrap();
        }
    });
    match disk.waits() {
        1 => Together,
        2 => AloneWithNothingToSave,
        3 => Alone,
        waits => panic!("{waits} waits: {sql}"),
    }
}

/// Each case is a write, how it is saved as a statement, and how between `BEGIN` and `COMMIT`. A
/// transaction has done most of what takes long before it stands in the line.
fn assert_saved(name: &str, cases: &[(&str, Saved, Saved)]) {
    for (at, &(sql, statement, transaction)) in cases.iter().enumerate() {
        let name = format!("group-{name}-{at}");
        assert_eq!(saved_between_two(&name, sql, say), statement, "{sql}");
        let committed = saved_between_two(&format!("{name}-commit"), sql, say_commit);
        assert_eq!(committed, transaction, "BEGIN, {sql}, COMMIT");
    }
}

#[test]
fn a_write_of_more_than_100_rows_goes_alone() {
    let insert = |rows: i64| {
        let rows: Vec<_> = (0..rows).map(|id| format!("({}, 0)", 10 + id)).collect();
        format!("INSERT INTO notes VALUES {}", rows.join(", "))
    };
    let cases = [
        (&*insert(100), Together, Together),
        (&*insert(101), Alone, Alone),
    ];
    assert_saved("rows", &cases);
}

/// The same with 600 KiB for `$body`.
fn say_with_much<'s>(scope: &'s Scope<'s, '_>, db: &'s Database, sql: &'s str) -> Asked<'s> {
    ask(scope, sql, move || {
        let given = params! {"body" => letters(1, 600 << 10)};
        db.execute(sql, &given).map(|done| done.rows_affected())
    })
}

/// The same between `BEGIN` and `COMMIT`, with 2,000 guards of a row before it.
fn say_with_guards<'s>(scope: &'s Scope<'s, '_>, db: &'s Database, sql: &'s str) -> Asked<'s> {
    ask(scope, sql, move || {
        let transaction = db.transaction()?;
        for _ in 0..2_000 {
            let same = [("n".into(), Value::Int64(0))];
            assert!(transaction.guard_row_conditions("notes", "id", &Value::Int64(1), &same)?);
        }
        let done = transaction.execute(sql, &params! {})?.rows_affected();
        transaction.commit().map(|()| done)
    })
}

#[test]
fn a_write_of_more_than_512_kib_goes_alone() {
    let insert = |kib: usize| format!("INSERT INTO docs VALUES (1, '{}')", letters(1, kib << 10));
    let cases = [
        (&*insert(500), Together, Together),
        (&*insert(520), Alone, Alone),
    ];
    assert_saved("bytes", &cases);
    for given in ["$body", "COALESCE($body, '')"] {
        let insert = format!("INSERT INTO docs VALUES (1, {given})");
        let saved = saved_between_two("group-bytes-given", &insert, say_with_much);
        assert_eq!(saved, Alone, "{insert}");
    }
    let guarded = "INSERT INTO docs VALUES (1, 'a page')";
    let saved = saved_between_two("group-guards", guarded, say_with_guards);
    assert_eq!(saved, Alone);
}

/// The text, JSON or vector that it reads may be of any size.
#[test]
fn an_update_that_reads_a_text_a_json_or_a_vector_goes_alone() {
    let cases = [
        (
            "UPDATE sheets SET body = body WHERE id = 1",
            Alone,
            Together,
        ),
        (
            "UPDATE sheets SET data = data WHERE id = 1",
            Alone,
            Together,
        ),
        ("UPDATE sheets SET v = v WHERE id = 1", Alone, Together),
        (
            "UPDATE sheets SET body = COALESCE(body, '') WHERE id = 1",
            Alone,
            Together,
        ),
        (
            "INSERT INTO sheets VALUES (1, '', '{}', [1.0, 0.0], 0) \
             ON CONFLICT (id) DO UPDATE SET body = body",
            Alone,
            Together,
        ),
        (
            "UPDATE sheets SET body = 'new', n = n + 1 WHERE id = 1",
            Together,
            Together,
        ),
    ];
    assert_saved("copies", &cases);
}

#[test]
fn a_declaration_goes_alone() {
    let create = "CREATE TABLE made (id INT PRIMARY KEY)";
    assert_saved("declares", &[(create, Alone, Alone)]);
}

#[test]
fn a_write_on_a_table_with_a_trigger_goes_alone() {
    let insert = "INSERT INTO coded VALUES (1)";
    assert_saved("trigger", &[(insert, Alone, Alone)]);
}

/// Any other `WHERE` may read the whole table.
#[test]
fn an_update_or_delete_that_does_not_name_one_row_by_its_key_goes_alone() {
    let cases = [
        (
            "UPDATE notes SET n = 1 WHERE id = 1 AND n >= 0",
            Together,
            Together,
        ),
        ("UPDATE notes SET n = 1 WHERE n = 0", Alone, Together),
        (
            "UPDATE notes SET n = 1 WHERE id = 1.5",
            AloneWithNothingToSave,
            Together,
        ),
        (
            "UPDATE notes SET n = 1 WHERE id = NULL",
            AloneWithNothingToSave,
            Together,
        ),
        (
            "UPDATE notes SET n = 1 WHERE id = 1 AND COALESCE(n, RAISE('no n')) >= 0",
            Alone,
            Together,
        ),
        ("DELETE FROM notes WHERE id = 1", Together, Together),
        ("DELETE FROM notes WHERE id IN (1, 9)", Alone, Together),
    ];
    assert_saved("key", &cases);
}

#[test]
fn a_write_that_reads_with_select_goes_alone() {
    let set = "UPDATE notes SET n = (SELECT COUNT(*) FROM aside) WHERE id = 1";
    let filter = "UPDATE notes SET n = 1 WHERE id = (SELECT MIN(id) FROM notes)";
    let cases = [(set, Alone, Together), (filter, Alone, Together)];
    assert_saved("select", &cases);
}

#[test]
fn a_write_that_may_close_a_cycle_goes_alone() {
    let edge = "INSERT INTO edges VALUES (2, '00000000-0000-0000-0000-000000000003', \
                '00000000-0000-0000-0000-000000000004', 'NEXT', 0)";
    let cases = [
        (edge, Alone, Alone),
        (
            "UPDATE edges SET edge_type = 'SEE' WHERE id = 1",
            Alone,
            Alone,
        ),
        ("UPDATE edges SET n = 1 WHERE id = 1", Together, Together),
        ("DELETE FROM edges WHERE id = 1", Together, Together),
    ];
    assert_saved("edges", &cases);
}

#[test]
fn a_write_that_builds_a_block_of_words_goes_alone() {
    let page = "INSERT INTO pages VALUES (2, 'a page', NULL, 0)";
    let cases = [
        ("INSERT INTO book VALUES (250, 'a page')", Alone, Alone),
        (page, Together, Together),
    ];
    assert_saved("block", &cases);
}

/// Two rows are missing for a block of the word index. The first shares its wait, and is counted
/// for the second.
#[test]
fn the_words_of_a_write_that_waits_are_counted_for_the_next() {
    let (db, disk) = open_with_kinds("group-words-waiting");
    run(&db, "CREATE TABLE tale (id INT PRIMARY KEY, body TEXT)");
    run(
        &db,
        "CREATE INDEX tale_words ON tale USING words (body) WITH (language = 'english')",
    );
    let rows: Vec<_> = (1..249).map(|id| format!("({id}, 'a page')")).collect();
    run(&db, &format!("INSERT INTO tale VALUES {}", rows.join(", ")));
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO tale VALUES (249, 'a page')",
            "INSERT INTO tale VALUES (250, 'a page')",
            "INSERT INTO notes VALUES (2, 0)",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 3);
}

/// The store keeps in memory how many vectors a table has.
#[test]
fn the_vectors_of_a_write_that_waits_are_counted_for_the_next() {
    let (_, db, disk) = open("group-vectors");
    run(&db, "CREATE TABLE seen (id INT PRIMARY KEY, v VECTOR(2))");
    std::thread::scope(|scope| {
        let all = [
            "INSERT INTO seen VALUES (1, '[1, 0]')",
            "DELETE FROM seen WHERE id = 1",
        ];
        let (asked, stop) = in_line(scope, &db, &disk, &all);
        stop.go.send(()).unwrap();
        all_saved(asked);
    });
    assert_eq!(disk.waits(), 1);
}

/// A block of words may give the row back.
#[test]
fn a_write_that_changes_a_row_searched_by_words_goes_alone() {
    let cases = [
        ("UPDATE pages SET body = 'words' WHERE id = 1", Alone, Alone),
        ("UPDATE pages SET place = NULL WHERE id = 1", Alone, Alone),
        ("UPDATE pages SET n = 1 WHERE id = 1", Together, Together),
        ("DELETE FROM pages WHERE id = 1", Alone, Alone),
    ];
    assert_saved("words", &cases);
}

#[test]
fn an_update_that_moves_other_rows_goes_alone() {
    let update = "UPDATE projects SET status = 'archived' WHERE id = 1";
    let upsert = "INSERT INTO projects VALUES (1, 'active') \
                  ON CONFLICT (id) DO UPDATE SET status = 'archived'";
    let cases = [(update, Alone, Together), (upsert, Alone, Together)];
    assert_saved("propagates", &cases);
}

/// One of a group tries for all of it, and the answer is that of all.
#[test]
fn a_group_without_room_is_tried_as_often_as_one_write() {
    let tried = [1, 3].map(|members| {
        let (_, db, disk) = open_with_coded(&format!("group-tries-{members}"));
        std::thread::scope(|scope| {
            let all = [
                "INSERT INTO notes VALUES (2, 0)",
                "INSERT INTO notes VALUES (3, 0)",
                "INSERT INTO notes VALUES (4, 0)",
                "INSERT INTO coded VALUES (1)",
            ];
            let (asked, stop) = in_line(scope, &db, &disk, &all[3 - members..]);
            disk.without_room(u64::MAX);
            stop.go.send(()).unwrap();
            let answers = answers(asked);
            answers[1..=members].iter().for_each(assert_not_finished);
        });
        u64::MAX - disk.without_room.lock().unwrap().1
    });
    // The write behind the group tries, and then the one that steps in.
    assert_eq!(tried, [2, 2]);
}

/// The one that was to save the row 2 goes away. By then the row 3 stands in the line, with somebody
/// behind it: it is in no group, and saves both.
#[test]
fn who_comes_after_a_group_whose_closer_left_saves_it() {
    let (at_turn, turn) = stop();
    let options = turns(move || {
        if in_thread("closer") {
            at_turn();
        }
        true
    });
    let (_, db, disk) = open_with("group-closer-left", options);
    let waited = Arc::new(Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        let goes_away = || {
            db.execute(GOES_AWAY, &params! {})
                .map(|done| done.rows_affected())
        };
        let (mut asked, stop) = in_line(scope, &db, &disk, &["INSERT INTO notes VALUES (2, 0)"]);
        let closer = ask(scope, "closer", goes_away);
        let waits = waited.clone();
        disk.watch(move |call| {
            if matches!(call, Call::Sync) {
                waits.lock().unwrap().push(in_thread("after"));
            }
            Ok(())
        });
        stop.go.send(()).unwrap();
        turn.reached.recv().unwrap();
        asked.push(ask(scope, "after", || {
            db.execute("INSERT INTO notes VALUES (3, 0)", &params! {})
                .map(|done| done.rows_affected())
        }));
        let behind = ask(scope, "other", goes_away);
        turn.go.send(()).unwrap();
        closer.join().unwrap_err();
        behind.join().unwrap_err();
        all_saved(asked);
    });
    assert_eq!(*waited.lock().unwrap(), [true]);
    assert_eq!(notes(&db), [1, 2, 3]);
}
