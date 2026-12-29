//! What a PURGE leaves of the rows it erased once it has answered, for each piece of work that
//! was under way when it ran. Each search is shown to find the erased bytes before the PURGE.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use contextdb::{Database, Error, Uuid, params};
use support::*;

fn has(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|part| part == needle)
}

#[cfg(target_os = "linux")]
mod index_builds {
    use super::*;
    use contextdb::DatabaseOpenOptions;
    use std::collections::BTreeSet;
    use std::sync::Barrier;
    use std::time::{SystemTime, UNIX_EPOCH};
    use support::records::{DIM, assert_derived, grouped, id_of, key_of, slots, under};

    /// Once armed, stops the next thread that comes by, until it is met twice.
    struct Stop {
        armed: AtomicBool,
        meet: Barrier,
    }

    impl Stop {
        fn new() -> Arc<Stop> {
            let (armed, meet) = (false.into(), Barrier::new(2));
            Arc::new(Stop { armed, meet })
        }

        fn pass(&self) {
            if self.armed.swap(false, SeqCst) {
                self.meet.wait();
                self.meet.wait();
            }
        }
    }

    /// Stops a statement of its own that has the writer's turn and is not saved yet: it reads the
    /// clock then.
    struct HeldTurn(Arc<Stop>);

    impl contextdb::Clock for HeldTurn {
        fn now(&self) -> SystemTime {
            self.0.pass();
            UNIX_EPOCH
        }
    }

    /// Every step of an index build in turn is worked out from the rows before the PURGE, waits for
    /// the PURGE to be saved and then comes to save itself. No block, code, centroid or mean keeps a
    /// vector of an erased row, neither then nor after the next build. Erased are a row far from
    /// every other, a whole group, rows in the tail, and rows deleted, moved to another partition or
    /// left without a vector meanwhile. One store takes the build's steps; each PURGE meets a step in
    /// an export made just before it.
    ///
    /// Answers the phases of the build of which a step was overtaken by the PURGE; `first` says whether
    /// it is the first build of the index.
    fn phases_that_met_a_purge(first: bool) -> BTreeSet<Option<u8>> {
        let mut phases = BTreeSet::new();
        let folder = folder(&format!("purge-build-{first}"));
        let held = || {
            let mut options = DatabaseOpenOptions::default();
            options.hold_background_work();
            options
        };
        let built = open_with(&folder, held()).unwrap();
        declare_docs(&built, DIM, "PARTITION_KEY(ctx) INDEXING_THRESHOLD 100");
        // Row 7 lies alone, far from every other.
        let place = |n| match n {
            7 => (0..DIM).map(|at| [1.0, -1.0][at % 2]).collect(),
            n => gathered(n, DIM),
        };
        load_docs(&built, 1..=300, "a", place);
        if !first {
            index_all(&built);
            run(&built, "DELETE FROM docs WHERE id = 2");
            load_docs(&built, 301..=500, "a", place);
        }
        run(&built, "SET UNINDEXED_VECTOR_LIMIT 1");
        for at in 0..60 {
            if at > 0 {
                built.step_background_work().unwrap();
            }
            if at == 4 {
                run(&built, "DELETE FROM docs WHERE id IN (3, 303)");
                run(&built, "UPDATE docs SET v = NULL WHERE id = 4");
                run(&built, "UPDATE docs SET ctx = 'b' WHERE id = 5");
            }
            let folder = folder.join(format!("step-{at}"));
            let records = |db: &Database, copy: &std::path::Path| {
                db.verify().unwrap();
                db.export_snapshot(copy).unwrap();
                vector_records(copy)
            };
            let before = records(&built, &folder);
            let build = before.iter().find(|(key, _)| key[0] == 5);
            // Seven numbers of 8 bytes and the flags come before the phase in a build's record.
            let phase = build.map(|(_, record)| record[7 * 8 + 1]);
            let mut gone = vec![1, 2, 3, 4, 5, 7, 303, 304];
            let centroids = |ivf: &[u8]| before.keys().any(|k| k[0] == 4 && under(k) == under(ivf));
            if let Some(ivf) = before.keys().find(|key| key[0] == 3 && centroids(key)) {
                let own = before
                    .iter()
                    .filter(|(key, _)| [0, 3, 4].contains(&key[0]) && under(key) == under(ivf));
                let (_, _, members) = grouped(&own.map(|(k, v)| (k.clone(), v.clone())).collect());
                let whole = members
                    .iter()
                    .filter(|(key, _, group)| *group == 1 && !key.is_empty());
                gone.extend(whole.map(|(key, ..)| id_of(key)));
            }
            let keys: Vec<_> = gone.iter().map(|id| key_of(*id)).collect();
            let blocks = before.iter().filter(|(key, _)| key[0] == 0);
            let codes: BTreeSet<Vec<u8>> = blocks
                .flat_map(|(_, block)| slots(block))
                .filter(|(key, _)| keys.iter().any(|gone| gone == key))
                .map(|(_, slot)| slot[8..].to_vec())
                .collect();
            assert!(at == 0 || codes.len() >= 4, "the search finds them before");

            let ids: Vec<_> = gone.iter().map(i64::to_string).collect();
            let purge = format!("PURGE FROM docs WHERE id IN ({})", ids.join(","));
            // Opened, the export's step reads its blocks from the file, on the thread of the lowest
            // priority: there it stops, after the other jobs of its cycle have saved.
            let (turn, build) = (Stop::new(), Stop::new());
            let mut options = held();
            options.clock = Some(Arc::new(HeldTurn(turn.clone())));
            let door = build.clone();
            options.storage = Some(storage(move |call| {
                let lowest = || {
                    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
                    // The thread's nice value is the 17th word after its name.
                    let (_, rest) = stat.rsplit_once(')').unwrap();
                    rest.split_whitespace().nth(16) == Some("19")
                };
                if matches!(call, Call::Read(..)) && lowest() {
                    door.pass();
                }
            }));
            let db = open_with(&folder, options).unwrap();
            db.step_background_work().unwrap(); // finds the build that is under way
            build.armed.store(true, SeqCst);
            std::thread::scope(|scope| {
                scope.spawn(|| db.step_background_work().unwrap());
                all_others_wait();
                if build.armed.swap(false, SeqCst) {
                    run(&db, &purge); // the step read no block
                    return;
                }
                build.meet.wait();
                // Those who wait for the writer's turn get it in the order they came.
                turn.armed.store(true, SeqCst);
                scope.spawn(|| run(&db, "CREATE TABLE other (id INT)"));
                turn.meet.wait();
                scope.spawn(|| run(&db, &purge));
                all_others_wait();
                build.meet.wait();
                all_others_wait(); // the step is worked out and waits behind the PURGE
                turn.meet.wait();
            });
            let jobs = db.maintenance_jobs().unwrap();
            if jobs.iter().any(|job| job.overtaken > 0) {
                phases.insert(phase);
            }
            for when in ["after", "rebuilt"] {
                let after = records(&db, &folder.join(when));
                for (key, record) in &after {
                    let kept = keys.iter().any(|gone| has(key, gone) || has(record, gone))
                        || codes.iter().any(|code| has(record, code));
                    assert!(!kept, "{when}, step {at}, phase {phase:?}: kind {}", key[0]);
                }
                assert_derived(&after);
                if when == "after" {
                    index_all(&db);
                }
            }
            if at > 8 && phase.is_none() {
                break;
            }
        }
        phases
    }

    #[test]
    fn a_step_of_a_first_build_worked_out_before_a_purge_brings_no_erased_vector_back() {
        let phases = phases_that_met_a_purge(true);
        // Training, sorting into groups, packing, the two measurements and the switch. The last phase works
        // nothing out: it only deletes what the new index replaced.
        let every: BTreeSet<_> = (0..=5).map(Some).collect();
        assert!(
            phases.is_superset(&every),
            "a PURGE met every phase: {phases:?}"
        );
    }

    #[test]
    fn a_step_of_a_later_build_worked_out_before_a_purge_brings_no_erased_vector_back() {
        let phases = phases_that_met_a_purge(false);
        assert!(!phases.is_empty(), "a PURGE met a step of the build");
    }
}

/// An answer another program moved to `spill/`: the PURGE empties it, whether that program still
/// has its cursor open or was killed before.
#[test]
fn a_purge_empties_the_working_rows_of_another_program_alive_or_killed() {
    let words = letters(41, 60);
    if let Some(role) = role() {
        let reader = open_reader(&role.folder, Some(16 << 20));
        let big = params! {"big" => letters(1, 512 << 10)};
        let sql = "SELECT DISTINCT id, name, $big FROM t";
        let mut cursor = reader.open_cursor(sql, &big).unwrap();
        cursor.fetch(std::num::NonZeroUsize::new(1)).unwrap();
        say("holding");
        hear();
        let cut = cursor.fetch(None).unwrap_err();
        assert!(matches!(cut, Error::AuthoritativeErasure), "{cut:?}");
        say("cut off");
        return;
    }
    let test = "a_purge_empties_the_working_rows_of_another_program_alive_or_killed";
    for killed in [false, true] {
        let folder = folder(&format!("purge-other-work-{killed}"));
        let db = open(&folder);
        declare(&db);
        insert_together(&db, 1..=60);
        run(&db, &format!("UPDATE t SET name = '{words}'"));
        let mut child = Child::start(test, "reader", &folder);
        child.expect("holding");
        if killed {
            child.kill();
        }
        let kept = || {
            let work = folder.join("spill");
            let stores = listing(&work).into_iter();
            let read = |name| std::fs::read(work.join(name).join("data")).unwrap_or_default();
            stores.map(read).any(|bytes| has(&bytes, words.as_bytes()))
        };
        assert!(kept(), "the answer is in spill/ before");
        run(&db, "PURGE FROM t");
        assert!(!kept(), "the erased rows stay in spill/ (killed: {killed})");
        if !killed {
            child.tell("go");
            child.expect("cut off");
        }
    }
}

/// The notes are in capitals, so their words in small letters are bytes of the word index alone.
/// Purged are a note in a block and one whose text was changed since; a third was deleted before
/// and its key is in use again, in a table that keeps no deleted rows. The first is the only note
/// of its Context.
#[test]
fn a_purge_leaves_no_word_of_an_erased_note_and_every_word_of_the_others() {
    let folder = folder("purge-words");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, ctx UUID CONTEXT_ID) \
         HISTORY CURRENT ONLY SYNC OFF",
    );
    let (own, others) = (b"context-of-heron", b"context-of-other");
    let save = |id: i64, word: &str| {
        let ctx = Uuid::from_bytes(if id == 1 { *own } else { *others });
        run(
            &db,
            &format!("INSERT INTO notes VALUES ({id}, 'REFUND {word}', '{ctx}')"),
        );
    };
    for (id, word) in (1..).zip(["HERONQX", "PLOVERQX", "BITTERNQX", "DUNLINQX", "GODWITQX"]) {
        save(id, word);
    }
    run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    run(&db, "UPDATE notes SET body = 'CURLEWQX' WHERE id = 2");
    run(&db, "DELETE FROM notes WHERE id = 3");
    save(3, "KESTRELQX");
    (1000..1248).for_each(|id| save(id, "OTHER")); // 250 pending: a block takes them
    let erased: [&[u8]; 5] = [b"heronqx", b"ploverqx", b"bitternqx", b"curlewqx", own];
    let kept: [&[u8]; 4] = [b"kestrelqx", b"dunlinqx", b"godwitqx", others];
    let found = |db: &Database, name: &str, words: &[&[u8]]| -> Vec<bool> {
        db.verify().expect("a sound store");
        let copy = folder.join(name);
        db.export_snapshot(&copy).unwrap();
        let file = std::fs::read(copy.join("data")).unwrap();
        words.iter().map(|word| has(&file, word)).collect()
    };
    assert_eq!(found(&db, "a", &erased), [true; 5], "in the copy before");
    assert_eq!(found(&db, "b", &kept), [true; 4], "in the copy before");
    run(&db, "PURGE FROM notes WHERE id IN (1, 2)");
    assert_eq!(
        found(&db, "c", &erased),
        [false; 5],
        "a word of an erased note stays, or its Context"
    );
    assert_eq!(
        found(&db, "d", &kept),
        [true; 4],
        "a word of a note that stays is lost, or its Context"
    );
    close(db);
    let records = word_records(&folder);
    let left = records
        .iter()
        .any(|(key, value)| erased.iter().any(|word| has(key, word) || has(value, word)));
    assert!(
        !left,
        "the store itself has no record of an erased word or Context"
    );
}

/// The hundred long notes have 100,000 words, more than are written or erased in one go. A hundred
/// short ones keep the table long enough for a search to go by the index.
#[test]
fn of_long_texts_every_word_is_found_and_a_purge_leaves_none_of_them() {
    let folder = folder("purge-long-texts");
    let db = open(&folder);
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT) \
                 HISTORY CURRENT ONLY SYNC OFF";
    run(&db, table);
    let word = |id: i64, at: i64| {
        let kind = if id <= 40 { "gone" } else { "kept" };
        format!("{kind}{id:03}x{at:03}ofalongtext")
    };
    let text = |id: i64| match id {
        ..=100 => (0..1_000)
            .map(|at| word(id, at))
            .collect::<Vec<_>>()
            .join(" "),
        _ => "short".to_owned(),
    };
    let rows = (1..=200).map(|id| format!("({id}, '{}')", text(id)));
    let rows = rows.collect::<Vec<_>>().join(", ");
    run(&db, &format!("INSERT INTO notes VALUES {rows}"));
    run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    // One word of every hundred and one, alone, so from every part of each long text; that the index
    // has each of the others too is for `verify` to say, which cuts the texts again.
    let look_up = |erased: i64| {
        db.verify()
            .expect("the index has every word of the notes and no other");
        for nth in (0..100_000).step_by(101) {
            let (id, word) = (1 + nth / 1_000, word(1 + nth / 1_000, nth % 1_000));
            let sql = format!("SELECT id FROM notes WHERE body @@ '{word}'");
            let wanted = if id <= erased { vec![] } else { vec![id] };
            assert_eq!(
                ids(&db, &sql),
                wanted,
                "{word}, notes to {erased} are erased"
            );
        }
    };
    look_up(0);
    run(&db, "PURGE FROM notes WHERE id <= 40");
    look_up(40);
    close(db);
    let records = word_records(&folder);
    let left = records.keys().find(|key| has(key, b"gone"));
    assert_eq!(left, None, "no word of an erased text is left in the store");
}

/// A note whose text is replaced twice and which is then deleted leaves its words in three blocks,
/// under three numbers of its key.
#[test]
fn a_purge_takes_the_words_of_a_note_out_of_every_block_it_stood_in() {
    let folder = folder("purge-words-of-each-text");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT) HISTORY CURRENT ONLY SYNC OFF",
    );
    run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    let texts = ["heronqx", "ploverqx", "bitternqx"];
    for (at, text) in texts.into_iter().enumerate() {
        match at {
            0 => run(&db, &format!("INSERT INTO notes VALUES (1, '{text}')")),
            _ => run(
                &db,
                &format!("UPDATE notes SET body = '{text}' WHERE id = 1"),
            ),
        };
        // A block has 4,096 notes, and these fill the one that the text of note 1 goes into.
        let others = (1..4_096).map(|id| format!("({}, 'other')", 10_000 * (at + 1) + id));
        let others = others.collect::<Vec<_>>().join(",");
        run(&db, &format!("INSERT INTO notes VALUES {others}"));
    }
    run(&db, "DELETE FROM notes WHERE id = 1");
    // In a word record the block's number stands before the word.
    let found = |name: &str| {
        db.verify().expect("a sound store");
        let copy = folder.join(name);
        db.export_snapshot(&copy).unwrap();
        let file = std::fs::read(copy.join("data")).unwrap();
        let records = word_records(&copy);
        texts.map(|text| {
            let mut keys = records.keys().filter(|key| key.ends_with(text.as_bytes()));
            let block = keys.next().map(|key| key[9]);
            assert_eq!(keys.next(), None, "one block has the word {text}");
            assert_eq!(block.is_some(), has(&file, text.as_bytes()), "{text}");
            block
        })
    };
    assert_eq!(
        found("before"),
        [Some(0), Some(1), Some(2)],
        "each its block"
    );
    run(&db, "PURGE FROM notes WHERE id = 1");
    assert_eq!(
        found("after"),
        [None; 3],
        "no word of the note in any block"
    );
    close(db);
    let records = word_records(&folder);
    let left = records
        .keys()
        .any(|key| texts.iter().any(|text| has(key, text.as_bytes())));
    assert!(!left, "the store itself has no record of the note's words");
}

/// `PURGE` clears the text of failures "both there and in memory". The report of a job the engine
/// could not finish holds that text twice: in `last_failure` and in the failure of its `state`.
#[test]
fn a_purge_clears_the_failure_text_in_a_jobs_state_too() {
    let words = "blue heron";
    let refuses = Arc::new(AtomicBool::new(false));
    let now = Arc::new(AtomicU64::new(100));
    let mut options = clock_options(Arc::new(At(now.clone())));
    let asked = refuses.clone();
    at_jobs(&mut options, move |_| {
        let fails = asked.load(SeqCst) && runs(&["ExpiredRows", "stage_events_of_commit"]);
        assert!(!fails, "not to be deleted: blue heron");
    });
    let db = open_with(&folder("purge-job-state"), options).unwrap();
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT) RETAIN 1 SECONDS",
    );
    run(&db, "INSERT INTO t VALUES (1, 'blue heron')");
    now.store(500, SeqCst);
    refuses.store(true, SeqCst);
    db.finish_background_work().unwrap();
    refuses.store(false, SeqCst);
    let report = || format!("{:?}", db.maintenance_jobs().unwrap());
    assert_eq!(report().matches(words).count(), 2, "{}", report());
    assert_eq!(run(&db, "PURGE FROM t").rows_affected(), 1);
    assert!(!format!("{:?}", shown(&db, "SHOW MAINTENANCE_JOBS")).contains(words));
    assert!(!report().contains(words), "{}", report());
}

/// A row erased while an index is being built stands in a block of the partition and in one the
/// build wrote. When the build's own record is gone the PURGE erases both all the same.
fn purge_erases_lost_build(phase: u8) {
    const GONE: [i64; 4] = [5, 300, 500, 590];
    let keys = GONE.map(support::records::key_of);
    // The numbers of each erased vector, as the blocks of a closed store have them.
    let copies = |folder: &std::path::Path| -> Vec<Vec<u8>> {
        let records = raw::vector_records(folder);
        let blocks = records.iter().filter(|(key, _)| key[0] == 0);
        let slots = blocks.flat_map(|(_, block)| support::records::slots_of(block, 512));
        let gone = slots.filter(|(key, _)| keys.iter().any(|gone| gone == key));
        gone.map(|(_, slot)| slot[8..].to_vec()).collect()
    };
    let folder = build_without_record("missing-build-purged", phase);
    let before = copies(&folder);
    assert!(before.len() >= GONE.len(), "the search finds them before");
    if (3..=5).contains(&phase) {
        let twice = 2 * GONE.len();
        assert_eq!(before.len(), twice, "the build has written its own copies");
    }
    let db = open(&folder);
    let purged = run(&db, "PURGE FROM docs WHERE id IN (5, 300, 500, 590)");
    assert_eq!(purged.rows_affected(), 4);
    close(db);
    assert_eq!(
        copies(&folder).len(),
        0,
        "no block keeps a vector of an erased row, whatever the lost build wrote"
    );
    let db = open(&folder);
    let after = folder.join("after");
    db.export_snapshot(&after).unwrap();
    let file = std::fs::read(after.join("data")).unwrap();
    assert!(
        before.iter().all(|numbers| !has(&file, numbers)),
        "the numbers of an erased vector are nowhere in the file"
    );
    db.verify().expect("the PURGE leaves a sound store");
}

/// One test for each of the phases of building an index, which gives `$check` its number.
macro_rules! in_phases {
    ($check:ident: $($name:ident $phase:literal,)*) => {$(
        #[test]
        fn $name() { $check($phase); }
    )*};
}
in_phases! {
    purge_erases_lost_build:
    a_purge_erases_what_a_build_lost_when_training_wrote 0,
    a_purge_erases_what_a_build_lost_when_assigning_wrote 1,
    a_purge_erases_what_a_build_lost_when_writing_groups_wrote 2,
    a_purge_erases_what_a_build_lost_when_measuring_the_gap_wrote 3,
    a_purge_erases_what_a_build_lost_when_measuring_the_width_wrote 4,
    a_purge_erases_what_a_build_lost_when_put_in_force_wrote 5,
    a_purge_erases_what_a_build_lost_when_removing_departed_rows_wrote 6,
}
