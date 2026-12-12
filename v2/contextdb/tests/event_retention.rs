//! The events a store saves are one run from the oldest kept to the newest, their bytes counted:
//! `verify` holds the run to its counts, an export copies both, and at a full disk limit the
//! oldest give way so writes go on, refused only while a reader holds the room they free.
mod support;

use contextdb::{Database, Error, params};
use std::path::{Path, PathBuf};

/// A closed store whose six user commits saved seven events, numbered 1 to 7.
fn store_with_events(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    for id in 1..=5 {
        support::run(&db, &format!("INSERT INTO t VALUES ({id}, 0)"));
    }
    support::close(db);
    folder
}

/// What `verify` says of a copy of `folder` once `change` has been made to the copy.
fn verified_after(folder: &Path, name: &str, change: impl FnOnce(&Path)) -> contextdb::Result<()> {
    let copy = support::folder(name);
    std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
    change(&copy);
    let db = support::open(&copy);
    let verified = db.verify().map(drop);
    support::close(db);
    verified
}

#[test]
fn verify_holds_the_saved_events_to_one_run_and_to_their_counts() {
    // A store that never saved an event counts none, and is sound.
    let fresh = support::folder("event-counts-fresh");
    support::close(support::open(&fresh));
    assert_eq!(support::raw::saved_event_numbers(&fresh), [0, 0, 0]);
    let db = support::open(&fresh);
    db.verify().expect("a store with no saved event is sound");
    support::close(db);
    let folder = store_with_events("event-counts");
    let [oldest, newest, bytes] = support::raw::saved_event_numbers(&folder);
    assert_eq!((oldest, newest), (1, 7));
    assert!(verified_after(&folder, "event-counts-sound", |_| ()).is_ok());
    // Every event retired: the newest number stays, the oldest is one past it, nothing counted.
    let retired = |at: &Path| support::raw::change_saved_events(at, 1..8, [Some(8), None, Some(0)]);
    assert!(verified_after(&folder, "event-counts-retired", retired).is_ok());
    let damaged = [
        // A missing event inside the run.
        ("missing", 4..5, [None, None, None]),
        // The oldest counted is not the oldest kept.
        ("stale-oldest", 1..2, [None, None, None]),
        ("early-oldest", 0..0, [Some(2), None, None]),
        // The bytes counted are not the bytes kept.
        ("bill", 0..0, [None, None, Some(bytes + 1)]),
        // None kept, and the oldest is neither the first nor one past the newest.
        ("empty", 1..8, [Some(9), None, Some(0)]),
        ("empty-bytes", 1..8, [Some(8), None, Some(bytes)]),
    ];
    for (name, gone, numbers) in damaged {
        let change = |at: &Path| support::raw::change_saved_events(at, gone, numbers);
        let verified = verified_after(&folder, &format!("event-counts-{name}"), change);
        assert!(
            matches!(verified, Err(Error::StoreCorrupted { .. })),
            "{name}: {verified:?}"
        );
    }
}

#[test]
fn an_export_copies_the_saved_events_and_their_counts_and_saves_none_in_its_source() {
    let folder = store_with_events("event-counts-export");
    let db = support::open(&folder);
    let dest = support::folder("event-counts-export-copy").join("copy");
    db.export_snapshot(&dest).expect("export");
    support::close(db);
    let source = support::raw::saved_event_numbers(&folder);
    assert_eq!(
        source[..2],
        [1, 7],
        "the export saved no event in its source"
    );
    assert_eq!(support::raw::saved_event_numbers(&dest), source);
    let copy = support::open(&dest);
    copy.verify().expect("the copy is sound");
    support::close(copy);
}

/// A store whose disk limit is its data file's length and whose free pages rows of one page
/// filled until one was refused, so every write must fit in the pages the writes before it
/// freed.
fn full(name: &str) -> (PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "INSERT INTO t VALUES (1, 0)");
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    for id in 0.. {
        let row = params! { "id" => id, "body" => support::letters(id, 3000) };
        match db.execute("INSERT INTO fill VALUES ($id, $body)", &row) {
            Ok(_) => assert!(id < 1024, "the free pages of a small file run out"),
            Err(Error::DiskLimitExceeded { .. }) => break,
            Err(other) => panic!("a fill row failed for another reason: {other:?}"),
        }
    }
    (folder, db)
}

#[test]
fn at_its_disk_limit_a_store_updates_on_past_many_pages_of_events_and_a_held_reader_refuses() {
    let (folder, db) = full("events-at-the-limit");
    let limit = support::data_file(&folder);
    // Each update saves an event of about 100 bytes: 120 of them fill pages of events the store
    // has no room for, which the oldest events give back as it needs them.
    for n in 1..=120 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    assert_eq!(support::int(&db, "SELECT n FROM t WHERE id = 1"), 120);
    assert!(support::data_file(&folder) <= limit);
    db.verify().expect("sound");
    support::close(db);
    let [oldest, newest, _] = support::raw::saved_event_numbers(&folder);
    assert!(
        oldest > 120 && newest > 120,
        "the oldest gave way: {oldest} {newest}"
    );
    // A reader on an older commit holds every page the writes after it free, so they run out,
    // and the write is refused for room and changes nothing.
    let db = support::open(&folder);
    let held = db.read_session(Default::default()).unwrap();
    let held = held.into_one_moment().unwrap();
    let refused = (121..=600).find_map(|n| {
        let sql = format!("UPDATE t SET n = {n} WHERE id = 1");
        db.execute(&sql, &params! {}).err().map(|error| (n, error))
    });
    let Some((n, Error::DiskLimitExceeded { .. })) = refused else {
        panic!("a held reader refuses a write in the end: {refused:?}")
    };
    assert_eq!(support::int(&db, "SELECT n FROM t WHERE id = 1"), n - 1);
    drop(held);
    support::close(db);
}

#[test]
fn a_write_refused_for_room_leaves_the_oldest_events_it_gave_way_given_way() {
    let (folder, db) = full("events-give-way-for-a-refused-write");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    support::close(db);
    let [before, ..] = support::raw::saved_event_numbers(&folder);
    // A transaction of a row the full store has no room for is refused once, after one batch of
    // the oldest saved events gave way for it. That batch's commit is its own: it stays, though
    // the write it was for is refused.
    let db = support::open(&folder);
    let tx = db.transaction().unwrap();
    let row = params! { "id" => -1, "body" => support::letters(-1, 3000) };
    tx.execute("INSERT INTO fill VALUES ($id, $body)", &row)
        .unwrap();
    let refused = tx.commit();
    assert!(
        matches!(refused, Err(Error::DiskLimitExceeded { .. })),
        "{refused:?}"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM fill WHERE id = -1"),
        0
    );
    support::close(db);
    let [after, ..] = support::raw::saved_event_numbers(&folder);
    assert!(
        after > before,
        "the batch retired for the refused write is kept: {before} {after}"
    );
    // A statement of rows that cannot fit however many give way runs again after each batch
    // until none is left: every saved event retired, the newest number kept and the oldest one
    // past it.
    let db = support::open(&folder);
    let rows = (10_000..10_200).map(|id| format!("({id}, '{}')", support::letters(id, 3000)));
    let sql = format!(
        "INSERT INTO fill VALUES {}",
        rows.collect::<Vec<_>>().join(", ")
    );
    let refused = db.execute(&sql, &params! {});
    assert!(
        matches!(refused, Err(Error::DiskLimitExceeded { .. })),
        "{refused:?}"
    );
    support::close(db);
    let [oldest, newest, bytes] = support::raw::saved_event_numbers(&folder);
    assert_eq!(
        (oldest, bytes),
        (newest + 1, 0),
        "every saved event gave way"
    );
    // And raising the limit of the full store is taken, and the store grows past it; its events
    // are numbered on from the newest.
    let db = support::open(&folder);
    let limit = support::data_file(&folder);
    db.set_disk_limit(limit + (1 << 20)).unwrap();
    let body = params! { "body" => support::letters(1, 300_000) };
    db.execute(
        "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)",
        &params! {},
    )
    .unwrap();
    db.execute("INSERT INTO big VALUES (1, $body)", &body)
        .unwrap();
    assert!(support::data_file(&folder) > limit);
    support::close(db);
    let [again, ..] = support::raw::saved_event_numbers(&folder);
    assert_eq!(
        again,
        newest + 1,
        "the next event is numbered one past the newest"
    );
}

/// The oldest saved event left after 600 writes of a page each at a spent disk limit, in a copy
/// of `base`; `refused` first has a transaction of 200 such rows refused for room.
fn oldest_after_small_writes(base: &Path, name: &str, refused: bool) -> u64 {
    let folder = support::folder(name);
    std::fs::copy(base.join("data"), folder.join("data")).unwrap();
    let db = support::open(&folder);
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let row = |id: i64| params! { "id" => id, "body" => support::letters(id, 3000) };
    if refused {
        let tx = db.transaction().unwrap();
        for id in -200..0 {
            tx.execute("INSERT INTO fill VALUES ($id, $body)", &row(id))
                .unwrap();
        }
        let refused = tx.commit();
        assert!(
            matches!(refused, Err(Error::DiskLimitExceeded { .. })),
            "{refused:?}"
        );
    }
    // A write that a page split takes past the pages kept is refused once while events give way
    // for it, and run again as its refusal says.
    let insert = |id| db.execute("INSERT INTO fill VALUES ($id, $body)", &row(id));
    for id in 1..=600 {
        if let Err(Error::DiskLimitExceeded { .. }) = insert(id) {
            insert(id).unwrap();
        }
    }
    db.verify().expect("sound");
    let (oldest, _) = support::saved_range(&db);
    support::close(db);
    oldest
}

#[test]
fn a_refused_writes_owed_room_is_spent_once_made_and_later_writes_give_way_as_any_would() {
    // At a spent disk limit a write the store refuses for room owes the pages it missed, and the
    // oldest saved events give way until they are free. Once they are, nothing more is owed:
    // the writes after it give events way only for the few pages each needs, so after enough of them a store that had the refusal keeps as many events as one
    // that did not, within the batches of 64 (RETIRE_BATCH_KEYS) that give way at once. Owing
    // the refused write's 200 pages on would give some 400 more events of two to a page way.
    let base = support::folder("owed-room-base");
    let db = support::open(&base);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "CREATE INDEX tn ON t (n)");
    // 2,000 events of a 2,000-letter statement each, two to a page, saved while the disk had
    // room. A clean close gives back the free pages at the end of the file, and each copy's
    // limit is the length it left.
    for i in 0..2000 {
        let word = ["DROP INDEX tn", "CREATE INDEX tn ON t (n)"][i % 2];
        let sql = format!("{word} /* {} */", support::letters(i as i64, 2000));
        support::run(&db, &sql);
    }
    support::close(db);
    let plain = oldest_after_small_writes(&base, "owed-room-plain", false);
    let after = oldest_after_small_writes(&base, "owed-room-refused", true);
    assert!(
        after <= plain + 2 * 64,
        "the refused write's room, once made, is owed no more: the oldest event kept is {after} \
         after it and {plain} without it"
    );
}

#[test]
fn a_disk_limit_raise_retires_no_saved_event_and_a_lowering_at_a_full_limit_gives_way() {
    // A raise never retires saved events to make its own room: its commit runs under the higher
    // limit, and one that does not fit even so is refused with the events kept. Raises
    // of a byte at a full limit each save events into the pages left, until one finds none; SQL
    // takes whole KiB, still less than a page past the file.
    let (folder, db) = full("events-raise-refused");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    let (first, _) = support::saved_range(&db);
    let mut limit = support::data_file(&folder);
    let refused = (0..2000).find_map(|n| {
        let raised = db.set_disk_limit(limit + 1).err();
        let (oldest, _) = support::saved_range(&db);
        assert_eq!(oldest, first, "raise {n} retired no saved event");
        limit += u64::from(raised.is_none());
        raised.map(|error| (n, error))
    });
    let Some((n, Error::DiskLimitExceeded { .. })) = refused else {
        panic!("a byte more gives no page, so the pages run out for a raise: {refused:?}")
    };
    let sql = format!("SET DISK_LIMIT {}K", limit.div_ceil(1024) + 1);
    let again = db.execute(&sql, &params! {}).map(drop);
    assert!(
        matches!(again, Err(Error::DiskLimitExceeded { .. })),
        "a raise by SQL after raise {n} is refused too: {again:?}"
    );
    assert_eq!(
        support::saved_range(&db).0,
        first,
        "a refused raise kept every saved event"
    );
    assert_eq!(db.disk_limit().unwrap(), contextdb::DiskLimit::Bytes(limit));
    // A lowering is no raise: refused for room, it gives the oldest saved events way, as any
    // other write does.
    db.set_disk_limit(limit - 1).unwrap();
    assert_eq!(
        db.disk_limit().unwrap(),
        contextdb::DiskLimit::Bytes(limit - 1)
    );
    let (oldest, _) = support::saved_range(&db);
    assert!(
        oldest > first,
        "the oldest gave way to the lowering: {first} {oldest}"
    );
    db.verify().expect("sound");
    support::close(db);
}

#[test]
fn at_the_smallest_memory_a_setting_commits_after_a_200_kib_event() {
    // The smallest memory a writer is promised is what its open holds and the room to commit one
    // setting, whatever size the events saved before it.
    let folder = support::folder("events-smallest-memory-after-a-large-event");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)");
    let sql = format!(
        "CREATE INDEX hn ON h (n) /* {} */",
        support::letters(5, 200 << 10)
    );
    support::run(&db, &sql);
    support::close(db);
    let smallest = support::opening::opening_charge(&folder, None) + support::limit_commit_bytes();
    let db = support::open_limited(&folder, smallest);
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
    db.verify().unwrap();
    support::close(db);
}

/// Stores whose saved events reach their 64 MiB cap (EVENT_LOG_MAX). These run in the release
/// profile: each writes over 64 MiB of events.
mod at_the_cap {
    use super::support;
    use contextdb::{Database, DatabaseOpenOptions, DiskLimit};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;

    const CAP: u64 = 64 << 20;
    /// Schema changes of `h` that make one saved event each, of the statement's text: an
    /// 8 KiB comment of letters, which saving barely shrinks.
    fn schema_changes(on: &impl support::Run, from: i64, count: i64) {
        for i in from..from + count {
            let word = if i % 2 == 0 {
                "DROP INDEX hn"
            } else {
                "CREATE INDEX hn ON h (n)"
            };
            support::run(on, &format!("{word} /* {} */", support::letters(i, 8192)));
        }
    }
    /// One schema change whose own saved event is past the cap: a comment of 66 MiB.
    fn oversized(db: &Database) {
        support::run(
            db,
            &format!("DROP INDEX hn /* {} */", support::letters(-7, 66 << 20)),
        );
    }
    /// Opens with room for a 66 MiB statement; the open commits nothing.
    fn opened(folder: &Path, mut options: DatabaseOpenOptions) -> Database {
        options.memory_limit = contextdb::MemoryLimit::Bytes(1 << 30);
        support::open_with(folder, options).unwrap()
    }
    fn begun(name: &str) -> (PathBuf, Database) {
        let folder = support::folder(name);
        let db = opened(&folder, DatabaseOpenOptions::default());
        support::run(&db, "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)");
        support::run(&db, "CREATE INDEX hn ON h (n)");
        (folder, db)
    }
    /// A store whose saved events are 2,200 records of 32 KiB, about 70 MiB, saved by one
    /// transaction whose own events its commit keeps: some 190 records, more than a batch of 64
    /// (RETIRE_BATCH_KEYS), past the cap. Its disk limit is `limit`; answers its oldest event.
    fn backlog(name: &str, limit: DiskLimit) -> (PathBuf, u64) {
        let (folder, db) = begun(name);
        db.set_disk_limit(limit).unwrap();
        let tx = db.transaction().unwrap();
        for i in 0..2200 {
            let word = if i % 2 == 0 {
                "DROP INDEX hn"
            } else {
                "CREATE INDEX hn ON h (n)"
            };
            support::run(
                &tx,
                &format!("{word} /* {} */", support::letters(i, 32 << 10)),
            );
        }
        tx.commit().unwrap();
        let (oldest, _) = support::saved_range(&db);
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes > CAP + 128 * (32 << 10),
            "more than two batches of records past the cap: {bytes}"
        );
        (folder, oldest)
    }

    #[test]
    fn at_the_smallest_memory_a_disk_limit_change_ends_a_store_past_the_cap_inside_it() {
        // A DISK_LIMIT commit gives saved events way past its one batch once it is saved, and at
        // the smallest memory a writer is promised the store still ends inside the cap.
        let (folder, _) = backlog("cap-smallest-memory-limit", DiskLimit::Bytes(1 << 30));
        let smallest =
            support::opening::opening_charge(&folder, None) + support::limit_commit_bytes();
        let db = support::open_limited(&folder, smallest);
        db.set_disk_limit(DiskLimit::Bytes(2 << 30)).unwrap();
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the raise's commit and the giving way after it end the store inside its cap: {bytes}"
        );
        let db = support::open(&folder);
        db.verify().expect("sound");
        support::close(db);
    }

    #[test]
    fn a_transaction_at_the_cap_on_an_unlimited_disk_gives_many_batches_way_in_its_own_commit() {
        // Saved events are bounded however large one transaction is: the oldest give way inside
        // its commit, as many batches of 64 (RETIRE_BATCH_KEYS) as its own events need, and none
        // of its own.
        let (folder, db) = begun("cap-one-transaction");
        for from in (0..8400).step_by(525) {
            let tx = db.transaction().unwrap();
            schema_changes(&tx, from, 525);
            tx.commit().unwrap();
        }
        let (before, last) = support::saved_range(&db);
        let tx = db.transaction().unwrap();
        schema_changes(&tx, 8400, 400);
        tx.commit().unwrap();
        let (oldest, newest) = support::saved_range(&db);
        assert!(
            newest > last + 400,
            "every schema change saved an event: {last} {newest}"
        );
        assert!(
            oldest > before + 64 && oldest <= last,
            "more than a batch of the oldest gave way in the one commit, and none of its own: \
             from {before} to {oldest}, its own from {last}"
        );
        db.verify().unwrap();
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the saved events stay inside their cap: {bytes}"
        );
        assert!(
            bytes > CAP - (1 << 20),
            "and give way only what the cap asks: {bytes}"
        );
    }

    #[test]
    fn an_event_past_the_cap_is_kept_by_its_commit_and_gives_way_to_the_next() {
        // A commit's own events never give way for it; the next commit's do.
        let (folder, db) = begun("cap-oversized-then-small");
        schema_changes(&db, 0, 200);
        let (_, before) = support::saved_range(&db);
        oversized(&db);
        let (oldest, newest) = support::saved_range(&db);
        assert_eq!(
            oldest,
            before + 1,
            "only the oversized commit's events are kept"
        );
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the oversized event is kept whole: {bytes}");
        let db = support::open(&folder);
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        let (after, last) = support::saved_range(&db);
        assert!(
            after > newest && last >= after,
            "the oversized event gave way: {after}"
        );
        db.verify().unwrap();
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes < 1 << 20,
            "only the small commit's events are left: {bytes}"
        );
    }

    #[test]
    fn at_the_smallest_memory_a_setting_commits_after_an_event_past_the_cap() {
        // The smallest memory a writer is promised is what its open holds and the room to
        // commit one setting, however large the events it makes give way.
        let (folder, db) = begun("cap-smallest-memory");
        oversized(&db);
        let (_, own) = support::saved_range(&db);
        support::close(db);
        let smallest =
            support::opening::opening_charge(&folder, None) + support::limit_commit_bytes();
        let db = support::open_limited(&folder, smallest);
        support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
        db.verify().expect("sound");
        support::close(db);
        let [oldest, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            oldest > own,
            "the oversized event, {own}, gave way to the setting: the oldest is {oldest}"
        );
        assert!(
            bytes < 1 << 20,
            "the oversized event gave way to the setting: {bytes}"
        );
    }

    #[test]
    fn a_kill_in_a_disk_limit_raise_past_the_cap_leaves_the_counts_whole_and_the_next_write_ends_it()
     {
        // Raising the limit of a store whose events are past their cap by more than a batch:
        // the raise's commit gives one batch way and the giving way after it the rest, each in
        // its own commit. A kill at any storage call leaves the old limit with every event, or
        // the new one with whole batches given way; the counts hold to the events either way,
        // and the next write ends the store inside its cap.
        let test = "at_the_cap::a_kill_in_a_disk_limit_raise_past_the_cap_leaves_the_counts_whole_and_the_next_write_ends_it";
        let (old, new) = (DiskLimit::Bytes(1 << 30), DiskLimit::Bytes(2 << 30));
        if let Some(role) = support::role() {
            let (storage, calls) =
                support::faulting_before_call(role.number("stop_at"), true, false);
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            let db = opened(&role.folder, options);
            support::say(format!("raising {}", calls.load(Ordering::SeqCst)));
            db.set_disk_limit(new).unwrap();
            support::say("raised 1");
            support::close(db);
            support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
            return;
        }
        let (source, own) = backlog("cap-raise-source", old);
        let [_, newest, _] = support::raw::saved_event_numbers(&source);
        let counted = support::folder("cap-raise-count");
        std::fs::copy(source.join("data"), counted.join("data")).unwrap();
        let (begins, calls, _) = support::learned(test, "raiser", &counted, Some("raising"));
        // Whether a kill left the raise saved and its events still past the cap: the giving way
        // after the raise's commit is the part a kill can cut short.
        let mut seen = [false; 3];
        support::for_each_stop(
            test,
            "raiser",
            begins + 1..=calls,
            source,
            |k, folder, before| {
                let raised = support::last_number(before, "raised").is_some();
                let db = support::open(folder);
                db.verify().unwrap();
                let limit = db.disk_limit().unwrap();
                support::close(db);
                let [oldest, last, bytes] = support::raw::saved_event_numbers(folder);
                if limit == old {
                    assert!(
                        !raised,
                        "killed at storage call {k}: the raise was answered"
                    );
                    assert_eq!(
                        (oldest, last),
                        (own, newest),
                        "killed at storage call {k}: the old limit keeps every event"
                    );
                } else {
                    assert_eq!(limit, new, "killed at storage call {k}");
                    assert_eq!(
                        last,
                        newest + 2,
                        "killed at storage call {k}: the raise saved its commit's two events"
                    );
                    assert!(
                        bytes <= CAP || (oldest - own) % 64 == 0,
                        "killed at storage call {k}: whole batches gave way, {own} to {oldest}"
                    );
                }
                seen[usize::from(limit == new) + usize::from(limit == new && bytes > CAP)] = true;
                let db = support::open(folder);
                support::run(&db, "INSERT INTO h VALUES (1, 1)");
                db.verify().unwrap();
                support::close(db);
                let [_, _, bytes] = support::raw::saved_event_numbers(folder);
                assert!(
                    bytes <= CAP,
                    "killed at storage call {k}: the next write ends the store inside its cap: \
                     {bytes}"
                );
            },
        );
        assert_eq!(
            seen,
            [true, true, true],
            "kills land before the raise commits, after it with events past the cap, and after \
             they gave way"
        );
    }

    #[test]
    fn a_drain_refused_after_a_raise_is_returned_and_the_next_write_finishes_it() {
        // A raise is saved by its own commit, and the giving way after it belongs to the same
        // call: a write of that giving way that fails comes back to the caller, never dropped,
        // with the raise saved, and the next write finishes the giving way.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        let (old, raised) = (DiskLimit::Bytes(1 << 30), DiskLimit::Bytes(2 << 30));
        let (folder, _) = backlog("drain-refused", old);
        // Counts, while armed, the syncs and the writes since the last of them, and fails one
        // write: the first after `syncs` syncs and `writes` writes past the last of them.
        let watched = |(syncs, writes): (u64, u64)| {
            let armed = Arc::new(AtomicBool::new(false));
            let seen = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
            let failed = Arc::new(AtomicBool::new(false));
            let (on, counted, cut) = (armed.clone(), seen.clone(), failed.clone());
            let storage = support::failing_storage(move |call| match call {
                _ if !on.load(SeqCst) => Ok(()),
                support::Call::Sync => {
                    counted[0].fetch_add(1, SeqCst);
                    counted[1].store(0, SeqCst);
                    Ok(())
                }
                support::Call::Write(..) => {
                    let after = counted[1].fetch_add(1, SeqCst);
                    match counted[0].load(SeqCst) == syncs
                        && after == writes
                        && !cut.swap(true, SeqCst)
                    {
                        true => Err(std::io::Error::other("the giving way's first write fails")),
                        false => Ok(()),
                    }
                }
                _ => Ok(()),
            });
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            (options, armed, seen, failed)
        };
        // One setting's commit, counted on a copy of the store once a first setting gave its saved
        // events way to their cap: its syncs, and its writes after the last of them.
        let copy = support::folder("drain-refused-count");
        std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
        let (options, armed, seen, _) = watched((u64::MAX, u64::MAX));
        let db = opened(&copy, options);
        support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 777");
        armed.store(true, SeqCst);
        support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 778");
        armed.store(false, SeqCst);
        let one_commit = (seen[0].load(SeqCst), seen[1].load(SeqCst));
        support::close(db);
        assert!(one_commit.0 > 0, "a commit syncs the data file");

        // The raise's commit is one such commit; the write after it is the giving way's first.
        let (options, armed, _, failed) = watched(one_commit);
        let db = opened(&folder, options);
        armed.store(true, SeqCst);
        let refused = db.set_disk_limit(raised);
        armed.store(false, SeqCst);
        assert!(
            failed.load(SeqCst),
            "a write after the raise's commit was failed"
        );
        assert!(
            refused.is_err(),
            "the failed write of the giving way after the raise comes back to the caller: {refused:?}"
        );
        drop(db);
        let db = support::open(&folder);
        assert_eq!(db.disk_limit().unwrap(), raised, "the raise is saved");
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the giving way was cut short: {bytes}");
        let db = support::open(&folder);
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        db.verify().expect("sound");
        support::close(db);
        let [_, _, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the next write ends the store inside its cap: {bytes}"
        );
    }

    #[test]
    fn a_kill_in_a_lowering_owed_more_than_one_batch_never_leaves_the_lower_limit_over_the_cap() {
        // Only a raise saves its limit before the saved events give way: a lowering gives the
        // events past their cap way first, so a kill at any storage call of it never leaves the
        // lower limit saved with the events over their cap.
        let test = "at_the_cap::a_kill_in_a_lowering_owed_more_than_one_batch_never_leaves_the_lower_limit_over_the_cap";
        let (old, new) = (DiskLimit::Bytes(1 << 30), DiskLimit::Bytes(512 << 20));
        if let Some(role) = support::role() {
            let (storage, calls) =
                support::faulting_before_call(role.number("stop_at"), true, false);
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            let db = opened(&role.folder, options);
            support::say(format!("lowering {}", calls.load(Ordering::SeqCst)));
            db.set_disk_limit(new).unwrap();
            support::say("lowered 1");
            support::close(db);
            support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
            return;
        }
        let (source, _) = backlog("cap-lower-source", old);
        let counted = support::folder("cap-lower-count");
        std::fs::copy(source.join("data"), counted.join("data")).unwrap();
        let (begins, calls, _) = support::learned(test, "lowerer", &counted, Some("lowering"));
        // Whether a kill left the old limit or the lower one: the sweep must land on both sides.
        let mut seen = [false; 2];
        support::for_each_stop(
            test,
            "lowerer",
            begins + 1..=calls,
            source,
            |k, folder, before| {
                let db = support::open(folder);
                db.verify().unwrap();
                let limit = db.disk_limit().unwrap();
                support::close(db);
                if support::last_number(before, "lowered").is_some() {
                    assert_eq!(
                        limit, new,
                        "killed at storage call {k}: the lowering was answered"
                    );
                }
                let [_, _, bytes] = support::raw::saved_event_numbers(folder);
                if limit == new {
                    assert!(
                        bytes <= CAP,
                        "killed at storage call {k}: the lower limit is saved with its events \
                         over their cap: {bytes}"
                    );
                } else {
                    assert_eq!(limit, old, "killed at storage call {k}");
                }
                seen[usize::from(limit == new)] = true;
            },
        );
        assert_eq!(
            seen,
            [true, true],
            "kills land before the lower limit is saved and after it"
        );
    }

    /// Holds the first commit it is told of once armed: the commit's thread waits at the barrier
    /// until the test has done its work and meets it there again.
    #[derive(Default)]
    struct Paused {
        armed: std::sync::atomic::AtomicBool,
        meet: std::sync::OnceLock<std::sync::Arc<std::sync::Barrier>>,
    }
    impl contextdb::DatabasePlugin for Paused {
        fn post_commit(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource) {
            if self.armed.swap(false, Ordering::SeqCst) {
                let meet = self.meet.get().expect("a barrier");
                meet.wait();
                meet.wait();
            }
        }
    }

    #[test]
    fn a_commit_made_while_a_raise_tells_its_plugin_keeps_its_events_through_the_raises_giving_way()
    {
        // The giving way after a raise is the raise's own: it retires only events saved before
        // the raise's, never those of a commit made in between by another thread, even one whose
        // own event is past the cap (the oldest give way, never a commit's own).
        let (folder, _) = backlog("cap-raise-and-another-commit", DiskLimit::Bytes(1 << 30));
        let paused = std::sync::Arc::new(Paused::default());
        let meet = std::sync::Arc::new(std::sync::Barrier::new(2));
        paused.meet.set(meet.clone()).expect("set once");
        let mut options = DatabaseOpenOptions::default();
        options.plugin = Some(paused.clone());
        let db = opened(&folder, options);
        paused.armed.store(true, Ordering::SeqCst);
        let (first, last) = std::thread::scope(|scope| {
            let raise = scope.spawn(|| db.set_disk_limit(DiskLimit::Bytes(2 << 30)));
            // The raise is saved and its plug-in is being told; its giving way has not begun.
            meet.wait();
            oversized(&db);
            let own = support::saved_range(&db);
            meet.wait();
            raise
                .join()
                .expect("the raise's thread")
                .expect("the raise is saved");
            own
        });
        assert_eq!(db.disk_limit().unwrap(), DiskLimit::Bytes(2 << 30));
        db.verify().expect("sound");
        support::close(db);
        let [oldest, newest, bytes] = support::raw::saved_event_numbers(&folder);
        assert!(
            newest >= last && oldest <= first && bytes > CAP,
            "the commit made during the raise keeps its events {first}..={last} whole: the \
             store keeps {oldest}..={newest}, {bytes} bytes"
        );
        let db = support::open(&folder);
        db.verify().expect("sound");
        support::close(db);
    }
}
