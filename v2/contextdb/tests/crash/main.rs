//! Kill and reopen: a writer killed at any storage call of a commit leaves the whole commit or
//! none of it, and the store opens again with nothing to mend by hand. That holds for a commit
//! of rows with vectors and for the commit of a maintenance cycle that seals vectors: after
//! either, every search finds exactly the vectors of the rows that are there. It holds for a
//! commit of rows that reference each other, are counted by a kept count and are indexed by
//! values too long for an index entry: the rows, the counts and the entries are there together
//! or not at all. Damage in the file is refused as damage, by name.
//!
//! A kill lands at a point the child names. The child's storage door counts the writes and
//! syncs of its data file; before call number `stop_at` it announces `stopped` and waits there,
//! and the parent kills it.

mod purge;
#[path = "../support/mod.rs"]
mod support;

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, Value, WrapStorage, params};

use support::{Call, Child, RowDelivery, Run, count, faulting_before_call, for_each_stop, learned};

#[test]
fn a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing() {
    if let Some(role) = support::role() {
        if role.name == "purger" {
            return purge::purging(role);
        }
        return three_commits(role);
    }
    let test = "a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing";
    // Run once to the end to learn how many storage calls three commits make: at least a write
    // and a sync each. Three commits fill both commit slots and write over the first again.
    let (_, calls, _) = learned(test, "writer", &store_with_rows("kill-count", 0), None);
    assert!(calls >= 6, "three commits made {calls} writes and syncs");

    let store = store_with_rows("kill-source", 0);
    let sequel = support::folder("kill-again");
    let mut from = 0;
    for_each_stop(test, "writer", 1..=calls, store, |k, folder, before| {
        // Commits that had returned before the kill.
        let committed = support::last_number(before, "committed").unwrap_or(0) as i64;

        let db = support::open(folder); // it must open: there is nothing to mend by hand
        assert_eq!(
            db.opened_past_damage().unwrap(),
            None,
            "killed at storage call {k}: a commit cut short is no damage, so the open says nothing"
        );
        let rows = support::int(&db, "SELECT COUNT(*) FROM t");
        assert!(
            rows == committed || rows == committed + 1,
            "killed at storage call {k}: {rows} rows are there, {committed} commits had returned"
        );
        support::assert_rows_are(&db, 1..=rows);
        // The store goes on from the state it reopened at.
        support::insert(&db, rows + 1..=rows + 1);
        support::assert_rows_are(&db, 1..=rows + 1);
        if k == calls / 2 {
            fs::copy(folder.join("data"), sequel.join("data")).unwrap();
            from = rows + 1;
        }
    });
    let counted = support::folder("kill-again-count");
    fs::copy(sequel.join("data"), counted.join("data")).unwrap();
    let (_, calls, _) = learned(test, "writer", &counted, None);
    for_each_stop(
        test,
        "writer",
        [1, calls / 2, calls],
        sequel,
        |_, folder, before| {
            let db = support::open(folder);
            let committed = support::last_number(before, "committed").map_or(from, |n| n as i64);
            let rows = support::int(&db, "SELECT COUNT(*) FROM t");
            assert!(rows == committed || rows == committed + 1);
            support::assert_rows_are(&db, 1..=rows);
            db.verify().unwrap();
        },
    );
    purge::kill_workload(test);
}

/// Commits the next three rows, one commit each, announcing `committed <n>` after each one returns, and
/// `calls <total>` once the store is closed.
fn three_commits(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    let first = support::int(&db, "SELECT COUNT(*) FROM t") + 1;
    for n in first..first + 3 {
        support::insert(&db, n..=n);
        support::say(format!("committed {n}"));
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_kill_inside_a_commit_of_many_rows_keeps_rows_index_and_count_together() {
    if let Some(role) = support::role() {
        return one_large_commit(role, 1010);
    }
    let test = "a_kill_inside_a_commit_of_many_rows_keeps_rows_index_and_count_together";
    // Run once to the end to learn which storage calls belong to the large commit.
    let folder = store_with_rows("kill-large-count", 10);
    let (begins, calls, _) = learned(test, "writer", &folder, Some("committing"));
    assert!(
        calls > begins,
        "a commit of a thousand rows made no write and no sync"
    );

    let store = store_with_rows("kill-large-source", 10);
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let returned = before.iter().any(|line| line == "committed");

            // The store holds the rows from before the commit or the rows from after it, and in
            // either case its rows, its index and its kept count say the same.
            let db = support::open(folder);
            match support::int(&db, "SELECT COUNT(*) FROM t") {
                10 if !returned => support::assert_rows_are(&db, 1..=10),
                1005 => support::assert_rows_are(&db, 6..=1010),
                rows => panic!(
                    "killed at storage call {k}: {rows} rows are there; the commit had {}returned",
                    if returned { "" } else { "not " }
                ),
            }
        },
    );
}

/// In one transaction removes rows 1 to 5 and adds rows 11 to `last`. Announces `committing <n>`
/// with the storage calls made so far when the commit is about to begin, `committed` when it
/// has returned, and `calls <total>` once the store is closed.
fn one_large_commit(role: support::Role, last: i64) {
    let (db, calls) = open_stopping(&role);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "DELETE FROM t WHERE id <= 5");
    support::insert(&tx, 11..=last);
    support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
    tx.commit().expect("commit");
    support::say("committed");
    // Maintenance runs only when called, so the newest commit is this one.
    support::say(format!("commit {}", support::watermark(&db).get()));
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_damaged_page_is_refused_as_damage_by_name() {
    if let Some(role) = support::role() {
        return killed_writer(role);
    }
    let folder = store_with_rows("damaged-page", 300);
    // The store is one a killed writer left, so no clean close has checked it.
    let mut writer = Child::start(
        "a_damaged_page_is_refused_as_damage_by_name",
        "writer",
        &folder,
    );
    writer.expect("committed");
    writer.kill();
    let wanted: Vec<Vec<Value>> = (1..=310).map(support::row).collect();

    // Through a reader: each page the scan reads is damaged in turn, on its way from the file.
    let on_disk = fs::read(folder.join("data")).expect("read the data file");
    let refused = damage_each_page_of_a_scan(&wanted, support::SCAN, |storage| {
        let mut options = support::reader_options(None);
        options.storage = Some(storage);
        ReadSession::open_with_options(&folder, options)
    });
    assert!(refused > 0, "no damaged page was refused through a reader");
    // A reader that met damage rebuilt nothing: the file is byte for byte what it was.
    assert!(
        fs::read(folder.join("data")).expect("read the data file") == on_disk,
        "a reader that met damage changed the data file"
    );

    // Through the writer: the same.
    let refused = damage_each_page_of_a_scan(&wanted, support::SCAN, |storage| {
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        support::open_with(&folder, options)
    });
    assert!(
        refused > 0,
        "no damaged page was refused through the writer"
    );
    // The file itself was never damaged, and nothing was rebuilt from a damaged read: opened
    // with no damage on the way, the store holds what it held.
    support::assert_rows_are(&support::open(&folder), 1..=310);
}

#[test]
fn a_damaged_page_of_an_indexed_search_is_refused_as_damage_by_name() {
    let folder = support::folder("damaged-vector-page");
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=300, "a", |n| support::gathered(n, DIMENSION));
    support::maintenance(&db);
    assert_eq!(groups(&db), Value::Int64(17), "the IVF is built");
    support::load_docs(&db, 301..=310, "a", |n| support::gathered(n, DIMENSION));
    let sql = support::by_mode(None, "INDEXED", 10);
    let query = support::gathered(98_101, DIMENSION);
    let wanted = support::search(&db, &sql, &query).unwrap().rows().to_vec();
    support::close(db);
    let reader = |storage| {
        let mut options = support::reader_options(None);
        options.storage = Some(storage);
        ReadSession::open_with_options(&folder, options)
    };
    assert!(
        damage_each_page_of_a_scan(&wanted, &sql, reader) > 0,
        "a reader met no damage"
    );
    let writer = |storage| {
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        support::open_with(&folder, options)
    };
    assert!(
        damage_each_page_of_a_scan(&wanted, &sql, writer) > 0,
        "the writer met no damage"
    );
}

/// Opens the store, adds rows 301 to 310, announces `committed` and holds the store until it is
/// killed.
fn killed_writer(role: support::Role) {
    let db = support::open(&role.folder);
    support::insert(&db, 301..=310);
    support::say("committed");
    support::hear();
}

/// A store whose newest saved commit is damaged on disk after a kill opens on the commit before
/// it and says so, for a writer and for a read session alone; what the dropped commit wrote is
/// gone, everything earlier is there, and the store goes on. A clean close and reopen says
/// nothing more. Before that, with no damage: a writer killed inside its next commit, once that
/// commit's header naming it the newest is written, leaves a store on which a read session alone
/// is served the commit the next writer opens on, at least every commit that had returned and
/// never one before it, whether the `lock` file the dead writer left names it or this process.
#[test]
fn a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so() {
    let test = "a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so";
    if let Some(role) = support::role() {
        // With `stop=1`, once row 6 has returned the commit of row 7 is killed at the first write
        // or sync after its header write that names it the newest commit, not yet synced.
        let (next, named) = (Arc::new(AtomicBool::new(false)), AtomicBool::new(false));
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::storage({
            let next = next.clone();
            move |call| match call {
                Call::Write(..) | Call::Sync if named.load(Ordering::SeqCst) => {
                    support::wait_to_be_killed("stopped")
                }
                Call::Write(0, header) if next.load(Ordering::SeqCst) && header[9] & 8 != 0 => {
                    named.store(true, Ordering::SeqCst)
                }
                _ => {}
            }
        }));
        let db = support::open_with(&role.folder, options).expect("open");
        support::say(format!(
            "before {}",
            db.committed_watermark().unwrap().get()
        ));
        support::insert(&db, 6..=6);
        support::say("committed");
        if role.number("stop") == 0 {
            support::hear();
            return;
        }
        next.store(true, Ordering::SeqCst);
        support::insert(&db, 7..=7);
        unreachable!("the commit of row 7 wrote no header naming it the newest, not yet synced");
    }
    let folder = store_with_rows("killed-inside-a-commit", 5);
    let lines = support::format_lines(&folder);
    let mut writer = Child::start(test, "writer stop=1", &folder);
    writer.until("committed");
    writer.expect("stopped");
    writer.kill();
    assert_eq!(support::format_lines(&folder), lines, "kept through a kill");
    let sql = "SELECT id FROM t ORDER BY id";
    let reader = support::open_reader(&folder, None);
    let alone = support::ids(&reader, sql);
    let data = Value::Int64(support::data_file(&folder) as i64);
    let said = "with its writer killed, a reader measures data, never a dead writer's count";
    assert_eq!(
        support::rows(&reader, "SHOW DISK_LIMIT")[0][1],
        data,
        "{said}"
    );
    drop(reader);
    fs::write(folder.join("lock"), std::process::id().to_string()).unwrap();
    // A `room` cut shorter than a page is never mapped: the reader counts `data` alone, and the
    // next writer makes it a page again.
    fs::write(folder.join("room"), b"cut").unwrap();
    let reader = support::open_reader(&folder, None);
    let named_here = support::ids(&reader, sql);
    assert_eq!(
        support::rows(&reader, "SHOW DISK_LIMIT")[0][1],
        data,
        "a short room is not read"
    );
    drop(reader);
    let db = support::open(&folder);
    assert_eq!(
        fs::metadata(folder.join("room")).unwrap().len(),
        4096,
        "room is a page again"
    );
    let next = support::ids(&db, sql);
    support::close(db);
    assert!(
        next.starts_with(&[1, 2, 3, 4, 5, 6]),
        "the next writer opens on every commit that returned: {next:?}"
    );
    assert_eq!(
        (alone, named_here),
        (next.clone(), next),
        "a read session alone after the kill, its lock naming the dead writer and then this \
         process, is served the commit the next writer opens on, never the one before it"
    );

    let folder = store_with_rows("past-damage", 5);
    let mut writer = Child::start(test, "writer stop=0", &folder);
    let announced = writer.until("committed");
    writer.kill();
    let before = support::last_number(&announced, "before").expect("the child named its commit");
    support::damage::damage_newest_commit(&folder);

    // A read session alone on an ordinary folder serves the commit before and does not report:
    // it holds no shared lock, so only the writer's open reports.
    let session = support::open_reader(&folder, None);
    assert_eq!(
        session.opened_past_damage().unwrap(),
        None,
        "a read session on an ordinary folder never asks, so it says nothing"
    );
    support::assert_rows_are(&session, 1..=5);
    drop(session);

    // On a folder marked read-only (its `readers` folder cannot be written) the session holds the
    // store's shared lock with no writer, and says the newest commit was dropped.
    let readers = folder.join("readers");
    let mark =
        |mode| fs::set_permissions(&readers, std::os::unix::fs::PermissionsExt::from_mode(mode));
    mark(0o555).unwrap();
    let session = support::open_reader(&folder, None);
    assert_eq!(
        session.opened_past_damage().unwrap().map(|n| n.get()),
        Some(before),
        "a read session with no writer says the newest commit was dropped, and which one it is on"
    );
    drop(session);
    mark(0o755).unwrap();

    let db = support::open(&folder);
    assert_eq!(
        db.opened_past_damage().unwrap().map(|n| n.get()),
        Some(before),
        "the open says it dropped a returned, damaged commit and stands on the one before"
    );
    support::assert_rows_are(&db, 1..=5); // row 6 was in the dropped commit; the rest is intact
    support::insert(&db, 6..=6); // the store is in service: row 6 is free to write again
    support::assert_rows_are(&db, 1..=6);
    assert_eq!(
        db.opened_past_damage().unwrap().map(|n| n.get()),
        Some(before),
        "the answer lasts for the life of the handle"
    );
    support::close(db);

    let db = support::open(&folder);
    assert_eq!(
        db.opened_past_damage().unwrap(),
        None,
        "the dropped commit is gone; a clean reopen has nothing to report"
    );
    support::assert_rows_are(&db, 1..=6);
}

/// Scans the table once to learn which pages the scan reads, then once more for each of those
/// pages with one byte of that page changed on its way from the file. Every time, the scan must
/// be refused as damage or answer with exactly the right rows; never a wrong answer and never
/// another refusal. Returns how many times it was refused as damage.
fn damage_each_page_of_a_scan<S: Run>(
    wanted: &[Vec<Value>],
    scan: &str,
    open: impl Fn(WrapStorage) -> contextdb::Result<S>,
) -> usize {
    // The offsets the scan reads at, in order.
    let scanning = Arc::new(AtomicBool::new(false));
    let offsets = Arc::new(Mutex::new(BTreeSet::new()));
    let session = open(support::storage({
        let (scanning, offsets) = (scanning.clone(), offsets.clone());
        move |call| {
            if let Call::Read(offset, _) = call
                && scanning.load(Ordering::SeqCst)
            {
                offsets.lock().expect("the list of offsets").insert(offset);
            }
        }
    }))
    .unwrap_or_else(|error| panic!("the undamaged store did not open: {error:?}"));
    scanning.store(true, Ordering::SeqCst);
    let query = params! { "q" => support::gathered(98_101, DIMENSION) };
    let answer = session.run(scan, &query).unwrap();
    support::assert_same_rows(answer.rows(), wanted, "the undamaged scan");
    scanning.store(false, Ordering::SeqCst);
    drop(session);
    let offsets = offsets.lock().expect("the list of offsets").clone();
    assert!(
        !offsets.is_empty(),
        "the scan read nothing through the storage door"
    );

    let mut refused = 0;
    for damaged in offsets {
        let storage = support::storage(move |call| {
            if let Call::Read(offset, bytes) = call
                && offset == damaged
                && let Some(byte) = bytes.get_mut(16)
            {
                *byte ^= 0xFF;
            }
        });
        let answer = open(storage).and_then(|session| session.run(scan, &query));
        match answer {
            Err(Error::StoreCorrupted { .. }) => refused += 1,
            Err(other) => panic!("damage in the page at {damaged} was reported as {other:?}"),
            Ok(result) => support::assert_same_rows(
                result.rows(),
                wanted,
                &format!("the answer with damage in the page at {damaged}"),
            ),
        }
    }
    refused
}

/// Rows of padding in the test below, 800 bytes each: 8 MiB.
const PADDING_ROWS: i64 = 10_000;

#[test]
fn a_commit_on_disk_is_reported_and_served_though_the_read_after_it_fails() {
    let test = "a_commit_on_disk_is_reported_and_served_though_the_read_after_it_fails";
    let folder = if let Some(role) = support::role() {
        role.folder
    } else {
        let mut child = Child::start(test, "faults", &support::folder("read-fails-after-commit"));
        child.until("failed");
        child.tell("resume");
        child.end();
        return;
    };
    let (pause, searching, reads) = support::pausing_at_read(1);
    let paused = Arc::new(std::sync::OnceLock::new());
    let fail_kind = Arc::new(AtomicU64::new(0));
    // The storage door counts syncs. Told a number, it fails every read made once that many
    // syncs have been counted: the reads that follow a commit's arrival on disk.
    let syncs = Arc::new(AtomicU64::new(0));
    let fail_after = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    // When set, every read fails, whatever the syncs: reads that fail before a commit is on disk.
    let fail_now = Arc::new(AtomicBool::new(false));
    let options = || {
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage({
            let (syncs, fail_after, failed) = (syncs.clone(), fail_after.clone(), failed.clone());
            let (fail_now, fail_kind) = (fail_now.clone(), fail_kind.clone());
            let (pause, paused, searching, data) = (
                pause.clone(),
                paused.clone(),
                searching.clone(),
                folder.join("data"),
            );
            move |call| {
                if matches!(
                    (&call, fail_kind.load(Ordering::SeqCst)),
                    (Call::Write(..), 1) | (Call::Sync, 2)
                ) {
                    return Err(io::Error::other("a write or sync this test makes fail"));
                }
                if matches!(call, Call::Sync) && fail_kind.load(Ordering::SeqCst) == 3 {
                    panic!("a sync this test makes panic");
                }
                match call {
                    Call::Sync => {
                        syncs.fetch_add(1, Ordering::SeqCst);
                    }
                    Call::Read(offset, out) => {
                        if searching.load(Ordering::SeqCst) {
                            paused
                                .get_or_init(|| pause(fs::File::open(&data).unwrap()).unwrap())
                                .read(offset, out)?;
                        }
                        let after = fail_after.load(Ordering::SeqCst);
                        if fail_now.load(Ordering::SeqCst)
                            || (after > 0 && syncs.load(Ordering::SeqCst) >= after)
                        {
                            failed.fetch_add(1, Ordering::SeqCst);
                            return Err(io::Error::other("a read this test makes fail"));
                        }
                    }
                    Call::Write(..) | Call::Resize(_) | Call::Close => {}
                }
                Ok(())
            }
        }));
        // Under a memory limit of 16 MiB the store's page cache is 4 MiB: a quarter of the limit.
        options.memory_limit = contextdb::MemoryLimit::from_mib(16);
        options
    };
    let db = support::open_with(&folder, options()).expect("open");
    support::declare(&db);
    // A second table twice the size of that 4 MiB page cache, in rows small enough to be
    // kept in the table's own pages and of text that no compressor shortens, so that a row takes
    // the room it is written with. Reading all of it leaves the cache full of its pages, so
    // the pages a commit writes afterwards have to be read back from the file.
    support::run(
        &db,
        "CREATE TABLE padding (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let body: String = (0..800)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'a' + (state >> 60) as u8)
        })
        .collect();
    for first in (1..=PADDING_ROWS).step_by(2000) {
        let tx = db.transaction().expect("begin");
        for id in first..first + 2000 {
            tx.execute(
                "INSERT INTO padding (id, body) VALUES ($id, $body)",
                &params! { "id" => id, "body" => body.as_str() },
            )
            .expect("insert a row of padding");
        }
        tx.commit().expect("commit padding");
    }
    let padding = "SELECT COUNT(body) FROM padding";
    assert_eq!(support::int(&db, padding), PADDING_ROWS);

    // One commit of one row, to learn how many syncs it makes: the last is its arrival on disk.
    syncs.store(0, Ordering::SeqCst);
    support::insert(&db, 1..=1);
    let on_disk_at = syncs.load(Ordering::SeqCst);
    assert!(on_disk_at > 0, "a commit made no sync");
    assert_eq!(support::int(&db, padding), PADDING_ROWS);

    // The same commit for row 2, with every read failing from the moment it is on disk. The
    // commit happened, so the caller is told it did.
    syncs.store(0, Ordering::SeqCst);
    fail_after.store(on_disk_at, Ordering::SeqCst);
    let [id, name, tag] = <[Value; 3]>::try_from(support::row(2)).expect("a row has three columns");
    let commit = db.execute(
        "INSERT INTO t (id, name, tag) VALUES ($id, $name, $tag)",
        &params! { "id" => id, "name" => name, "tag" => tag },
    );
    assert!(
        commit.is_ok(),
        "a commit that reached the disk was reported as {commit:?}"
    );

    // While reads fail, and after they work again, the handle answers with the committed rows or
    // says that the store could not be read. It never answers from before the commit.
    answers_with_rows_or_store_io(&db, 2, "while reads fail");
    // The padding does not fit the page cache, so reading all of it now has to fail, and by
    // name. That also shows the failure this test makes is one the store meets.
    match db.run(padding, &params! {}) {
        Err(error @ Error::StoreIo { .. }) => {
            assert!(
                !error.to_string().contains("reset"),
                "a read that failed is retryable: {error}"
            )
        }
        other => panic!("a scan that must read the file got {other:?} while reads fail"),
    }
    assert!(
        failed.load(Ordering::SeqCst) > 0,
        "no read was made to fail after the commit"
    );
    fail_after.store(0, Ordering::SeqCst);
    support::assert_rows_are(&db, 1..=2); // a failed read does not end the handle

    // The next write lands on top of the commit, or is refused the same way.
    let [id, name, tag] = <[Value; 3]>::try_from(support::row(3)).expect("a row has three columns");
    let rows = match db.execute(
        "INSERT INTO t (id, name, tag) VALUES ($id, $name, $tag)",
        &params! { "id" => id, "name" => name, "tag" => tag },
    ) {
        Ok(_) => 3,
        Err(Error::StoreIo { .. }) => 2,
        Err(other) => panic!("the write after the commit was refused as {other:?}"),
    };
    answers_with_rows_or_store_io(&db, rows, "after the next write");

    // Closed and opened again with nothing failing, the store holds every commit that returned.
    let _ = db.close();
    support::assert_rows_are(&support::open(&folder), 1..=rows);

    // An open, for writing and for reading, while every read fails is a failure of the storage.
    let failing = || {
        support::failing_storage(|call| match call {
            Call::Read(..) => Err(io::Error::other("a read this test makes fail")),
            _ => Ok(()),
        })
    };
    let mut writing = DatabaseOpenOptions::default();
    writing.storage = Some(failing());
    match support::open_with(&folder, writing) {
        Err(Error::StoreIo { .. }) => {}
        other => panic!("an open for writing while reads fail got {:?}", other.err()),
    }
    let mut reading = support::reader_options(None);
    reading.storage = Some(failing());
    match ReadSession::open_with_options(&folder, reading) {
        Err(Error::StoreIo { .. }) => {}
        other => panic!("an open for reading while reads fail got {:?}", other.err()),
    }
    support::assert_rows_are(&support::open(&folder), 1..=rows);
    // A read, a write or a sync fails, or a sync panics and leaves its commit unfinished.
    for kind in [0, 1, 2, 3] {
        let db = support::open_with(&folder, options()).unwrap();
        let read = db.read_session(Default::default()).unwrap();
        let tx = db.transaction().unwrap();
        let mut live = read.open_cursor(support::SCAN, &params! {}).unwrap();
        let empty = "SELECT * FROM t WHERE id=0";
        let mut ended = read.open_cursor(empty, &params! {}).unwrap();
        assert!(ended.fetch(None).unwrap().rows().is_empty());
        for sql in [support::SCAN, "SHOW MEMORY_LIMIT"] {
            db.execute(sql, &params! {}).unwrap();
        }
        db.table_names().unwrap();
        read.execute("SELECT body FROM padding WHERE id = 5010", &params! {})
            .unwrap();
        let scan_sql = "SELECT body FROM padding WHERE id=5000";
        std::thread::scope(|scope| {
            let scan = (kind == 1).then(|| {
                searching.store(true, Ordering::SeqCst);
                scope.spawn(|| read.execute(scan_sql, &params! {}))
            });
            if let Some(scan) = &scan {
                while reads.load(Ordering::SeqCst) == 0 && !scan.is_finished() {
                    std::thread::yield_now();
                }
                assert!(!scan.is_finished(), "scan missed its storage gate");
            }
            searching.store(false, Ordering::SeqCst);
            let failed_before = failed.load(Ordering::SeqCst);
            fail_now.store(kind == 0, Ordering::SeqCst);
            fail_kind.store(kind, Ordering::SeqCst);
            let purge = if kind == 0 {
                "PURGE FROM padding"
            } else {
                "PURGE FROM t"
            };
            let purged = std::panic::AssertUnwindSafe(|| db.execute(purge, &params! {}));
            match std::panic::catch_unwind(purged) {
                Ok(result) => assert!(matches!(result, Err(Error::StoreIo { .. }))),
                Err(_) => assert_eq!(kind, 3, "only a panicking sync unwinds the purge"),
            }
            fail_kind.store(0, Ordering::SeqCst);
            fail_now.store(false, Ordering::SeqCst);
            assert!(kind != 0 || failed.load(Ordering::SeqCst) > failed_before);
            if let Some(scan) = scan {
                support::say("failed");
                let error = scan.join().unwrap().unwrap_err();
                assert!(matches!(error, Error::StoreIo { .. }));
            }
        });
        for refused in [
            db.execute(support::SCAN, &params! {}).map(drop),
            db.execute("SHOW MEMORY_LIMIT", &params! {}).map(drop),
            db.table_names().map(drop),
            db.declaration("t").map(drop),
            db.committed_watermark().map(drop),
            tx.execute(support::SCAN, &params! {}).map(drop),
            read.execute(support::SCAN, &params! {}).map(drop),
            read.table_names().map(drop),
            read.declaration("t").map(drop),
            live.fetch(None).map(drop),
        ] {
            let closed = match kind {
                3 => matches!(refused, Err(Error::StoreCorrupted { .. })),
                _ => matches!(refused, Err(Error::StoreIo { .. })),
            };
            assert_eq!(refused.is_ok(), kind == 0, "kind {kind}: {refused:?}");
            assert!(
                kind == 0 || closed,
                "kind {kind} is refused as the failure it met"
            );
        }
        // A finished cursor answers an empty page whatever its writer met since.
        assert!(ended.fetch(None).unwrap().rows().is_empty(), "kind {kind}");
        assert!(db.execute("SELECT FROM", &params! {}).is_err());
        drop((tx, live, ended, read));
        let _ = db.close();
        let db = support::open(&folder);
        let count = support::int(&db, "SELECT COUNT(*) FROM t");
        assert!([0, rows].contains(&count));
        db.verify().unwrap();
        assert_eq!(support::int(&db, padding), PADDING_ROWS);
        if count == 0 {
            support::insert_together(&db, 1..=rows);
        }
        support::insert(&db, rows + 1..=rows + 1);
        support::run(&db, &format!("DELETE FROM t WHERE id = {}", rows + 1));
        support::assert_rows_are(&db, 1..=rows);
        support::close(db);
    }
}

/// Asserts that the scan and the count of the table give rows 1 to `rows`, or are refused
/// because the store could not be read.
fn answers_with_rows_or_store_io(db: &Database, rows: i64, when: &str) {
    let wanted: Vec<Vec<Value>> = (1..=rows).map(support::row).collect();
    match db.run(support::SCAN, &params! {}) {
        Ok(result) => {
            support::assert_same_rows(result.rows(), &wanted, &format!("the rows {when}"))
        }
        Err(Error::StoreIo { .. }) => {}
        Err(other) => panic!("a scan {when} was refused as {other:?}"),
    }
    match db.run("SELECT COUNT(*) FROM t", &params! {}) {
        Ok(result) => assert_eq!(result.rows(), [[Value::Int64(rows)]], "the count {when}"),
        Err(Error::StoreIo { .. }) => {}
        Err(other) => panic!("a count {when} was refused as {other:?}"),
    }
}

// ---- vectors ----

/// The numbers in a vector of the two tests below.
const DIMENSION: usize = 16;

/// Each row of `docs` has an edge from one node to its own, committed with the row.
fn edge(on: &impl Run, n: i64) {
    let sql = "INSERT INTO edges VALUES ($n, $a, $b, 'E')";
    let (a, b) = (support::context(0), support::context(n as u128));
    on.run(sql, &params! { "n" => n, "a" => a, "b" => b })
        .unwrap();
}

/// A closed store with sealed and pending rows, half of each under `c0` and half under `c1`.
fn store_with_vectors(name: &str, sealed: i64, pending: std::ops::RangeInclusive<i64>) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "PARTITION_KEY (ctx)");
    support::run(
        &db,
        "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT)",
    );
    for numbers in [1..=sealed, pending] {
        let tx = db.transaction().expect("begin");
        numbers.clone().for_each(|n| edge(&tx, n));
        support::insert_docs(&tx, numbers, DIMENSION, |n| format!("c{}", n % 2));
        tx.commit().expect("commit");
        // The first batch is sealed before the rest arrive.
        if support::int(&db, "SELECT COUNT(*) FROM docs") == sealed {
            assert_eq!(support::seal_all(&db), sealed as u64);
        }
    }
    support::close(db);
    folder
}

/// Asserts that every search of `docs` returns exactly what its rows call for: everything and
/// each context, ten rows and more rows than there are, for three vectors. Returns the rows.
fn searches_agree(db: &Database, state: &str) -> Vec<Vec<Value>> {
    let stored = support::stored(db, "SELECT id, ctx, tag, v FROM docs ORDER BY id");
    let queries = [
        support::vector(98_001, DIMENSION),
        support::vector(98_002, DIMENSION),
        support::vector(150, DIMENSION),
    ];
    for query in &queries {
        for ctx in [None, Some("c0"), Some("c1"), Some("new"), Some("newer")] {
            let filter = ctx.map(|ctx| format!("ctx = '{ctx}'"));
            for k in [10, 1000] {
                let passes = |row: &[Value]| ctx.is_none_or(|ctx| row[1] == support::text(ctx));
                let wanted = stored.nearest(passes, query, k);
                let sql = support::nearest_sql("docs", "v", filter.as_deref(), k);
                support::assert_nearest(db, &sql, query, &wanted, state);
            }
        }
    }
    stored.rows().to_vec()
}

#[test]
fn a_kill_at_any_storage_call_of_a_seal_leaves_every_vector_found() {
    if let Some(role) = support::role() {
        return one_seal(role);
    }
    let test = "a_kill_at_any_storage_call_of_a_seal_leaves_every_vector_found";
    // Learn and replay every cut from identical closed bytes: even a verification open can
    // change the physical metadata that the next sealing cycle has to maintain.
    let store = store_with_vectors("kill-seal-source", 40, 101..=160);
    let rows = searches_agree(&support::open(&store), "before the cycle");
    assert_eq!(rows.len(), 100);
    let folder = support::folder("kill-seal-count");
    fs::copy(store.join("data"), folder.join("data"))
        .expect("copy the closed store to count calls");
    let (begins, calls, lines) = learned(test, "sealer", &folder, Some("sealing"));
    assert!(
        lines.iter().any(|line| line == "sealed 60 0"),
        "one cycle was to seal the 60 pending vectors: {lines:?}"
    );
    assert!(
        calls > begins,
        "a cycle that sealed 60 vectors made no write and no sync"
    );

    for_each_stop(
        test,
        "sealer",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let returned = before.iter().any(|line| line.starts_with("sealed "));

            // The store opens with nothing to mend, every row is there, and every search finds
            // exactly the vectors of those rows, whether the seal's commit is there or not.
            let db = support::open(folder);
            let state = format!("killed at storage call {k} of a seal");
            db.verify().expect("every vector record has its row");
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows of docs"
            );
            // The next cycles finish the sealing: all 60 vectors when the killed commit is not
            // there, none when it is. A cycle that had returned is there.
            let sealed = support::seal_all(&db);
            db.verify().expect("every vector record has its row");
            assert!(
                sealed == 0 || sealed == 60 && !returned,
                "{state}: the next cycles sealed {sealed} vectors; the killed cycle had {}returned",
                if returned { "" } else { "not " }
            );
            let report = db.run_maintenance_cycle().expect("one more cycle").vector;
            assert_eq!(
                (
                    count(report.maintenance_vectors_done),
                    count(report.maintenance_vectors_remaining)
                ),
                (0, 0),
                "{state}: a cycle after the sealing was finished"
            );
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows after sealing"
            );
        },
    );
}

/// Runs one maintenance cycle. Announces `sealing <n>` with the storage calls made so far when
/// the cycle is about to begin, `sealed <done> <remaining>` when it has returned, and
/// `calls <total>` once the store is closed.
fn one_seal(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("sealing {}", calls.load(Ordering::SeqCst)));
    let report = db.run_maintenance_cycle().expect("a cycle").vector;
    support::say(format!(
        "sealed {} {}",
        count(report.maintenance_vectors_done),
        count(report.maintenance_vectors_remaining)
    ));
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together() {
    if let Some(role) = support::role() {
        if role.name == "expiry" {
            let (db, calls) = open_stopping(&role);
            support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
            assert_eq!(db.run_maintenance_cycle().unwrap().expired_rows, Some(20));
            support::say("committed");
            support::close(db);
            return support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
        }
        return one_commit_of_vectors(role);
    }
    let test = "a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together";
    // The rows before the commit, from a store nothing was done to, and the rows after it,
    // from a run of the commit to its end, which also tells which storage calls are its own.
    let untouched = store_with_vectors("kill-vectors-before", 40, 101..=160);
    let before = searches_agree(&support::open(&untouched), "before the commit");
    let folder = store_with_vectors("kill-vectors-count", 40, 101..=160);
    let (begins, calls, _) = learned(test, "writer", &folder, Some("committing"));
    assert!(
        calls > begins,
        "a commit of thirty vectors made no write and no sync"
    );
    let after = searches_agree(&support::open(&folder), "after the commit");
    assert_eq!((before.len(), after.len()), (100, 128));

    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        untouched,
        |k, folder, told| {
            let returned = told.iter().any(|line| line == "committed");

            // The rows are those of before the commit or those of after it, and the searches
            // answer from the vectors of exactly those rows: never rows of one and vectors of the
            // other. A commit that had returned is there.
            let db = support::open(folder);
            let state = format!("killed at storage call {k} of a commit of vectors");
            let rows = searches_agree(&db, &state);
            let walk = "SELECT COUNT(*) FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) COLUMNS (b.id AS b_id))";
            let orphans = "SELECT COUNT(*) FROM edges WHERE id NOT IN (SELECT id FROM docs)";
            let reach = (support::int(&db, walk), support::int(&db, orphans));
            assert_eq!(reach, (rows.len() as i64, 0), "{state}: edges");
            assert!(
                rows == after || rows == before && !returned,
                "{state}: {} rows are there, of neither state or of the wrong one; the commit had \
             {}returned",
                rows.len(),
                if returned { "" } else { "not " }
            );
            // The store goes on from there: what waits is sealed, and the answers stay.
            support::seal_all(&db);
            db.verify().expect("every vector record has its row");
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows after sealing"
            );
        },
    );
    let store = |name: &str| {
        let folder = store_with_vectors(name, 10, 150..=159);
        let db = support::open(&folder);
        support::insert_docs(&db, 300..=300, DIMENSION, |_| "c0".to_owned());
        support::run(&db, "ALTER TABLE docs SET RETAIN 10 SECONDS");
        support::run(&db, "ALTER TABLE docs ADD COLUMN expires TIMESTAMP EXPIRES");
        support::run(&db, "ALTER TABLE docs ADD COLUMN body TEXT");
        db.execute(
            "UPDATE docs SET expires = $due, body = $body WHERE id < 300",
            &params! { "due" => Value::Timestamp(-1), "body" => support::letters(7, 4000) },
        )
        .unwrap();
        db.execute(
            "UPDATE docs SET expires = $pin WHERE id = 300",
            &params! { "pin" => Value::Timestamp(i64::MAX) },
        )
        .unwrap();
        support::run(&db, "CREATE INDEX by_body ON docs (body)");
        support::run(&db, "CREATE INDEX by_context ON docs (ctx)");
        support::run(&db, "ALTER TABLE docs SET MAINTAIN COUNT (ctx)");
        support::close(db);
        folder
    };
    let folder = store("kill-expiry-count");
    let (begins, calls, _) = learned(test, "expiry", &folder, Some("committing"));
    assert!(calls > begins, "expiry made no durable commit");
    let body = vec![Value::Text(support::letters(7, 4000))];
    for_each_stop(
        test,
        "expiry",
        begins + 1..=calls,
        store("kill-expiry-source"),
        |k, folder, told| {
            let db = support::open(folder);
            let rows = searches_agree(&db, &format!("expiry kill {k}"));
            let returned = told.iter().any(|line| line == "committed");
            assert!(rows.len() == 1 || rows.len() == 21 && !returned);
            assert_eq!(rows.last().unwrap()[0], Value::Int64(300));
            db.verify()
                .expect("expiry keeps rows, counts, indexes, large values and vectors together");
            let bodies = support::rows(&db, "SELECT body FROM docs WHERE body IS NOT NULL");
            assert_eq!(bodies.len(), rows.len() - 1);
            assert!(bodies.iter().all(|row| row == &body));
        },
    );
}

/// In one transaction adds rows 301 to 330, a third of them under a context that has rows and
/// the rest under two that have none; changes the vector of a sealed row and of a pending row;
/// deletes one of each; and moves a sealed row to one of the new contexts. Announces
/// `committing <n>` with the storage calls made so far when the commit is about to begin,
/// `committed` when it has returned, and `calls <total>` once the store is closed.
fn one_commit_of_vectors(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    let tx = db.transaction().expect("begin");
    (301..=330).for_each(|n| edge(&tx, n));
    support::insert_docs(&tx, 301..=330, DIMENSION, |n| {
        ["c0", "new", "newer"][(n % 3) as usize].to_owned()
    });
    for id in [5_i64, 150] {
        tx.execute(
            "UPDATE docs SET v = $v WHERE id = $id",
            &params! { "id" => id, "v" => support::vector(98_100 + id, DIMENSION) },
        )
        .expect("change a vector");
    }
    support::run(&tx, "DELETE FROM docs WHERE id = 6");
    support::run(&tx, "DELETE FROM docs WHERE id = 151");
    support::run(&tx, "DELETE FROM edges WHERE id IN (6, 151)");
    support::run(&tx, "UPDATE docs SET ctx = 'new' WHERE id = 7");
    support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
    tx.commit().expect("commit");
    support::say("committed");
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

// ---- shared by the tests of this file ----

// ---- a commit of rows that a table's rules tie together ----

/// The body of a child: 3,400 bytes, of which the first 3,000 are the same for every child, so
/// that in the index over `body` the children differ only past what an entry keeps of a value.
fn body(n: i64) -> String {
    format!("{}{}", "m".repeat(3000), support::letters(n, 400))
}

/// The children before the commit of the test below and after it, as (id, parent, body).
fn children(committed: bool) -> Vec<(i64, i64, String)> {
    match committed {
        false => (1..=6).map(|n| (n, n % 2 + 1, body(n))).collect(),
        true => {
            let mut children: Vec<_> = (3..=6).map(|n| (n, n % 2 + 1, body(n))).collect();
            children[0].2 = body(103);
            children[1].1 = 3;
            children.extend((7..=18).map(|n| (n, n % 3 + 1, body(n))));
            children
        }
    }
}

/// A closed store with two parents and six children. A child references its parent, the table
/// keeps a count of the children of each parent, and `body` is indexed.
fn store_with_children(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    for sql in [
        "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, \
         parent_id INTEGER NOT NULL REFERENCES parents(id), body TEXT NOT NULL)",
        "CREATE INDEX children_parent ON children (parent_id)",
        "CREATE INDEX children_body ON children (body)",
        "ALTER TABLE children SET MAINTAIN COUNT (parent_id)",
        "INSERT INTO parents (id) VALUES (1), (2)",
    ] {
        support::run(&db, sql);
    }
    let tx = db.transaction().expect("begin");
    for child in children(false) {
        insert_child(&tx, child).expect("insert a child");
    }
    tx.commit().expect("commit");
    support::close(db);
    folder
}

fn insert_child(
    on: &impl Run,
    (id, parent, body): (i64, i64, String),
) -> contextdb::Result<contextdb::QueryResult> {
    on.run(
        "INSERT INTO children (id, parent_id, body) VALUES ($id, $parent, $body)",
        &params! { "id" => id, "parent" => parent, "body" => body },
    )
}

/// Asserts that the store holds exactly these children and that everything kept beside the rows
/// says the same as the rows: the parent of every child is there, the kept count of each parent
/// is the number of its children and reads no row, and every child is found by its body through
/// the index, alone and in the order of the bodies.
fn assert_children_are(db: &Database, wanted: &[(i64, i64, String)], when: &str) {
    let rows: Vec<Vec<Value>> = wanted
        .iter()
        .map(|(id, parent, body)| {
            vec![
                Value::Int64(*id),
                Value::Int64(*parent),
                support::text(body),
            ]
        })
        .collect();
    let found = support::rows(db, "SELECT id, parent_id, body FROM children ORDER BY id");
    support::assert_same_rows(&found, &rows, &format!("{when}: the children"));

    let parents = support::rows(db, "SELECT id FROM parents ORDER BY id");
    for parent in 1..=3_i64 {
        let children = wanted.iter().filter(|child| child.1 == parent).count();
        assert!(
            children == 0 || parents.contains(&vec![Value::Int64(parent)]),
            "{when}: parent {parent} is gone and {children} children name it"
        );
        let count = support::run(
            db,
            &format!("SELECT COUNT(*) FROM children WHERE parent_id = {parent}"),
        );
        assert_eq!(
            count.rows(),
            [[Value::Int64(children as i64)]],
            "{when}: the kept count of parent {parent}"
        );
        assert_eq!(count.rows_examined(), 0, "{when}: rows read by the count");
    }
    for (id, _, body) in wanted {
        let by_body = db
            .execute(
                "SELECT id FROM children WHERE body = $body",
                &params! { "body" => body.as_str() },
            )
            .expect("look a child up by its body");
        assert_eq!(
            by_body.rows(),
            [[Value::Int64(*id)]],
            "{when}: child {id} by its body"
        );
    }
    let mut by_body: Vec<&(i64, i64, String)> = wanted.iter().collect();
    by_body.sort_by(|a, b| a.2.cmp(&b.2));
    let in_order: Vec<[Value; 1]> = by_body
        .iter()
        .map(|child| [Value::Int64(child.0)])
        .collect();
    let found = support::rows(db, "SELECT id FROM children ORDER BY body");
    support::assert_same_rows(&found, &in_order, &format!("{when}: the children by body"));
}

#[test]
fn a_kill_inside_a_commit_keeps_references_counts_and_long_entries_with_their_rows() {
    if let Some(role) = support::role() {
        return one_commit_of_children(role);
    }
    let test = "a_kill_inside_a_commit_keeps_references_counts_and_long_entries_with_their_rows";
    // Run once to the end to learn which storage calls belong to the commit.
    let folder = store_with_children("kill-children-count");
    let (begins, calls, _) = learned(test, "writer", &folder, Some("committing"));
    assert!(calls > begins, "the commit made no write and no sync");
    assert_children_are(
        &support::open(&folder),
        &children(true),
        "after the whole commit",
    );

    let store = store_with_children("kill-children-source");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let returned = before.iter().any(|line| line == "committed");

            // The store holds what it held before the commit, or everything the commit brought.
            let db = support::open(folder);
            let when = format!("killed at storage call {k}");
            let committed = match support::int(&db, "SELECT COUNT(*) FROM children") {
                6 if !returned => false,
                16 => true,
                rows => panic!(
                    "{when}: {rows} children are there; the commit had {}returned",
                    if returned { "" } else { "not " }
                ),
            };
            assert_children_are(&db, &children(committed), &when);
            let parents = support::int(&db, "SELECT COUNT(*) FROM parents");
            assert_eq!(
                parents,
                if committed { 3 } else { 2 },
                "{when}: the parents"
            );

            // The store goes on from that state, and its rules with it.
            let mut wanted = children(committed);
            wanted.push((50, 1, body(50)));
            insert_child(&db, (50, 1, body(50))).expect("insert a child after reopening");
            assert_children_are(&db, &wanted, &format!("{when}, and one more child"));
            assert!(matches!(
                insert_child(&db, (51, 404, body(51))),
                Err(Error::ForeignKeyViolation { .. })
            ));
        },
    );
}

/// In one transaction adds a parent and twelve children, removes two children, gives one another
/// body and one another parent. Announces `committing <n>` with the storage calls made so far
/// when the commit is about to begin, `committed` when it has returned, and `calls <total>` once
/// the store is closed.
fn one_commit_of_children(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "INSERT INTO parents (id) VALUES (3)");
    for child in children(true).split_off(4) {
        insert_child(&tx, child).expect("insert a child");
    }
    support::run(&tx, "DELETE FROM children WHERE id <= 2");
    tx.execute(
        "UPDATE children SET body = $body WHERE id = 3",
        &params! { "body" => body(103) },
    )
    .expect("change a body");
    support::run(&tx, "UPDATE children SET parent_id = 3 WHERE id = 4");
    support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
    tx.commit().expect("commit");
    support::say("committed");
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together() {
    if let Some(role) = support::role() {
        // Rows 11 to 310 into an empty table: 300 rows, more than the 256 a cycle delivers.
        return one_large_commit(role, 310);
    }
    let test = "a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together";
    let routed = |name| {
        let folder = store_with_rows(name, 0);
        let db = support::open(&folder);
        let wiring = "CREATE SINK out TYPE callback; CREATE EVENT TYPE added WHEN INSERT ON t; ";
        for sql in wiring.split_terminator("; ") {
            support::run(&db, sql);
        }
        support::run(&db, "CREATE ROUTE notify EVENT added TO out");
        support::close(db);
        folder
    };
    let counted = routed("kill-events-count");
    let (begins, calls, lines) = learned(test, "writer", &counted, Some("committing"));
    assert!(calls > begins, "the commit made no write and no sync");
    // Both stores are made by the same commits, so the commit under test has one number in both.
    let number = support::last_number(&lines, "commit").expect("the writer announces its commit");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        routed("kill-events-source"),
        |k, folder, before| {
            if let Some(announced) = support::last_number(before, "commit") {
                assert_eq!(
                    announced, number,
                    "killed at call {k}: the same commit number"
                );
            }
            let db = support::open(folder);
            let rows = support::int(&db, "SELECT COUNT(*) FROM t");
            // A commit's own event is saved in the commit's write: the rows and the `commit`
            // event of that commit are there together or not at all.
            let saved = db
                .execute(
                    "SHOW EVENTS WHERE type = 'commit' AND commit = $number",
                    &params! { "number" => number as i64 },
                )
                .expect("read the saved events")
                .rows()
                .len();
            assert_eq!(
                (rows, saved),
                if rows == 0 { (0, 0) } else { (300, 1) },
                "killed at call {k}: the commit's rows and its one commit event go together"
            );
            let heard = Arc::new(AtomicU64::new(0));
            let sink = heard.clone();
            let _connected = db
                .connect_sink("out", None, move |_| {
                    sink.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                .unwrap();
            let queued = db.sink_metrics("out").unwrap().queued as i64;
            let delivered = count(db.run_maintenance_cycle().unwrap().delivered) as i64;
            let all = (queued, delivered, heard.load(Ordering::SeqCst) as i64);
            assert!(rows == 0 || rows == 300, "killed at call {k}: {rows} rows");
            let first = rows.min(256); // a cycle delivers at most 256
            assert_eq!(all, (rows, first, first), "killed at call {k}: one per row");
        },
    );
}

#[test]
fn a_kill_while_definitions_apply_or_a_function_runs_keeps_all_or_nothing() {
    if let Some(role) = support::role() {
        return defined_then_inserted(role);
    }
    let test = "a_kill_while_definitions_apply_or_a_function_runs_keeps_all_or_nothing";
    let empty = |name| {
        let folder = support::folder(name);
        support::close(support::open(&folder));
        folder
    };
    let (_, calls, _) = learned(test, "writer", &empty("kill-defined-count"), None);
    let source = empty("kill-defined-source");
    for_each_stop(test, "writer", 1..=calls, source, |k, folder, _| {
        let db = support::open(folder);
        // The definitions' commit: every declaration of it, or none.
        let functions = support::rows(&db, "SHOW FUNCTIONS").len();
        let d = db.declared_events().unwrap();
        let declared = (
            functions,
            d.triggers.len(),
            d.event_types.len(),
            d.sinks.len(),
        );
        let tables = support::names(&db).len();
        let all = (declared, tables, d.routes.len());
        assert!(
            all == ((0, 0, 0, 0), 0, 0) || all == ((1, 1, 1, 2), 1, 2),
            "killed at call {k}: {all:?}"
        );
        if tables == 0 {
            return;
        }
        // The insert's commit: the row with its note and its row events, or none of them.
        let notes = support::rows(&db, "SELECT notes FROM camera_checks");
        let events = support::rows(&db, "SHOW EVENTS WHERE type = 'row.insert'").len();
        match notes.len() {
            0 => assert_eq!(events, 0, "killed at call {k}: an event of no row"),
            _ => {
                let noted = vec![vec![support::text("Check camera connection")]];
                assert_eq!((notes, events > 0), (noted, true), "killed at call {k}");
            }
        }
        db.verify().unwrap();
    });
}

/// Opens the child's store with the walkthrough's definitions, inserts the row its trigger
/// notes, and announces `calls <total>` once the store is closed.
fn defined_then_inserted(role: support::Role) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    options.definition("base.sql", support::WALKTHROUGH_BASE);
    options.definition("camera.sql", support::WALKTHROUGH_CAMERA);
    let db = support::open_with(&role.folder, options).expect("open");
    support::run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4)",
    );
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

/// A closed store with the table declared and rows 1 to `rows` committed.
fn store_with_rows(name: &str, rows: i64) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare(&db);
    support::insert_together(&db, 1..=rows);
    support::close(db);
    folder
}

/// Opens the child's store through a door that stops before the call the role names, and gives
/// the store with the door's count of calls.
fn open_stopping(role: &support::Role) -> (Database, Arc<AtomicU64>) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    (
        support::open_with(&role.folder, options).expect("open"),
        calls,
    )
}

// ---- a kill inside a build ----

/// A closed store whose `docs` has `rows` pending vectors in a column that is at its size from
/// a third of them on: the cycles seal them and build one IVF of `round(sqrt(rows))`
/// groups, 17 for 300 rows and 3 for 12.
fn store_to_build(name: &str, rows: i64) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, &format!("INDEXING_THRESHOLD {}", rows / 3));
    support::load_docs(&db, 1..=rows, "a", |n| support::gathered(n, DIMENSION));
    support::close(db);
    folder
}

/// Asserts that an exact search returns every one of the `rows` rows once, and that INDEXED
/// answers with true distances or is refused by its own kind.
fn every_vector_is_found(db: &Database, rows: usize, state: &str) {
    let stored = support::stored(db, support::DOCS);
    assert_eq!(stored.rows().len(), rows, "{state}: the rows of docs");
    for seed in [98_101, 98_102] {
        let query = support::gathered(seed, DIMENSION);
        let wanted = stored.nearest(|_| true, &query, 1000);
        let sql = support::by_mode(None, "EXACT", 1000);
        support::assert_nearest(db, &sql, &query, &wanted, state);
        match support::search(db, &support::by_mode(None, "INDEXED", 10), &query) {
            Ok(result) => {
                support::assert_sound(&result, &stored, |_| true, &query, 10, state);
            }
            Err(Error::VectorIndexedRouteUnavailable { .. }) => {}
            Err(other) => panic!("{state}: INDEXED gave {other:?}"),
        }
    }
}

fn groups(db: &Database) -> Value {
    support::field(&support::the_partition(db), "lists").clone()
}

#[test]
fn a_kill_in_any_step_of_a_build_leaves_every_vector_found() {
    if let Some(role) = support::role() {
        return one_build(role);
    }
    let test = "a_kill_in_any_step_of_a_build_leaves_every_vector_found";
    // Twelve rows: a build finds centroids only for more than one group, which takes
    // `round(sqrt(rows))` of 2 or more, and the INDEXED search asks for ten rows.
    const ROWS: i64 = 12;
    // Run once to the end to learn the storage calls of each cycle of the build. Every call of
    // one commit is killed by the first test of this file; here each cycle's commits are
    // killed at their first call, their middle one and their last, three kills a cycle.
    let folder = store_to_build("kill-build-count", ROWS);
    let (begins, _, lines) = learned(test, "builder", &folder, Some("building"));
    assert_eq!(groups(&support::open(&folder)), Value::Int64(3));
    let mut ends = vec![begins];
    ends.extend(
        lines
            .iter()
            .filter_map(|line| line.strip_prefix("called ")?.parse::<u64>().ok()),
    );
    let stops: BTreeSet<u64> = (ends.windows(2).filter(|cycle| cycle[1] > cycle[0]))
        .flat_map(|cycle| [cycle[0] + 1, (cycle[0] + 1 + cycle[1]) / 2, cycle[1]])
        .collect();

    let store = store_to_build("kill-build-source", ROWS);
    for_each_stop(test, "builder", stops, store, |k, folder, _| {
        // The store opens with nothing to mend and every vector is found, whichever step's
        // commit the kill fell in; the next cycles finish the build.
        let db = support::open(folder);
        let state = format!("killed at storage call {k} of a build");
        every_vector_is_found(&db, ROWS as usize, &state);
        support::maintenance(&db);
        assert_eq!(groups(&db), Value::Int64(3), "{state}");
        every_vector_is_found(&db, ROWS as usize, &format!("{state}, then built"));
    });
}

#[test]
fn a_killed_build_goes_on_from_its_record() {
    if let Some(role) = support::role() {
        return one_build(role);
    }
    let test = "a_killed_build_goes_on_from_its_record";
    let folder = store_to_build("killed-build-count", 300);
    let (begins, calls, lines) = learned(test, "builder", &folder, Some("building"));
    let whole = support::last_number(&lines, "cycles").expect("the builder counts its cycles");

    // Killed at the middle storage call of the build's cycles.
    let folder = store_to_build("killed-build-goes-on", 300);
    let stop_at = begins + (calls - begins) / 2;
    let mut builder = Child::start(test, &format!("builder stop_at={stop_at}"), &folder);
    let told = builder.until("stopped");
    builder.kill();
    let returned = support::last_number(&told, "cycles").unwrap_or(0);
    assert!(
        0 < returned && returned + 1 < whole,
        "{returned} of {whole} cycles had returned at storage call {stop_at}"
    );
    // The cycles after reopening are those the build had left: the killed cycle's step is
    // there or it is not, and no step that was committed is worked out again.
    let db = support::open(&folder);
    // Finish recovery without consuming a committed vector-build step.
    let position = support::watermark(&db);
    loop {
        let report = db.run_maintenance_cycle().unwrap();
        assert_eq!(report.vector.maintenance_vectors_done, Some(0));
        assert_eq!(support::watermark(&db), position);
        if count(report.recovery_pages_remaining) == 0 {
            break;
        }
    }
    let (ran, _) = support::maintenance(&db);
    assert!(
        ran == whole - returned || ran == whole - returned - 1,
        "{returned} of {whole} cycles had returned; the build then took {ran} more"
    );
    assert_eq!(groups(&db), Value::Int64(17));
    every_vector_is_found(&db, 300, "built after the kill");
}

/// Runs maintenance cycles until nothing is left. Announces `building <n>` with the storage
/// calls made so far before the first, `cycles <n>` and `called <n>` with the calls made so far
/// as each returns, and `calls <total>` once the store is closed.
fn one_build(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("building {}", calls.load(Ordering::SeqCst)));
    for cycles in 1_u64.. {
        let report = support::cycle(&db);
        support::say(format!("cycles {cycles}"));
        support::say(format!("called {}", calls.load(Ordering::SeqCst)));
        if count(report.maintenance_vectors_remaining) == 0
            && count(report.remaining_partitions) <= count(report.stalled_partitions)
        {
            break;
        }
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

// A killed open reads the allocator record/log and the last commit, not every stored page: at
// most 4 pages more at 20,000 rows than at 1,000. The close of that open
// finishes the rebuild, and a read that fails there is what the close returns.
#[test]
fn a_killed_open_reads_the_log_and_last_commit_pages() {
    if let Some(role) = support::role() {
        let db = support::open(&role.folder);
        support::insert(&db, 0..=0);
        support::wait_to_be_killed("committed");
    }
    let (mut reads, mut readers) = (Vec::new(), Vec::new());
    for rows in [1_000, 20_000] {
        let folder = store_with_rows(&format!("killed-open-{rows}"), rows);
        let mut child = Child::start(
            "a_killed_open_reads_the_log_and_last_commit_pages",
            "writer",
            &folder,
        );
        child.until("committed");
        child.kill();
        let (seen, read) = support::counting_bytes_read();
        let size = || fs::metadata(folder.join("data")).unwrap().len();
        let (before, mut as_reader) = (size(), support::reader_options(None));
        as_reader.storage = Some(seen);
        drop(ReadSession::open_with_options(&folder, as_reader).unwrap());
        readers.push(read.load(Ordering::SeqCst).div_ceil(4096));
        assert_eq!(size(), before, "a read mends nothing");
        let bytes = Arc::new(AtomicU64::new(0));
        let armed = Arc::new(AtomicBool::new(false));
        let (counted, failing) = (bytes.clone(), armed.clone());
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage(move |call| match call {
            Call::Read(..) if failing.load(Ordering::SeqCst) => {
                Err(io::Error::other("a rebuild read this test makes fail"))
            }
            Call::Read(_, out) => {
                counted.fetch_add(out.len() as u64, Ordering::SeqCst);
                Ok(())
            }
            _ => Ok(()),
        }));
        let db = support::open_with(&folder, options).unwrap();
        reads.push(bytes.load(Ordering::SeqCst).div_ceil(4096));
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), rows + 1);
        armed.store(true, Ordering::SeqCst);
        let closed = db.close().map_err(contextdb::CloseError::into_error);
        assert!(
            matches!(&closed, Err(Error::StoreIo { reason, .. }) if reason.contains("rebuild read")),
            "the close finishes the rebuild, and its failed read is what the last close returns: {closed:?}"
        );
    }
    // The count follows the depth of the trees on the open's path, not the rows.
    for (opens, what) in [(&reads, "writer"), (&readers, "read session")] {
        let more = opens[1].saturating_sub(opens[0]);
        assert!(
            more <= 4,
            "a {what}'s open after a kill reads at most 4 pages more at 20,000 rows than at 1,000: {opens:?}"
        );
    }
}

/// A call that fails in an INSERT leaves its row whole or absent, and its handle serves the disk.
#[test]
fn a_call_that_fails_anywhere_in_an_insert_leaves_the_row_whole_or_absent() {
    let source = support::folder("read-fault-source");
    let create = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)";
    support::run(&support::open(&source), create);
    let trial = |stop_at: u64| {
        let folder = support::folder(&format!("read-fault-{stop_at}"));
        fs::copy(source.join("data"), folder.join("data")).unwrap();
        let (storage, calls) = support::faulting_before_call(stop_at, false, true);
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        let (count, mut same) = ("SELECT COUNT(*) FROM t", None);
        let done = support::open_with(&folder, options).and_then(|db| {
            let done = db.execute("INSERT INTO t VALUES (1, 'x')", &params! {});
            same = db.run(count, &params! {}).ok();
            done
        });
        let db = support::open(&folder);
        let rows = support::int(&db, count);
        let whole = rows == 1 || (rows == 0 && done.is_err());
        assert!(whole, "call {stop_at}: {rows} rows, {done:?}");
        if let Some(same) = same {
            assert_eq!(same.rows(), [[Value::Int64(rows)]], "call {stop_at}");
        }
        db.verify().unwrap();
        calls.load(Ordering::SeqCst)
    };
    (1..=trial(0)).for_each(|n| _ = trial(n));
}
#[test]
fn a_cut_sink_call_is_uncertain_and_retried() {
    if let Some(role) = support::role() {
        let db = support::open(&role.folder);
        let _connected = db
            .connect_sink("outgoing", None, |e| match e.values()["id"] {
                Value::Int64(2) => {
                    support::say(format!("cut {} {}", e.event_id, e.route));
                    support::wait_to_be_killed("calling 2")
                }
                _ => Ok(()),
            })
            .unwrap();
        return assert!(db.run_maintenance_cycle().is_ok());
    }
    let folder = support::folder("kill-in-sink-call");
    support::close(support::delivery_queue(&folder, 8, 2));
    let mut child = Child::start("a_cut_sink_call_is_uncertain_and_retried", "sink", &folder);
    let before = child.until("calling 2");
    let cut = before
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("cut "));
    let (event_id, route) = cut
        .and_then(|cut| cut.split_once(' '))
        .expect("the child named the delivery it was cut in");
    let cut: (contextdb::event::EventId, String) = (event_id.parse().unwrap(), route.to_owned());
    child.kill();
    // A reader opens at once on what the killed writer last saved: the cut call is queued and
    // uncertain.
    let reader = contextdb::ReadSession::open(&folder, contextdb::ReadLimits::default()).unwrap();
    let status = reader.event_bus_status().unwrap();
    let saved = &status.sinks[0].metrics;
    assert_eq!(
        (saved.queued, saved.uncertain),
        (1, 1),
        "a reader sees the cut call uncertain"
    );
    drop((status, reader));
    let db = support::open(&folder);
    let _connected = db
        .connect_sink("outgoing", None, move |e| {
            assert_eq!(
                e.values()["id"],
                Value::Int64(2),
                "only the cut one comes again"
            );
            let again = (e.event_id, e.route.clone());
            assert_eq!(again, cut, "it comes again by the same event id and route");
            Ok(())
        })
        .unwrap();
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    let uncertain = db.sink_metrics("outgoing").unwrap().uncertain;
    assert_eq!(uncertain, 1, "a call begun and never finished is uncertain");
}

// ---- a kill while SQL sinks deliver ----

/// The seconds the SQL-sink store is made at, and the later seconds its deliveries run at: the
/// schedule declared at the first is due at the second.
const MADE_AT: u64 = 100;
const RUN_AT: u64 = 1000;
/// The ids of the rows inserted into `t`, in order.
const ROWS: [i64; 3] = [1, 2, 4];
/// The rows of the wide table and the bytes of each: together more than one streamed part.
const WIDE: (i64, usize) = (1200, 1000);

/// Options whose clock stands at `seconds`.
fn at(seconds: u64) -> DatabaseOpenOptions {
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(Arc::new(support::At(Arc::new(AtomicU64::new(seconds)))));
    options
}

/// A closed store whose three rows of `t` each owe: two deliveries, by routes `a` and `z`, to a
/// function that adds one to that row's mark; one to a function that only reads, so its delivery
/// moves the sink's bookmark alone; and one to a function whose UPDATE matches no row. Its
/// schedule, due at `RUN_AT`, routes its tick to a function that adds one to a counter. Each
/// mark and counter update is routed on to a sink with no code connected.
fn store_with_sql_sinks(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open_with(&folder, at(MADE_AT)).expect("open");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TABLE marks (id INT PRIMARY KEY, n INT)",
        "CREATE TABLE counter (id INT PRIMARY KEY, n INT)",
        "INSERT INTO marks VALUES (1, 0), (2, 0), (4, 0)",
        "INSERT INTO counter VALUES (1, 0)",
        "CREATE FUNCTION bump AS 'UPDATE marks SET n = n + 1 WHERE id = $t.id'",
        "CREATE FUNCTION look AS 'SELECT COUNT(*) FROM t'",
        "CREATE FUNCTION miss AS 'UPDATE marks SET n = n + 1 WHERE id = -$t.id'",
        "CREATE FUNCTION beat AS 'UPDATE counter SET n = n + 1'",
        "CREATE SINK bumps FUNCTION bump",
        "CREATE SINK looks FUNCTION look",
        "CREATE SINK misses FUNCTION miss",
        "CREATE SINK beats FUNCTION beat",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE ROUTE a EVENT added TO bumps",
        "CREATE ROUTE z EVENT added TO bumps",
        "CREATE ROUTE seen EVENT added TO looks",
        "CREATE ROUTE missed EVENT added TO misses",
        "CREATE SCHEDULE pulse EVERY 60 SECONDS",
        "CREATE EVENT TYPE pulsed WHEN SCHEDULE pulse",
        "CREATE ROUTE on_pulse EVENT pulsed TO beats",
        "CREATE EVENT TYPE marked WHEN UPDATE ON marks",
        "CREATE EVENT TYPE counted WHEN UPDATE ON counter",
        "CREATE SINK watch TYPE callback",
        "CREATE ROUTE watched EVENT marked TO watch",
        "CREATE ROUTE counted_out EVENT counted TO watch",
    ] {
        support::run(&db, sql);
    }
    for id in ROWS {
        support::run(&db, &format!("INSERT INTO t VALUES ({id})"));
    }
    support::close(db);
    folder
}

/// Runs the SQL-sink store's maintenance through a door that stops before the call the role
/// names: one cycle delivers the rows and saves the tick, the next delivers the tick.
fn sql_sinks_delivered(role: support::Role) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = at(RUN_AT);
    options.storage = Some(storage);
    let db = support::open_with(&role.folder, options).expect("open");
    support::say(format!("delivering {}", calls.load(Ordering::SeqCst)));
    for _ in 0..2 {
        db.run_maintenance_cycle().expect("a cycle");
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

/// What `SHOW SINKS` says of one sink.
struct ShownSink {
    /// The deliveries it still waits for.
    waiting: i64,
    /// The event it reads next; `None` when the column is empty.
    next: Option<contextdb::event::EventId>,
}

/// What `SHOW SINKS` says of sink `sink`. A next event that is not an event id fails the test.
fn shown_sink(db: &Database, sink: &str) -> ShownSink {
    let shown = support::rows(db, "SHOW SINKS");
    let row = shown.iter().find(|row| row[0] == support::text(sink));
    let (waiting, next) = match row.map(|row| (&row[4], &row[3])) {
        Some((Value::Int64(waiting), next)) => (*waiting, next),
        other => panic!("SHOW SINKS lists {sink}: {other:?}"),
    };
    let next = match next {
        Value::Null => None,
        Value::Text(next) => Some(next.parse().expect("SHOW SINKS names an event id")),
        other => panic!("SHOW SINKS names {sink}'s next event: {other:?}"),
    };
    ShownSink { waiting, next }
}

/// What the SQL-sink store holds: each row's mark, and the deliveries each sink still waits for.
struct SqlSinks {
    marks: [i64; 3],
    counted: i64,
    /// `bumps`, `looks`, `misses` and `beats`.
    waiting: [i64; 4],
    /// The event `looks` and `misses` each read next.
    next: [Option<contextdb::event::EventId>; 2],
    ticks: i64,
    updates: i64,
}

impl SqlSinks {
    fn read(db: &Database) -> Self {
        let mark = |id: i64| support::int(db, &format!("SELECT n FROM marks WHERE id = {id}"));
        let saved = |kind: &str| {
            let shown = format!("SHOW EVENTS WHERE type = '{kind}' LIMIT 1000");
            support::rows(db, &shown).len() as i64
        };
        Self {
            marks: ROWS.map(mark),
            counted: support::int(db, "SELECT n FROM counter WHERE id = 1"),
            waiting: ["bumps", "looks", "misses", "beats"].map(|sink| shown_sink(db, sink).waiting),
            next: ["looks", "misses"].map(|sink| shown_sink(db, sink).next),
            ticks: saved("schedule.due"),
            updates: saved("row.update"),
        }
    }
}

/// The events the rows of `t` saved, in the order they were inserted.
fn row_events(db: &Database) -> Vec<contextdb::event::EventId> {
    let shown = support::shown(db, "SHOW EVENTS WHERE type = 'row.insert' LIMIT 1000");
    let mut saved: Vec<_> = shown
        .iter()
        .map(|event| match (&event["commit"], &event["index"]) {
            (Value::Int64(commit), Value::Int64(index)) => {
                support::event_id(*commit as u64, *index as u64)
            }
            other => panic!("SHOW EVENTS places an event: {other:?}"),
        })
        .collect();
    saved.sort();
    saved
}

#[test]
fn a_kill_while_sql_sinks_deliver_runs_each_delivery_and_tick_exactly_once() {
    if let Some(role) = support::role() {
        return sql_sinks_delivered(role);
    }
    let test = "a_kill_while_sql_sinks_deliver_runs_each_delivery_and_tick_exactly_once";
    let counted = store_with_sql_sinks("kill-sql-sinks-count");
    let (begins, calls, _) = learned(test, "writer", &counted, Some("delivering"));
    assert!(calls > begins, "the deliveries made no write and no sync");
    let source = store_with_sql_sinks("kill-sql-sinks-source");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        source,
        |k, folder, _| {
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            db.verify().expect("sound as the kill left it");
            let found = SqlSinks::read(&db);
            let events = row_events(&db);
            support::close(db);
            // Routes `a` then `z` of each row in turn, each increment saved with its bookmark:
            // the marks are a run of twos, at most one one, then zeros.
            let bumped: i64 = found.marks.iter().sum();
            let expected = [0, 1, 2].map(|at| (bumped - 2 * at).clamp(0, 2));
            assert_eq!(found.marks, expected, "killed at call {k}: marks");
            assert_eq!(
                found.waiting[0],
                6 - bumped,
                "killed at call {k}: bumps owed"
            );
            // A row half delivered owes its route `z` as a pending delivery; nothing else is
            // pending in any sink.
            let half = found.marks.iter().position(|&mark| mark == 1);
            let pending = half.map(|at| ("bumps".to_owned(), events[at], "z".to_owned()));
            assert_eq!(
                support::raw::pending_deliveries(folder),
                pending.into_iter().collect::<Vec<_>>(),
                "killed at call {k}: pending"
            );
            // A pass hands each sink one delivery a round, in name order: `bumps`, then `looks`,
            // then `misses`. So `looks` is at most one round behind `bumps` and `misses` at most
            // one sink behind `looks`. A bookmark-only delivery and one whose UPDATE matched no
            // row change no row: the marks and the update events count only the increments.
            let (looked, missed) = (3 - found.waiting[1], 3 - found.waiting[2]);
            let rounds = |n: i64| n.clamp(0, 3);
            assert!(
                rounds(bumped) >= looked && looked >= missed && missed >= rounds(bumped - 1),
                "killed at call {k}: {bumped} bumped, {looked} looked, {missed} missed"
            );
            // Each reads next the first row's event, or the event just after the last row it was
            // handed.
            for (next, done) in found.next.into_iter().zip([looked, missed]) {
                let expected = match done as usize {
                    0 => events[0],
                    done => {
                        let last = events[done - 1];
                        contextdb::event::EventId::new(last.commit(), last.index() + 1)
                    }
                };
                assert_eq!(
                    next,
                    Some(expected),
                    "killed at call {k}: after {done} rows"
                );
            }
            // A tick and its schedule's next due time are saved together.
            assert!(
                found.ticks <= 1,
                "killed at call {k}: {} ticks",
                found.ticks
            );
            let beaten = found.counted + found.waiting[3];
            assert_eq!(
                beaten, found.ticks,
                "killed at call {k}: the tick's delivery"
            );
            // A function's write saves its own routed events with it.
            let updates = bumped + found.counted;
            assert_eq!(
                found.updates, updates,
                "killed at call {k}: one update event each"
            );
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            for _ in 0..8 {
                let report = db.run_maintenance_cycle().expect("a cycle after the kill");
                if report.work_remaining == Some(false) {
                    break;
                }
            }
            // Recovery runs each owed delivery once, the bookmark-only ones included.
            let ran =
                ["bumps", "looks", "misses"].map(|sink| db.sink_metrics(sink).unwrap().delivered);
            let owed = [6 - bumped, 3 - looked, 3 - missed].map(|n| n as u64);
            assert_eq!(ran, owed, "killed at call {k}: deliveries run in recovery");
            let done = |db: &Database| {
                let found = SqlSinks::read(db);
                assert_eq!(found.marks, [2, 2, 2], "killed at call {k}: marks");
                assert_eq!(found.counted, 1, "killed at call {k}: counter");
                assert_eq!(found.waiting, [0; 4], "killed at call {k}: waiting");
                assert_eq!((found.ticks, found.updates), (1, 7), "killed at call {k}");
            };
            done(&db);
            let report = db.run_maintenance_cycle().expect("another cycle");
            assert_eq!(
                report.delivered,
                Some(0),
                "killed at call {k}: nothing runs twice"
            );
            done(&db);
            db.verify().unwrap();
            support::close(db);
            assert!(support::raw::pending_deliveries(folder).is_empty());
        },
    );
}

/// A closed store whose two rows of `t`, ids 1 and 2, each owe a delivery to a function that adds
/// the row's id to the tag of every row of a wide table: an UPDATE larger than a streamed part.
fn store_with_wide_sink(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open_with(&folder, at(MADE_AT)).expect("open");
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TABLE wide (id INT PRIMARY KEY, tag INT, body TEXT)",
        "CREATE FUNCTION spread AS 'UPDATE wide SET tag = tag + $t.id'",
        "CREATE SINK spreads FUNCTION spread",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE ROUTE wide_out EVENT added TO spreads",
    ] {
        support::run(&db, sql);
    }
    let tx = db.transaction().unwrap();
    for id in 0..WIDE.0 {
        let row = params! { "id" => id, "body" => support::letters(id, WIDE.1) };
        tx.execute("INSERT INTO wide VALUES ($id, 0, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "INSERT INTO t VALUES (1)");
    support::run(&db, "INSERT INTO t VALUES (2)");
    support::close(db);
    folder
}

/// The least and the most tag of the wide table's rows.
fn tags(db: &Database) -> (i64, i64) {
    let found = support::rows(db, "SELECT MIN(tag), MAX(tag) FROM wide");
    match found.as_slice() {
        [row] => match row.as_slice() {
            [Value::Int64(least), Value::Int64(most)] => (*least, *most),
            other => panic!("two tags: {other:?}"),
        },
        other => panic!("one row of tags: {other:?}"),
    }
}

/// Two SQL deliveries each write an UPDATE larger than a streamed part, so each writes parts
/// before it commits. Killed at 32 storage calls spread evenly over them, each delivery is saved
/// whole with its bookmark or not at all: every wide row carries the same sum, the ids of the
/// rows delivered in order, and the sink waits for the rest.
#[test]
fn a_kill_while_a_sql_sink_streams_its_update_saves_each_delivery_whole_or_not_at_all() {
    if let Some(role) = support::role() {
        return sql_sinks_delivered(role);
    }
    let test = "a_kill_while_a_sql_sink_streams_its_update_saves_each_delivery_whole_or_not_at_all";
    let counted = store_with_wide_sink("kill-wide-sink-count");
    let (begins, calls, _) = learned(test, "writer", &counted, Some("delivering"));
    let stride = ((calls - begins) / 32).max(1) as usize;
    let source = store_with_wide_sink("kill-wide-sink-source");
    for_each_stop(
        test,
        "writer",
        (begins + 1..=calls).step_by(stride),
        source,
        |k, folder, _| {
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            db.verify().expect("sound as the kill left it");
            let (least, most) = tags(&db);
            assert_eq!(
                least, most,
                "killed at call {k}: one whole update at a time"
            );
            let delivered = [0, 1, 3].iter().position(|&sum| sum == least);
            let delivered = delivered.unwrap_or_else(|| panic!("killed at call {k}: tag {least}"));
            assert_eq!(
                shown_sink(&db, "spreads").waiting,
                2 - delivered as i64,
                "killed at call {k}"
            );
            support::close(db);
            assert!(support::raw::pending_deliveries(folder).is_empty());
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            for _ in 0..4 {
                let report = db.run_maintenance_cycle().expect("a cycle after the kill");
                if report.work_remaining == Some(false) {
                    break;
                }
            }
            assert_eq!(tags(&db), (3, 3), "killed at call {k}: recovered");
            let report = db.run_maintenance_cycle().expect("another cycle");
            assert_eq!(
                report.delivered,
                Some(0),
                "killed at call {k}: nothing runs twice"
            );
            assert_eq!((tags(&db), shown_sink(&db, "spreads").waiting), ((3, 3), 0));
            db.verify().unwrap();
            support::close(db);
        },
    );
}

// ---- a kill inside the tidy-up ----

/// The body of row `id` of the tidy-up's store: a large value for rows 0 and -1, one page for
/// the rest.
fn tidied(id: i64) -> String {
    let len = match id {
        // The page each commit's saved event adds moves where the packed rows end. With rows up
        // to 60, at 240,000 a step of the tidy-up is refused for room, at 200,000 or 280,000
        // none is (measured).
        -1 => 240_000,
        0 => 60_000,
        _ => 2000,
    };
    support::letters(id + 1000, len)
}

/// A closed store at its disk limit whose tidy-up moves pages, releases them, and has a whole
/// step refused for room at commit, so it writes its retry into `space`: rows of one page
/// around two large values, packed, with the low large value deleted.
fn store_to_tidy(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    for id in [-1].into_iter().chain(1..=40).chain([0]).chain(41..=60) {
        let row = params! { "id" => id, "body" => tidied(id) };
        db.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    while db.compact_now().unwrap().work_remaining != Some(false) {}
    support::run(&db, "DELETE FROM t WHERE id = -1");
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    support::close(db);
    folder
}

/// Asks for tidy-up steps alone until the pass ends with no step refused for room, and closes
/// the store; the data file's length then. After a kill the first steps are the recovery of the
/// free pages it left unknown, so no maintenance cycle is needed before them.
fn tidied_to_the_end(db: Database, folder: &Path, state: &str) -> u64 {
    for step in 0.. {
        assert!(
            step < 64,
            "{state}: the tidy-up of a small store, its recovery first, ends"
        );
        let report = db.compact_now().expect("a step");
        if report.recovery_advanced == Some(true) {
            continue;
        }
        if report.compaction_disk_refused != Some(true) && report.work_remaining == Some(false) {
            support::close(db);
            return support::data_file(folder);
        }
    }
    unreachable!()
}

#[test]
fn a_kill_at_any_storage_call_of_the_tidy_up_keeps_every_row_and_ends_at_the_same_size() {
    if let Some(role) = support::role() {
        return tidying(role);
    }
    let test =
        "a_kill_at_any_storage_call_of_the_tidy_up_keeps_every_row_and_ends_at_the_same_size";
    let rows: Vec<Vec<Value>> = [0]
        .into_iter()
        .chain(1..=60)
        .map(|id| vec![Value::Int64(id), Value::Text(tidied(id))])
        .collect();
    let all = "SELECT id, body FROM t ORDER BY id";
    // Run once to the end: the cycles of a whole run, and where its tidy-up ends.
    let folder = store_to_tidy("kill-tidy-count");
    let (begins, calls, lines) = learned(test, "tidier", &folder, Some("tidying"));
    assert!(
        lines.iter().any(|line| line == "refused") && lines.iter().any(|line| line == "moved"),
        "the cycles were to have a step refused for room and one that moves pages: {lines:?}"
    );
    let whole = tidied_to_the_end(support::open(&folder), &folder, "uninterrupted");

    let store = store_to_tidy("kill-tidy-source");
    for_each_stop(test, "tidier", begins + 1..=calls, store, |k, folder, _| {
        // The store opens whole with nothing to mend, every row is there as written, and the
        // tidy-up goes on from where the kill left it to the length an unbroken run ends at.
        let state = format!("killed at storage call {k} of the tidy-up");
        let db = support::open(folder);
        db.verify().unwrap_or_else(|e| panic!("{state}: {e:?}"));
        assert!(support::rows(&db, all) == rows, "{state}: the rows");
        let ended = tidied_to_the_end(db, folder, &state);
        assert_eq!(
            ended, whole,
            "{state}: the tidy-up ends where an unbroken one does"
        );
        let db = support::open(folder);
        assert!(
            support::rows(&db, all) == rows,
            "{state}: the rows after the tidy-up"
        );
        support::close(db);
    });
}

/// Runs three cycles of the tidy-up. Announces `tidying <n>` with the storage calls made so far
/// when they begin, `refused` or `moved` after each cycle that had its step refused for room or
/// moved pages, and `calls <total>` once the store is closed.
fn tidying(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("tidying {}", calls.load(Ordering::SeqCst)));
    for _ in 0..3 {
        let report = db.run_maintenance_cycle().expect("a cycle");
        if report.compaction_disk_refused == Some(true) {
            support::say("refused");
        }
        if count(report.compacted_pages) > 0 {
            support::say("moved");
        }
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}
