//! Kills, failed writes and damaged files for the subject of `behaviour/readers/sessions.rs`.

use crate::support;
use crate::support::readers::*;
use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, Value, params};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use support::Child;

/// The first read of the file after a PURGE is on the disk fails, and the program lives on.
#[test]
fn a_purge_that_fails_after_its_save_still_stops_the_transactions_of_its_own_program() {
    let folder = support::folder("purge-fails-after-save");
    // Given a handle, the sync that saves the next commit reads the table `big` through it, more
    // than the page cache holds, so that the next read goes to the file.
    let given: Arc<Mutex<Option<Database>>> = Arc::default();
    let refused = Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage({
        let (given, refused) = (given.clone(), refused.clone());
        let (header_written, fails) = (AtomicBool::new(false), AtomicBool::new(false));
        move |call| {
            match call {
                support::Call::Write(0, _) if given.lock().unwrap().is_some() => {
                    header_written.store(true, Ordering::SeqCst);
                }
                support::Call::Sync if header_written.swap(false, Ordering::SeqCst) => {
                    let db = given.lock().unwrap().take().unwrap();
                    let none = "SELECT id FROM big WHERE body = ''";
                    assert!(support::ids(&db, none).is_empty());
                    fails.store(true, Ordering::SeqCst);
                }
                support::Call::Read(..) if fails.swap(false, Ordering::SeqCst) => {
                    refused.store(true, Ordering::SeqCst);
                    return Err(std::io::Error::other("the disk failed"));
                }
                _ => (),
            }
            Ok(())
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::run(&db, "CREATE TABLE big (id INT PRIMARY KEY, body TEXT)");
    let filling = db.transaction().unwrap();
    for id in 1..=6000 {
        let row = params! { "id" => id, "body" => support::letters(id, 3500) };
        let insert = "INSERT INTO big VALUES ($id, $body)";
        filling.execute(insert, &row).unwrap();
    }
    filling.commit().unwrap();
    let open = db.transaction().unwrap();
    let erased = "SELECT id FROM t WHERE id = 1";
    assert_eq!(support::ids(&open, erased), [1]);
    *given.lock().unwrap() = Some(db.clone());
    let purged = db.execute("PURGE FROM t WHERE id = 1", &params! {});
    assert!(
        refused.load(Ordering::SeqCst),
        "a read after the save was to fail: {purged:?}"
    );
    let read = open.execute(erased, &params! {});
    assert!(
        matches!(read, Err(Error::AuthoritativeErasure)),
        "the PURGE is saved, so nothing answers with the row any more: {read:?}"
    );
    drop(open);
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [2, 3]);
}

#[test]
fn a_purge_whose_save_fails_has_erased_nothing() {
    let folder = support::folder("purge-not-saved");
    let armed = Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage({
        let (armed, readers) = (armed.clone(), folder.join("readers"));
        move |call| {
            // The header makes a commit the newest. A PURGE writes it with this folder held alone.
            let header = matches!(call, support::Call::Write(0, _));
            if header && armed.load(Ordering::SeqCst) {
                let readers = std::fs::File::open(&readers).unwrap();
                if readers.try_lock_shared().is_err() {
                    armed.store(false, Ordering::SeqCst);
                    return Err(std::io::Error::other("the disk failed"));
                }
            }
            Ok(())
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    let session = support::open_reader(&folder, None);
    let held = session.into_one_moment().unwrap();
    armed.store(true, Ordering::SeqCst);
    db.execute("PURGE FROM t WHERE id < 3", &params! {})
        .expect_err("it was not saved");
    let all = "SELECT id FROM t ORDER BY id";
    match held.execute(all, &params! {}) {
        Ok(read) => assert_eq!(read.rows().len(), 3, "never too few rows"),
        Err(ended) => assert!(matches!(ended, Error::AuthoritativeErasure), "{ended:?}"),
    }
    let again = support::open_reader(&folder, None);
    assert_eq!(support::ids(&again, all), [1, 2, 3], "it reads all rows");
    drop((held, again, db));
    let db = support::open(&folder);
    assert_eq!(support::ids(&db, all), [1, 2, 3], "nothing was erased");
    support::close(db);
}

#[test]
fn a_reader_keeps_answering_when_the_writer_is_killed_and_follows_the_restarted_writer() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test =
        "a_reader_keeps_answering_when_the_writer_is_killed_and_follows_the_restarted_writer";
    let folder = support::folder("reader-outlives-writer");
    support::close(support::open_with_rows(&folder, 1..=ROWS));

    // A writer in another process, and this process as a reader of its store.
    let mut writer = Child::start(
        test,
        &format!("writer first={} last={} delete_to=0", ROWS + 1, ROWS + 3),
        &folder,
    );
    writer.expect(&format!("committed {}", ROWS + 3));
    let reader = support::open_reader(&folder, None);
    support::assert_rows_are(&reader, 1..=ROWS + 3);
    // A second reader, stopped inside a statement.
    let mut working = scanner_stopped_inside_its_scan(test, &folder, ROWS + 3);

    // The writer is killed. The reader answers from what was last committed.
    writer.kill();
    support::assert_rows_are(&reader, 1..=ROWS + 3);

    // A new writer takes the store over and changes it. The same session follows it.
    let mut writer = Child::start(
        test,
        &format!(
            "writer first={} last={} delete_to={}",
            ROWS + 4,
            ROWS + 10,
            ROWS / 2
        ),
        &folder,
    );
    writer.expect(&format!("committed {}", ROWS + 10));
    support::assert_rows_are(&reader, ROWS / 2 + 1..=ROWS + 10);

    // The statement that was under way through all of it answers from its own moment, and the
    // session it belongs to then follows the new writer too.
    working.tell("go");
    working.expect(&format!("scanned {}", ROWS + 3));
    working.until(&format!("now {}", ROWS / 2 + 10));
    working.end();
    writer.end();
    support::assert_rows_are(&reader, ROWS / 2 + 1..=ROWS + 10);
}

#[test]
fn a_killed_reader_leaves_one_file_that_the_next_open_clears() {
    if let Some(role) = support::role() {
        if role.name == "worker-fail" {
            support::say("ready");
            assert_eq!(support::hear().as_deref(), Some("open"));
            let result = contextdb::Database::open_with_options(
                &role.folder,
                DatabaseOpenOptions::default(),
            );
            assert!(
                matches!(result, Err(Error::StoreIo { operation: "open", path, .. }) if path == role.folder)
            );
            support::say("refused");
            assert_eq!(support::hear().as_deref(), Some("restore"));
            contextdb::Database::open_with_options(&role.folder, DatabaseOpenOptions::default())
                .unwrap()
                .close()
                .unwrap();
            support::say("opened");
            return;
        }
        return child(role);
    }
    let test = "a_killed_reader_leaves_one_file_that_the_next_open_clears";
    let folder = support::folder("killed-reader");
    let readers = folder.join("readers");
    support::close(support::open_with_rows(&folder, 1..=ROWS));

    #[cfg(target_os = "linux")]
    {
        let mut child = Child::start(test, "worker-fail", &folder);
        child.expect("ready");
        let old = child.limit("nproc", "0");
        child.ask("open", "refused");
        child.limit("nproc", &old);
        child.ask("restore", "opened");
        child.end();
    }
    // Two readers, each stopped inside a statement: each holds one file.
    let mut killed = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    let mut living = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    assert_eq!(
        support::listing(&readers).len(),
        2,
        "one file for each reader in a statement"
    );

    // A kill leaves the dead reader's file where it was.
    killed.kill();
    assert_eq!(
        support::listing(&readers).len(),
        2,
        "a killed reader's file stays behind"
    );

    // The next writer clears it on opening, and leaves the living reader's file alone.
    let db = support::open(&folder);
    assert_eq!(
        support::listing(&readers).len(),
        1,
        "the dead reader's file, and only it, goes"
    );
    support::assert_rows_are(&db, 1..=ROWS);

    // The living reader finishes its statement and ends; a reader that ends leaves no file.
    living.tell("go");
    living.expect(&format!("scanned {ROWS}"));
    living.end();
    assert!(
        support::listing(&readers).is_empty(),
        "a reader that ended left its file behind"
    );
    support::run(&db, "PURGE FROM t WHERE id = 1");
    support::cycle(&db);

    // With `readers` replaced by a plain file a reader cannot make its file: it is refused as a
    // failure of the storage, before it has read a page of the store, and no row comes from it.
    std::fs::remove_dir(&readers).expect("the empty readers folder");
    std::fs::write(&readers, b"not a folder").expect("a plain file where readers was");
    let (door, bytes_read) = support::counting_bytes_read();
    let mut options = support::reader_options(None);
    options.storage = Some(door);
    let outcome = ReadSession::open_with_options(&folder, options)
        .and_then(|session| session.execute(support::SCAN, &params! {}));
    assert_eq!(
        bytes_read.load(Ordering::SeqCst),
        0,
        "a reader that cannot leave its file in readers read the store's pages first"
    );
    match outcome {
        Err(Error::StoreIo { .. }) => {}
        Err(other) => panic!("a reader beside a plain file named readers was refused as {other:?}"),
        Ok(result) => panic!(
            "a reader beside a plain file named readers returned {} rows",
            result.rows().len()
        ),
    }
    let rows = support::int(&db, "SELECT COUNT(*) FROM t");
    let purge = db.execute("PURGE FROM t", &params! {}).unwrap_err();
    assert!(
        matches!(&purge, Error::StoreIo { operation: "purge", path, .. } if *path == folder),
        "{purge:?}"
    );
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t"),
        rows,
        "a refused PURGE changed nothing"
    );
    support::insert(&db, ROWS + 1..=ROWS + 1);
    let compacted = db.finish_background_work().unwrap().compacted_pages;
    assert_eq!(
        compacted.unwrap_or(0),
        0,
        "files that cannot be read count every commit as held"
    );
    support::close(db);
    let result = contextdb::Database::open_with_options(&folder, DatabaseOpenOptions::default());
    assert!(matches!(result, Err(Error::StoreIo { path, .. }) if path == folder));
    std::fs::remove_file(&readers).unwrap();
    std::fs::create_dir(&readers).unwrap();
    support::close(support::open(&folder));

    // A reader killed while its sort is in `spill/` leaves that store, which the disk limit
    // counts while its owner lives, and the next writer open removes once it is dead.
    let folder = support::folder("killed-sorter");
    let (work, db) = (folder.join("spill"), support::open(&folder));
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 1..=48_i64 {
        let body = format!("{n:02}-{}", "x".repeat(1 << 19));
        let insert = "INSERT INTO big (id, body) VALUES ($id, $body)";
        db.execute(insert, &params! { "id" => n, "body" => body })
            .unwrap();
    }
    support::close(db);
    let lines = Child::start(test, "sorter pause_at=0", &folder).end();
    let reads = support::last_number(&lines, "reads").expect("the sorter announces its reads");
    let halfway = format!("sorter pause_at={}", reads.div_ceil(2));
    let mut sorter = Child::start(test, &halfway, &folder);
    sorter.expect("reading");
    assert_eq!(
        support::listing(&work).len(),
        1,
        "one store for the sort in spill/"
    );
    let used = |db: &contextdb::Database| match support::rows(db, "SHOW DISK_LIMIT")[0][3] {
        Value::Int64(n) => n as u64,
        ref other => panic!("SHOW DISK_LIMIT on_disk {other:?}"),
    };
    let db = support::open(&folder);
    let (data, held) = (support::data_file(&folder), used(&db));
    assert!(
        held > data,
        "the sort's store counts against the disk limit"
    );
    // Under a limit 2 MiB above what the folder holds, a purge cuts the store of the sort that
    // began before it to no bytes, and the writer has the bytes it gave back at once: a write
    // larger than the room left before the purge succeeds.
    db.set_disk_limit(held + (2 << 20)).unwrap();
    support::run(&db, "PURGE FROM big WHERE id = 48");
    assert_eq!(
        used(&db),
        support::data_file(&folder),
        "a purge left a sort's bytes"
    );
    let body = "x".repeat(((held - data) / 2) as usize);
    let insert = "INSERT INTO big (id, body) VALUES (49, $body)";
    db.execute(insert, &params! { "body" => body }).unwrap();
    db.set_disk_limit(u64::MAX).unwrap();
    // A sort killed holding its store leaves it. The live writer's next write removes it and
    // counts the folder again; so does the next writer open.
    sorter.kill();
    let mut sorter = Child::start(test, &halfway, &folder);
    sorter.expect("reading");
    sorter.kill();
    support::run(&db, "DELETE FROM big WHERE id = 49");
    assert!(
        support::listing(&work).is_empty(),
        "the live writer left a dead sort's store"
    );
    assert_eq!(used(&db), support::data_file(&folder));
    support::close(db);
    let db = support::open(&folder);
    assert!(
        support::listing(&work).is_empty(),
        "the dead sorter's store stays"
    );
    assert_eq!(used(&db), support::data_file(&folder));
    support::close(db);
}

#[test]
fn a_killed_writer_leaves_its_lock_files_and_the_next_writer_starts_at_once() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let folder = support::folder("killed-writer");
    let db = support::open(&folder);
    support::declare(&db);
    support::close(db);

    let mut writer = Child::start(
        "a_killed_writer_leaves_its_lock_files_and_the_next_writer_starts_at_once",
        "writer first=1 last=3 delete_to=0",
        &folder,
    );
    writer.expect("committed 3");
    let held = support::listing(&folder);
    assert_eq!(
        held,
        ["data", "disk_usage", "lock", "readers", "writer"],
        "a writer holds the store through its lock and its mark beside the data and its room"
    );
    writer.kill();
    assert_eq!(
        support::listing(&folder),
        held,
        "a kill removes nothing from the folder"
    );

    // The first open after the kill gets the store, with every commit that had returned.
    let db = match support::open_with(&folder, DatabaseOpenOptions::default()) {
        Ok(db) => db,
        Err(error) => panic!("the first open after a killed writer was refused: {error:?}"),
    };
    support::assert_rows_are(&db, 1..=3);
    support::insert(&db, 4..=4);
    support::assert_rows_are(&db, 1..=4);
}
