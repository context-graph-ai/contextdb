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
    let (_, calls, _) = learned(
        test,
        "writer",
        &store_with_rows("kill-writer-count", 0),
        None,
    );
    assert!(calls >= 6, "three commits made {calls} writes and syncs");

    let store = store_with_rows("kill-writer-source", 0);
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
    support::index_all(&db);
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
        support::rows(&reader, "SHOW DISK_LIMIT")[0][3],
        data,
        "{said}"
    );
    drop(reader);
    fs::write(folder.join("lock"), std::process::id().to_string()).unwrap();
    // A `disk_usage` cut shorter than a page is never mapped: the reader counts `data` alone, and
    // the next writer makes it a page again.
    fs::write(folder.join("disk_usage"), b"cut").unwrap();
    let reader = support::open_reader(&folder, None);
    let named_here = support::ids(&reader, sql);
    assert_eq!(
        support::rows(&reader, "SHOW DISK_LIMIT")[0][3],
        data,
        "a short room is not read"
    );
    drop(reader);
    let db = support::open(&folder);
    assert_eq!(
        fs::metadata(folder.join("disk_usage")).unwrap().len(),
        4096,
        "disk_usage is a page again"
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
                3 => matches!(refused, Err(Error::CommitNotFinished { .. })),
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
