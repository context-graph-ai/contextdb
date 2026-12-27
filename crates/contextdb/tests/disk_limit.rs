#[path = "disk_limit/reads_give_way.rs"]
mod reads_give_way;
mod support;
use contextdb::{
    DatabaseOpenOptions, DiskLimit, Error, JobName, JobState, Value, WaitsFor, params,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::TryRecvError;
use support::Child;
use support::Run;

#[test]
fn denials_that_cannot_fit_on_disk_wait_until_there_is_room() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    for disk_full in [false, true] {
        let folder = support::folder(&format!("denial-disk-pressure-{disk_full}"));
        let mut options = DatabaseOpenOptions::default();
        let armed = Arc::new(AtomicBool::new(false));
        let refusals = Arc::new(AtomicU64::new(0));
        if disk_full {
            let (armed, refusals, file) = (armed.clone(), refusals.clone(), folder.join("data"));
            options.storage = Some(support::failing_storage(move |call| {
                if let support::Call::Resize(len) = call
                    && armed.load(SeqCst)
                    && len > std::fs::metadata(&file)?.len()
                {
                    refusals.fetch_add(1, SeqCst);
                    return Err(std::io::ErrorKind::StorageFull.into());
                }
                Ok(())
            }));
        }
        let db = support::workev::open_with(&folder, options).unwrap();
        support::run(
            &db,
            "CREATE TABLE t (id INT PRIMARY KEY, cx UUID CONTEXT_ID)",
        );
        let scoped = support::in_contexts(&db, &[1]);
        // A large name takes several data pages in the saved commit's header.
        let caller = support::named(&scoped, support::agent(&"x".repeat(512 << 10)));
        for _ in 0..2 {
            let cx = support::context(2);
            let attempt = format!("INSERT INTO t VALUES (1, '{cx}')");
            assert!(matches!(
                support::refusal(&caller, &attempt),
                Error::ContextScopeViolation { .. }
            ));
        }
        drop((caller, scoped));
        if disk_full {
            armed.store(true, SeqCst);
        } else {
            db.set_disk_limit(support::data_file(&folder)).unwrap();
        }
        let denied = "SHOW EVENTS WHERE type = 'access.denied'";
        let report = db.step_background_work().expect("defer the denial count");
        assert!(report.compacted_pages.is_some());
        assert_eq!(report.deferred_rows, Some(0));
        assert!(support::shown(&db, denied).is_empty());
        if disk_full {
            assert!(refusals.load(SeqCst) > 0);
            armed.store(false, SeqCst);
        } else {
            db.set_disk_limit(DiskLimit::Unlimited).unwrap();
        }
        db.step_background_work().unwrap();
        let saved = support::shown(&db, denied);
        assert_eq!(saved.len(), 1);
        assert_eq!(support::json(&saved[0], "body")["count"], 2);
        db.verify().unwrap();
        support::close(db);
    }
}

#[test]
fn at_the_disk_limit_a_write_that_fits_is_not_refused() {
    let folder = support::folder("disk-limit");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::declare_docs(&db, 2048, "");
    let bytes = support::data_file(&folder);
    let limit = bytes / 2;
    // With no limit, what the store can still grow is a number: the disk's free space.
    let shown = support::rows(&db, "SHOW DISK_LIMIT");
    assert!(
        matches!(shown[0][2], Value::Int64(free) if free > 0),
        "{shown:?}"
    );
    db.set_disk_limit(limit).unwrap();
    let bytes = support::data_file(&folder);
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::Bytes(limit));
    let shown = support::rows(&db, "SHOW DISK_LIMIT");
    assert_eq!(shown[0][0], Value::Int64(limit as i64));
    // The file is over its limit and cannot grow. Its empty pages are filled, up to the limit.
    let [
        Value::Int64(used),
        Value::Int64(available),
        Value::Int64(on_disk),
    ] = shown[0][1..]
    else {
        panic!("{shown:?}");
    };
    assert_eq!(used + available, limit as i64);
    assert_eq!(on_disk, bytes as i64);
    let body = support::letters(7, 2 << 20);
    let insert = "INSERT INTO t (id, name, tag) VALUES (4, $body, 0)";
    let args = params! {"body" => body};
    let error = db.execute(insert, &args).unwrap_err();
    assert!(matches!(error, Error::DiskLimitExceeded { .. }));
    let text = format!("{error:?}");
    assert!(
        text.contains(&limit.to_string()) && text.contains(&bytes.to_string()),
        "{text}"
    );
    assert_eq!(support::data_file(&folder), bytes);
    support::assert_rows_are(&db, 1..=3);
    // Vectors count against the limit, and a refused write leaves the file as it was.
    let tx = db.transaction().unwrap();
    let put = |n| support::insert_doc(&tx, n, "a", Some(support::vector(n, 2048)));
    let refused = (1..=500).any(|n| matches!(put(n), Err(Error::DiskLimitExceeded { .. })));
    assert!(refused || matches!(tx.commit(), Err(Error::DiskLimitExceeded { .. })));
    assert_eq!(support::data_file(&folder), bytes);
    support::run(&db, "UPDATE t SET tag = 9 WHERE id = 1");
    assert_eq!(support::int(&db, "SELECT tag FROM t WHERE id = 1"), 9);
    assert_eq!(support::data_file(&folder), bytes);
    // A SET answers with the row a SHOW then gives: the limit and what its commit left on disk.
    let set = support::rows(&db, "SET DISK_LIMIT 16M");
    let shown = support::rows(&db, "SHOW DISK_LIMIT");
    assert_eq!((&set[0][0], &set[0][3]), (&shown[0][0], &shown[0][3]));
    db.execute(insert, &args).unwrap();
    assert!(support::data_file(&folder) <= 16 << 20);
    support::close(db);
    let db = contextdb::Database::open(&folder).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::Bytes(16 << 20));
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 4);
    // The statement's door persisted its limit; the method's door persists too. The two numbers
    // the store saves "never set" and no limit as are refused as sizes, and change nothing.
    let mib_48 = DiskLimit::from_mib(48);
    db.set_disk_limit(mib_48).unwrap();
    for refused in [u64::MAX - 1, u64::MAX] {
        assert!(db.set_disk_limit(DiskLimit::Bytes(refused)).is_err());
        assert_eq!(db.disk_limit().unwrap(), mib_48);
    }
    // Given to an open that would recreate the store, they are refused before it is touched.
    support::close(db);
    for refused in [u64::MAX - 1, u64::MAX] {
        let mut options = DatabaseOpenOptions::default();
        options.create = contextdb::Create::Fresh;
        options.disk_limit = Some(DiskLimit::Bytes(refused));
        assert!(support::open_with(&folder, options).is_err());
    }
    let db = contextdb::Database::open(&folder).unwrap();
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 4);
    let db = support::reopen(db, &folder);
    assert_eq!(db.disk_limit().unwrap(), mib_48);
    db.set_disk_limit(u64::MAX).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::Unlimited);
    db.set_memory_limit(64 << 20).unwrap();
    // A store in use has saved events over several pages, and at a full disk the oldest are
    // deleted for a write that needs their room. 300 updates save such a history; a history of
    // one page has no room to give, and its write is refused.
    for n in 0..300 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    // Each copy below remembers the open store's limit, its file's length.
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    for held in [true, false] {
        let stopped = support::folder(&format!("reserve-edge-{held}"));
        std::fs::copy(folder.join("data"), stopped.join("data")).unwrap();
        let bytes = support::data_file(&stopped);
        let mut options = DatabaseOpenOptions::default();
        if held {
            options.hold_background_work();
        }
        options.disk_limit = Some(DiskLimit::Bytes(bytes));
        let recovered = contextdb::Database::open_with_options(&stopped, options).unwrap();
        let sql = "UPDATE t SET tag = 27 WHERE id = 1";
        if held {
            let error = recovered.execute(sql, &params! {}).unwrap_err();
            assert!(matches!(error, Error::DiskLimitExceeded {
                operation: "write", current_bytes, limit_bytes, help,
            } if current_bytes == bytes && limit_bytes == bytes
                && help.to_string().contains("free space is being found") && help.to_string().contains("when recovery finishes")));
            let refused = recovered
                .execute("SET EVENT_INLINE_LIMIT 4K", &params! {})
                .unwrap_err();
            assert!(
                matches!(refused, Error::DiskLimitExceeded { operation: "write", help, .. }
                if help.to_string().contains("when recovery finishes"))
            );
            // A recovery step may leave the same number of pages to classify.
            while {
                let report = recovered.step_background_work().unwrap();
                report.recovery_pages_remaining != Some(0)
            } {}
            // A step at the limit can leave the pages it freed waiting for release; each write
            // after one takes them.
            for _ in 0..4 {
                recovered.step_background_work().unwrap();
                support::run(&recovered, sql);
            }
        } else {
            // The setting must wake the worker and let recovery finish before it commits.
            support::run(&recovered, "SET EVENT_INLINE_LIMIT 4K");
        }
        support::run(&recovered, sql);
        assert_eq!(
            support::int(&recovered, "SELECT tag FROM t WHERE id = 1"),
            27
        );
        assert_eq!(support::int(&recovered, "SELECT COUNT(*) FROM t"), 4);
        assert!(support::data_file(&stopped) <= bytes);
        support::close(recovered);
        // Closed cleanly and opened again at its own length, each update in a row takes the
        // pages the one before it freed. The engine's worker may have packed its store past
        // the room of one update, so only the store the test's own cycles left is taken.
        if held {
            let mut options = DatabaseOpenOptions::default();
            options.disk_limit = Some(DiskLimit::Bytes(support::data_file(&stopped)));
            let reopened = support::open_with(&stopped, options).unwrap();
            for _ in 0..6 {
                support::run(&reopened, sql);
            }
            support::close(reopened);
        }
    }
    // At the exact limit, updates all go in. Each saves an event, so once free pages run low,
    // admission (or recovery after a refusal) reclaims old saved events in batches of up to
    // RETIRE_ROOM_KEYS (1,920), not before every write. Across 500 updates past that point,
    // at most 1,280 events are retired and more than 64 remain saved.
    let limit = support::data_file(&folder);
    let n = spend_the_free_pages(&db, 0);
    let before = support::saved_events(&db);
    for n in n..n + 500 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    let after = support::saved_events(&db);
    let gone = before.len() + 500 - after.len();
    assert!(
        gone > 0 && gone <= 20 * 64 && after.len() > 64,
        "at most 1,280 old events retired across 500 updates: {gone} retired, {} kept",
        after.len()
    );
    assert!(support::data_file(&folder) <= limit);
    // An open transaction on an older commit holds every page the writes after it free, and is
    // not ended for them: once they run out, a write is refused with that cause.
    let held = db.transaction().unwrap();
    let refused = (n + 500..n + 2500).find_map(|n| {
        let sql = format!("UPDATE t SET tag = {n} WHERE id = 2");
        db.execute(&sql, &params! {}).err().map(|error| (n, error))
    });
    let reader = "a reader on an older commit holds the freed space; end that reader or raise the \
                  disk limit";
    let Some((n, Error::DiskLimitExceeded { help, .. })) = &refused else {
        panic!("an open transaction refuses a write in the end: {refused:?}")
    };
    assert_eq!(
        help.to_string(),
        reader,
        "the refusal names the reader that holds the room"
    );
    assert_eq!(support::int(&db, "SELECT tag FROM t WHERE id = 2"), n - 1);
    drop(held);
    db.set_disk_limit(DiskLimit::Unlimited).unwrap();
    for id in 5..=8 {
        db.execute(
            "INSERT INTO t VALUES ($id, $body, 0)",
            &params! {"id" => id, "body" => args["body"].clone()},
        )
        .unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(folder.join("data")).unwrap();
        assert!(
            metadata.len() > 4 << 20,
            "exercise growth across several MiB"
        );
        eprintln!(
            "default open: length={}, allocated={}",
            metadata.len(),
            metadata.blocks() * 512
        );
        assert!(
            metadata.blocks() * 512 >= metadata.len(),
            "all bytes must have allocated blocks"
        );
    }
    support::close(db);
    // A limit given at open is the store's, remembered as SET remembers it.
    for given in [DiskLimit::from_mib(32), DiskLimit::Unlimited] {
        let mut options = DatabaseOpenOptions::default();
        options.disk_limit = Some(given);
        let db = support::open_with(&folder, options).unwrap();
        assert_eq!(db.disk_limit().unwrap(), given);
        let db = support::reopen(db, &folder);
        assert_eq!(db.disk_limit().unwrap(), given);
        support::close(db);
    }
}

/// Updates row 2 of `t`, `n` on, until the oldest saved events are deleted: every
/// update saves an event, so at a disk limit the file cannot pass, the free pages are spent in
/// the end. Answers the next `n`.
fn spend_the_free_pages(db: &contextdb::Database, mut n: i64) -> i64 {
    let first = support::saved_range(db).oldest;
    while support::still_saved(db, first) {
        assert!(
            n < 5000,
            "a store that cannot grow deletes its oldest events in the end"
        );
        support::run(db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
        n += 1;
    }
    n
}

/// Runs `setup`, then 300 updates of `t` whose events fill several pages; sets the disk limit to
/// the file's length, and updates `t` until its free pages are spent and the oldest events start
/// being deleted. Answers the folder, the store and the next `n`.
fn spent(
    name: &str,
    options: DatabaseOpenOptions,
    setup: &[&str],
) -> (std::path::PathBuf, contextdb::Database, i64) {
    let folder = support::folder(name);
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    for sql in setup {
        support::run(&db, sql);
    }
    for n in 0..300 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let n = spend_the_free_pages(&db, 300);
    (folder, db, n)
}

#[test]
fn a_transaction_at_a_spent_limit_gives_way_events_that_fill_a_writes_room_however_small() {
    // Before a transaction commits at a spent disk limit, the oldest saved events are deleted
    // until their bytes fill the room kept for a write, 8 pages, however small each event is.
    // The transaction keeps the pages they free in use until it ends, and deleting goes on past
    // the first batch all the same. The oldest events here, one-row commits', take some 54 bytes
    // each, so 8 pages are some 600 of them; one batch of 64 frees less than one page.
    // Transactions of a 3,000-letter row each spend the free pages until the first deletes.
    let folder = support::folder("room-of-small-events");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    for n in 0..1500 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let before = support::saved_events(&db);
    let (mut committed, mut gone) = (0, None);
    for id in 0..5000 {
        let tx = db.transaction().unwrap();
        let row = params! {"id" => id, "body" => support::letters(id, 3000)};
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
            .unwrap();
        match tx.commit() {
            Ok(()) => committed += 1,
            Err(Error::DiskLimitExceeded { .. }) => {}
            Err(other) => panic!("unexpected commit error while retiring events: {other:?}"),
        }
        if !support::still_saved(&db, before[0]) {
            gone = Some(before.len() + committed - support::saved_events(&db).len());
            break;
        }
    }
    assert!(
        gone.is_some_and(|gone| gone >= 600),
        "the deleted events fill a write's room: {gone:?}"
    );
    support::close(db);
}

#[test]
fn a_transaction_refused_for_room_gives_one_batch_of_the_oldest_events_way_and_its_retry_goes_in() {
    // A transaction whose commit takes more pages than the room kept for a write (8) is refused
    // once, and its staged work goes with the refusal. The oldest saved events are deleted at
    // once, one batch whose bytes fill the pages it missed and that room, and the same
    // transaction run again takes the room they freed, with nothing more deleted. An index declared and dropped
    // 100 times, 1,000 letters in each statement, saves some 200 KiB of events, so the batch
    // leaves some.
    let mut setup = vec!["CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)".to_owned()];
    for n in 0..100 {
        let note = support::letters(n, 1000);
        setup.push(format!("CREATE INDEX padding ON t (tag) /* {note} */"));
        setup.push(format!("DROP INDEX padding /* {note} */"));
    }
    let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
    let (folder, db, _) = spent("draft-gives-way", DatabaseOpenOptions::default(), &setup);
    let limit = support::data_file(&folder);
    // A note of 64 KiB takes 16 pages.
    let insert = || {
        let tx = db.transaction().unwrap();
        let row = params! {"id" => 1, "body" => support::letters(1, 64 << 10)};
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
            .unwrap();
        tx.commit()
    };
    let before = support::saved_events(&db);
    let refused = insert();
    support::assert_disk_refusal(refused);
    let after = support::saved_events(&db);
    let gone = before.len() - after.len();
    assert!(
        gone > 0 && !after.is_empty() && after[..] == before[gone..],
        "the oldest were deleted, some are left, and they stay deleted though the write was \
         refused: {gone} of {}",
        before.len()
    );
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 0);
    insert().expect("the same transaction again takes the room the batch freed");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 1);
    let kept = support::saved_events(&db);
    assert_eq!(
        kept[..kept.len() - 1],
        after[..],
        "the run again deletes no more events"
    );
    assert!(support::data_file(&folder) <= limit);
    support::close(db);
}

#[test]
fn growing_writes_at_a_spent_disk_limit_are_refused_only_once_every_saved_event_gave_way() {
    // Rows added at a full disk take the room of the oldest saved events, batch by batch, and a
    // write is refused for room only when none is left to give.
    let (_folder, db, _) = spent("growing-gives-way", DatabaseOpenOptions::default(), &[]);
    support::run(&db, "CREATE TABLE g (id INTEGER PRIMARY KEY, body TEXT)");
    let refused = support::fill_until_refused(&db, "g", 200, 100_000);
    support::assert_log_exhausted(&db, refused);
    // The user does what the refusal advises. No event is left, and once maintenance has no work
    // left either, waiting for it frees nothing.
    let values = |id| format!("(-{id}, '{}')", support::letters(id, 900));
    let rows: Vec<_> = (1..=100).map(values).collect();
    let insert = format!("INSERT INTO g VALUES {}", rows.join(", "));
    let mut advice = Vec::new();
    for _ in 0..2 {
        let work = db.finish_background_work().unwrap();
        assert_eq!(work.work_remaining, Some(false), "maintenance has no work");
        let refused = support::refusal(&db, &insert);
        let Error::DiskLimitExceeded { help, .. } = refused else {
            panic!("a full store has no room for 100 rows more: {refused:?}");
        };
        advice.push(help.to_string());
    }
    assert_eq!(
        advice, ["nothing is left to free; raise the disk limit or remove data"; 2],
        "the first refusal says what is true, and the next one says the same"
    );
    support::close(db);
}

/// Counts what a plug-in is told: statements begun, statements ended, commits checked, commits
/// failed and commits made; and the calls of a trigger's callback.
#[derive(Default)]
struct Told([std::sync::atomic::AtomicU64; 6]);
impl contextdb::DatabasePlugin for Told {
    fn on_query(&self, _: &str) -> contextdb::Result<()> {
        self.0[0].fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn post_query(&self, _: &str, _: std::time::Duration, _: &contextdb::QueryOutcome) {
        self.0[1].fetch_add(1, Ordering::SeqCst);
    }
    fn before_commit(
        &self,
        _: &contextdb::ChangeSet,
        _: contextdb::CommitSource,
    ) -> contextdb::Result<()> {
        self.0[2].fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn commit_failed(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource, _: &Error) {
        self.0[3].fetch_add(1, Ordering::SeqCst);
    }
    fn after_commit(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource) {
        self.0[4].fetch_add(1, Ordering::SeqCst);
    }
}
impl Told {
    fn counts(&self) -> [u64; 6] {
        self.0.each_ref().map(|n| n.load(Ordering::SeqCst))
    }
}

#[test]
fn at_a_spent_limit_an_update_runs_each_hook_once_and_a_refused_one_goes_in_when_run_again() {
    // Nothing of an update runs twice: each run is told to the plug-in once, its commit checked
    // once and its trigger's callback run once. One that commits is heard once and saves one
    // commit event, at the number it committed at. One whose commit takes more pages than the
    // room kept for a write (8) is refused once, its failed commit heard and nothing committed;
    // the oldest saved events are deleted for what it missed, and the same update run again goes
    // in (README: `on_query` and `post_query` observe submitted statements, and `commit_failed`
    // hears a refusal that is returned).
    let told = std::sync::Arc::new(Told::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(told.clone());
    let fired = told.clone();
    options.trigger("heard", move |_, _| {
        fired.0[5].fetch_add(1, Ordering::SeqCst);
        Ok(())
    });
    let (_folder, db, mut n) = spent("statement-gives-way", options, &[]);
    support::run(&db, "CREATE TRIGGER heard ON t WHEN UPDATE");
    let heard = db.subscribe().unwrap();
    let first = support::saved_range(&db).oldest;
    let (mut refused, mut saw_refusal) = (false, false);
    while support::still_saved(&db, first) || refused {
        assert!(
            n < 5000,
            "a statement at a spent disk limit deletes the oldest in the end"
        );
        let counts = told.counts();
        // The trigger no longer writes a history record. Give the update its own page-sized values.
        let args = params! {"name" => support::letters(n, 12 << 10), "tag" => n};
        let run = db.execute("UPDATE t SET name = $name, tag = $tag WHERE id = 2", &args);
        let after = told.counts();
        let told_of = std::array::from_fn::<u64, 6, _>(|i| after[i] - counts[i]);
        if let Err(error) = run {
            assert!(
                matches!(error, Error::DiskLimitExceeded { .. }),
                "{error:?}"
            );
            assert!(
                !refused,
                "update {n}: refused once, and run again it goes in"
            );
            assert_eq!(
                told_of,
                [1, 1, 1, 1, 0, 1],
                "update {n}: begun, ended, checked and failed once, never committed"
            );
            assert!(
                matches!(heard.try_recv(), Err(TryRecvError::Empty)),
                "update {n}: no commit is heard"
            );
            (refused, saw_refusal) = (true, true);
            continue;
        }
        assert_eq!(
            told_of,
            [1, 1, 1, 0, 1, 1],
            "update {n}: begun, ended, checked and committed once, never failed, its trigger once"
        );
        assert!(heard.try_recv().is_ok(), "update {n}: its commit is heard");
        assert!(
            matches!(heard.try_recv(), Err(TryRecvError::Empty)),
            "update {n}: and heard once"
        );
        let at = params! {"at" => support::watermark(&db).get() as i64};
        let own = db.execute("SHOW EVENTS WHERE type = 'commit' AND commit = $at", &at);
        assert_eq!(
            own.unwrap().rows().len(),
            1,
            "update {n}: one commit event, saved at the number the update committed at"
        );
        (n, refused) = (n + 1, false);
    }
    assert!(saw_refusal, "at least one update was refused for room");
    assert_eq!(support::int(&db, "SELECT tag FROM t WHERE id = 2"), n - 1);
    support::close(db);
}

#[test]
fn a_purge_the_handle_may_not_run_deletes_no_saved_event_for_its_room() {
    // A write deletes the oldest saved events only for the room it needs itself, and a refused
    // purge needs none. The handle names no principal and `notes` asks for one. Rows of a page
    // each take the room of every saved event, and after each row the purges are refused.
    let folder = support::folder("refused-purge-keeps-events");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    db.run_all(&[
        support::GRANTS,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, \
         acl_id UUID ACL REFERENCES acl_grants(acl_id))",
        "CREATE TABLE open_notes (id INTEGER PRIMARY KEY)",
        "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)",
    ]);
    for n in 0..800 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let scoped = support::in_contexts(&db, &[1]);
    let mut id = 0;
    let full = loop {
        id += 1;
        assert!(
            id < 1000,
            "the rows take the room of every event in the end"
        );
        let row = params! {"id" => id, "body" => support::letters(id, 3000)};
        if let Err(full) = db.execute("INSERT INTO fill VALUES ($id, $body)", &row) {
            break full;
        }
        for sql in ["PURGE FROM notes", "PURGE FROM open_notes, notes"] {
            let before = support::saved_events(&db);
            let refused = support::refusal(&scoped, sql);
            assert!(
                matches!(&refused, Error::PrincipalRequired { table } if table == "notes"),
                "{sql}: {refused:?}"
            );
            let gone = before.len() - support::saved_events(&db).len();
            assert_eq!(
                gone, 0,
                "{sql}, after row {id}: it was refused, so no saved event goes"
            );
        }
    };
    support::assert_log_exhausted(&db, full);
    drop(scoped);
    support::close(db);
}

#[test]
fn a_store_folder_that_cannot_be_read_is_told_and_no_saved_event_goes_for_it() {
    use std::os::unix::fs::{FileExt, PermissionsExt};
    // `disk_usage` still counts what a sort that is gone had asked for, so none of the 16 MiB
    // under the limit seems to be left. The count is made again from the folder before anything
    // gives way, and a folder that cannot be read is what the user has to mend, not a full store.
    let folder = support::folder("unreadable-folder");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 0..800 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    let limit = support::data_file(&folder) + (16 << 20);
    db.set_disk_limit(limit).unwrap();
    let page = std::fs::OpenOptions::new()
        .write(true)
        .open(folder.join("disk_usage"))
        .unwrap();
    page.write_all_at(&limit.to_ne_bytes(), 16).unwrap();
    let mode = |mode| {
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let put = |id: i64| {
        let row = params! {"id" => id, "body" => support::letters(id, 3000)};
        db.execute("INSERT INTO fill VALUES ($id, $body)", &row)
    };
    let before = support::saved_events(&db);
    mode(0o000);
    // Rows go into the free pages, which need no count, until one needs more.
    let mut id = 0;
    let refused = loop {
        id += 1;
        let put = put(id);
        if put.is_err() || id == 1000 || !support::still_saved(&db, before[0]) {
            break put;
        }
    };
    mode(0o755);
    assert!(
        support::saved_events(&db).starts_with(&before),
        "no saved event was deleted for a count that could not be made"
    );
    assert!(id > 1, "a row that has its room is saved");
    let refused = refused.unwrap_err();
    let told = format!("store I/O failed during read at {}: ", folder.display());
    let told = refused.to_string().starts_with(&told);
    assert!(
        told && refused.to_string().contains("Permission denied"),
        "the error names the folder and its fault, not the disk limit: {refused}"
    );
    put(id).expect("with the folder readable again the room is found");
    assert!(
        support::saved_events(&db).starts_with(&before),
        "and it was there without deleting an event"
    );
    support::close(db);
}

/// Makes the error a plug-in refuses with.
type Refusal = fn() -> Error;

/// Refuses in the hook `refuses` names, with the error it gives, as a plug-in that keeps a disk
/// budget of its own or writes to a second store may, and counts how often that hook is asked.
#[derive(Default)]
struct OwnBudget {
    refuses: std::sync::Mutex<Option<(&'static str, Refusal)>>,
    asked: std::sync::atomic::AtomicU64,
}
impl OwnBudget {
    fn answer(&self, hook: &str) -> contextdb::Result<()> {
        match *self.refuses.lock().unwrap() {
            Some((refusing, refusal)) if refusing == hook => {
                self.asked.fetch_add(1, Ordering::SeqCst);
                Err(refusal())
            }
            _ => Ok(()),
        }
    }
}
impl contextdb::DatabasePlugin for OwnBudget {
    fn on_ddl(&self, _: &str) -> contextdb::Result<()> {
        self.answer("on_ddl")
    }
    fn before_commit(
        &self,
        _: &contextdb::ChangeSet,
        _: contextdb::CommitSource,
    ) -> contextdb::Result<()> {
        self.answer("before_commit")
    }
}

/// The refusal of a second store that is at its own limit, with that store's advice.
fn second_store_at_its_limit(help: contextdb::DiskHelp) -> Error {
    Error::DiskLimitExceeded {
        operation: "plug-in",
        current_bytes: 1,
        limit_bytes: 0,
        help,
    }
}

#[test]
fn a_plugins_own_disk_refusal_is_returned_once_and_retires_no_event() {
    // A refusal for room that a plug-in returns is the plug-in's answer, not the store's: on a
    // store with no disk limit it comes back as given, advice included, the hook is asked once,
    // and no saved event is deleted for it (`DatabasePlugin`: a veto returns its original error;
    // README: only the store's own write refused for room deletes events).
    let budget = std::sync::Arc::new(OwnBudget::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(budget.clone());
    let db = support::open_with(&support::folder("plugin-own-refusal"), options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    // This store has nothing left to free, so any advice of its own differs from the plug-in's.
    db.finish_background_work().unwrap();
    let saved = support::rows(&db, "SHOW EVENTS LIMIT 1000000");
    assert!(
        !saved.is_empty(),
        "the declaration and inserts saved events"
    );
    let on_ddl: Refusal = || second_store_at_its_limit(contextdb::DiskHelp::ReopenStore);
    let on_commit: Refusal = || second_store_at_its_limit(contextdb::DiskHelp::RaiseOrMaintain);
    for (hook, refusal, sql) in [
        ("on_ddl", on_ddl, "CREATE TABLE u (id INTEGER PRIMARY KEY)"),
        ("before_commit", on_commit, "DELETE FROM t WHERE id = 1"),
    ] {
        budget.asked.store(0, Ordering::SeqCst);
        *budget.refuses.lock().unwrap() = Some((hook, refusal));
        let refused = support::refusal(&db, sql);
        *budget.refuses.lock().unwrap() = None;
        assert_eq!(
            format!("{refused:?}"),
            format!("{:?}", refusal()),
            "{hook}: the plug-in's refusal comes back as it gave it"
        );
        assert_eq!(
            budget.asked.load(Ordering::SeqCst),
            1,
            "{hook}: asked once, the statement is not run again"
        );
        assert_eq!(
            support::rows(&db, "SHOW EVENTS LIMIT 1000000"),
            saved,
            "{hook}: every saved event is kept"
        );
    }
    support::close(db);
}

#[test]
fn a_plugins_own_disk_refusal_is_returned_as_given_when_old_events_went_for_the_commit() {
    // At the disk limit the oldest saved events go to make room before the plug-in is asked. What
    // it then refuses is still its own answer (`DatabasePlugin`: a veto returns its original
    // error): what this store deleted or advises says nothing of the disk the plug-in means.
    let folder = support::folder("plugin-refusal-after-events-went");
    let budget = std::sync::Arc::new(OwnBudget::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(budget.clone());
    let db = support::open_with(&folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 0..800 {
        support::run(&db, &format!("UPDATE t SET tag = {n} WHERE id = 2"));
    }
    db.finish_background_work().unwrap();
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    let put = |id: i64| {
        let row = params! {"id" => id, "body" => support::letters(id, 3000)};
        db.execute("INSERT INTO fill VALUES ($id, $body)", &row)
    };
    let at_limit: Refusal = || second_store_at_its_limit(contextdb::DiskHelp::RaiseOrMaintain);
    let full_disk: Refusal = || Error::DiskFull {
        operation: "plug-in",
        current_bytes: 1,
        limit_bytes: None,
        free_bytes: 0,
        events: contextdb::EventsForRoom::Kept,
    };
    let mut id = 0;
    for refusal in [at_limit, full_disk] {
        // Rows take the free pages, until events go for one that the plug-in refuses.
        loop {
            id += 1;
            assert!(id < 1000, "in the end events go for a refused row");
            let before = support::saved_events(&db).len();
            *budget.refuses.lock().unwrap() = Some(("before_commit", refusal));
            let refused = put(id).unwrap_err();
            *budget.refuses.lock().unwrap() = None;
            assert_eq!(
                format!("{refused:?}"),
                format!("{:?}", refusal()),
                "row {id}: the plug-in's refusal comes back as it gave it"
            );
            if support::saved_events(&db).len() < before {
                break;
            }
            put(id).unwrap();
        }
    }
    support::close(db);
}

/// A store with a limit of 32 MiB and two texts of 8 MiB in a table that keeps no old rows.
fn store_with_two_large_rows(folder: &std::path::Path) -> contextdb::Database {
    let db = support::open(folder);
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT) HISTORY CURRENT ONLY SYNC OFF",
        "SET DISK_LIMIT '32M'",
    ]);
    let body = params! { "body" => support::letters(1, 8 << 20) };
    let insert = "INSERT INTO notes VALUES (1, $body), (2, $body)";
    db.execute(insert, &body).unwrap();
    db
}

#[test]
fn show_disk_limit_moves_the_pages_a_delete_emptied_from_used_to_available() {
    let db = store_with_two_large_rows(&support::folder("emptied-pages"));
    let shown = || {
        let row = support::shown(&db, "SHOW DISK_LIMIT").remove(0);
        ["used", "available"].map(|name| support::whole(&row, name))
    };
    let [used, available] = shown();
    support::run(&db, "DELETE FROM notes");
    db.finish_background_work().unwrap();
    let [used_now, available_now] = shown();
    let freed = used - used_now;
    assert_eq!(freed, available_now - available);
    assert!(freed > 12 << 20, "{freed} bytes were freed");
}

#[test]
fn show_disk_limit_says_the_same_to_a_session_of_the_writer() {
    let db = store_with_two_large_rows(&support::folder("limit-in-a-session"));
    support::run(&db, "DELETE FROM notes");
    db.finish_background_work().unwrap();
    let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
    let show = "SHOW DISK_LIMIT";
    assert_eq!(support::rows(&session, show), support::rows(&db, show));
}

#[test]
fn show_disk_limit_leaves_unknown_what_another_program_cannot_count() {
    let folder = support::folder("uncounted-pages");
    let db = support::open(&folder);
    support::run(&db, "SET DISK_LIMIT '32M'");
    let reader = support::open_reader(&folder, None);
    let on_disk = i64::try_from(support::data_file(&folder)).unwrap();
    assert_eq!(
        support::rows(&reader, "SHOW DISK_LIMIT"),
        [[
            Value::Int64(32 << 20),
            Value::Null,
            Value::Null,
            Value::Int64(on_disk)
        ]]
    );
}

#[test]
fn a_disk_limit_past_i64_max_reads_the_same_in_show_disk_limit_and_its_event() {
    // One number, read the same wherever it is shown: past i64::MAX both `SHOW DISK_LIMIT` and
    // the setting's saved event give its exact digits, never a clamped value.
    let db = support::open(&support::folder("disk-limit-past-i64"));
    let limit = (1_u64 << 63) + 5;
    db.set_disk_limit(limit).unwrap();
    let digits = limit.to_string();
    let shown = support::rows(&db, "SHOW DISK_LIMIT");
    assert_eq!(shown[0][0], Value::Text(digits.clone()), "SHOW DISK_LIMIT");
    let event = &support::shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 1")[0];
    assert_eq!(
        support::json(event, "body")["to"],
        contextdb::serde_json::Value::String(digits),
        "the setting's event gives the limit it saved as SHOW DISK_LIMIT does: {event:?}"
    );
    support::close(db);
}

#[test]
fn a_refused_vector_write_changes_no_row_watermark_or_search() {
    let (folder, db) = support::built("disk-limit-vectors", 2, "", 50);
    let size = support::data_file(&folder);
    db.set_disk_limit(size).unwrap();
    let search = "SELECT id FROM docs ORDER BY v <=> [0.5, 0.5] USE VECTOR EXACT LIMIT 5";
    let before = (support::watermark(&db), support::rows(&db, search));
    let saved = support::saved_range(&db);
    let sql = "UPDATE docs SET ctx = $big, v = [9.0, 9.0]";
    support::assert_disk_refusal(db.execute(sql, &params! {"big" => support::letters(3, 2 << 20)}));
    assert!(before == (support::watermark(&db), support::rows(&db, search)));
    // 2 MiB needs more pages than deleting every saved event frees, so none is deleted for it.
    assert_eq!(
        support::saved_range(&db),
        saved,
        "a write that can never fit retires no saved event"
    );
}

#[test]
fn an_index_build_under_the_disk_limit_is_refused_and_the_old_answers_serve_until_room_returns() {
    let folder = support::folder("disk-limit-build");
    let db = support::open(&folder);
    support::declare_docs(&db, 16, "INDEXING_THRESHOLD 1000");
    support::load_docs(&db, 1..=2000, "a", |n| support::gathered(n, 16));
    let query = support::gathered(60_000, 16);
    let sql = support::by_mode(None, "EXACT", 10);
    let wanted = support::stored(&db, support::DOCS).nearest(|_| true, &query, 10);
    let size = || support::data_file(&folder);
    let limit = size();
    db.set_disk_limit(limit).unwrap();
    for _ in 0..20 {
        let outcome = db.step_background_work();
        assert!(outcome.is_ok() || matches!(outcome, Err(Error::DiskLimitExceeded { .. })));
        assert!(
            size() <= limit,
            "a build commit grew the file past the limit"
        );
        support::assert_nearest(&db, &sql, &query, &wanted, "the old state serves");
    }
    db.set_disk_limit(DiskLimit::Unlimited).unwrap();
    support::maintenance(&db);
    support::assert_nearest(&db, &sql, &query, &wanted, "built once room returned");
}

#[test]
fn a_writer_at_the_disk_limit_waits_only_while_a_cycle_moves_space() {
    // In Engine mode a writer at the limit waits while maintenance gives
    // space back, and is refused once a cycle moved nothing, with the hint naming the cause.
    let folder = support::folder("engine-wait");
    // The clock stands still, so no tidy-up window ever ends: the worker's cycles move no page
    // into the free pages below, whenever they run.
    let still = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(1_000_000));
    let options = support::clock_options(std::sync::Arc::new(support::At(still)));
    let db = contextdb::Database::open_with_options(&folder, options).unwrap();
    // A transaction on the older commit keeps every page the delete frees, and the writer starts at
    // zero free pages, so admission itself waits.
    let held = support::pinned_at_the_limit(&db, &folder);
    // A row of one page: the writer needs only the room the transaction's end lets go.
    let body = params! { "body" => support::letters(1, 3000) };
    let insert = "INSERT INTO t VALUES (1, $body)";
    let error = db
        .execute(insert, &body)
        .expect_err("no space can be given back while held");
    let reader = "a reader on an older commit holds the freed space; end that reader or raise the \
                  disk limit";
    assert!(
        matches!(&error, Error::DiskLimitExceeded { operation: "write", help, .. } if help.to_string() == reader),
        "the writer is refused with the cause, not kept waiting: {error:?}"
    );
    // A host that runs maintenance itself is told the same cause.
    let caller = support::folder("caller-wait");
    let at_once = support::open(&caller);
    let _pinned = support::pinned_at_the_limit(&at_once, &caller);
    let refused = at_once.execute(insert, &body).map(|_| ());
    assert!(
        matches!(&refused, Err(Error::DiskLimitExceeded { help, .. }) if help.to_string() == reader),
        "{refused:?}"
    );
    drop(held);
    db.execute(insert, &body)
        .expect("the transaction ended, so the cycles free the space it held");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), 2);
    support::close(db);
}

/// The second process's side: each partition of `docs.v` as `SHOW VECTOR_PARTITIONS` gives it
/// in a read session, one line a partition.
fn shown_partitions(role: &support::Role) {
    let reader = support::open_reader(&role.folder, None);
    for partition in support::shown(&reader, "SHOW VECTOR_PARTITIONS FOR docs.v") {
        let words = ["partition_key", "maintenance_state", "maintenance_reason"];
        let [key, state, reason] = words.map(|name| support::word(&partition, name));
        let action = support::word(&partition, "recovery_action");
        support::say(format!("partition {key}|{state}|{reason}|{action}"));
    }
}

#[test]
fn a_partition_a_full_disk_stalled_is_told_apart_from_one_at_the_disk_limit() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    // No disk limit: a seal refused because the disk is full says so, and what frees it.
    let folder = support::folder("full-disk-not-limit");
    let armed = std::sync::Arc::new(AtomicBool::new(false));
    let (growing, file) = (armed.clone(), folder.join("data"));
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage(move |call| match call {
        support::Call::Resize(len)
            if growing.load(SeqCst) && len > std::fs::metadata(&file)?.len() =>
        {
            Err(std::io::ErrorKind::StorageFull.into())
        }
        _ => Ok(()),
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::declare_docs(&db, 64, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 100000");
    support::load_docs(&db, 1..=5000, "a", |n| support::vector(n, 64));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    armed.store(true, SeqCst);
    db.step_background_work()
        .expect("a seal refused for room is recorded, and the cycle goes on");
    armed.store(false, SeqCst);
    // Told the same once the open store's folder is moved, as its `refused_maintenance` file is read
    // through the folder the store holds open.
    let moved = support::folder("full-disk-not-limit-moved");
    for at in [&folder, &moved] {
        if at == &moved {
            std::fs::rename(&folder, &moved).unwrap();
        }
        let shown = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR docs.v");
        let words = ["maintenance_state", "maintenance_reason", "recovery_action"];
        let told: Vec<_> = shown
            .iter()
            .map(|row| words.map(|name| support::word(row, name)))
            .collect();
        assert_eq!(
            told,
            [["stalled", "disk_full", "free space on this disk"]],
            "{at:?}"
        );
    }
}

#[test]
fn a_second_process_names_the_partition_a_full_disk_stalled_and_what_frees_it() {
    if let Some(role) = support::role() {
        return shown_partitions(&role);
    }
    let test = "a_second_process_names_the_partition_a_full_disk_stalled_and_what_frees_it";
    // Two copies with the same rows, their partitions made in the opposite order: a seal
    // refused for room is tried again for the first partition alone, so each copy stalls a
    // different one, and the file of each shows the same pending vectors (the operator is
    // told the partition and its recovery without a write).
    for (first, second) in [("a", "b"), ("b", "a")] {
        let folder = support::folder(&format!("full-disk-names-{first}"));
        let db = support::open(&folder);
        // A column sealed before on the same partition is not the one named for docs' seal.
        let spare = "CREATE TABLE s (k INT PRIMARY KEY, ctx TEXT NOT NULL, v VECTOR(2) PARTITION_KEY (ctx))";
        support::run(&db, spare);
        support::run(&db, &format!("INSERT INTO s VALUES (1, '{first}', [1, 0])"));
        support::seal_all(&db);
        db.run_all(&[
            "CREATE TABLE other (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO other VALUES (1, 0)",
        ]);
        support::declare_docs(&db, 1024, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 100000");
        let ids = |ctx| if ctx == "a" { 1..=40 } else { 41..=80 };
        for ctx in [first, second] {
            support::load_docs(&db, ids(ctx), ctx, |n| support::vector(n, 1024));
        }
        support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        // At the file's length as the limit, rows of a few pages each fill the free pages until
        // one is refused: a few pages stay free, far fewer than one partition's seal writes.
        let limit = support::data_file(&folder);
        db.set_disk_limit(limit).unwrap();
        support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
        let refused = support::fill_until_refused(&db, "fill", 12_000, 1025);
        support::assert_disk_refusal(Err::<(), _>(refused));
        db.step_background_work()
            .expect("a seal refused for room is recorded, and the cycle goes on");
        let told = |when: &str| {
            // With saved events the fill ends with 2 free pages, not 0, which the forced cycle
            // moves and trims: the file stays inside its limit rather than at it.
            assert!(
                support::data_file(&folder) <= limit,
                "the data file stays inside its limit"
            );
            let lines = Child::start(test, "partitions", &folder).end();
            let line = |ctx: &str| {
                let key = format!("partition {{\"ctx\":\"{ctx}\"}}|");
                let line = lines.iter().find(|line| line.starts_with(&key));
                let line = line.unwrap_or_else(|| panic!("{ctx} is not shown {when}: {lines:?}"));
                line[key.len()..].to_owned()
            };
            assert_eq!(
                line(first),
                "stalled|disk_limit|raise the disk limit or free space",
                "{when}, the second process names the partition whose seal was refused for room"
            );
            assert!(
                !line(second).starts_with("stalled"),
                "{when}, the partition left pending is not named as stalled: {lines:?}"
            );
        };
        told("after the refusal");
        // A failed seal does not mean every smaller write fails, and an unrelated commit does
        // not clear what the second process is told.
        support::run(&db, "UPDATE other SET n = 1 WHERE id = 1");
        told("after an unrelated commit");
        // A PURGE of the stalled partition's rows leaves its key value nowhere in `refused_maintenance`.
        db.set_disk_limit(DiskLimit::Unlimited).unwrap();
        support::run(&db, &format!("PURGE FROM docs WHERE ctx = '{first}'"));
        support::close(db);
        let space = std::fs::read(folder.join("refused_maintenance")).unwrap();
        let key = [4, first.as_bytes()[0], 0, 0];
        assert!(
            !space.windows(4).any(|w| w == key),
            "refused_maintenance keeps the key"
        );
    }
}

/// The retry the folder's `refused_maintenance` file keeps: after its version byte, the release mark it was
/// decided under (two u64s), the next candidate's ordinal (a u32) and whether nothing smaller
/// is left to try (a byte); none while the file is missing.
fn retry(folder: &std::path::Path) -> Option<(Vec<u8>, u32, u8)> {
    let space = std::fs::read(folder.join("refused_maintenance")).ok()?;
    let k = u32::from_le_bytes(space.get(17..21)?.try_into().unwrap());
    Some((space.get(1..17)?.to_vec(), k, *space.get(21)?))
}

#[test]
fn opens_at_the_disk_limit_carry_the_retry_past_a_refused_step_to_a_move_that_commits() {
    // A tidy-up step refused for room at commit leaves the next poll to try the next page
    // alone, kept in the `refused_maintenance` file under the release mark, so a store opened for one cycle at
    // a time still gets past the refusal instead of trying the same step forever.
    let folder = support::folder("retry-across-opens");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    let body = |id: i64| support::letters(id + 1000, 2000);
    // Rows of half a page, packed, then held at the packed length while the lowest ten are
    // deleted: the room left below is a few pages, which a whole step moving into it fills,
    // leaving none for its own commit. 153 rows is measured: a whole step is refused, while a
    // few rows more or fewer lay the pages out otherwise.
    for id in 1..=153 {
        let row = params! { "id" => id, "body" => body(id) };
        db.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    support::run(&db, "VACUUM");
    support::close(db);
    let db = support::open(&folder);
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    support::run(&db, "DELETE FROM t WHERE id <= 10");
    support::close(db);
    // A clean close gives back the free pages at the end of the file, so the limit is the
    // length the close left, given at the first open: no open has a page to grow into.
    let limit = support::data_file(&folder);
    let stale = retry(&folder);
    // Each open runs one cycle: what its step did, and the retry and file length it left.
    let mut opens = Vec::new();
    for open in 0..4 {
        let mut options = DatabaseOpenOptions::default();
        options.disk_limit = (open == 0).then_some(DiskLimit::Bytes(limit));
        let db = support::open_with(&folder, options).unwrap();
        assert_eq!(db.disk_limit().unwrap(), DiskLimit::Bytes(limit));
        let report = db.step_background_work().unwrap();
        let did = (
            report.compaction_disk_refused == Some(true),
            report.compacted_pages,
        );
        let jobs = db.maintenance_jobs().unwrap();
        for job in jobs.iter().filter(|job| job.job == JobName::Compaction) {
            assert!(
                !matches!(&job.state, JobState::Waits(on) if on.contains(&WaitsFor::DiskLimit)),
                "it tries a smaller move by itself, and a higher limit is not what it needs: {:?}",
                job.state
            );
        }
        drop(jobs);
        support::close(db);
        // The file is written only once a step is refused: none means no retry is pending.
        opens.push((did, retry(&folder), support::data_file(&folder)));
    }
    // This layout is fixed by the rows above, and so is what each open does: the first moves
    // two pages into the room below and commits; the second's whole step is refused at commit;
    // the third tries the next page alone and is refused too; the fourth moves the page after
    // that alone, which commits.
    let [first, refused, refused_again, moved] = &opens[..] else {
        unreachable!()
    };
    assert_eq!(
        (first.0, &first.1),
        ((false, Some(2)), &None),
        "the first open moves two pages and leaves no retry: {opens:?}"
    );
    let Some((mark, ..)) = &refused.1 else {
        panic!("a refused step leaves its retry in the file: {opens:?}")
    };
    // What the packing pass left was decided under an older mark, which the delete moved on,
    // so it is not believed: the refused open starts the retry from nothing.
    assert!(
        stale.as_ref().is_none_or(|(at, ..)| at != mark),
        "the delete moved the release mark"
    );
    assert_eq!(
        (refused.0, &refused.1),
        ((true, Some(0)), &Some((mark.clone(), 1, 0))),
        "the whole step is refused at commit, and the next page alone is tried next: {opens:?}"
    );
    assert_eq!(
        (refused_again.0, &refused_again.1),
        ((true, Some(0)), &Some((mark.clone(), 2, 0))),
        "that page alone is refused too, and the retry moves to the page after it: {opens:?}"
    );
    assert_eq!(
        (moved.0, moved.1.as_ref().map(|(_, k, rest)| (*k, *rest))),
        ((false, Some(1)), Some((0, 0))),
        "the page after it moves alone, which commits and spends the retry: {opens:?}"
    );
    assert!(
        opens.iter().all(|(.., len)| *len <= limit),
        "no open lengthens the file past its limit: {opens:?}"
    );
    let db = support::open(&folder);
    let bodies = support::rows(&db, "SELECT id, body FROM t ORDER BY id");
    let wanted = (11..=153).map(|id| vec![Value::Int64(id), Value::Text(body(id))]);
    assert!(
        bodies.into_iter().eq(wanted),
        "every row reads back as written after the moves"
    );
    support::close(db);
}

#[test]
fn under_a_disk_limit_above_the_file_the_store_fills_to_within_a_page_of_it() {
    // A write inside the limit is not refused, and the file grows up to the limit, not short of
    // it: with room left, rows go in until the file ends within one 4096-byte page (the smallest
    // growth the store makes) of the limit, and only the write that does not fit is refused.
    let folder = support::folder("fills-to-the-limit");
    let refusing = std::sync::Arc::new(AtomicBool::new(false));
    let mut options = DatabaseOpenOptions::default();
    let switch = refusing.clone();
    options.plugin = Some(support::refusing_plugin(move || {
        switch.load(Ordering::SeqCst).then_some("refused")
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    let limit = support::data_file(&folder) + (1 << 20) + 1234;
    db.set_disk_limit(limit).unwrap();
    let put = |id: i64| {
        let row = params! { "id" => id, "body" => support::letters(id, 3000) };
        db.execute("INSERT INTO t VALUES ($id, $body)", &row)
    };
    let (mut kept, mut length) = (0, support::data_file(&folder));
    let refused = loop {
        assert!(kept < 4096, "a 1 MiB room holds far fewer rows of a page");
        match put(kept) {
            Ok(_) => (kept, length) = (kept + 1, support::data_file(&folder)),
            Err(error) => break error,
        }
    };
    assert!(
        matches!(refused, Error::DiskLimitExceeded { .. }),
        "the write that does not fit is refused for the disk limit: {refused:?}"
    );
    assert!(
        length <= limit && limit - length < 4096,
        "the accepted writes grew the file to within a page of the limit: {length} of {limit}"
    );
    let rows = support::int(&db, "SELECT COUNT(*) FROM t");
    assert_eq!(
        (support::data_file(&folder), rows),
        (length, kept),
        "the refused write kept no row and no byte of the file"
    );
    // At a limit of the file's own length, with a transaction keeping every page freed after it
    // began and the rest filled, no commit fits: not even the one that saves a setting.
    let full_bytes = support::data_file(&folder);
    db.set_disk_limit(full_bytes).unwrap();
    let pinned = db.transaction().unwrap();
    let tiny = |id: i64| db.execute("INSERT INTO t VALUES ($id, 'x')", &params! { "id" => id });
    while put(kept).is_ok() || tiny(kept).is_ok() {
        kept += 1;
    }
    let full = DiskLimit::Bytes(full_bytes);
    // A raise a plug-in refuses leaves the old limit in force: the write is still refused.
    refusing.store(true, Ordering::SeqCst);
    assert!(db.set_disk_limit(DiskLimit::Unlimited).is_err());
    refusing.store(false, Ordering::SeqCst);
    assert_eq!(db.disk_limit().unwrap(), full);
    let still = put(kept).unwrap_err();
    assert!(
        matches!(still, Error::DiskLimitExceeded { .. }),
        "{still:?}"
    );
    // A finite raise too small for one new page reports the proposed limit and keeps the old one.
    let small = db
        .set_disk_limit(DiskLimit::Bytes(full_bytes + 1))
        .unwrap_err();
    assert!(
        matches!(small, Error::DiskLimitExceeded { limit_bytes, .. } if limit_bytes == full_bytes + 1),
        "{small:?}"
    );
    assert_eq!(db.disk_limit().unwrap(), full);
    // The full store takes a higher limit, then none, with nothing deleted; the write then fits.
    db.set_disk_limit(limit + (1 << 20)).unwrap();
    support::run(&db, "SET DISK_LIMIT UNLIMITED");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), kept);
    drop(pinned);
    put(kept).unwrap();
    support::close(db);
}

#[test]
fn set_disk_limit_charges_its_returned_row_until_dropped() {
    let folder = support::folder("disk-limit-reply-lease");
    let db = support::open(&folder);
    let used = || match &support::rows(&db, "SHOW MEMORY_LIMIT")[0][1] {
        Value::Int64(n) => *n as u64,
        other => panic!("expected integer used bytes, got {other:?}"),
    };
    let baseline = used();
    let reply = db.execute("SET DISK_LIMIT '64M'", &params! {}).unwrap();
    assert_eq!(reply.rows().len(), 1);
    let while_held = used();
    assert!(
        while_held > baseline,
        "returned SET DISK_LIMIT row must hold a non-zero memory lease: baseline={baseline}, while_held={while_held}"
    );
    drop(reply);
    let after_drop = used();
    assert!(
        after_drop < while_held,
        "dropping SET DISK_LIMIT reply must release its lease: while_held={while_held}, after_drop={after_drop}"
    );
    // API setter still works without constructing a reply row.
    db.set_disk_limit(DiskLimit::Unlimited).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::Unlimited);
    support::close(db);
}
