//! The memory and disk limits for the subject of `behaviour/events/retention.rs`.

use crate::support;
use crate::support::event_retention::*;
use contextdb::{Database, Error, params};
use std::path::{Path, PathBuf};
use support::{run, saved_events};

#[test]
fn memory_pressure_defers_a_denial_and_other_callers_still_flush() {
    let db = support::open(&support::folder("denial-memory-pressure"));
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, cx UUID CONTEXT_ID)",
    );
    let scoped = support::in_contexts(&db, &[1]);
    // The principal is charged to the queue once, but saving its summary needs space for
    // the name again. Leave enough memory for a small caller to commit.
    let named = support::named(&scoped, support::agent(&"x".repeat(512 << 10)));
    let cx = support::context(2);
    let denied = format!("INSERT INTO t VALUES (1, '{cx}')");
    for caller in [&named, &named, &scoped] {
        assert!(matches!(
            support::refusal(caller, &denied),
            Error::ContextScopeViolation { .. }
        ));
    }
    drop((named, scoped));
    let room = support::used(&db) + support::limit_work_bytes() + (128 << 10);
    db.set_memory_limit(room as u64).unwrap();
    let report = db.finish_background_work().expect("defer the large caller");
    assert_eq!(report.work_remaining, Some(false));
    assert_eq!(report.deferred_deliveries, Some(0));
    let saved = support::shown(&db, DENIED_EVENTS);
    assert_eq!(saved.len(), 1);
    assert_eq!(support::word(&saved[0], "principal"), "host");
    assert_eq!(support::json(&saved[0], "body")["count"], 1);

    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
    db.finish_background_work().unwrap();
    let saved = support::shown(&db, DENIED_EVENTS);
    assert_eq!(saved.len(), 2);
    assert_eq!(support::word(&saved[0], "principal").len(), (512 << 10) + 6);
    assert_eq!(support::json(&saved[0], "body")["count"], 2);
    verify_and_close(db);
}

/// A store whose disk limit is its data file's length and whose free pages rows of one page
/// filled until one was refused, so every write must fit in the pages the writes before it
/// freed.
fn full(name: &str) -> (PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::filled(
        &folder,
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO t VALUES (1, 0)",
        ],
    );
    (folder, db)
}

/// A transaction drops an event type, another write then routes it, and the store is then
/// filled until a write is refused at its disk limit. The transaction's commit is refused for
/// the route it would leave dangling and deletes no saved event: every saved event stays, and
/// the route stays on its event type and sink. (Its own snapshot holds the pages a deletion
/// would free, so no write deletes for room while it is open; the case where its writing turn
/// would delete is the log past its cap, in `at_the_cap`.)
#[test]
fn a_transaction_whose_drop_another_write_overtook_is_refused_at_its_disk_limit_and_deletes_nothing()
 {
    let folder = support::folder("full-disk-refused-drop-deletes-nothing");
    let db = support::open(&folder);
    support::declare_out(&db);
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::overtaken_drop(&db, || support::fill_to_limit(&db, &folder));
    support::close(db);
}

#[test]
fn a_write_refused_for_room_leaves_the_oldest_events_it_gave_way_given_way() {
    let (folder, db) = full("events-give-way-for-a-refused-write");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    support::close(db);
    // A statement of rows that cannot fit however many events are deleted runs again after each
    // batch until none is left: every saved event deleted, and the oldest-event mark past them.
    let db = support::open(&folder);
    let rows = (10_000..10_200).map(|id| format!("({id}, '{}')", support::letters(id, 3000)));
    let sql = format!(
        "INSERT INTO fill VALUES {}",
        rows.collect::<Vec<_>>().join(", ")
    );
    support::assert_log_exhausted(&db, support::refusal(&db, &sql));
    support::close(db);
    let (past, bytes) = support::raw::saved_event_numbers(&folder);
    assert_eq!(bytes, 0, "nothing counted");
    // And raising the limit of the full store is taken, and the store grows past it; its events
    // are saved on after the newest.
    let db = support::open(&folder);
    let limit = support::data_file(&folder);
    db.set_disk_limit(limit + (1 << 20)).unwrap();
    let body = params! { "body" => support::letters(1, 300_000) };
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT)");
    db.execute("INSERT INTO big VALUES (1, $body)", &body)
        .unwrap();
    assert!(support::data_file(&folder) > limit);
    support::close(db);
    let (again, _) = support::raw::saved_event_numbers(&folder);
    assert!(
        again > past,
        "the next event is saved after those retired: {again:?} {past:?}"
    );
}

/// A copy of `base` named `name`, open with its disk limit at the length of its file.
fn open_limited_copy(base: &Path, name: &str) -> Database {
    let folder = support::folder(name);
    std::fs::copy(base.join("data"), folder.join("data")).unwrap();
    let db = support::open(&folder);
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    db
}

/// The row of `fill` numbered `id`, about a page of text.
fn fill_row(id: i64) -> std::collections::HashMap<String, contextdb::Value> {
    params! { "id" => id, "body" => support::letters(id, 3000) }
}

/// Has a transaction of 100 page-sized rows refused at the disk limit.
fn assert_large_transaction_refused(db: &Database) {
    let tx = db.transaction().unwrap();
    for id in -100..0 {
        tx.execute("INSERT INTO fill VALUES ($id, $body)", &fill_row(id))
            .unwrap();
    }
    let refused = tx.commit();
    support::assert_disk_refusal(refused);
}

/// How many saved events are left after 75 writes of four page-sized rows to `db` at its disk
/// limit.
fn kept_after_small_writes(db: Database) -> usize {
    // A write that a page split takes past the room kept is refused once while old events are
    // deleted to make that room, then run again, as its refusal says.
    let write = |n: i64| {
        let tx = db.transaction().unwrap();
        for id in 4 * n..4 * n + 4 {
            tx.execute("INSERT INTO fill VALUES ($id, $body)", &fill_row(id))
                .unwrap();
        }
        tx.commit()
    };
    for n in 0..75 {
        match write(n) {
            Ok(_) => {}
            Err(Error::DiskLimitExceeded { .. }) => {
                write(n).unwrap();
            }
            Err(other) => panic!("write {n}: {other:?}"),
        }
    }
    let kept = saved_events(&db).len();
    verify_and_close(db);
    kept
}

#[test]
fn a_refused_writes_owed_room_is_spent_once_made_and_later_writes_give_way_as_any_would() {
    // After a write is refused at the disk limit, the oldest saved events are deleted until the
    // 100 pages it missed are free. Once they are, later writes delete events only for the few
    // pages each needs. The later writes here take 300 pages, three times those, so by the end a
    // store that had the refusal has used up the room made for it and keeps within 8 events (some
    // 32 pages) of one that did not; still reserving the refused write's 100 pages would delete
    // some 24 more events, two to eight pages.
    let base = support::folder("owed-room-base");
    let db = support::open(&base);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "CREATE INDEX tn ON t (n)");
    // 70 schema changes of a 30,000-letter statement each, saved while the disk had room: each
    // takes eight pages for its two events, its own and its commit's. A clean close gives back the free pages at the end of the file, and each copy's
    // limit is the length it left.
    for i in 0..70 {
        let word = ["DROP INDEX tn", "CREATE INDEX tn ON t (n)"][i % 2];
        let sql = format!("{word} /* {} */", support::letters(i as i64, 30_000));
        support::run(&db, &sql);
    }
    support::close(db);
    let plain = kept_after_small_writes(open_limited_copy(&base, "owed-room-plain"));
    let refused = open_limited_copy(&base, "owed-room-refused");
    assert_large_transaction_refused(&refused);
    let after = kept_after_small_writes(refused);
    assert!(
        after + 8 >= plain,
        "the refused write's room, once made, is owed no more: {after} events are kept after it \
         and {plain} without it"
    );
}

#[test]
fn a_disk_limit_raise_retires_no_saved_event_and_a_lowering_at_a_full_limit_gives_way() {
    for sql_setting in [false, true] {
        setting_at_spent_limit(sql_setting);
    }
}

fn setting_at_spent_limit(sql_setting: bool) {
    // A raise never retires saved events to make its own room: its commit runs under the higher
    // limit, and one that does not fit even so is refused with the events kept. Raises
    // of a byte at a full limit each save events into the pages left, until one finds none; SQL
    // takes whole KiB, still less than a page past the file.
    let (folder, db) = full("events-raise-refused");
    for n in 1..=40 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    let first = support::saved_range(&db).oldest;
    let mut limit = support::data_file(&folder);
    let refused = (0..2000).find_map(|n| {
        let raised = db.set_disk_limit(limit + 1).err();
        let oldest = support::saved_range(&db).oldest;
        assert_eq!(oldest, first, "raise {n} retired no saved event");
        limit += u64::from(raised.is_none());
        raised.map(|error| (n, error))
    });
    let Some((_, Error::DiskLimitExceeded { help, .. })) = refused else {
        panic!("a byte more gives no page, so the pages run out for a raise: {refused:?}")
    };
    assert_eq!(help, contextdb::DiskHelp::RaiseFurther);
    let sql = format!("SET DISK_LIMIT {}K", limit.div_ceil(1024) + 1);
    // A raise by SQL after the refused raise is refused too.
    support::assert_disk_refusal(db.execute(&sql, &params! {}));
    assert_eq!(
        support::saved_range(&db).oldest,
        first,
        "a refused raise kept every saved event"
    );
    assert_eq!(db.disk_limit().unwrap(), contextdb::DiskLimit::Bytes(limit));
    // A lowering is no raise: refused for room, it deletes the oldest saved events, as any other
    // write does.
    if sql_setting {
        support::run(&db, "SET EVENT_INLINE_LIMIT 8K");
    } else {
        db.set_disk_limit(limit - 1).unwrap();
        assert_eq!(
            db.disk_limit().unwrap(),
            contextdb::DiskLimit::Bytes(limit - 1)
        );
    }
    let oldest = support::saved_range(&db).oldest;
    assert!(
        oldest > first,
        "the setting deleted the oldest: {first:?} {oldest:?}"
    );
    verify_and_close(db);
}

/// Stores whose saved events reach the default 64 MiB retention limit. These run in the
/// release profile: each writes over 64 MiB of events.
mod at_the_cap {
    use super::{support, verify_and_close};
    use contextdb::{Database, DatabaseOpenOptions, DiskLimit};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    const CAP: u64 = 64 << 20;
    /// The `i`th of a run of schema changes of `h`, which alternately drop and create its index,
    /// carrying a comment of `padding` letters, which saving barely shrinks.
    fn schema_statement(i: i64, padding: usize) -> String {
        let word = if i % 2 == 0 {
            "DROP INDEX hn"
        } else {
            "CREATE INDEX hn ON h (n)"
        };
        format!("{word} /* {} */", support::letters(i, padding))
    }
    /// Schema changes of `h` that make one saved event each, of an 8 KiB statement.
    fn schema_changes(on: &impl support::Run, from: i64, count: i64) {
        for i in from..from + count {
            support::run(on, &schema_statement(i, 8192));
        }
    }
    /// Drops `h`'s index with a statement whose own saved event is past the cap: a comment of
    /// 66 MiB.
    fn drop_index_with_oversized_event(db: &Database) {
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
    fn exceed_cap(db: &Database) {
        let tx = db.transaction().unwrap();
        for i in 0..2200 {
            support::run(&tx, &schema_statement(i, 32 << 10));
        }
        tx.commit().unwrap();
    }
    /// A store whose saved events are 2,200 records of 32 KiB, about 70 MiB, saved by one
    /// transaction whose own events its commit keeps: some 190 records, more than a batch of 64
    /// (RETIRE_BATCH_KEYS), past the cap. Its disk limit is `limit`; answers where each of its
    /// events sits.
    fn backlog(name: &str, limit: DiskLimit) -> (PathBuf, Vec<contextdb::EventId>) {
        let (folder, db) = begun(name);
        db.set_disk_limit(limit).unwrap();
        exceed_cap(&db);
        support::close(db);
        let saved = support::raw::saved_event_ids(&folder);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes > CAP + 128 * (32 << 10),
            "more than two batches of records past the cap: {bytes}"
        );
        (folder, saved)
    }

    #[test]
    fn a_transaction_whose_drop_another_write_overtook_is_refused_before_any_event_is_deleted() {
        // A transaction drops an event type; another write then routes it. The log is then
        // past the cap, so the transaction's writing turn would delete the oldest events before
        // its commit. The drop is refused first, and every saved event stays.
        let (folder, db) = begun("cap-refused-drop-deletes-nothing");
        support::declare_out(&db);
        support::overtaken_drop(&db, || exceed_cap(&db));
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the log is still past the cap: {bytes}");
    }

    #[test]
    fn at_the_smallest_memory_a_disk_limit_change_ends_a_store_past_the_cap_inside_it() {
        // Once a new DISK_LIMIT is answered, the background work deletes the oldest saved events,
        // in as many batches as it takes, until the events kept fit under the 64 MiB cap. This
        // holds even at the smallest memory a writer is promised.
        let (folder, _) = backlog("cap-smallest-memory-limit", DiskLimit::Bytes(1 << 30));
        let db = super::smallest_writer(&folder);
        db.set_disk_limit(DiskLimit::Bytes(2 << 30)).unwrap();
        db.finish_background_work().unwrap();
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the raise's commit and the deleting after it end the store inside its cap: {bytes}"
        );
        verify_and_close(support::open(&folder));
    }

    #[test]
    fn a_transaction_at_the_cap_on_an_unlimited_disk_gives_many_batches_way_in_its_own_commit() {
        // Saved events are bounded however large one transaction is: the oldest are deleted inside
        // its commit, as many batches of 64 (RETIRE_BATCH_KEYS) as its own events need, and none
        // of its own.
        let (folder, db) = begun("cap-one-transaction");
        for from in (0..8400).step_by(525) {
            let tx = db.transaction().unwrap();
            schema_changes(&tx, from, 525);
            tx.commit().unwrap();
        }
        let before = support::saved_events(&db);
        let tx = db.transaction().unwrap();
        schema_changes(&tx, 8400, 400);
        tx.commit().unwrap();
        let after = support::saved_events(&db);
        let last = before[before.len() - 1];
        let own = after.iter().filter(|at| **at > last).count();
        assert_eq!(
            own, 401,
            "every schema change saved an event, and the commit its summary"
        );
        let gone = before.iter().filter(|at| **at < after[0]).count();
        assert!(
            gone > 64 && gone < before.len(),
            "more than a batch of the oldest was deleted in the one commit, and none of its own: \
             {gone} of {}",
            before.len()
        );
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes <= CAP,
            "the saved events stay inside their cap: {bytes}"
        );
        assert!(
            bytes > CAP - (1 << 20),
            "and delete only what the cap asks: {bytes}"
        );
    }

    #[test]
    fn an_event_past_the_cap_is_kept_by_its_commit_and_gives_way_after_the_next() {
        // An event past the cap is kept through the commit that saved it, which deletes at
        // least as many older events as it saved. After the next commit the background work
        // brings the log back under the cap, and the event past it goes too.
        let (folder, db) = begun("cap-oversized-then-small");
        schema_changes(&db, 0, 200);
        let before = support::saved_events(&db);
        drop_index_with_oversized_event(&db);
        // The oversized commit's events: the schema event past the cap, then its summary.
        let kept = support::saved_events(&db);
        let [.., newest_before, oversized, _] = kept.as_slice() else {
            panic!("the oversized commit's events are kept: {kept:?}")
        };
        assert_eq!(
            before.last(),
            Some(newest_before),
            "the oversized commit saved two events, and both are kept"
        );
        let gone = before.iter().filter(|at| **at < kept[0]).count();
        assert!(gone >= 2, "as many older events are deleted: {gone}");
        support::close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(bytes > CAP, "the oversized event is kept whole: {bytes}");
        let db = support::open(&folder);
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        db.finish_background_work().unwrap();
        let after = support::saved_range(&db).oldest;
        assert!(
            after > *oversized,
            "the oversized event was deleted: {after:?}"
        );
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            bytes < 1 << 20,
            "only the small commit's events are left: {bytes}"
        );
    }

    #[test]
    fn at_the_smallest_memory_a_setting_commits_after_an_event_past_the_cap() {
        // The smallest memory a writer is promised is what its open holds and the room to
        // commit one setting, however large the events it deletes.
        let (folder, db) = begun("cap-smallest-memory");
        drop_index_with_oversized_event(&db);
        // The oversized event comes before its commit's summary.
        let saved = support::saved_events(&db);
        let own = saved[saved.len() - 2];
        support::close(db);
        let db = super::smallest_writer(&folder);
        support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
        verify_and_close(db);
        let (oldest, bytes) = support::raw::saved_event_numbers(&folder);
        assert!(
            oldest > own,
            "the setting deleted the oversized event, {own:?}: the oldest is {oldest:?}"
        );
        assert!(
            bytes < 1 << 20,
            "the setting deleted the oversized event: {bytes}"
        );
    }

    fn recovered_limit_and_log_bytes(folder: &Path) -> (DiskLimit, u64) {
        let db = support::open(folder);
        let limit = db.disk_limit().unwrap();
        verify_and_close(db);
        (limit, support::raw::saved_event_numbers(folder).1)
    }

    fn assert_next_open_drains_log(folder: &Path, after: &str) {
        let db = support::open(folder);
        db.finish_background_work().unwrap();
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        verify_and_close(db);
        let (_, bytes) = support::raw::saved_event_numbers(folder);
        assert!(bytes <= CAP, "{after}: next open left {bytes} event bytes");
    }

    #[test]
    fn a_kill_in_a_disk_limit_change_past_the_cap_leaves_the_counts_whole_and_the_next_open_ends_it()
     {
        // A new disk limit, higher or lower, for a store whose events are past their cap by more
        // than a batch: after the answer the background work deletes the old events in batches,
        // each in a commit of its own. A kill at
        // any storage call leaves the old limit with every event, or the new limit with only
        // whole batches deleted; the counts match the events either way, and the work of the
        // next open brings the log inside its cap.
        let test = "at_the_cap::a_kill_in_a_disk_limit_change_past_the_cap_leaves_the_counts_whole_and_the_next_open_ends_it";
        if let Some(role) = support::role() {
            let (storage, calls) =
                support::faulting_before_call(role.number("stop_at"), true, false);
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(storage);
            let db = opened(&role.folder, options);
            support::say(format!("changing {}", calls.load(Ordering::SeqCst)));
            db.set_disk_limit(DiskLimit::Bytes(role.number("limit")))
                .unwrap();
            support::say("changed 1");
            db.finish_background_work().unwrap();
            support::close(db);
            support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
            return;
        }
        let old = DiskLimit::Bytes(1 << 30);
        let (source, own) = backlog("cap-limit-source", old);
        for limit in [2 << 30, 512 << 20] {
            let (new, role) = (DiskLimit::Bytes(limit), format!("changer limit={limit}"));
            let counted = support::folder("cap-limit-count");
            std::fs::copy(source.join("data"), counted.join("data")).unwrap();
            let (begins, calls, _) = support::learned(test, &role, &counted, Some("changing"));
            // Whether a kill left the new limit saved and the events still past the cap: the
            // deleting after the setting's commit is the part a kill can cut short.
            let mut seen = [false; 3];
            support::for_each_stop(
                test,
                &role,
                begins + 1..=calls,
                source.clone(),
                |k, folder, before| {
                    let at = format!("limit {limit}, killed at storage call {k}");
                    let answered = support::last_number(before, "changed").is_some();
                    let (now, bytes) = recovered_limit_and_log_bytes(folder);
                    let kept = support::raw::saved_event_ids(folder);
                    if now == old {
                        assert!(!answered, "{at}: the change was answered");
                        assert_eq!(kept, own, "{at}: the old limit keeps every event");
                    } else {
                        assert_eq!(now, new, "{at}");
                        let newest = own[own.len() - 1];
                        let saved = kept.iter().filter(|at| **at > newest).count();
                        assert_eq!(saved, 2, "{at}: the change saved its commit's two events");
                        let gone = own.iter().filter(|at| **at < kept[0]).count();
                        assert!(
                            bytes <= CAP || gone % 64 == 0,
                            "{at}: whole batches were deleted, {gone} events"
                        );
                    }
                    seen[usize::from(now == new) + usize::from(now == new && bytes > CAP)] = true;
                    assert_next_open_drains_log(folder, &at);
                },
            );
            assert_eq!(
                seen,
                [true, true, true],
                "limit {limit}: kills land before the change commits, after it with events past \
                 the cap, and after they were deleted"
            );
        }
    }

    #[test]
    fn a_drain_that_fails_after_a_setting_is_told_and_the_next_open_finishes_it() {
        // A setting is answered before the background work deletes old events down to the cap.
        // If a write of that deleting fails, the storage error is told, the setting stays saved,
        // and the work of the next open finishes deleting.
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
        db.finish_background_work().unwrap();
        armed.store(true, SeqCst);
        support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 778");
        armed.store(false, SeqCst);
        let one_commit = (seen[0].load(SeqCst), seen[1].load(SeqCst));
        support::close(db);
        assert!(one_commit.0 > 0, "a commit syncs the data file");

        // The storage error stops the open, so the call that waited for the work tells it.
        let assert_deleting_failed = |db: &Database| {
            let told = db.finish_background_work().map(drop);
            assert!(
                matches!(&told, Err(contextdb::Error::StoreIo { .. })),
                "a storage error in the deleting is told: {told:?}"
            );
        };

        // The raise's commit is one such commit; the write after it is the deleting's first.
        let (options, armed, _, failed) = watched(one_commit);
        let db = opened(&folder, options);
        armed.store(true, SeqCst);
        db.set_disk_limit(raised)
            .expect("the raise is saved, whatever the deleting after it meets");
        assert!(!failed.load(SeqCst), "the raise's own writes went through");
        assert_deleting_failed(&db);
        armed.store(false, SeqCst);
        assert!(
            failed.load(SeqCst),
            "a write after the raise's commit was failed"
        );
        drop(db);
        let (limit, bytes) = recovered_limit_and_log_bytes(&folder);
        assert_eq!(limit, raised, "the raise is saved");
        assert!(bytes > CAP, "the deleting was cut short: {bytes}");
        assert_next_open_drains_log(&folder, "after the failure");

        let (options, armed, _, failed) = watched(one_commit);
        let db = opened(&copy, options);
        armed.store(true, SeqCst);
        support::run(&db, "SET EVENT_RETENTION_SIZE 32M");
        assert_deleting_failed(&db);
        armed.store(false, SeqCst);
        assert!(failed.load(SeqCst), "the deletion after the setting failed");
        drop(db);
        verify_and_close(support::open(&copy));
        assert!(support::raw::saved_event_numbers(&copy).1 > 32 << 20);
        let db = support::open(&copy);
        let setting = support::shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 1");
        assert_eq!(support::json(&setting[0], "body")["to"], 32 << 20);
        db.finish_background_work().unwrap();
        support::run(&db, "INSERT INTO h VALUES (1, 1)");
        verify_and_close(db);
        assert!(support::raw::saved_event_numbers(&copy).1 <= 32 << 20);
    }

    /// Tells which thread waits for the commit lock while a trigger's code holds it.
    struct Waiting(std::sync::Mutex<std::sync::mpsc::Sender<std::thread::ThreadId>>);
    impl contextdb::Clock for Waiting {
        fn now(&self) -> std::time::SystemTime {
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000)
        }
        fn monotonic(&self) -> std::time::Duration {
            let _ = self.0.lock().unwrap().send(std::thread::current().id());
            std::time::Duration::ZERO
        }
    }

    /// A write past the cap deletes a batch of older events with itself and the rest after it let
    /// the lock go, up to as many as it added. It never deletes its own events there, nor those
    /// of a commit that another thread made in between.
    #[test]
    fn a_write_that_deletes_old_events_after_its_commit_keeps_its_own_and_those_of_a_later_commit()
    {
        let (tell, waits) = std::sync::mpsc::channel();
        let mut options = support::clock_options(Arc::new(Waiting(tell.into())));
        let meet = Arc::new(std::sync::Barrier::new(2));
        let holds = meet.clone();
        options.trigger("hold", move |_, _| {
            _ = (holds.wait(), holds.wait());
            Ok(())
        });
        use support::Run;
        let db = opened(&support::folder("cap-commit-before-the-deleting"), options);
        db.run_all(&[
            "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER)",
            "CREATE INDEX hn ON h (n)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY)",
            "CREATE TABLE held (id INTEGER PRIMARY KEY)",
            "CREATE EVENT TYPE made WHEN INSERT ON t",
            "CREATE SINK out",
            "CREATE ROUTE r EVENT made TO out",
            "CREATE TRIGGER hold ON held WHEN INSERT",
        ]);
        let insert = |ids: std::ops::Range<i64>| {
            let rows: Vec<_> = ids.map(|id| format!("({id})")).collect();
            support::run(&db, &format!("INSERT INTO t VALUES {}", rows.join(", ")));
        };
        let made = || {
            support::rows(
                &db,
                "SHOW EVENTS WHERE type = 'row.insert' AND subject = 't' LIMIT 1000",
            )
            .len()
        };
        insert(0..300);
        // From here the log is past the cap. The oldest events go first, and this large one last.
        drop_index_with_oversized_event(&db);
        let letters = support::letters(-8, 66 << 20);
        let create = format!("CREATE INDEX hn ON h (n) /* {letters} */");
        std::thread::scope(|scope| {
            let wait_of = |thread| while waits.recv().unwrap() != thread {};
            scope.spawn(|| support::run(&db, "INSERT INTO held VALUES (1)"));
            meet.wait();
            let write = scope.spawn(|| insert(1000..1200));
            wait_of(write.thread().id());
            // The lock is given in the order asked for: this one stands before the deleting, for
            // which the write asks once it is saved.
            let other = scope.spawn(|| support::run(&db, &create));
            wait_of(other.thread().id());
            meet.wait();
        });
        assert_eq!(made(), 200, "all older events went, and none of the write");
        let own = support::rows(&db, "SHOW EVENTS WHERE type = 'schema.create' LIMIT 1000");
        assert_eq!(own.len(), 1, "the later commit keeps its event");
        drop(own);
        db.verify().unwrap();
    }
}
