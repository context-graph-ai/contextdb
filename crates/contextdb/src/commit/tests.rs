//! What no public call reaches. Between a commit or a refusal and its answer no code of the program
//! runs, so only from here can a write panic or stop there. Nor does a program choose when a delivery
//! comes to the line, or see who stands in it. All else is in `tests/*/group_commit.rs`.

use super::save::{self, StoreCommit, ToStore};
use super::transaction::begin_transaction;
use super::*;
use crate::vector::tests::fresh;
use crate::{Database, SinkPayload};
use std::sync::mpsc::{Sender, channel};

/// Commits, and then panics.
fn commit_and_panic(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    save::commit_to_store(guard, staged)?;
    panic!("right after the commit")
}

fn panic_before_the_commit(_: &Guard<'_>, _: &mut Staged) -> Result<StoreCommit> {
    panic!("before the commit")
}

/// Commits, and then the next write has to find more room than the disk limit gives.
fn commit_and_ask_for_room(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    let written = save::commit_to_store(guard, staged)?;
    guard.open.free_pages_target.store(1 << 20, Relaxed);
    Ok(written)
}

fn no_room() -> Error {
    Error::DiskLimitExceeded {
        operation: "commit",
        current_bytes: 0,
        limit_bytes: 0,
        help: crate::user_texts::DiskHelp::RaiseOrMaintain,
    }
}

/// Finds no room at first, with somebody behind it, and commits once nobody is.
fn commit_again_alone(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    let line = &guard.open.commit_lock.0;
    if locked(line).somebody_behind() {
        assert!(guard.try_join_group()?);
        locked(line).saves.pop_back();
        return Err(no_room());
    }
    let written = save::commit_to_store(guard, staged)?;
    assert!(!guard.open.store.has_unsaved_commits()?, "it left its wait");
    Ok(written)
}

/// The commit of one that has somebody behind it, and yet is in no group: it saves all.
fn commit_and_save_all(guard: &Guard<'_>, staged: &mut Staged) -> Result<StoreCommit> {
    assert!(locked(&guard.open.commit_lock.0).somebody_behind());
    let written = save::commit_to_store(guard, staged)?;
    assert!(!guard.open.store.has_unsaved_commits()?, "it joined");
    Ok(written)
}

/// The one that is refused below, and the test, meet here.
static REFUSED: std::sync::Barrier = std::sync::Barrier::new(2);

/// Is refused for a row of its own, and goes on once the test has broken the store.
fn refused_while_a_read_fails(_: &Guard<'_>, _: &mut Staged) -> Result<StoreCommit> {
    REFUSED.wait();
    REFUSED.wait();
    Err(taken_key())
}

/// What a data file refuses while the test sets it. A commit asks first how long the file is, and so
/// does a read of what is not in memory.
#[derive(Debug, Default)]
struct Refuses {
    len: AtomicBool,
    sync: AtomicBool,
}

#[derive(Debug)]
struct DataFile(std::fs::File, Arc<Refuses>);

impl crate::StorageBackend for DataFile {
    fn len(&self) -> std::io::Result<u64> {
        match self.1.len.load(Relaxed) {
            true => Err(std::io::ErrorKind::StorageFull.into()),
            false => Ok(self.0.metadata()?.len()),
        }
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.0, out, offset)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        match self.1.sync.load(Relaxed) {
            true => Err(std::io::Error::other("the disk is gone")),
            false => Ok(()),
        }
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.0, data, offset)
    }
    fn close(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Such a file under a store with no background work.
fn refusing() -> (Arc<Refuses>, DatabaseOpenOptions) {
    let (refuses, mut options) = (Arc::<Refuses>::default(), DatabaseOpenOptions::default());
    let told = refuses.clone();
    options.storage = Some(Arc::new(move |file| {
        Ok(Box::new(DataFile(file, told.clone())))
    }));
    options.hold_background_work();
    (refuses, options)
}

/// Inserts one row in a transaction that `to_store` commits.
fn insert(open: &OpenStore, (id, table): (i64, &str), to_store: ToStore) -> Result<()> {
    let reader = query::Reader::admin();
    let transaction = RefCell::new(begin_transaction(open, &reader, false)?);
    let sql = format!("INSERT INTO {table} VALUES ({id})");
    let by = (&reader, open.cancels_so_far());
    statement::execute_in_transaction(open, &transaction, &sql, &HashMap::new(), by)?;
    let work = open.acquire_commit_lock_for_staged(transaction.into_inner().staged)?;
    let saved = work.save_or_roll_back(Ok(()), CommitKind::User, to_store);
    let ((), saved) = saved.map_err(|refused| refused.error)?;
    saved.finish_commit()?;
    Ok(())
}

/// A store with no background work, which would stand in the line too.
fn store(name: &str) -> Database {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    store_with(name, options)
}

fn store_with(name: &str, options: DatabaseOpenOptions) -> Database {
    let db = Database::open_with_options(fresh(name), options).unwrap();
    for table in ["notes", "aside"] {
        let create = format!("CREATE TABLE {table} (id INT PRIMARY KEY)");
        db.execute(&create, &HashMap::new()).unwrap();
    }
    db
}

/// The rows 1, 2 and so on, saved in one line in this order, and what each inserting thread
/// answered: `None` for a panic.
fn insert_in_line(db: &Database, ways: &[ToStore]) -> Vec<Option<Result<()>>> {
    let ways: Vec<_> = ways.iter().map(|&way| ("notes", way)).collect();
    insert_in_line_and(&db.open_store(), &ways, |line| drop(line))
}

/// The same with the table of each row. `let_go` lets the line go once all stand in it.
fn insert_in_line_and(
    open: &OpenStore,
    ways: &[(&str, ToStore)],
    let_go: impl FnOnce(Guard<'_>),
) -> Vec<Option<Result<()>>> {
    std::thread::scope(|scope| {
        let holds_line = open.acquire_commit_lock().unwrap();
        let mut asked = Vec::new();
        for (id, &(table, to_store)) in (1..).zip(ways) {
            asked.push(scope.spawn(move || insert(open, (id, table), to_store)));
            while locked(&open.commit_lock.0).saves.len() <= asked.len() {
                std::thread::yield_now();
            }
        }
        let_go(holds_line);
        asked.into_iter().map(|asked| asked.join().ok()).collect()
    })
}

fn rows(db: &Database) -> Vec<Vec<Value>> {
    let sql = "SELECT id FROM notes ORDER BY id";
    db.execute(sql, &HashMap::new()).unwrap().rows().to_vec()
}

fn numbers(ids: impl IntoIterator<Item = i64>) -> Vec<Vec<Value>> {
    ids.into_iter().map(|id| vec![Value::Int64(id)]).collect()
}

#[test]
fn a_panic_right_after_a_commit_loses_nobody_elses_row() {
    for (name, who) in [("panic-first", 0), ("panic-second", 1), ("panic-last", 2)] {
        let db = store(name);
        let mut ways: [ToStore; 3] = [save::commit_to_store; 3];
        ways[who] = commit_and_panic;
        for (at, answer) in insert_in_line(&db, &ways).into_iter().enumerate() {
            match answer {
                None => assert_eq!(at, who),
                Some(saved) => saved.unwrap(),
            }
        }
        assert_eq!(rows(&db), numbers(1..=3), "{name}");
    }
}

#[test]
fn a_panic_right_after_a_commit_stops_no_later_write() {
    let db = store("panic-later-write");
    let answers = insert_in_line(&db, &[commit_and_panic, save::commit_to_store]);
    assert!(answers[0].is_none());
    let later = "INSERT INTO notes VALUES (3)";
    db.execute(later, &HashMap::new()).unwrap();
    assert_eq!(rows(&db), numbers(1..=3));
}

/// The refusal may rest on the row before it, which nobody can save any more.
#[test]
fn a_refusal_is_not_told_once_a_read_broke_the_store() {
    let db = store("read-breaks");
    let rows: Vec<_> = (0..5000).map(|id| format!("({id})")).collect();
    let rows = format!("INSERT INTO cold VALUES {}", rows.join(", "));
    for sql in ["CREATE TABLE cold (id INT PRIMARY KEY)", &rows] {
        db.execute(sql, &HashMap::new()).unwrap();
    }
    let folder = db.open_store().path().to_path_buf();
    db.close().unwrap();
    let (refuses, options) = refusing();
    let db = Database::open_with_options(&folder, options).unwrap();
    let ways: [(_, ToStore); 2] = [
        ("notes", save::commit_to_store),
        ("notes", refused_while_a_read_fails),
    ];
    let open: &OpenStore = &db.open_store();
    let answers = insert_in_line_and(open, &ways, |line| {
        drop(line);
        REFUSED.wait();
        refuses.len.store(true, Relaxed);
        let read = db.execute("SELECT COUNT(*) FROM cold WHERE id >= 0", &HashMap::new());
        assert!(read.is_err() && open.store.valid().is_err(), "{read:?}");
        REFUSED.wait();
    });
    for answer in answers {
        let answer = answer.unwrap();
        assert!(
            matches!(
                answer,
                Err(Error::CommitNotFinished { .. } | Error::StoreIo { .. })
            ),
            "{answer:?}"
        );
    }
}

/// Work that says, when it is dropped, whether the lock was still held.
struct Watched<'a>(&'a OpenStore, &'a std::cell::Cell<Option<bool>>);

impl Drop for Watched<'_> {
    fn drop(&mut self) {
        let held = !locked(&self.0.commit_lock.0).saves.is_empty();
        self.1.set(Some(held));
    }
}

/// Who is refused may wait for the disk, and the next writer has the lock then. Whatever refuses the
/// work, its memory is given back before.
#[test]
fn refused_work_is_gone_before_its_lock() {
    let (refuses, options) = refusing();
    let db = store_with("work-goes-first", options);
    db.execute("SET DISK_LIMIT 64M", &HashMap::new()).unwrap();
    let open: &OpenStore = &db.open_store();
    let refused = |decided: &dyn Fn() -> Result<SaveWith>, prepared: &dyn Fn() -> Result<Room>| {
        let held = std::cell::Cell::new(None);
        let work = Watched(open, &held);
        let taken = open.acquire_commit_lock_with_room(work, &|_, _| decided(), &|_, _| prepared());
        assert!(taken.is_err());
        drop(taken);
        assert_eq!(held.get(), Some(true));
    };
    let shares = || Ok(SaveWith::ThoseBeforeAndBehind);
    let closed = || Error::StoreClosed {
        path: PathBuf::new(),
    };
    refused(&|| Err(closed()), &|| Ok(Room::Needed));
    refused(&shares, &|| Err(closed()));
    // The first write waits for the disk. The next finds too little room, and cannot save it.
    let ways: [(_, ToStore); 1] = [("notes", commit_and_ask_for_room)];
    insert_in_line_and(open, &ways, |line| {
        let stands_behind = locked(&open.commit_lock.0).join();
        drop(line);
        while locked(&open.commit_lock.0).saves.front() != Some(&stands_behind) {
            std::thread::yield_now();
        }
        refuses.len.store(true, Relaxed);
        locked(&open.commit_lock.0).saves.pop_front();
        refused(&shares, &|| Ok(Room::Needed));
        refuses.len.store(false, Relaxed);
    });
}

/// Until so many stand in the line.
fn stand_in_line(open: &OpenStore, all: usize) {
    while locked(&open.commit_lock.0).saves.len() < all {
        std::thread::yield_now();
    }
}

/// The row 1 waits for the disk, and the one that is to save it has the line. That one leaves it by
/// `leaves` once it is told to go on. Returned are the answer to the row's writer and what tells it.
fn waits_for_its_closer<'s>(
    scope: &'s std::thread::Scope<'s, '_>,
    open: &'s OpenStore,
    leaves: impl FnOnce(Guard<'_>) + Send + 's,
) -> (std::thread::ScopedJoinHandle<'s, Result<()>>, Sender<()>) {
    let first = comes(open);
    let waits = scope.spawn(|| insert(open, (1, "notes"), save::commit_to_store));
    stand_in_line(open, 2);
    let ((has_line, closer_has_line), (go, goes_on)) = (channel(), channel());
    scope.spawn(move || {
        let closer = comes(open);
        has_line.send(()).unwrap();
        goes_on.recv().unwrap();
        leaves(closer);
    });
    stand_in_line(open, 3);
    drop(first);
    closer_has_line.recv().unwrap();
    (waits, go)
}

fn comes(open: &OpenStore) -> Guard<'_> {
    Lock::acquire(open, crate::policy::Kind::Write).unwrap()
}

fn last_in_line(open: &OpenStore) -> Option<u64> {
    locked(&open.commit_lock.0).saves.back().copied()
}

/// The one that was to save the row 1 leaves the line by `leaves`. From then on somebody always has
/// the line and somebody stands in it, and none of them saves. The next one does `meanwhile` once the
/// row's writer stands in the line itself. The answer is that writer's.
fn waits_while_others_come(
    db: &Database,
    leaves: impl FnOnce(Guard<'_>) + Send,
    meanwhile: impl FnOnce(&Guard<'_>) + Send,
) -> Result<()> {
    let open: &OpenStore = &db.open_store();
    let (answer, stepped_in) = std::thread::scope(|scope| {
        let (waits, go) = waits_for_its_closer(scope, open, leaves);
        let next = scope.spawn(move || {
            let next = comes(open);
            // The writer of the row is back.
            stand_in_line(open, 2);
            let stepped_in = last_in_line(open);
            meanwhile(&next);
            scope.spawn(move || drop(comes(open)));
            while last_in_line(open) == stepped_in {
                std::thread::yield_now();
            }
            drop(next);
            stepped_in
        });
        stand_in_line(open, 2);
        go.send(()).unwrap();
        (waits.join().unwrap(), next.join().unwrap())
    });
    let line = locked(&open.commit_lock.0);
    assert_eq!(Some(line.stepped_in), stepped_in, "one tries for all");
    assert!(line.saves.is_empty());
    answer
}

fn taken_key() -> Error {
    Error::UniqueViolation {
        table: "notes".into(),
        column: "id".into(),
        key: "2".into(),
    }
}

/// Takes the lock as a delivery does.
fn delivery(open: &OpenStore) -> Guard<'_> {
    let priority = crate::policy::Priority::UserWork;
    open.acquire_commit_lock_for_delivery(priority).unwrap()
}

/// Until so many deliveries wait for the one that is in the line.
fn stand_aside(open: &OpenStore, all: usize) {
    while locked(&open.commit_lock.0).jobs.len() < all {
        std::thread::yield_now();
    }
}

/// It comes to the line when the one before it is done, behind the writes that stand there by then.
#[test]
fn a_delivery_that_waited_for_another_is_in_no_group_begun_before() {
    let db = store("delivery-aside");
    let open: &OpenStore = &db.open_store();
    std::thread::scope(|scope| {
        let holds_line = open.acquire_commit_lock().unwrap();
        let first = scope.spawn(|| insert(open, (1, "notes"), save::commit_to_store));
        stand_in_line(open, 2);
        let (has_line, delivers) = channel();
        let (go_on, goes_on) = channel::<()>();
        scope.spawn(move || {
            let guard = delivery(open);
            has_line.send(()).unwrap();
            goes_on.recv().unwrap();
            guard.wait_for_disk().unwrap();
        });
        stand_in_line(open, 3);
        scope.spawn(move || delivery(open).wait_for_disk().unwrap());
        stand_aside(open, 1);
        drop(holds_line);
        delivers.recv().unwrap();
        // The first row waits. This one comes after its group began.
        let second = scope.spawn(|| insert(open, (2, "notes"), commit_and_save_all));
        stand_in_line(open, 2);
        go_on.send(()).unwrap();
        for saved in [first, second] {
            saved.join().unwrap().unwrap();
        }
    });
    assert_eq!(rows(&db), numbers(1..=2));
}

/// Two rows wait, and there is no room to save them. Behind the one that tries for both stands a
/// delivery, which has the lock for as long as it likes.
#[test]
fn all_whose_group_is_refused_hear_of_it_at_once() {
    let (refuses, options) = refusing();
    let db = store_with("refused-at-once", options);
    let open: &OpenStore = &db.open_store();
    std::thread::scope(|scope| {
        let holds_line = open.acquire_commit_lock().unwrap();
        let mut asked = Vec::new();
        for id in 1..=2 {
            asked.push(scope.spawn(move || insert(open, (id, "notes"), save::commit_to_store)));
            stand_in_line(open, 1 + id as usize);
        }
        let mut deliveries = Vec::new();
        for waiting in 0..3 {
            let (has_line, delivers) = channel();
            let (go_on, goes_on) = channel::<()>();
            deliveries.push((delivers, go_on));
            scope.spawn(move || {
                let guard = delivery(open);
                has_line.send(()).unwrap();
                goes_on.recv().unwrap();
                drop(guard);
            });
            stand_in_line(open, 4);
            stand_aside(open, waiting);
        }
        drop(holds_line);
        for (at, (delivers, go_on)) in deliveries.iter().enumerate() {
            delivers.recv().unwrap();
            match at {
                0 => refuses.len.store(true, Relaxed),
                // One of the two stands in the line again, and the last delivery comes behind it.
                1 => stand_in_line(open, 2),
                // If they were not told, they would wait for this delivery.
                _ => {
                    while !asked.iter().all(|asked| asked.is_finished()) {
                        std::thread::yield_now();
                    }
                }
            }
            go_on.send(()).unwrap();
        }
        for answer in asked {
            let answer = answer.join().unwrap();
            assert!(
                matches!(answer, Err(Error::CommitNotFinished { .. })),
                "{answer:?}"
            );
        }
    });
}

/// It has the line after the writer of the row 1 tried and was refused, and by then there is room.
#[test]
fn a_delivery_is_not_told_the_refusal_of_another_before_it() {
    let (refuses, options) = refusing();
    let db = store_with("refusal-before", options);
    let open: &OpenStore = &db.open_store();
    std::thread::scope(|scope| {
        let refuse = |closer: Guard<'_>| {
            refuses.len.store(true, Relaxed);
            drop(closer);
        };
        let (waits, go) = waits_for_its_closer(scope, open, refuse);
        scope.spawn(|| {
            let guard = delivery(open);
            // The writer of the row is back, before the other delivery comes to the line.
            stand_in_line(open, 2);
            drop(guard);
        });
        stand_in_line(open, 2);
        let last = scope.spawn(|| {
            let guard = delivery(open);
            refuses.len.store(false, Relaxed);
            guard.wait_for_disk()
        });
        stand_aside(open, 1);
        go.send(()).unwrap();
        let answer = waits.join().unwrap();
        assert!(
            matches!(answer, Err(Error::CommitNotFinished { .. })),
            "{answer:?}"
        );
        last.join().unwrap().unwrap();
    });
    assert_eq!(rows(&db), numbers([1]));
}

/// What a failed disk refuses rests on no row. The next one has the line until the refusal is told,
/// and the row 1 waits for the disk all the while.
#[test]
fn who_is_refused_by_the_disk_hears_it_at_once() {
    let db = store("disk-failed");
    let open: &OpenStore = &db.open_store();
    std::thread::scope(|scope| {
        let (told, answer) = channel();
        let refused = move |closer: Guard<'_>| {
            let refusal = Error::StoreIo {
                operation: "commit",
                path: PathBuf::new(),
                reason: "the disk is gone".into(),
            };
            told.send(closer.refusal_once_saved(refusal)).unwrap();
        };
        let (waits, go) = waits_for_its_closer(scope, open, refused);
        let next = scope.spawn(move || {
            let next = comes(open);
            let answer = answer.recv().unwrap();
            assert!(next.open.store.has_unsaved_commits().unwrap());
            answer
        });
        stand_in_line(open, 2);
        go.send(()).unwrap();
        let answer = next.join().unwrap();
        assert!(matches!(answer, Error::StoreIo { .. }), "{answer:?}");
        waits.join().unwrap().unwrap();
    });
    assert_eq!(rows(&db), numbers([1]));
}

#[test]
fn a_row_on_a_failed_disk_is_answered_though_others_come_for_ever() {
    let (refuses, options) = refusing();
    let db = store_with("others-disk-gone", options);
    let refused = |closer: Guard<'_>| {
        refuses.sync.store(true, Relaxed);
        assert!(closer.save_group().is_err());
    };
    let answer = waits_while_others_come(&db, refused, |_| ());
    assert!(matches!(answer, Err(Error::StoreIo { .. })), "{answer:?}");
}

/// Its writer hears of it at once, and the line goes on without it.
#[test]
fn a_row_saved_by_another_is_told_while_its_writer_stands_in_the_line() {
    let db = store("saved-in-line");
    let open: &OpenStore = &db.open_store();
    let saves = |has_the_line: &Guard<'_>| {
        has_the_line.save_group().unwrap();
        while locked(&open.commit_lock.0).saves.len() > 1 {
            std::thread::yield_now();
        }
        assert!(matches!(
            db.clone().close(),
            Err(crate::CloseError::StillHeld(_))
        ));
    };
    waits_while_others_come(&db, |closer| drop(closer), saves).unwrap();
}

/// The closer of each group saves it, so nobody who waits comes to the line again, and no group costs
/// a wait more.
#[test]
fn no_writer_steps_in_where_every_group_is_saved() {
    let db = store("steady");
    std::thread::scope(|scope| {
        for agent in 0..8 {
            let db = &db;
            scope.spawn(move || {
                for id in 0..50 {
                    let id = agent * 100 + id;
                    let insert = format!("INSERT INTO notes VALUES ({id})");
                    db.execute(&insert, &HashMap::new()).unwrap();
                }
            });
        }
    });
    assert_eq!(rows(&db).len(), 400);
    assert_eq!(locked(&db.open_store().commit_lock.0).stepped_in, 0);
}

/// By the time the one who waits wakes, a try for its row was refused and a later one has saved it.
#[test]
fn a_row_saved_after_a_refusal_is_told_as_saved() {
    let db = store("saved-after-refusal");
    let open: &OpenStore = &db.open_store();
    std::thread::scope(|scope| {
        let holds_line = open.acquire_commit_lock().unwrap();
        let asked = scope.spawn(|| insert(open, (1, "notes"), save::commit_to_store));
        stand_in_line(open, 2);
        scope.spawn(|| {
            // It has the lock once the row before it waits for the disk.
            let _guard = Lock::acquire(open, crate::policy::Kind::Write).unwrap();
            let mut line = locked(&open.commit_lock.0);
            line.last_refused = u64::MAX;
            line.disk_waits_ended += 1;
            open.commit_lock.2.notify_all();
        });
        stand_in_line(open, 3);
        drop(holds_line);
        asked.join().unwrap().unwrap();
    });
}

/// Every row that goes into `notes` is an event for the sink `s`, whose code sends it here.
fn with_sink(db: &Database) -> (std::sync::mpsc::Receiver<Value>, crate::SinkConnection) {
    for sql in [
        // Only the commits wake the sink.
        "SET MAINTENANCE_POLL_INTERVAL 86400 SECONDS",
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK s",
        "CREATE ROUTE r EVENT added TO s",
    ] {
        db.execute(sql, &HashMap::new()).unwrap();
    }
    let (told, heard) = channel();
    let connected = db.connect_sink("s", None, move |_, event, response| {
        let SinkPayload::Row { values, .. } = event.payload else {
            panic!("a row")
        };
        told.send(values["id"].clone()).unwrap();
        response.success();
    });
    (heard, connected.unwrap())
}

/// The write behind it, which saves it, has nothing for the sink.
#[test]
fn the_sink_of_a_write_that_panicked_after_its_commit_hears_of_it() {
    let db = store_with("panic-sink", DatabaseOpenOptions::default());
    let (heard, _connected) = with_sink(&db);
    db.finish_background_work().unwrap();
    let ways: [(_, ToStore); 2] = [
        ("notes", commit_and_panic),
        ("aside", save::commit_to_store),
    ];
    let answers = insert_in_line_and(&db.open_store(), &ways, |line| drop(line));
    assert!(answers[0].is_none());
    assert_eq!(heard.recv().unwrap(), Value::Int64(1));
}

/// The commit of the first waits for the disk with nobody left to save it, and nobody was told that
/// it is saved.
#[test]
fn after_two_panics_the_next_write_saves_what_was_committed() {
    let db = store_with("panic-both", DatabaseOpenOptions::default());
    let (heard, _connected) = with_sink(&db);
    db.finish_background_work().unwrap();
    let answers = insert_in_line(&db, &[commit_and_panic, panic_before_the_commit]);
    assert!(answers.iter().all(Option::is_none));
    assert_eq!(rows(&db), numbers([]));
    let next = "INSERT INTO aside VALUES (3)";
    db.execute(next, &HashMap::new()).unwrap();
    assert_eq!(heard.recv().unwrap(), Value::Int64(1));
    assert_eq!(rows(&db), numbers([1]));
}

/// While the notices of a group are told, nobody who waits for it goes on.
#[test]
fn a_write_is_answered_once_its_notice_is_told() {
    let db = store("notice-first");
    let open: &OpenStore = &db.open_store();
    let ways: [(_, ToStore); 2] = [("notes", save::commit_to_store); 2];
    let answers = insert_in_line_and(open, &ways, |line| {
        let visible = || ordered(&open.last_committed_state).commit;
        let (before, ended) = (visible(), locked(&open.commit_lock.0).disk_waits_ended);
        // What a commit has to tell is told to the jobs first, and that cannot be done now.
        let jobs_told = locked(&open.expiry);
        drop(line);
        let telling = || open.unannounced.try_lock().is_err();
        while visible() == before || !telling() {
            std::thread::yield_now();
        }
        let ended_by_now = locked(&open.commit_lock.0).disk_waits_ended;
        drop(jobs_told);
        assert_eq!(ended_by_now, ended);
    });
    answers
        .into_iter()
        .for_each(|saved| saved.unwrap().unwrap());
}

#[test]
fn a_write_that_tries_again_alone_waits_once() {
    let db = store("again-alone");
    let open: &OpenStore = &db.open_store();
    let ways: [(_, ToStore); 2] = [
        ("notes", save::commit_to_store),
        ("notes", commit_again_alone),
    ];
    let answers = insert_in_line_and(open, &ways, |line| {
        locked(&open.commit_lock.0).join();
        drop(line);
    });
    answers
        .into_iter()
        .for_each(|saved| saved.unwrap().unwrap());
    assert_eq!(rows(&db), numbers(1..=2));
}

/// However often it finds no room, a write waits for reads until one moment, `callback_wait` after the
/// first time.
#[test]
fn all_waits_of_one_write_for_reads_end_together() {
    let db = store("one-deadline");
    let open: &OpenStore = &db.open_store();
    let guard = open.acquire_commit_lock().unwrap();
    let until = || {
        guard.end_reads_after(&no_room()).unwrap();
        guard.waits_until.get().copied()
    };
    let first = until();
    assert!(first.is_some());
    assert_eq!(until(), first);
}

/// The deletion begins from the last commit on the disk, so it can follow no other.
#[test]
fn old_events_are_deleted_once_the_group_is_saved() {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    let db = store_with("events-after-group", options);
    let (_heard, _connected) = with_sink(&db);
    for sql in ["INSERT INTO notes VALUES (10)", "SET DISK_LIMIT 64M"] {
        db.execute(sql, &HashMap::new()).unwrap();
    }
    let open: &OpenStore = &db.open_store();
    let ways: [(_, ToStore); 1] = [("notes", commit_and_ask_for_room)];
    let answers = insert_in_line_and(open, &ways, |line| {
        let stands_behind = locked(&open.commit_lock.0).join();
        drop(line);
        std::thread::scope(|scope| {
            let second = "INSERT INTO aside VALUES (2)";
            let second = scope.spawn(|| db.execute(second, &HashMap::new()));
            // The first has committed and waits, and the second is behind who only stands there.
            let line = &open.commit_lock;
            let two_left = |saves: &std::collections::VecDeque<u64>| {
                saves.front() == Some(&stands_behind) && saves.len() == 2
            };
            while !two_left(&locked(&line.0).saves) {
                std::thread::yield_now();
            }
            locked(&line.0).saves.pop_front();
            line.1.notify_all();
            second.join().unwrap().unwrap();
        });
    });
    answers
        .into_iter()
        .for_each(|saved| saved.unwrap().unwrap());
    assert_eq!(rows(&db), numbers([1, 10]));
    let events = db.execute("SHOW EVENTS", &HashMap::new()).unwrap();
    let events = events.rows().len();
    assert!(events < 5, "no old event was deleted: {events} are there");
}

/// A `PURGE` that comes after the delivery is chosen finds the call, and calls it back.
#[test]
fn a_call_is_published_under_the_commit_lock() {
    let db = store("published");
    let open: &OpenStore = &db.open_store();
    let mut work = open.acquire_commit_lock().unwrap().begin().unwrap();
    let number = work.guard.number;
    let poll = crate::settings::MaintenancePollInterval as usize;
    let changes = work.work().changes;
    changes.put_setting(poll, Declared::Value(7)).unwrap();
    let holder = || locked(&open.commit_lock.0).saves.front().copied();
    let published = work.commit_call(CommitKind::Bookkeeping, holder).unwrap();
    assert_eq!(published, Some(number));
}
