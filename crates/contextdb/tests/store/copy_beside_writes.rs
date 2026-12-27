//! A copy made by `export_snapshot` beside a program that writes: a `PURGE` makes it start over,
//! and a write that needs the space of the rows it keeps ends it.

use crate::support::{self, Call, Child};
use contextdb::{Database, Error, ReadProgress, ReadProgressObserver, ReadSession, params};
use std::fs::{File, TryLockError};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

/// Runs `meanwhile` once inside a read of the copy, each time it is armed.
struct Beside {
    armed: AtomicBool,
    meanwhile: Box<dyn Fn() + Send + Sync>,
}

/// Hears how often the copy started over, and arms `beside` again each time.
struct Restarts {
    beside: Arc<Beside>,
    heard: Mutex<Vec<u64>>,
}

impl ReadProgressObserver for Restarts {
    fn progress(&self, _: ReadProgress) {}
    fn copy_starts_over(&self, times: u64) {
        self.heard.lock().unwrap().push(times);
        self.beside.armed.store(true, SeqCst);
    }
}

/// A session of `folder` whose copy is met by `meanwhile` at the first read of a page for which
/// `at` holds, and what it told of starting over. Its pages are not kept in memory, so that
/// every part of the copy reads the file.
fn copying(
    folder: &Path,
    at: impl Fn() -> bool + Send + Sync + 'static,
    meanwhile: impl Fn() + Send + Sync + 'static,
) -> (ReadSession, Arc<Restarts>) {
    let beside = Arc::new(Beside {
        armed: AtomicBool::new(false),
        meanwhile: Box::new(meanwhile),
    });
    let restarts = Arc::new(Restarts {
        beside: beside.clone(),
        heard: Mutex::default(),
    });
    let mut options = support::reader_options(None);
    options.limits.cache_share = Some(0);
    options.observer = Some(restarts.clone());
    options.storage = Some(support::storage({
        let beside = beside.clone();
        move |call| {
            // The first page is the header.
            if matches!(call, Call::Read(4096.., _))
                && beside.armed.load(SeqCst)
                && at()
                && beside.armed.swap(false, SeqCst)
            {
                (beside.meanwhile)();
            }
        }
    }));
    let session = ReadSession::open_with_options(folder, options).unwrap();
    beside.armed.store(true, SeqCst);
    (session, restarts)
}

/// Whether the folder being filled for a copy is there, beside its destination in `around`.
fn being_filled(around: &Path) -> bool {
    support::listing(around)
        .iter()
        .any(|name| name.starts_with(".contextdb-export-"))
}

/// A store at `folder` with the rows 1, 2 and 3 of `t`.
fn three_rows(folder: &Path, options: contextdb::DatabaseOpenOptions) -> Arc<Database> {
    let db = support::open_with(folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    Arc::new(db)
}

/// Copies the three rows while rows 1 and then 2 are purged, each at the first read for which `at`
/// holds after the copy began or started over.
fn copy_with_two_purges(name: &str, at: impl Fn(&Path) -> bool + Send + Sync + 'static) {
    let around = support::folder(name);
    let (folder, dest) = (around.join("store"), around.join("copy"));
    let db = three_rows(&folder, Default::default());
    let purging = db.clone();
    let left = Mutex::new(vec![2, 1]);
    let watched = around.clone();
    let (session, restarts) = copying(
        &folder,
        move || at(&watched),
        move || {
            if let Some(id) = left.lock().unwrap().pop() {
                // It answers here, inside a read of the copy, so it does not wait for the copy.
                support::run(&*purging, &format!("PURGE FROM t WHERE id = {id}"));
            }
        },
    );
    let report = session.export_snapshot(&dest).unwrap_or_else(|error| {
        let heard = restarts.heard.lock().unwrap();
        panic!("a PURGE does not end a copy, which told of the restarts {heard:?}: {error:?}")
    });
    assert_eq!(report.started_over, 2, "once for each PURGE");
    assert_eq!(
        *restarts.heard.lock().unwrap(),
        [1, 2],
        "the observer is told each time, with the number of times so far"
    );
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, "SELECT id FROM t"),
        [3],
        "the copy holds none of the purged rows"
    );
    support::close(copy);
    assert!(
        support::listing(&folder.join("readers")).is_empty(),
        "a copy that is made keeps no page of the store"
    );
    drop((session, restarts));
    support::close(Arc::into_inner(db).unwrap());
}

#[test]
fn a_purge_at_the_first_page_a_copy_reads_does_not_wait_and_the_copy_starts_over() {
    copy_with_two_purges("purge-at-first-page", |_| true);
}

#[test]
fn a_purge_while_a_copy_is_filled_does_not_wait_and_the_copy_starts_over() {
    copy_with_two_purges("purge-beside-copy", being_filled);
}

/// The writing program of the tests below. It stops as it saves its PURGE of the rows 1 and 2,
/// before that is on the disk, again once it is, and again once other programs see it, where it has
/// told no reader that it was saved.
fn purges_when_told(folder: &Path) {
    let purging = Arc::new(AtomicBool::new(false));
    let (armed, data) = (purging.clone(), folder.join("data"));
    let file = move || File::options().write(true).open(&data).unwrap();
    let synced = AtomicBool::new(false);
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.storage = Some(support::storage(move |call| match call {
        Call::Sync if armed.swap(false, SeqCst) => {
            support::say("saving");
            support::hear();
            file().sync_all().unwrap();
            support::say("durable");
            support::hear();
            synced.store(true, SeqCst);
        }
        // The header shows other programs a commit once it is on the disk.
        Call::Write(at @ ..4096, header) if synced.swap(false, SeqCst) => {
            file().write_all_at(header, at).unwrap();
            support::say("saved");
            support::hear();
        }
        _ => (),
    }));
    let db = support::open_with(folder, options).unwrap();
    support::say("open");
    support::hear();
    purging.store(true, SeqCst);
    support::run(&db, "PURGE FROM t WHERE id < 3");
}

#[test]
fn a_purge_whose_writer_died_before_it_ended_the_readers_makes_a_copy_start_over() {
    const TEST: &str = "copy_beside_writes::a_purge_whose_writer_died_before_it_ended_the_readers_makes_a_copy_start_over";
    if let Some(role) = support::role() {
        return purges_when_told(&role.folder);
    }
    let around = support::folder("purge-by-a-dead-writer");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    support::close(Arc::into_inner(three_rows(&folder, Default::default())).unwrap());
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("open");
    let writer = Mutex::new(writer);
    let watched = around.clone();
    let (session, restarts) = copying(&folder, move || being_filled(&watched), {
        let first = AtomicBool::new(true);
        move || {
            if !first.swap(false, SeqCst) {
                return;
            }
            let mut writer = writer.lock().unwrap();
            writer.ask("purge", "saving");
            writer.ask("save", "durable");
            writer.ask("show", "saved");
            writer.kill();
        }
    });
    let report = session
        .export_snapshot(&dest)
        .expect("a PURGE does not end a copy");
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, "SELECT id FROM t"),
        [3],
        "the PURGE was saved, so no copy made after it holds an erased row"
    );
    support::close(copy);
    assert_eq!(report.started_over, 1, "once for the PURGE");
    assert_eq!(*restarts.heard.lock().unwrap(), [1]);
}

/// Has another program save the PURGE of the rows 1 and 2 of the store in `folder`, and kills it as
/// soon as that is on the disk, before other programs see it.
fn killed_with_a_purge_on_the_disk(test: &str, folder: &Path) {
    let mut writer = Child::start(test, "writer", folder);
    writer.expect("open");
    writer.ask("purge", "saving");
    writer.ask("save", "durable");
    writer.kill();
}

#[test]
fn no_copy_is_refused_before_a_store_with_an_unanswered_purge_is_opened_again() {
    const TEST: &str = "copy_beside_writes::no_copy_is_refused_before_a_store_with_an_unanswered_purge_is_opened_again";
    if let Some(role) = support::role() {
        return purges_when_told(&role.folder);
    }
    let around = support::folder("purge-on-the-disk");
    let (folder, during) = (around.join("store"), around.join("during"));
    support::close(Arc::into_inner(three_rows(&folder, Default::default())).unwrap());
    let (watched, purged) = (around.clone(), folder.clone());
    let first = AtomicBool::new(true);
    let (session, _restarts) = copying(
        &folder,
        move || being_filled(&watched),
        move || {
            if first.swap(false, SeqCst) {
                killed_with_a_purge_on_the_disk(TEST, &purged);
            }
        },
    );
    session
        .export_snapshot(&during)
        .expect("the PURGE has not answered, so it ends no copy");
    // From here on every program only reads the store.
    let all = "SELECT id FROM t ORDER BY id";
    let reader = support::open_reader(&folder, None);
    let after = around.join("after");
    reader
        .export_snapshot(&after)
        .expect("a program that can only read can copy the store");
    let store = support::ids(&reader, all);
    assert!(
        store == [1, 2, 3] || store == [3],
        "a reader that begins after the kill sees the newest whole commit, whichever it is: \
         {store:?}"
    );
    for (copy, rows, why) in [
        (
            during,
            vec![1, 2, 3],
            "as the store was when the copy began",
        ),
        (after, store, "as a reader that began after the kill"),
    ] {
        let copy = support::open(&copy);
        copy.verify().expect("the copy is whole");
        assert_eq!(support::ids(&copy, all), rows, "{why}");
        support::close(copy);
    }
}

#[test]
fn a_copy_and_a_session_from_before_an_unanswered_purge_do_not_outlast_the_next_open_for_writing() {
    const TEST: &str = "copy_beside_writes::a_copy_and_a_session_from_before_an_unanswered_purge_do_not_outlast_the_next_open_for_writing";
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "next" => support::close(support::open(&role.folder)),
            _ => purges_when_told(&role.folder),
        };
    }
    let around = support::folder("purge-found-by-the-next-open");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    support::close(Arc::into_inner(three_rows(&folder, Default::default())).unwrap());
    let (watched, reopened) = (around.clone(), folder.clone());
    let first = AtomicBool::new(true);
    // The copy stands still while another program opens the store for writing and closes it.
    let (session, _restarts) = copying(
        &folder,
        move || being_filled(&watched),
        move || {
            if first.swap(false, SeqCst) {
                Child::start(TEST, "next", &reopened).end();
            }
        },
    );
    let held = support::open_reader(&folder, None);
    killed_with_a_purge_on_the_disk(TEST, &folder);
    let held = held.into_one_moment().unwrap();
    let all = "SELECT id FROM t ORDER BY id";
    assert_eq!(
        support::ids(&held, all),
        [1, 2, 3],
        "the session was opened before the kill, and nobody has opened the store since"
    );

    session
        .export_snapshot(&dest)
        .expect("a PURGE does not end a copy");
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, all),
        [3],
        "the store was opened with the PURGE done before the copy ended"
    );
    support::close(copy);
    let read = held.execute(all, &params! {});
    assert!(
        matches!(read, Err(Error::AuthoritativeErasure)),
        "the session is told to begin again: {read:?}"
    );
    assert_eq!(support::ids(&support::open_reader(&folder, None), all), [3]);
}

#[test]
fn a_purge_saved_while_a_copy_is_published_leaves_no_copy_with_a_purged_row() {
    const TEST: &str = "copy_beside_writes::a_purge_saved_while_a_copy_is_published_leaves_no_copy_with_a_purged_row";
    if let Some(role) = support::role() {
        return purges_when_told(&role.folder);
    }
    let around = support::folder("purge-beside-publication");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    support::close(Arc::into_inner(three_rows(&folder, Default::default())).unwrap());
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("open");
    let readers = File::open(folder.join("readers")).unwrap();
    let (stopping, stopped) = mpsc::channel();
    let (go, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    // The copy shares this lock while it moves what it filled to its destination. A PURGE holds it
    // alone.
    let (watched, gate) = (around.clone(), File::open(folder.join("readers")).unwrap());
    let in_publication = move || {
        let held = gate.try_lock().is_err();
        let shared = held && gate.try_lock_shared().is_ok();
        gate.unlock().unwrap();
        shared
    };
    let filling = AtomicBool::new(true);
    // It stops as it is filled, and once more as it is published if it reads the store there.
    let stops = move || being_filled(&watched) && (filling.swap(false, SeqCst) || in_publication());
    let (session, restarts) = copying(&folder, stops, move || {
        stopping.send(()).unwrap();
        // Refused once nobody holds the copy any more.
        let _ = held.lock().unwrap().recv();
    });
    let there_before = std::thread::scope(|scope| {
        let copy = scope.spawn(|| session.export_snapshot(&dest));
        // The copy has begun, so it has the rows, and it goes on while the PURGE is being saved.
        stopped.recv().unwrap();
        restarts.beside.armed.store(true, SeqCst);
        writer.ask("purge", "saving");
        // While the writer stands there with the lock for itself, the copy cannot be published:
        // whenever it comes to the lock, it waits for the PURGE.
        let waits = matches!(readers.try_lock_shared(), Err(TryLockError::WouldBlock));
        readers.unlock().unwrap();
        go.send(()).unwrap();
        // One that does not wait stops as it is published, or is there before the PURGE is saved.
        while !waits && stopped.try_recv().is_err() && !dest.exists() {
            std::thread::yield_now();
        }
        let there_before = dest.exists();
        writer.ask("save", "durable");
        writer.ask("show", "saved");
        writer.kill();
        drop(go);
        copy.join().unwrap().expect("a PURGE does not end a copy");
        there_before
    });
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, "SELECT id FROM t ORDER BY id"),
        if there_before { vec![1, 2, 3] } else { vec![3] },
        "a copy that appears after the PURGE was saved holds no erased row"
    );
    support::close(copy);
}

#[test]
fn a_copy_that_begins_while_the_disk_refuses_a_write_and_that_write_do_not_wait_for_each_other() {
    let around = support::folder("copy-beside-refused-growth");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    let (data, readers) = (folder.join("data"), folder.join("readers"));
    let armed = Arc::new(AtomicBool::new(false));
    let copied = Arc::new(AtomicBool::new(false));
    let (growing, begin) = mpsc::channel();
    let (refuses, done) = (armed.clone(), copied.clone());
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.storage = Some(support::failing_storage(move |call| {
        match call {
            Call::Resize(len) if refuses.load(SeqCst) && len > std::fs::metadata(&data)?.len() => {}
            _ => return Ok(()),
        }
        refuses.store(false, SeqCst);
        growing.send(()).unwrap();
        // Refused once the copy holds the readers' folder, which it does as it begins.
        let folder = File::open(&readers).unwrap();
        while !done.load(SeqCst) && folder.try_lock().is_ok() {
            folder.unlock().unwrap();
            std::thread::yield_now();
        }
        Err(std::io::ErrorKind::StorageFull.into())
    }));
    let db = three_rows(&folder, options);
    armed.store(true, SeqCst);
    let (written, copy) = std::thread::scope(|scope| {
        let (db, dest) = (&db, &dest);
        let copy = scope.spawn(move || {
            begin.recv().unwrap();
            let copy = db.export_snapshot(dest);
            copied.store(true, SeqCst);
            copy
        });
        let row = params! { "name" => support::letters(1, 1 << 20) };
        let written = db.execute("INSERT INTO t (id, name, tag) VALUES (4, $name, 4)", &row);
        (written, copy.join().unwrap())
    });
    assert!(
        matches!(written, Err(Error::DiskFull { .. })),
        "the copy keeps no room that the write could use: {written:?}"
    );
    copy.expect("nothing the copy reads was taken for the write");
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, "SELECT id FROM t ORDER BY id"),
        [1, 2, 3]
    );
    support::close(copy);
    support::close(Arc::into_inner(db).unwrap());
}

#[test]
fn a_copy_that_keeps_the_rows_a_write_needs_the_space_of_ends_and_leaves_nothing() {
    let around = support::folder("write-ends-copy");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    let mut options = contextdb::DatabaseOpenOptions::default();
    // The copy cannot let go while this thread is inside one of its reads.
    options.callback_wait = Some(Duration::ZERO);
    let db = Arc::new(support::open_with(&folder, options).unwrap());
    let insert = "INSERT INTO t VALUES (1, $body)";
    let (writing, watched, at) = (db.clone(), around.clone(), folder.clone());
    let first = Arc::new(Mutex::new(None));
    let kept = first.clone();
    support::fill_pages(&db, support::NO_VERSIONS);
    let (copy, _) = copying(
        &folder,
        move || being_filled(&watched),
        move || {
            support::delete_to_the_limit(&writing, &at, 0);
            *kept.lock().unwrap() = Some(
                writing
                    .execute(insert, &params! { "body" => support::letters(1, 64 << 10) })
                    .map(drop),
            );
        },
    );
    let copied = copy.export_snapshot(&dest);
    let refused = first.lock().unwrap().take();
    let refused = refused.expect("the write ran while the copy was filled");
    support::assert_disk_refusal(refused);
    support::assert_ended_for_old_rows(copied);
    assert_eq!(
        support::listing(&around),
        ["store"],
        "neither the destination nor a half-filled folder is left"
    );
    db.execute(insert, &params! { "body" => support::letters(1, 64 << 10) })
        .expect("the write goes in once the copy has let the old rows go");
    drop(copy);
    support::close(Arc::into_inner(db).unwrap());
}
