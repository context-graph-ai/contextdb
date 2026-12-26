//! A copy made by `export_snapshot` beside a program that writes: a `PURGE` makes it start over,
//! and a write that needs the space of the rows it keeps ends it.

use crate::support::{self, Call};
use contextdb::{Database, ReadProgress, ReadProgressObserver, ReadSession, params};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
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
