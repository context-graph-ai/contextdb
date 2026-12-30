//! Shared by `behaviour/copy_beside_writes.rs` and `crash/copy_beside_writes.rs`.

use crate::support::{self, Call};
use contextdb::{Database, ReadProgress, ReadProgressObserver, ReadSession};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// Runs `meanwhile` once inside a read of the copy, each time it is armed.
pub struct Beside {
    pub armed: AtomicBool,
    pub meanwhile: Box<dyn Fn() + Send + Sync>,
}

/// Hears how often the copy started over, and arms `beside` again each time.
pub struct Restarts {
    pub beside: Arc<Beside>,
    pub heard: Mutex<Vec<u64>>,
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
pub fn copying(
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
pub fn being_filled(around: &Path) -> bool {
    support::listing(around)
        .iter()
        .any(|name| name.starts_with(".contextdb-export-"))
}

/// A store at `folder` with the rows 1, 2 and 3 of `t`.
pub fn three_rows(folder: &Path, options: contextdb::DatabaseOpenOptions) -> Arc<Database> {
    let db = support::open_with(folder, options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    Arc::new(db)
}

/// The writing program of the tests below. It stops as it saves its PURGE of the rows 1 and 2,
/// before that is on the disk, again once it is, and again once other programs see it, where it has
/// told no reader that it was saved.
pub fn purges_when_told(folder: &Path) {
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
