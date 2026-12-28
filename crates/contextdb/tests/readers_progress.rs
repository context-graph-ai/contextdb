//! The observer and cancellation cannot be expressed by a SQL script; extends readers.rs.
#[path = "support/readmem.rs"]
mod readmem;
mod support;
use contextdb::{Database, Error, ReadLimits, ReadProgress, ReadProgressObserver, params};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier, Mutex, Weak};
use std::time::Duration;
use support::Observer;
#[test]
fn progress_reports_the_read_and_time_or_cancel_ends_only_its_statement() {
    let (db, now) = readmem::clocked(&support::folder("read-progress"), 8192);
    support::declare_docs(&db, 2, "");
    support::load_docs(&db, 1..=8192, "c", |n| support::vector(n, 2));
    let search = support::by_mode(None, "EXACT", 4);
    let scan = ("SELECT id FROM t", params! {}, 8192);
    let nearest = (search.as_str(), params! { "q" => vec![1.0_f32, 1.0] }, 4);
    for ((sql, q, rows), (advance, cancel)) in [scan, nearest].into_iter().flat_map(|statement| {
        [(7, false), (8, false), (0, true)].map(|round| (statement.clone(), round))
    }) {
        now.store(0, SeqCst);
        let observer = Observer::new(now.clone(), advance, cancel);
        let limits = ReadLimits {
            result_rows: Some(10_000),
            statement_timeout: Some(Duration::from_millis(7)),
            ..ReadLimits::default()
        };
        let read = db.read_session_with_progress(limits, observer.clone());
        let session = Arc::new(read.unwrap());
        *observer.session.lock().unwrap() = Arc::downgrade(&session);
        let result = session.execute(sql, &q);
        if cancel || advance > 7 {
            let error = result.unwrap_err();
            assert_eq!(
                error,
                if cancel {
                    Error::QueryCanceled
                } else {
                    Error::StatementTimeout
                }
            );
            let text = error.to_string();
            assert!(!text.contains("57014"), "{text}");
            let reason = if cancel {
                "due to user request"
            } else {
                "due to statement timeout"
            };
            assert!(text.contains(reason), "{text}");
            if !cancel {
                assert!(text.contains("ReadLimits::statement_timeout"), "{text}");
            }
        } else {
            assert_eq!(result.unwrap().rows().len(), rows);
        }
        let samples = observer.samples.lock().unwrap();
        assert!(!samples.is_empty(), "no inline progress");
        assert!(samples.iter().any(|p| p[2] >= 1024));
        if !cancel && advance == 7 {
            assert!(samples.iter().any(|p| p[0] > 0 && p[1] > 0 && p[3] == 7));
        }
        drop(samples);
        let count = support::int(session.as_ref(), "SELECT COUNT(*) FROM t");
        assert_eq!(count, 8192);
    }
}

/// Erases the table once, in the middle of a read: as a session tells it that the answer is built,
/// or as a statement of the store reads the rows from the file. Another thread asks and is waited
/// for.
#[derive(Default)]
struct Purger {
    db: Mutex<Weak<Database>>,
    armed: AtomicBool,
    /// The statement read the clock, which it does once it has its view.
    begun: AtomicBool,
    purged: AtomicU64,
}
impl Purger {
    fn purge(&self) {
        if self.armed.swap(false, SeqCst) {
            let db = self.db.lock().unwrap().upgrade().unwrap();
            std::thread::scope(|scope| {
                scope
                    .spawn(|| db.execute("PURGE FROM t", &params! {}))
                    .join()
                    .unwrap()
                    .unwrap()
            });
            self.purged.fetch_add(1, SeqCst);
        }
    }
}
impl contextdb::Clock for Purger {
    fn now(&self) -> std::time::SystemTime {
        self.begun.store(self.armed.load(SeqCst), SeqCst);
        std::time::UNIX_EPOCH
    }
}
impl ReadProgressObserver for Purger {
    fn progress(&self, _: ReadProgress) {}
    fn completed(&self, _: ReadProgress) {
        self.purge();
    }
}

/// The PURGE comes as the statement reads its first page from the file. A statement looks for one
/// every 1,024 rows or 64 KiB, and these 500 rows are less, so only its last check sees that they
/// are gone.
#[test]
fn a_purge_while_a_statement_of_the_store_reads_its_rows_cuts_it_off() {
    let folder = support::folder("final-cutoff-of-the-store");
    support::close(support::open_with_rows(&folder, []));
    for sql in ["SELECT id FROM t", "SELECT id / (id - id) FROM t"] {
        for in_transaction in [false, true] {
            let db = support::open(&folder);
            support::insert_together(&db, 1..=500);
            support::close(db);
            let purger = Arc::new(Purger::default());
            let mut options = support::clock_options(purger.clone());
            let reads = purger.clone();
            options.storage = Some(support::storage(move |call| {
                if matches!(call, support::Call::Read(..)) && reads.begun.swap(false, SeqCst) {
                    reads.purge();
                }
            }));
            // Nothing of the table is in memory yet.
            let db = Arc::new(support::open_with(&folder, options).unwrap());
            *purger.db.lock().unwrap() = Arc::downgrade(&db);
            let tx = in_transaction.then(|| db.transaction().unwrap());
            purger.armed.store(true, SeqCst);
            let result = match &tx {
                Some(tx) => tx.execute(sql, &params! {}),
                None => db.execute(sql, &params! {}),
            };
            assert_eq!(purger.purged.load(SeqCst), 1, "the PURGE did not run");
            let told = format!("{:?}", result.map(drop));
            assert_eq!(told, "Err(AuthoritativeErasure)", "{sql}");
        }
    }
}

#[test]
fn a_purge_before_a_read_returns_its_answer_cuts_the_read_off() {
    let purger = Arc::new(Purger::default());
    let db = Arc::new(support::open(&support::folder("final-cutoff")));
    *purger.db.lock().unwrap() = Arc::downgrade(&db);
    support::declare(&db);
    let session = db
        .read_session_with_progress(ReadLimits::default(), purger.clone())
        .unwrap();
    let q = params! {};
    let doors = ["session", "cursor", "frozen session", "frozen cursor"];
    for sql in ["SELECT id FROM t", "SELECT id / (id - id) FROM t"] {
        for door in doors {
            support::insert_together(&db, 1..=3);
            // A frozen session's own view, the one a successful purge's sweep empties.
            let frozen = door.starts_with("frozen").then(|| {
                let read = db.read_session_with_progress(ReadLimits::default(), purger.clone());
                read.unwrap().into_one_moment().unwrap()
            });
            let session = frozen.as_ref().unwrap_or(&session);
            let mut cursor = door
                .ends_with("cursor")
                .then(|| session.open_cursor(sql, &q).unwrap());
            purger.armed.store(true, SeqCst);
            let result = match door {
                "session" | "frozen session" => session.execute(sql, &q).map(drop),
                _ => cursor.as_mut().unwrap().fetch(None).map(drop),
            };
            assert_eq!(
                purger.purged.swap(0, SeqCst),
                1,
                "{door}: the PURGE did not run"
            );
            assert_eq!(
                format!("{:?}", result.unwrap_err()),
                "AuthoritativeErasure",
                "{door} read of `{sql}` returned, after a PURGE, what it had read before it: the \
                 last validity check must follow the work and the observer's hearing of it"
            );
        }
    }
    // A write is not cut off by its own PURGE.
    support::insert_together(&db, 1..=3);
    let write = db
        .execute("PURGE FROM t", &q)
        .expect("a PURGE returns its own result");
    assert_eq!(write.rows_affected(), 3);
}

#[test]
fn a_purge_completes_while_eight_readers_keep_reading() {
    let db = support::open(&support::folder("purge-eight-readers"));
    support::declare(&db);
    support::insert_together(&db, 1..=3);
    let sessions: Vec<_> = (0..8)
        .map(|_| db.read_session(ReadLimits::default()).unwrap())
        .collect();
    let (start, done) = (Barrier::new(9), AtomicBool::new(false));
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let counts = std::thread::scope(|scope| {
        let readers: Vec<_> = sessions
            .iter()
            .map(|session| {
                let (start, done, reads) = (&start, &done, &reads);
                scope.spawn(move || {
                    let count = "SELECT COUNT(*) FROM t";
                    assert_eq!(support::int(session, count), 3);
                    start.wait();
                    while !done.load(SeqCst) {
                        match session.execute(count, &params! {}) {
                            Ok(_) | Err(Error::AuthoritativeErasure) => (),
                            Err(other) => panic!("a read during a PURGE was refused as {other:?}"),
                        }
                        reads.fetch_add(1, SeqCst);
                    }
                    support::int(session, count)
                })
            })
            .collect();
        start.wait();
        // The PURGE starts after eight reads were counted and the readers stop after eight more.
        let until = |n: usize| {
            while reads.load(SeqCst) < n {
                std::thread::yield_now()
            }
        };
        until(8);
        db.execute("PURGE FROM t", &params! {})
            .expect("the PURGE completes among readers");
        until(reads.load(SeqCst) + 8);
        done.store(true, SeqCst);
        readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        counts, [0; 8],
        "a read begun after the PURGE saw an erased row"
    );
}

#[test]
fn the_time_of_a_read_is_not_the_time_of_day() {
    #[derive(Default)]
    struct Jumping(AtomicU64);
    impl contextdb::Clock for Jumping {
        fn now(&self) -> std::time::SystemTime {
            std::time::UNIX_EPOCH + Duration::from_secs(self.0.fetch_add(3600, SeqCst))
        }
    }
    let folder = support::folder("read-jumping-clock");
    let clock = Arc::new(Jumping::default());
    let db = support::open_with(&folder, support::clock_options(clock.clone())).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    let mut options = contextdb::ReadSessionOptions::default();
    options.clock = Some(clock);
    let file = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
    let handle = db.read_session(ReadLimits::default()).unwrap();
    for session in [file, handle] {
        assert_eq!(support::int(&session, "SELECT COUNT(*) FROM t"), 3);
    }
}

#[test]
fn a_read_times_out_even_when_the_time_of_day_stands_still() {
    struct Still(AtomicU64);
    impl contextdb::Clock for Still {
        fn now(&self) -> std::time::SystemTime {
            std::time::UNIX_EPOCH
        }
        fn monotonic(&self) -> Duration {
            Duration::from_secs(self.0.fetch_add(6, SeqCst))
        }
    }
    let options = support::clock_options(Arc::new(Still(AtomicU64::new(0))));
    let db = support::open_with(&support::folder("read-still-clock"), options).unwrap();
    support::declare(&db);
    support::insert(&db, 1..=3);
    let session = db.read_session(ReadLimits::default()).unwrap();
    let error = session
        .execute("SELECT COUNT(*) FROM t", &params! {})
        .unwrap_err();
    assert!(matches!(error, Error::StatementTimeout), "{error:?}");
}
