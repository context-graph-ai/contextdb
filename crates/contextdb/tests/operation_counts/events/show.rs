//! The operations counted for the subject of `behaviour/events/show.rs`.

use crate::support;
use contextdb::{Error, ReadLimits, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use support::Run;

#[test]
fn traversing_erased_events_counts_as_read_work_and_checks_cancellation() {
    let db = support::open(&support::folder("show-events-erased-work"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK waiting",
        "CREATE ROUTE to_waiting EVENT made TO waiting",
    ]);
    let inserted = 1100;
    let tx = db.transaction().unwrap();
    for id in 0..inserted {
        tx.execute("INSERT INTO t VALUES ($id)", &params! { "id" => id })
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "DROP TABLE t");

    let limits = ReadLimits {
        work: Some(3),
        statement_timeout: None,
        ..ReadLimits::default()
    };
    let session = db.read_session(limits).unwrap();
    let sql = "SHOW EVENTS WHERE type = 'commit' LIMIT 3";
    assert!(matches!(
        session.execute(sql, &params! {}),
        Err(Error::ReadLimitExceeded {
            option: contextdb::OpenOption::Work,
            value: 3
        })
    ));
    // The DROP summary, schema event and INSERT summary precede the erased records.
    let first = session
        .execute("SHOW EVENTS WHERE type = 'commit' LIMIT 2", &params! {})
        .unwrap();
    assert_eq!((first.rows().len(), first.rows_examined()), (2, 3));
    let observer = support::Observer::new(Arc::new(AtomicU64::new(0)), 0, false);
    let limits = ReadLimits {
        statement_timeout: None,
        ..ReadLimits::default()
    };
    let session = Arc::new(
        db.read_session_with_progress(limits, observer.clone())
            .unwrap(),
    );
    *observer.session.lock().unwrap() = Arc::downgrade(&session);
    observer.samples.lock().unwrap().clear();
    observer.cancel.store(true, SeqCst);
    assert!(matches!(
        session.execute(sql, &params! {}),
        Err(Error::QueryCanceled)
    ));
    assert_eq!(observer.samples.lock().unwrap()[0][2], 1024);
    let whole = session.execute(sql, &params! {}).unwrap();
    assert_eq!(
        (whole.rows().len(), whole.rows_examined()),
        (3, inserted as u64 + 4)
    );
}
