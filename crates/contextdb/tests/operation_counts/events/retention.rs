//! The operations counted for the subject of `behaviour/events/retention.rs`.

use crate::support;
use crate::support::event_retention::*;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use support::{RowDelivery, Run, run, saved_events, saved_range};

#[test]
fn writes_skip_pinned_events_between_expirations_and_unrelated_deliveries() {
    let (db, now, reads) = pinned_log("event-policy-prefix");
    // Put a later expiry in front of the long pinned run.
    now.fetch_add(1, SeqCst);
    run(&db, "INSERT INTO unpinned VALUES (-1)");
    now.fetch_sub(1, SeqCst);
    // Each pinned row keeps its commit summary, with an expiring event between them.
    // The uncompressed names take 12 MiB, so with an 8 MiB cache a full scan reads at least 4 MiB.
    let writer = support::named(&db, support::agent(&"x".repeat(96 << 10)));
    for id in 2..=129 {
        let tx = writer.transaction().unwrap();
        run(&tx, &format!("INSERT INTO t VALUES ({id})"));
        run(&tx, &format!("INSERT INTO gaps VALUES ({id})"));
        tx.commit().unwrap();
    }
    drop(writer);
    now.fetch_add(24 * 60 * 60 + 1, SeqCst);
    // Allow one pass when the events expire and another when the size limit changes.
    for (id, setup) in [
        (1, "INSERT INTO unpinned VALUES (0)"),
        (2, "SET EVENT_RETENTION_SIZE 4K"),
    ] {
        run(&db, setup);
        db.finish_background_work().unwrap();
        now.fetch_add(1, SeqCst);
        reads.store(0, SeqCst);
        run(&db, &format!("INSERT INTO unpinned VALUES ({id})"));
        let bytes = reads.load(SeqCst);
        assert!(bytes < 4 << 20, "write after {setup} read {bytes} bytes");
    }
    assert_eq!(db.sink_metrics("pinned").unwrap().waiting, 129);
    let kept = saved_events(&db);
    assert_eq!(kept.len(), 129 * 2 + 1, "pinned pairs and last write");
    run(&db, "CREATE TABLE copied (id INTEGER PRIMARY KEY)");
    let copy = "CREATE FUNCTION copy AS 'INSERT INTO copied VALUES ($unpinned.id)'";
    run(&db, copy);
    run(&db, "CREATE EVENT TYPE later WHEN INSERT ON unpinned");
    run(&db, "CREATE SINK other FUNCTION copy MAX_WAITING_BYTES 1M");
    run(&db, "CREATE ROUTE second EVENT later TO other");
    run(&db, "INSERT INTO unpinned VALUES (4)");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    reads.store(0, SeqCst);
    run(&db, "CREATE TABLE fresh (id INTEGER PRIMARY KEY)");
    assert!(reads.load(SeqCst) < 4 << 20);
    let last = *kept.last().unwrap();
    db.seek_sink("pinned", Some(last)).unwrap();
    run(&db, "INSERT INTO unpinned VALUES (3)");
    db.finish_background_work().unwrap();
    assert!(saved_range(&db).oldest >= last);
    verify_and_close(db);

    let (db, _, reads) = pinned_log("event-policy-unbounded");
    let writer = support::named(&db, support::agent(&"x".repeat(96 << 10)));
    for id in 10..170 {
        run(&writer, &format!("INSERT INTO unpinned VALUES ({id})"));
    }
    drop(writer);
    db.run_all(&[
        "CREATE TABLE unrelated (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE later WHEN INSERT ON unpinned",
        "CREATE SINK unbounded",
        "CREATE ROUTE to_unbounded EVENT later TO unbounded",
        "INSERT INTO unpinned VALUES (1), (2)",
    ]);
    db.finish_background_work().unwrap();
    let db = Arc::new(db);
    let writer = Arc::downgrade(&db);
    let _connection = db
        .connect_sink("unbounded", None, move |_, event, answer| {
            if event.values()["id"] == contextdb::Value::Int64(2) {
                // The previous delivery is saved, and maintenance has yet to scan for age.
                let db = writer.upgrade().unwrap();
                reads.store(0, SeqCst);
                run(&*db, "INSERT INTO unrelated VALUES (1)");
                let bytes = reads.load(SeqCst);
                assert!(bytes < 4 << 20, "write after delivery read {bytes} bytes");
            }
            answer.success()
        })
        .unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    verify_and_close(Arc::into_inner(db).unwrap());
}
