//! The memory and disk limits for the subject of `behaviour/events/triggers_and_delivery.rs`.

use crate::support;
use contextdb::{Error, Principal, Subject, Value, params};
use std::sync::Arc;
use support::workev;
use support::*;
use workev::{open, open_with, reopen};

#[test]
fn an_unloadable_head_holds_later_deliveries_in_order() {
    let path = folder("unloadable-head");
    let db = queue_sizes_on(open(&path), [2 << 20, 2 << 20, 2 << 20, 2 << 20, 8]);
    let seen = connect(&db, "outgoing").events;
    run(&db, "CREATE TABLE points(id INT PRIMARY KEY,v VECTOR(2))");
    run(&db, "INSERT INTO points VALUES(1,[1,0])");
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    // Read before the limit is lowered: listing an event reads its 2 MiB body.
    let saved = insert_events(&db);
    let limit = (support::opening::open_floor() + (1 << 20)) as u64;
    db.set_memory_limit(limit).unwrap();
    let first = db.finish_background_work().unwrap();
    assert_eq!(
        (first.delivered, first.deferred_deliveries),
        (Some(0), Some(1))
    );
    assert_eq!(first.vector.maintenance_vectors_done, Some(1));
    assert!(row_ids(&seen).is_empty());
    let m = || db.sink_metrics("outgoing").unwrap();
    assert_eq!((m().memory_refusals, m().waiting), (Some(1), 5));
    assert_eq!(
        db.finish_background_work().unwrap().deferred_deliveries,
        Some(1)
    );
    assert_eq!(
        (m().memory_refusals, m().memory_refused),
        (Some(2), Some(true))
    );
    assert_eq!(m().entries_examined, Some(1), "only the head was examined");
    db.set_memory_limit(128 << 20).unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(5));
    assert_eq!(row_ids(&seen), [1, 2, 3, 4, 5]);
    assert_eq!(m().entries_examined, Some(5));
    for event in seen.lock().unwrap().iter() {
        let Value::Int64(id) = event.values()["id"] else {
            panic!("integer id")
        };
        assert_eq!(event.event_id, saved[id as usize - 1]);
        assert_eq!(event.route, "notify");
        assert_eq!(
            event.values()["body"],
            text(&"x".repeat(if id == 5 { 8 } else { 2 << 20 }))
        );
    }
    assert_eq!(
        (m().memory_refusals, m().memory_refused),
        (Some(2), Some(false))
    );
    assert_eq!(m().waiting, 0);

    // Keep compaction from starting between the two passes.
    let options = clock_options(Arc::new(At(Default::default())));
    let tail = open_with(&path.join("unloadable-tail"), options).unwrap();
    let tail = queue_sizes_on(tail, [8; 256].into_iter().chain([2 << 20]));
    connect(&tail, "outgoing");
    tail.set_memory_limit(limit).unwrap();
    let first = tail.finish_background_work().unwrap();
    assert_eq!(first.delivered, Some(256));
    assert_eq!(first.work_remaining, Some(false));
    let second = tail.finish_background_work().unwrap();
    assert_eq!(second.deferred_deliveries, Some(1));
    assert_eq!(second.work_remaining, Some(false));
}

/// The event bus status is an answer charged to the writer: by its entries, held while it is
/// held, given back when dropped, and refused when it does not fit.
#[test]
fn the_event_bus_status_is_charged_by_entry_and_given_back() {
    let db = open_limited(&folder("bus-status"), 256 << 20);
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let tx = db.transaction().unwrap();
    for n in 0..120 {
        let (event, sink) = (
            format!("event_with_a_long_name_{n:04}"),
            format!("sink_with_a_long_name_{n:04}"),
        );
        tx.run_all(&[
            &format!("CREATE EVENT TYPE {event} WHEN INSERT ON notes"),
            &format!("CREATE SINK {sink} TYPE callback"),
            &format!("CREATE ROUTE route_with_a_long_name_{n:04} EVENT {event} TO {sink}"),
        ]);
    }
    tx.commit().unwrap();
    let limits = contextdb::ReadLimits {
        result_bytes: Some(1024),
        ..Default::default()
    };
    let reader = db.read_session(limits).unwrap();
    assert!(matches!(
        reader.event_bus_status(),
        Err(Error::ReadLimitExceeded {
            option: contextdb::OpenOption::ResultBytes,
            value: 1024
        })
    ));
    drop(db.event_bus_status().unwrap());
    let base = used(&db);
    let status = db.event_bus_status().unwrap();
    let held = used(&db) - base;
    let text: usize = status
        .event_types
        .iter()
        .map(|e| e.name.len() + serde_json::to_string(&e.source).unwrap().len())
        .sum::<usize>()
        + status.sinks.iter().map(|s| s.name.len()).sum::<usize>()
        + status
            .routes
            .iter()
            .map(|r| r.name.len() + r.event_type.len() + r.sink.len())
            .sum::<usize>();
    assert!(
        held >= text,
        "a status of {text} bytes of names was charged {held}: entries are not charged"
    );
    drop(status);
    assert_eq!(used(&db), base, "the status kept memory after drop");
    // Setting a limit takes room of its own, so the room is set first and then used up by held
    // statuses until one byte less (or exactly) one status's charge is left.
    let whole = (1 << 20) / held + 1;
    for (spare, fits) in [(held - 1, false), (held, true)] {
        db.set_memory_limit((base + whole * held + spare) as u64)
            .unwrap();
        assert_eq!(used(&db), base, "setting the limit changed memory in use");
        let kept: Vec<_> = (0..whole)
            .map(|_| db.event_bus_status().expect("room"))
            .collect();
        let last = db.event_bus_status();
        assert_eq!(
            last.is_ok(),
            fits,
            "a status with {spare} bytes of room, its charge being {held}, must {}be admitted",
            if fits { "" } else { "not " }
        );
        drop((kept, last));
        assert_eq!(used(&db), base, "statuses were not all given back");
    }
}

#[test]
fn delivery_reads_a_long_backlog_in_batches_from_the_store_under_a_small_limit() {
    let path = folder("long-queue");
    let db = delivery_queue(&path, 8, 0);
    let (tx, body) = (db.transaction().unwrap(), "x".repeat(4096));
    for id in 1..=600 {
        let values = params! { "id" => id, "body" => body.clone() };
        tx.execute("INSERT INTO queued VALUES ($id, $body)", &values)
            .unwrap();
    }
    tx.commit().unwrap();
    let db = reopen(db, &path);
    assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 600);
    assert_eq!(
        db.event_bus_status().unwrap().sinks[0].connected,
        Some(false)
    );
    let saved = insert_events(&db);
    let limit = support::opening::open_floor() + (2 << 20);
    db.set_memory_limit(limit as u64).unwrap();
    let kept = connect(&db, "outgoing").events;
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(600));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert!(row_ids(&kept).into_iter().eq(1..=600));
    let kept = kept.lock().unwrap();
    // Across the batches, each row comes with its own saved event's id, by the one route.
    let event_ids = kept.iter().map(|e| e.event_id).collect::<Vec<_>>();
    assert_eq!(event_ids, saved);
    assert!(kept.iter().all(|e| e.route == "notify"));
}

#[test]
fn sliced_event_that_cannot_fit_preserves_the_saved_log() {
    let path = folder("sliced-event-disk-limit");
    let db = delivery_queue(&path, 0, 0);
    run(&db, "INSERT INTO queued VALUES (1, 'saved')");
    db.set_disk_limit(4 << 20).unwrap();
    let saved = saved_events(&db);
    // There is room to begin writing the event's slices, but saving the whole body
    // would need far more room than retiring the saved events could make.
    let body = large_text(Kind::Scattered, 2, 8 << 20);
    let error = db
        .execute(
            "INSERT INTO queued VALUES (2, $body)",
            &params! { "body" => body },
        )
        .unwrap_err();

    assert!(
        matches!(&error, Error::DiskLimitExceeded { operation: "commit", help, .. }
            if help.to_string() == "the write needs more room than deleting every saved event makes; raise the disk limit"),
        "{error:?}"
    );
    assert_eq!(saved_events(&db), saved);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM queued WHERE id = 2"), 0);
    db.verify().unwrap();
}

#[test]
fn a_sink_connected_as_a_large_principal_is_charged_for_it() {
    let db = open(&folder("sink-principal-charged"));
    run(&db, "CREATE SINK outgoing TYPE callback");
    let used = || db.memory_used().expect("memory used");
    let room = 1 << 20;
    db.set_memory_limit(used() + room).expect("a tight limit");
    let long = "n".repeat(2 << 20);
    let actor = Subject::agent(long.clone()).expect("named");
    let large = Principal::delegated(actor, Subject::human(long).expect("named"));
    let refused = db.connect_sink("outgoing", Some(large.clone()), |_, _, answer| {
        answer.success()
    });
    assert!(refused.is_err_and(|e| matches!(e, Error::MemoryLimitExceeded { .. })));
    let scoped = db.scoped_with_constraints(None, None, Some(large));
    let refused_inherited = scoped.connect_sink("outgoing", None, |_, _, answer| answer.success());
    assert!(refused_inherited.is_err_and(|e| matches!(e, Error::MemoryLimitExceeded { .. })));
    run(&db, "CREATE SINK second TYPE callback");
    let small = Principal::agent("a").expect("named");
    let _connected = db
        .connect_sink("outgoing", Some(small), |_, _, answer| answer.success())
        .expect("a small principal fits");
    // An explicitly supplied `Principal::HOST` also allocates its own `Arc<Principal>`, so it is
    // charged on registration and released when disconnected.
    let before_host = used();
    let as_none = db
        .connect_sink("second", None, |_, _, answer| answer.success())
        .unwrap();
    let none_charge = used() - before_host;
    as_none.disconnect();
    assert_eq!(used(), before_host);
    let as_host = db
        .connect_sink("second", Some(Principal::HOST), |_, _, answer| {
            answer.success()
        })
        .unwrap();
    assert!(used() - before_host > none_charge);
    as_host.disconnect();
    assert_eq!(used(), before_host);
}
