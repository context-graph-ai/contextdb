//! The operations counted for the subject of `behaviour/background_jobs.rs`.

use crate::support;
use crate::support::background_jobs::*;
use contextdb::DatabaseOpenOptions;
use std::sync::atomic::Ordering::SeqCst;
use support::*;

/// Between a sink's two events stand 12 MiB of others, more than the 8 MiB the cache holds. The
/// answer for the first reads them to find the second; the answer for the second does not.
#[test]
fn the_events_between_two_deliveries_are_read_once() {
    let (storage, bytes) = counting_bytes_read();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    let (_, db) = held("events-between-deliveries", options);
    feed(&db, &["asked"]);
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    let calls = asking(&db, "asked");
    insert_row(&db, "fed", 1);
    let long_name = named(&db, agent(&"x".repeat(96 << 10)));
    for id in 1..=128 {
        run(&long_name, &format!("INSERT INTO aside VALUES ({id})"));
    }
    insert_row(&db, "fed", 2);
    finish(&db);
    let [first, second] = [1, 2].map(|id| {
        let (_, response) = call_for(&calls, id, "the events come in order");
        bytes.store(0, SeqCst);
        response.success();
        finish(&db);
        bytes.load(SeqCst)
    });
    assert!(
        first >= 4 << 20 && second < 1 << 20,
        "the first answer reads {first} bytes, the second {second}"
    );
}
