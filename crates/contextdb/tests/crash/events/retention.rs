//! Kills, failed writes and damaged files for the subject of `behaviour/events/retention.rs`.

use crate::support;
use contextdb::Error;
use support::{rows, saved_events};

#[test]
fn a_write_at_its_disk_limit_meets_a_count_of_event_bytes_below_the_events_as_damage() {
    // 200 updates save some 10 KiB of events, which the store then counts as 10 bytes. Rows
    // written at the disk limit make the oldest events retire, and the first event retired
    // past the count is damage.
    let folder = support::folder("events-understated");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    support::run(&db, "INSERT INTO t VALUES (1, 0)");
    for n in 1..=200 {
        support::run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
    }
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    support::close(db);
    support::raw::remove_events_and_update_retention_metadata(&folder, &[], (None, Some(10)));
    let db = support::open(&folder);
    let refused = support::fill_until_refused(&db, "fill", 3000, 1024);
    assert!(
        matches!(&refused, Error::StoreCorrupted { reason, .. } if reason.to_string().contains("event")),
        "{refused:?}"
    );
    support::close(db);
}

#[test]
fn a_disk_limit_raise_over_a_count_of_event_bytes_past_any_sum_is_refused_as_damage() {
    // A raise does not retire the events past their size limit before it commits, so its own
    // commit is the first to add to the count. A count of u64::MAX is damage there, and the
    // refused raise leaves the limit, the saved events and the count as they were.
    let folder = support::folder("events-overstated");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    support::run(&db, "INSERT INTO t VALUES (1, 0)");
    let limit = 4 * support::data_file(&folder);
    db.set_disk_limit(limit).unwrap();
    support::close(db);
    support::raw::remove_events_and_update_retention_metadata(&folder, &[], (None, Some(u64::MAX)));
    let db = support::open(&folder);
    let state = || (rows(&db, "SHOW DISK_LIMIT"), saved_events(&db));
    let before = state();
    let raised = db.set_disk_limit(2 * limit);
    assert!(
        matches!(&raised, Err(Error::StoreCorrupted { reason, .. }) if reason.to_string().contains("event")),
        "{raised:?}"
    );
    assert_eq!(state(), before, "the limit and saved events stay");
    support::close(db);
    assert_eq!(
        support::raw::saved_event_numbers(&folder).1,
        u64::MAX,
        "the count stays"
    );
}
