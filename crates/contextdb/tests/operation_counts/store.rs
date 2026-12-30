//! The operations counted for the subject of `behaviour/store.rs`.

use crate::support;
use contextdb::{Database, DatabaseOpenOptions, Value};
use std::sync::atomic::Ordering::SeqCst;
use support::{rows, run};

#[test]
fn the_content_size_is_the_live_bytes_and_its_walk_reads_each_record_once() {
    let size = |db: &Database| rows(db, "SHOW CONTENT_SIZE");
    let twin = |name: &str, live: std::ops::RangeInclusive<i64>| {
        let db = support::open(&support::folder(name));
        support::declare_current_only(&db);
        support::insert_together(&db, live);
        size(&db)
    };
    let folder = support::folder("content-history");
    let db = support::open(&folder);
    support::declare_current_only(&db);
    support::insert_together(&db, 1..=300);
    let full = twin("content-300", 1..=300);
    assert_eq!(size(&db), full, "after the inserts");
    run(&db, "UPDATE t SET name = name WHERE id <= 100");
    assert_eq!(size(&db), full, "a replaced row is counted once");
    run(&db, "DELETE FROM t WHERE id > 250");
    run(&db, "PURGE FROM t WHERE id > 200");
    assert_eq!(size(&db), twin("content-200", 1..=200), "live rows only");
    // A table that declares no history keeps a deleted row's versions, there to read (entry 5).
    let kept = support::open_with_rows(&support::folder("content-kept"), [1]);
    run(&kept, "DELETE FROM t WHERE id = 1");
    let versions = kept.row_versions("t", &[Value::Int64(1)], 1).unwrap();
    assert!(!versions.rows.rows().is_empty(), "history is kept");
    let Value::Int64(bytes) = size(&db)[0][7] else {
        panic!()
    };
    assert!(
        bytes as u64 <= support::data_file(&folder),
        "within the pages"
    );
    // The walk reads each record once: no more bytes than the store holds, at either size.
    for rows in [500, 5000] {
        let folder = support::folder(&format!("content-walk-{rows}"));
        support::close(support::open_with_rows(&folder, 1..=rows));
        let (door, read) = support::counting_bytes_read();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(door);
        let db = support::open_with(&folder, options).unwrap();
        let opened = read.load(SeqCst);
        size(&db);
        let walked = read.load(SeqCst) - opened;
        assert!(
            walked <= support::data_file(&folder),
            "{rows} rows read once"
        );
    }
}
