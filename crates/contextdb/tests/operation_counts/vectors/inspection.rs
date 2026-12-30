//! The operations counted for the subject of `behaviour/vectors/inspection.rs`.

use crate::support;
use crate::support::vectors_inspection::*;
use contextdb::DatabaseOpenOptions;
use std::sync::atomic::Ordering;

#[test]
fn inspection_and_explain_read_no_block_and_change_nothing() {
    // One block of 2,000 slots of 72 bytes with keys of 9: 170,004 bytes.
    const BLOCK: u64 = 4 + 2000 * (72 + 4 + 9);
    let (folder, db) = support::built(
        "inspection-reads-no-block",
        64,
        "INDEXING_THRESHOLD 1000",
        2000,
    );
    support::run(&db, "CREATE INDEX docs_ctx ON docs (ctx)");
    support::close(db);
    let (door, bytes) = support::counting_bytes_read();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    let db = support::open_with(&folder, options).expect("open");
    let (opened, before) = (bytes.load(Ordering::SeqCst), support::watermark(&db));
    let state = (support::the_partition(&db), support::data_file(&folder));
    assert_eq!(support::shown(&db, "SHOW VECTOR_INDEXES").len(), 1);
    assert_eq!(
        support::field(&support::the_partition(&db), "lists"),
        &int(45)
    );
    let lines = db.explain(&searched(None, "INDEXED")).expect("explain");
    assert!(lines.contains("route: indexed"), "{lines}", lines = &*lines);
    let read = bytes.load(Ordering::SeqCst) - opened;
    assert!(
        read < BLOCK,
        "inspection and explain read {read} bytes; the block is {BLOCK}"
    );
    // A count answered from an index range is read when run and not when explained.
    let (count, warm) = (
        "SELECT COUNT(*) FROM docs WHERE ctx = 'a'",
        bytes.load(Ordering::SeqCst),
    );
    db.explain(count).expect("explain a count");
    assert_eq!(
        bytes.load(Ordering::SeqCst),
        warm,
        "explaining a count read the file"
    );
    support::run(&db, count);
    assert!(
        bytes.load(Ordering::SeqCst) > warm,
        "running the count reads its range"
    );
    assert_eq!(support::watermark(&db), before);
    assert_eq!(
        (support::the_partition(&db), support::data_file(&folder)),
        state
    );
}
