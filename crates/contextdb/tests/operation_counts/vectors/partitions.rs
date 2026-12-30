//! The operations counted for the subject of `behaviour/vectors/partitions.rs`.

use crate::support;
use crate::support::vectors_partitions::*;
use std::sync::atomic::Ordering;

/// A commit of 16 vectors into a partition reads that partition's one record, however many rows
/// wait in it unsealed: the bytes it reads from the file are the same after 100 waiting rows as
/// after 3,000 but for a few pages of tree depth. No other test owns the rows a partition holds.
#[test]
fn a_commit_reads_its_partitions_record_not_the_rows_waiting_in_it() {
    const DIMENSION: usize = 64;
    let reads_of_a_commit = |waiting: i64| -> u64 {
        let folder = support::folder(&format!("commit-reads-{waiting}-waiting"));
        let db = support::open(&folder);
        support::declare_docs(&db, DIMENSION, "PARTITION_KEY (ctx)");
        support::load_docs(&db, 1..=waiting, "a", |n| support::vector(n, DIMENSION));
        support::close(db);
        let (db, bytes, opened) = open_counting_reads(&folder);
        let rows = waiting + 1..=waiting + 16;
        support::load_docs(&db, rows, "a", |n| support::vector(n, DIMENSION));
        let read = bytes.load(Ordering::SeqCst) - opened;
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM docs"), waiting + 16);
        read
    };
    let (few, many) = (reads_of_a_commit(100), reads_of_a_commit(3000));
    assert!(
        many <= few + 8 * 4096, // eight pages of depth
        "a commit of 16 vectors read {few} bytes of the file with 100 rows waiting in its \
         partition and {many} with 3,000: its reads grow with the rows waiting, as a walk of \
         them does"
    );
}
