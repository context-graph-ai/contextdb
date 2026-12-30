//! The memory and disk limits for the subject of `behaviour/vectors/inspection.rs`.

use crate::support;

#[test]
fn the_size_statement_holds_one_centroid_not_all_of_them() {
    const DIM: usize = 8192;
    // 81 vectors are grouped in 9, the square root of their count.
    let (_, db) = support::built("size-centroids", DIM, "INDEXING_THRESHOLD 50", 81);
    let groups = support::whole(&support::the_partition(&db), "lists") as u64;
    // A record of 262,080 bytes holds 7 centres of 8,192 numbers.
    let record = 7 * DIM as u64 * 4;
    assert!(groups > 7, "the centres span two records: {groups}");
    let peak = support::run(&db, "SHOW CONTENT_SIZE").peak_bytes();
    let peak = peak.expect("a whole handle");
    assert!(
        peak < record,
        "SHOW CONTENT_SIZE reads each centre in place: its peak {peak} must stay below the {record} bytes of one record's 7 centres"
    );
}
