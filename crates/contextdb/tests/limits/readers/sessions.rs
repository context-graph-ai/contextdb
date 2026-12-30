//! The memory and disk limits for the subject of `behaviour/readers/sessions.rs`.

use crate::support;
use crate::support::readers::*;
use contextdb::{DatabaseOpenOptions, Error, params};
use std::time::Duration;

#[test]
fn pages_a_stopped_reader_retains_count_against_the_disk_limit_until_it_ends() {
    if let Some(role) = support::role() {
        return child(role);
    }
    let test = "pages_a_stopped_reader_retains_count_against_the_disk_limit_until_it_ends";
    let folder = support::folder("reader-retains-pages");
    // A write waits for a reader at work no longer than for a trigger's code: here not at all.
    let mut options = DatabaseOpenOptions::default();
    options.callback_wait = Some(Duration::ZERO);
    let db = support::open_with(&folder, options).unwrap();
    support::declare_current_only(&db);
    support::insert_together(&db, 1..=ROWS);
    let flip = |n: u32| format!("UPDATE t SET tag = tag {} 1", ["+", "-"][(n % 2) as usize]);
    (0..2).for_each(|n| drop(support::run(&db, &flip(n))));
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    (0..8).for_each(|n| drop(support::run(&db, &flip(n))));
    let mut reader = scanner_stopped_inside_its_scan(test, &folder, ROWS);
    let refused = (0..8).find_map(|n| db.execute(&flip(n), &params! {}).err());
    let names_the_reader = "a reader on an older commit holds the freed space; end that reader or \
                            raise the disk limit";
    assert!(
        matches!(&refused, Some(Error::DiskLimitExceeded { help, .. }) if help.to_string() == names_the_reader),
        "a reader that stands still keeps its pages, so the write is refused and names it: \
         {refused:?}"
    );
    // The reader was told while it stood still: it gives no rows, and says why.
    reader.tell("go");
    reader.expect("ended for a write");
    reader.end();
    support::cycle(&db);
    support::run(&db, &flip(0));
}

#[test]
fn a_replaced_grouping_is_freed_when_its_last_reader_goes() {
    // 1,000 vectors of 512 numbers, half a MiB of blocks at a byte a number, are grouped;
    // 500 more make a regrouping due, which replaces them. A reader holds the first IVF
    // through the switch while new searches use the second, and then lets go. The replaced
    // blocks are some twelfth of the file while held, more than the twentieth the bound
    // below allows to stay free, so a file that kept them would fail it.
    const DIMENSION: usize = 512;
    let folder = support::folder("replaced-ivf");
    let db = support::open(&folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::declare_docs(&db, DIMENSION, "INDEXING_THRESHOLD 1000");
    support::load_docs(&db, 1..=1000, "a", |n| support::gathered(n, DIMENSION));
    support::index_all(&db);
    let first = support::whole(&support::the_partition(&db), "durable_vector_bytes") as u64;
    let held = db.transaction().expect("a reader of the first IVF");
    support::load_docs(&db, 1001..=1500, "a", |n| support::gathered(n, DIMENSION));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let mut states = Vec::new();
    while states.len() < 100 && states.last().is_none_or(|state| state != "idle") {
        db.step_background_work().expect("one step");
        states.push(support::word(
            &support::the_partition(&db),
            "maintenance_state",
        ));
    }
    assert!(states.contains(&"building".to_owned()), "{states:?}");
    let indexed = support::by_mode(None, "INDEXED", 10);
    let q = support::gathered(97_000, DIMENSION);
    assert_eq!(support::answer(&db, &indexed, &q).rows().len(), 10);
    assert_eq!(support::int(&held, "SELECT COUNT(*) FROM docs"), 1000);
    let while_held = support::data_file(&folder);
    let newer = db.read_session(Default::default()).unwrap();
    drop(held);
    support::maintenance(&db);
    // The replaced IVF's blocks are free once the reader goes, and maintenance gives free
    // pages back until under a twentieth of the file is free (STOP_RATIO 0.05).
    let end = support::data_file(&folder);
    assert!(
        end + first <= while_held + while_held / 20,
        "the file went from {while_held} to {end} bytes after the reader of {first} bytes of \
         replaced blocks let go"
    );
    assert_eq!(support::int(&newer, "SELECT COUNT(*) FROM docs"), 1500);
}

#[test]
fn rows_deleted_under_a_reader_return_their_file_when_it_ends_cycle_after_cycle() {
    let folder = support::folder("freed-under-reader");
    let db = support::open(&folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::declare_current_only(&db);
    let mut ends = Vec::new();
    for _ in 0..5 {
        support::insert_together(&db, 1..=2000);
        let full = support::data_file(&folder);
        let held = db.transaction().expect("a reader of the full table");
        support::run(&db, "DELETE FROM t");
        drop(held);
        support::maintenance(&db);
        ends.push(support::data_file(&folder));
        assert!(
            ends[ends.len() - 1] < full / 2,
            "deleted rows keep their pages: {ends:?}"
        );
    }
    // 5%, or one page where 5% is under a page, within the section's 10% ceiling.
    let (first, grown) = (ends[0] / 4096, ends[4] / 4096);
    assert!(
        grown <= first + (first / 20).max(1) && grown <= first + first / 10,
        "the file grew {first} to {grown} pages: {ends:?}"
    );
}
