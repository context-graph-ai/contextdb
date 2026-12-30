//! Shared by `behaviour/readers/sessions.rs` and `operation_counts/readers/sessions.rs` and `limits/readers/sessions.rs` and `crash/readers/sessions.rs`.

use crate::support;
use contextdb::{Error, ReadSession, Value, params};
use std::path::Path;
use std::sync::atomic::Ordering;
use support::Child;

/// Enough rows that one scan of the table reads many pages.
pub const ROWS: i64 = 2000;

pub fn child(role: support::Role) {
    match role.name.as_str() {
        "reader" => reader(&role),
        "writer" => writer(&role),
        "scanner" => scanner(&role),
        "sorter" => sorter(&role),
        other => panic!("no role {other:?} in this file"),
    }
}

/// Opens the store for reading and keeps the one session. Each time it is told `read` it checks
/// that the table holds rows 1 to n, each whole, and announces `rows <n>`.
pub fn reader(role: &support::Role) {
    let reader = support::open_reader(&role.folder, None);
    support::say("open");
    while let Some(word) = support::hear() {
        assert_eq!(word, "read");
        let rows = support::int(&reader, "SELECT COUNT(*) FROM t");
        support::assert_rows_are(&reader, 1..=rows);
        support::say(format!("rows {rows}"));
    }
}

/// Opens the store for writing, commits rows `first` to `last` one commit each, deletes the rows
/// up to `delete_to`, announces `committed <last>` and holds the store until it is ended or
/// killed.
pub fn writer(role: &support::Role) {
    let db = support::open(&role.folder);
    let (first, last) = (role.number("first") as i64, role.number("last") as i64);
    support::insert(&db, first..=last);
    support::run(
        &db,
        &format!("DELETE FROM t WHERE id <= {}", role.number("delete_to")),
    );
    support::say(format!("committed {last}"));
    support::hear();
}

/// Opens the store for reading and scans the table once. At storage read number `pause_at` of
/// that scan it announces `reading` and waits for a line; with `pause_at=0` it never stops.
/// The scan must return rows 1 to `rows`, each whole. Then it announces `scanned <rows>`, how
/// many storage reads the scan took as `reads <n>`, and what the session's next statement
/// counts as `now <n>`.
pub fn scanner(role: &support::Role) {
    let rows = role.number("rows") as i64;
    let (reader, scanning, reads) = support::reader_pausing(role);
    scanning.store(true, Ordering::SeqCst);
    let seen = reader.execute(support::SCAN, &params! {});
    scanning.store(false, Ordering::SeqCst);
    if let Err(Error::ReadEndedForWrite {
        held: contextdb::HeldByRead::OldRows,
    }) = seen
    {
        return support::say("ended for a write");
    }
    let seen = seen.unwrap().rows().to_vec();
    let wanted: Vec<Vec<Value>> = (1..=rows).map(support::row).collect();
    support::assert_same_rows(&seen, &wanted, "the rows of the moment the scan began at");

    support::say(format!("scanned {rows}"));
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
    support::say(format!(
        "now {}",
        support::int(&reader, "SELECT COUNT(*) FROM t")
    ));
}

/// Opens the store for reading under 16 MiB and sorts the 48 half-mebibyte bodies of `big`,
/// which moves them to a store in `spill/`; at read number `pause_at` of `data` it announces
/// `reading` and waits. The sort must answer in order; then it announces `reads <n>`.
pub fn sorter(role: &support::Role) {
    let (door, counting, reads) = support::pausing_at_read(role.number("pause_at"));
    let mut options = support::reader_options(Some(16 << 20));
    options.storage = Some(door);
    let reader = ReadSession::open_with_options(&role.folder, options).unwrap();
    counting.store(true, Ordering::SeqCst);
    let ids = support::ids(&reader, "SELECT id FROM big ORDER BY body DESC");
    counting.store(false, Ordering::SeqCst);
    assert_eq!(ids, (1..=48).rev().collect::<Vec<i64>>());
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
}

/// A scanner of `rows` rows stopped halfway through the storage reads of its scan.
pub fn scanner_stopped_inside_its_scan(test: &str, folder: &Path, rows: i64) -> Child {
    support::stopped_halfway(test, &format!("scanner rows={rows}"), folder).1
}
