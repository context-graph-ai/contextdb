//! The memory and disk limits for the subject of `behaviour/history.rs`.

use crate::support;
use crate::support::history::*;
use contextdb::{Value, params};

/// A PURGE of kept versions of rows deleted earlier loads only the columns it tests and writes
/// its removals in bounded parts: ten thousand keys, and one key whose kept version holds an
/// 8 MiB value the condition does not read, are each erased within 16 MiB.
#[test]
fn a_purge_of_kept_versions_reads_only_what_it_tests_within_the_memory_limit() {
    let db = support::open(&support::folder("history-purge-memory"));
    support::run(&db, "CREATE TABLE many (id INTEGER PRIMARY KEY, n INTEGER)");
    for from in (0..10_000).step_by(1_000) {
        let rows: Vec<_> = (from..from + 1_000)
            .map(|id| format!("({id}, {id})"))
            .collect();
        support::run(&db, &format!("INSERT INTO many VALUES {}", rows.join(", ")));
    }
    support::run(&db, "DELETE FROM many");
    updated(&db, "wide", "", 0);
    let body = support::large_text(support::Kind::Scattered, 2, 8 << 20);
    db.execute("UPDATE wide SET body = $body", &params! { "body" => body })
        .unwrap();
    support::run(&db, "DELETE FROM wide");
    db.set_memory_limit(16 << 20).unwrap();
    for (purge, table, taken) in [
        ("PURGE FROM many WHERE n >= 0", "many", 10_000),
        ("PURGE FROM wide WHERE id = 1", "wide", 1),
    ] {
        let erased = db.execute(purge, &params! {}).unwrap().rows_affected();
        assert_eq!(erased, taken, "{purge}");
        let kept = db.row_versions(table, &[Value::Int64(1)], 4).unwrap();
        assert!(kept.rows.rows().is_empty(), "{purge}: no version left");
    }
    db.verify().expect("every address freed once");
}
