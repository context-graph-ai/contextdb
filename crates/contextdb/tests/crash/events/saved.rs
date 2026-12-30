//! Kills, failed writes and damaged files for the subject of `behaviour/events/saved.rs`.

use crate::support;
use crate::support::saved_events::*;
use contextdb::{Error, Value};
use support::Run;

/// A closed store whose one row event keeps its body in slices: the row `sliced-row` of
/// 4,096 letters that do not compress, routed to a sink.
fn store_with_a_sliced_row_event(name: &str) -> std::path::PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE wide (id TEXT PRIMARY KEY, note TEXT)",
        "CREATE EVENT TYPE made WHEN INSERT ON wide",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE r EVENT made TO out",
    ]);
    let letter = |at: u32| char::from(b'a' + (at.wrapping_mul(2_654_435_761) >> 24) as u8 % 26);
    let note: String = (0..4096).map(letter).collect();
    let insert = "INSERT INTO wide VALUES ('sliced-row', $note)";
    let params = [("note".to_owned(), Value::Text(note))].into();
    db.execute(insert, &params).expect("insert the row");
    support::close(db);
    folder
}

#[test]
fn a_damaged_saved_event_is_reported_as_damage_by_verify() {
    // The setting's saved event with its last byte cut off; and a row event whose body is kept
    // in slices, the length it records of the body made 2^64 - 1 bytes, more than a count of the
    // event's bytes holds. Each is changed through the storage library itself, so that its page
    // checks still pass and the damage is the event's alone.
    let damaged = |folder: std::path::PathBuf, text: &[u8], change: fn(&mut Vec<u8>)| {
        support::raw::change_saved_event(&folder, text, change);
        let db = support::open(&folder);
        match db.verify().map(drop) {
            Err(Error::StoreCorrupted { path, reason }) => {
                assert_eq!(path, folder);
                assert!(
                    reason.to_string().contains("event"),
                    "the damage is named as the saved event's: {reason}"
                );
            }
            other => panic!(
                "a saved event whose bytes are damaged must be reported as damage by verify, \
                 but verify gave {other:?}"
            ),
        }
    };
    let cut = store_with_saved_events("saved-events-damaged");
    let last_cut = |bytes: &mut Vec<u8>| bytes.truncate(bytes.len() - 1);
    damaged(cut, b"statement_statistics_limit", last_cut);
    let sliced = store_with_a_sliced_row_event("saved-events-sliced-past-a-count");
    damaged(sliced, b"sliced-row", |bytes| {
        let at = bytes.len() - 16;
        bytes[at..at + 8].copy_from_slice(&u64::MAX.to_le_bytes());
    });
}

#[test]
fn a_saved_ratio_that_is_no_fraction_from_0_to_1_is_damage_to_verify_and_show_events() {
    // A ratio setting is saved as its fraction, the last 8 bytes of its event. In place of 0.2,
    // each number `SET` refuses as a ratio is damage that verify and `SHOW EVENTS` report.
    for (at, ratio) in [f64::NAN, f64::INFINITY, -0.5, 1.5].into_iter().enumerate() {
        let folder = support::folder(&format!("saved-events-ratio-{at}"));
        let db = support::open(&folder);
        support::run(&db, "SET STORAGE_COMPACTION START_RATIO 0.2");
        support::close(db);
        support::raw::change_saved_event(&folder, b"storage_compaction_start_ratio", |bytes| {
            let fraction = bytes.len() - 8;
            assert_eq!(
                bytes[fraction..],
                0.2f64.to_le_bytes(),
                "the fraction ends the event"
            );
            bytes[fraction..].copy_from_slice(&ratio.to_le_bytes());
        });
        let db = support::open(&folder);
        let verified = db.verify().map(drop);
        let shown = db.execute("SHOW EVENTS", &Default::default()).map(drop);
        for (path, outcome) in [("verify", verified), ("SHOW EVENTS", shown)] {
            assert!(
                matches!(&outcome, Err(Error::StoreCorrupted { reason, .. }) if reason.to_string().contains("event")),
                "{path} with a saved ratio of {ratio}: {outcome:?}"
            );
        }
        support::close(db);
    }
}
