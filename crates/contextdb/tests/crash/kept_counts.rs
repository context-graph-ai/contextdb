//! Kills, failed writes and damaged files for the subject of `behaviour/kept_counts.rs`.

use crate::support;
use contextdb::Error;
use support::Run;

/// A closed store whose table `cams` keeps a count of each site and kind, the sites `a` and `b`,
/// where the count of `site`, the one group with two rows, says `rows`.
fn store_with_a_wrong_count(name: &str, site: &str, rows: u64) -> std::path::PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE cams (id INTEGER PRIMARY KEY, site TEXT, kind TEXT)",
        "CREATE INDEX cams_site_kind ON cams (site, kind)",
        "ALTER TABLE cams SET MAINTAIN COUNT (site, kind)",
        &format!("INSERT INTO cams VALUES (1, 'a', 'x'), (2, '{site}', 'x'), (3, 'b', 'x')"),
    ]);
    support::close(db);
    support::raw::change_records(&folder, "counts", |record| {
        if *record == 2_u64.to_le_bytes() {
            *record = rows.to_le_bytes().to_vec();
        }
        true
    });
    folder
}

#[test]
fn a_kept_count_that_would_fall_below_zero_is_damage_and_never_saved_as_zero() {
    let db = support::open(&store_with_a_wrong_count("kept-count-below-zero", "a", 1));
    match support::refusal(&db, "DELETE FROM cams WHERE site = 'a'") {
        Error::StoreCorrupted { reason, .. } => assert_eq!(reason, contextdb::Damage::CountShort),
        other => panic!("one counted row fewer than two deleted ones: {other:?}"),
    }
}

#[test]
fn a_damaged_count_is_told_with_its_table_and_its_columns() {
    // The first group and the last one.
    for site in ["a", "b"] {
        let folder = store_with_a_wrong_count(&format!("kept-count-damaged-{site}"), site, 7);
        match support::open(&folder).verify() {
            Err(Error::StoreCorrupted { reason, .. }) => assert_eq!(
                reason.to_string(),
                "MAINTAIN COUNT (site, kind) of cams differs from its rows"
            ),
            other => panic!("a count of 7 over the two rows of {site}: {other:?}"),
        }
    }
}
