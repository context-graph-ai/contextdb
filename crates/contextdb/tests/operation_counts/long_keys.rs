//! The operations counted for the subject of `behaviour/long_keys.rs`.

use crate::support;
use crate::support::long_keys::*;
use contextdb::{Database, params};
use support::Kind;

#[test]
fn a_row_whose_indexed_value_is_60_000_bytes_is_stored_and_found_reading_one_row() {
    const LEN: usize = 60_000;
    let folder = support::folder("long-indexed-values");
    let db = support::open(&folder);
    declare_anchors(&db);
    // Ten values of 60,000 bytes that differ from their first byte on, and short ones beside.
    let text = |id: i64| support::large_text(Kind::Scattered, id, LEN);
    for id in 1..=10 {
        insert_anchor(&db, id, &text(id))
            .expect("a row with a value of 60,000 bytes in three indexes");
        insert_anchor(&db, 100 + id, &format!("short-{id}")).expect("a short row");
    }
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM anchors"), 20);

    let check = |db: &Database| {
        for id in 1..=10 {
            assert_found_by_value(db, &text(id), &[id], &format!("the value of row {id}"));
            assert_found_by_value(db, &format!("short-{id}"), &[100 + id], "a short value");
        }
        // A value of the same length that no row holds finds nothing and reads nothing.
        assert_found_by_value(db, &text(11), &[], "a value no row holds");
        // The value comes back byte for byte.
        let stored = support::rows(db, "SELECT body, value FROM anchors WHERE id = 3");
        support::assert_text_is(&stored[0][0], &text(3), "the body of row 3");
        support::assert_text_is(&stored[0][1], &text(3), "the value of row 3");
    };
    check(&db);

    // An UPDATE moves the row to its new value in every index, and a DELETE takes it out.
    db.execute(
        "UPDATE anchors SET body = $text, sole = $text, value = $text, identity_value = $text WHERE id = 1",
        &params! { "text" => text(11) },
    )
    .expect("change a long value");
    assert_found_by_value(&db, &text(1), &[], "the value row 1 held");
    assert_found_by_value(&db, &text(11), &[1], "the value row 1 holds now");
    db.execute(
        "UPDATE anchors SET body = $text, sole = $text, value = $text, identity_value = $text WHERE id = 1",
        &params! { "text" => text(1) },
    )
    .expect("change it back");
    support::run(&db, "DELETE FROM anchors WHERE id = 10");
    assert_found_by_value(&db, &text(10), &[], "the value of the deleted row");
    insert_anchor(&db, 10, &text(10)).expect("insert the row again");

    // An index declared over rows that are already there holds them the same way.
    support::run(&db, "CREATE INDEX anchors_value ON anchors (value, id)");
    let found = db
        .execute(
            "SELECT id FROM anchors WHERE value = $text",
            &params! { "text" => text(5) },
        )
        .expect("look a row up through the new index");
    assert_eq!((ids(&found), found.rows_examined()), (vec![5], 1));

    check(&support::reopen(db, &folder));
}
