//! The memory and disk limits for the subject of `behaviour/transactions.rs`.

use crate::support;

#[test]
fn a_delete_of_thousands_of_rows_fits_the_default_limit() {
    let db = support::open_with_rows(&support::folder("big-delete"), 1..=4096);
    support::run(&db, &format!("UPDATE t SET name = '{}'", "x".repeat(544)));
    assert_eq!(support::run(&db, "DELETE FROM t").rows_affected(), 4096);
}
