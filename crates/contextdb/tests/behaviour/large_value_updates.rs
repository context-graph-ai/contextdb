//! The right answers and refusals for the subject of `limits/memory_ceiling.rs`.

use crate::support;
use contextdb::{Value, params};

/// A large value updated twice in one transaction reads back as the last update, before the
/// commit and after a reopen. The storage library measures its own replace in its own tests.
#[test]
fn a_large_value_updated_twice_in_one_transaction_keeps_the_last() {
    const LEN: usize = 200 << 10;
    let folder = support::folder("a_large_value_updated_twice_in_one_transaction_keeps_the_last");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t(id INT PRIMARY KEY, body TEXT)");
    let a = params! { "v" => "a".repeat(LEN) };
    let b = params! { "v" => "b".repeat(LEN) };
    let tx = db.transaction().unwrap();
    tx.execute("INSERT INTO t VALUES(1,$v)", &a).unwrap();
    tx.execute("UPDATE t SET body=$v WHERE id=1", &a).unwrap();
    tx.execute("UPDATE t SET body=$v WHERE id=1", &b).unwrap();
    let expected = support::rows(&tx, "SELECT id,body FROM t");
    assert_eq!(
        expected,
        vec![vec![Value::Int64(1), support::text(&"b".repeat(LEN))]]
    );
    tx.commit().unwrap();
    let db = support::reopen(db, &folder);
    assert_eq!(support::rows(&db, "SELECT id,body FROM t"), expected);
}
