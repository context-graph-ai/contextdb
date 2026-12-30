//! Shared by `behaviour/events/saved.rs` and `crash/events/saved.rs`.

use crate::support;
use support::Run;

/// A closed store whose commits saved six events: the `CREATE TABLE`'s commit and schema event,
/// an `INSERT`'s commit, a `SET`'s commit and setting event, and a transaction's commit.
pub fn store_with_saved_events(name: &str) -> std::path::PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT)",
        "INSERT INTO ledger VALUES (1, 'first')",
        "SET STATEMENT_STATISTICS_LIMIT 777",
    ]);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "INSERT INTO ledger VALUES (2, 'second')");
    support::run(&tx, "INSERT INTO ledger VALUES (3, 'third')");
    tx.commit().expect("commit two rows together");
    support::close(db);
    folder
}
