//! Kill and reopen: a writer killed at any storage call of a commit leaves the whole commit or
//! none of it, and the store opens again with nothing to mend by hand. That holds for a commit
//! of rows with vectors and for the commit of a maintenance cycle that seals vectors: after
//! either, every search finds exactly the vectors of the rows that are there. It holds for a
//! commit of rows that reference each other, are counted by a kept count and are indexed by
//! values too long for an index entry: the rows, the counts and the entries are there together
//! or not at all. Damage in the file is refused as damage, by name.
//!
//! A kill lands at a point the child names. The child's storage door counts the writes and
//! syncs of its data file; before call number `stop_at` it announces `stopped` and waits there,
//! and the parent kills it.

#[path = "../support/mod.rs"]
mod support;

mod background_jobs;
mod copy_beside_writes;
mod events {
    mod retention;
    mod saved;
}
#[cfg(target_os = "linux")]
mod group_commit;
mod kept_counts;
mod purge;
mod purge_orders;
mod readers {
    mod sessions;
}
mod schema_shared;
mod store;

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, Value, WrapStorage, params};

use support::{Call, Child, RowDelivery, Run, count, faulting_before_call, for_each_stop, learned};

include!("recovery/commits_and_open.rs");

include!("recovery/vectors.rs");

include!("recovery/rows_and_definitions.rs");

include!("recovery/builds_and_failures.rs");

include!("recovery/sinks_and_compaction.rs");

#[test]
fn a_kill_between_catch_up_runs_leaves_the_next_tick_due() {
    let role = support::role();
    let path = role
        .as_ref()
        .map_or_else(|| support::folder("kill-catch-up"), |r| r.folder.clone());
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    let child = role.is_some();
    let called = AtomicBool::new(false);
    options.schedule("advance", move |save| {
        if child && called.swap(true, Ordering::SeqCst) {
            support::wait_to_be_killed("first saved");
        }
        save.execute("UPDATE ticks SET calls = calls + 1", &params! {})?;
        Ok(())
    });
    if role.is_some() {
        let db = support::open_with(&path, options).unwrap();
        support::run(&db, "CREATE TABLE ticks (calls INT)");
        support::run(&db, "INSERT INTO ticks VALUES (0)");
        support::run(
            &db,
            "CREATE SCHEDULE timer EVERY 10 SECONDS EXECUTE CALLBACK advance MISSED_TICK_POLICY 'catch-up' ALL",
        );
        now.store(135, Ordering::SeqCst);
        db.finish_background_work().unwrap();
        panic!("second callback never ran");
    }
    let mut child = Child::start(
        "a_kill_between_catch_up_runs_leaves_the_next_tick_due",
        "writer",
        &path,
    );
    child.expect("first saved");
    child.kill();
    now.store(135, Ordering::SeqCst);
    let db = support::open_with(&path, options).unwrap();
    assert_eq!(support::int(&db, "SELECT calls FROM ticks"), 1);
    assert_eq!(
        support::rows(&db, "SHOW SCHEDULES")[0][2],
        Value::Int64(120_000)
    );
    db.finish_background_work().unwrap();
    assert_eq!(support::int(&db, "SELECT calls FROM ticks"), 3);
    assert_eq!(
        support::rows(&db, "SHOW SCHEDULES")[0][2],
        Value::Int64(140_000)
    );
}
