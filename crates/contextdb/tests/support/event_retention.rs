//! Shared by `behaviour/events/retention.rs` and `operation_counts/events/retention.rs` and `limits/events/retention.rs`.

use crate::support;
use contextdb::Database;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use support::Run;

#[track_caller]
pub fn verify_and_close(db: Database) {
    db.verify().expect("sound");
    support::close(db);
}

pub const DENIED_EVENTS: &str = "SHOW EVENTS WHERE type = 'access.denied' LIMIT 1000";

pub fn smallest_writer(folder: &Path) -> Database {
    let limit = support::opening::opening_charge(folder, None) + support::limit_commit_bytes();
    support::open_limited(folder, limit)
}

pub fn pinned_log(name: &str) -> (Database, Arc<AtomicU64>, Arc<AtomicU64>) {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let (storage, reads) = support::counting_bytes_read();
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    options.storage = Some(storage);
    let db = support::open_with(&support::folder(name), options).unwrap();
    db.run_all(&[
        "SET EVENT_RETENTION_SIZE UNLIMITED",
        "SET EVENT_RETENTION_AGE '1 day'",
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK pinned MAX_WAITING_BYTES 1M",
        "CREATE ROUTE r EVENT made TO pinned",
        "INSERT INTO t VALUES (1)",
        "CREATE TABLE unpinned (id INTEGER PRIMARY KEY)",
        "CREATE TABLE gaps (id INTEGER PRIMARY KEY)",
        "CREATE EVENT TYPE loose WHEN INSERT ON gaps",
        "CREATE SINK unheld",
        "CREATE ROUTE loose_route EVENT loose TO unheld",
    ]);
    (db, now, reads)
}
