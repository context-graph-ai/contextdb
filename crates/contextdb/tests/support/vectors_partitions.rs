//! Shared by `behaviour/vectors/partitions.rs` and `operation_counts/vectors/partitions.rs`.

use crate::support;
use contextdb::{Database, DatabaseOpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The store in `folder` opened through a door that adds up the bytes read from its file, and
/// the bytes the open itself read.
pub fn open_counting_reads(folder: &Path) -> (Database, Arc<AtomicU64>, u64) {
    let (storage, bytes) = support::counting_bytes_read();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    let db = support::open_with(folder, options).expect("open with a counting door");
    let opened = bytes.load(Ordering::SeqCst);
    (db, bytes, opened)
}
