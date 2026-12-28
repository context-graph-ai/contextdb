//! The only shared test code. Each test file says `mod support;`.
//!
//! It holds what every test needs to stay exact: one store folder per test, the one way a store
//! is opened, a table whose rows are a function of their number, vectors that are a function of
//! their row's number with the answer every similarity search is held to, a storage door that
//! lets a test watch the data file, and a second process spoken to over its pipes.

// Each test program uses a part of this module; the rest would be reported as never used.
#![allow(dead_code)]

mod process;
pub mod records;
pub mod report;
pub mod workev;
pub use process::*;
pub use report::*;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use contextdb::{
    Clock, ContextId, Database, DatabaseOpenOptions, Error, EventId, Principal, QueryResult,
    ReadLimits, ReadProgress, ReadProgressObserver, ReadSession, ReadSessionOptions, ScopeLabel,
    ScopedDatabase, SinkEvent, StorageBackend, Transaction, Uuid, Value, WrapStorage, params,
};

include!("camera.rs");

// ---- folders and opening ----

/// The row a host delivery carries: its table and its values in column-name order.
pub trait RowDelivery {
    fn values(&self) -> &BTreeMap<String, Value>;
    fn table(&self) -> &str;
}

impl RowDelivery for SinkEvent {
    fn values(&self) -> &BTreeMap<String, Value> {
        match &self.payload {
            contextdb::SinkPayload::Row { values, .. } => values,
            other => panic!("a row delivery, not {other:?}"),
        }
    }

    fn table(&self) -> &str {
        match &self.payload {
            contextdb::SinkPayload::Row { table, .. } => table,
            other => panic!("a row delivery, not {other:?}"),
        }
    }
}

/// The pages a result tells, from the page cache and from the file; `None` when withheld.
pub fn pages(told: impl Into<Option<(u64, u64)>>) -> Option<(u64, u64)> {
    told.into()
}

/// An empty folder for one test, under the build's temporary directory. It is left behind when
/// the test ends, so that a failure can be looked at.
pub fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    if folder.exists() {
        fs::remove_dir_all(&folder).expect("clear the folder an earlier run left");
    }
    fs::create_dir_all(&folder).expect("create the test's folder");
    folder
}

/// The names in a folder, sorted.
pub fn listing(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| {
            entry
                .expect("read the folder")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

/// Opens a store for writing with no configuration. It must open.
pub fn open(folder: &Path) -> Database {
    open_with(folder, DatabaseOpenOptions::default()).expect("open the store for writing")
}

/// Opens a store for writing. Every test opens its stores here, so that an option every test
/// needs is set in this one place: maintenance runs only in the cycles a test calls.
pub fn open_with(folder: &Path, mut options: DatabaseOpenOptions) -> contextdb::Result<Database> {
    options.hold_background_work();
    Database::open_with_options(folder, options)
}

/// Closes a store and gives up the handle, so that the folder is free for the next open.
pub fn close(db: Database) {
    db.close().expect("close the store");
}

/// Closes a store and opens it again with no configuration.
pub fn reopen(db: Database, folder: &Path) -> Database {
    close(db);
    open(folder)
}

pub mod alter;
pub mod background_jobs;
pub mod channel_support;
pub mod copy_beside_writes;
pub mod counted_work;
pub mod damage;
pub mod definitions;
pub mod event_retention;
pub mod explain;
pub mod graph;
#[cfg(target_os = "linux")]
pub mod group_commit;
pub mod history;
pub mod kept_counts;
pub mod large_values;
pub mod long_keys;
pub mod memory_helpers;
pub mod opening;
pub mod performance_bars;
pub mod propagation;
pub mod purge_orders;
pub mod query_work;
pub mod raw;
pub mod readers;
pub mod readmem;
pub mod rules;
pub mod saved_events;
pub mod schema_shared;
pub mod show_events;
pub mod sightings;
pub mod sinks;
pub mod table_source;
pub mod updates;
pub mod vecmaint;
pub mod vecsearch;
pub mod vectors;
pub mod vectors_index;
pub mod vectors_inspection;
pub mod vectors_maintenance;
pub mod vectors_partitions;
pub mod vectors_reduced;
pub mod vectors_statements;

include!("helpers/statements_and_access.rs");

include!("helpers/fixtures.rs");

include!("helpers/vector_search.rs");

include!("helpers/inspection_and_faults.rs");

include!("helpers/jobs.rs");
