//! Sealing: vectors move from pending lists into blocks only when a maintenance cycle is
//! called, a bounded number in each cycle; a reader in another process searches while the
//! writer seals and gets the answer of one commit every time; and a small store of fixed
//! content stays within the size that was recorded for it.

mod support;
#[path = "support/vecmaint.rs"]
mod vecmaint;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use contextdb::{
    Database, DatabaseOpenOptions, JobName, JobState, QueryResult, Value, WaitsFor, params,
};

use support::{Child, Run, count};

include!("vectors_maintenance/sealing_and_worker.rs");

include!("vectors_maintenance/store_size.rs");

include!("vectors_maintenance/ivf_builds.rs");

include!("vectors_maintenance/compaction_and_limits.rs");
