//! Sealing and grouping: vectors move from pending lists into blocks and groups in bounded cycles,
//! while a reader in another process searches and gets the answer of one commit every time.

use crate::support;
use crate::support::vectors_maintenance::*;
use contextdb::{Database, DatabaseOpenOptions, JobName, JobState, Value, WaitsFor, params};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use support::{Child, Run, count};

include!("maintenance/sealing_and_worker.rs");

include!("maintenance/store_size.rs");

include!("maintenance/ivf_builds.rs");

include!("maintenance/compaction_and_limits.rs");
