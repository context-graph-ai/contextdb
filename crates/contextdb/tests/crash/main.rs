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

mod purge;
#[path = "../support/mod.rs"]
mod support;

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
