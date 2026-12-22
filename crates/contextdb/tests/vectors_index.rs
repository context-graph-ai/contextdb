//! The index of a VECTOR column: a partition of a column that is large enough is cut into
//! groups, and a search under INDEXED, or under AUTO from `INDEXING_THRESHOLD` vectors on, looks at
//! the nearest groups first. Every row it returns has its true distance; a column below its
//! size is searched whole and pays nothing; and INDEXED is refused by name where the index
//! cannot serve the statement.

mod support;
#[path = "support/vecsearch.rs"]
mod vecsearch;
use support::{Run, count};

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use contextdb::{DatabaseOpenOptions, Error, QueryResult, ReadSession, Uuid, Value, params};

include!("vectors_index/modes.rs");

include!("vectors_index/filtering.rs");

include!("vectors_index/distance_bounds.rs");
