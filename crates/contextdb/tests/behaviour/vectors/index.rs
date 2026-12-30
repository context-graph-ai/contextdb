//! The index of a VECTOR column: a partition of a column that is large enough is cut into
//! groups, and a search under INDEXED, or under AUTO from `INDEXING_THRESHOLD` vectors on, looks at
//! the nearest groups first. Every row it returns has its true distance; a column below its
//! size is searched whole and pays nothing; and INDEXED is refused by name where the index
//! cannot serve the statement.

use crate::support;
use crate::support::vecsearch;
use crate::support::vectors_index::*;
use contextdb::{Error, QueryResult, ReadSession, Value, params};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use support::{Run, count};

include!("index/modes.rs");

include!("index/filtering.rs");

include!("index/distance_bounds.rs");
