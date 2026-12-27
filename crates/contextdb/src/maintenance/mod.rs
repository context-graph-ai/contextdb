//! The background worker starts independent jobs. Only a job takes a step or saves work.
//! Verification and export read one committed view and change nothing.
mod background_worker;
mod compaction;
mod event_delivery;
mod expired_rows;
mod export;
mod free_page_recovery;
mod jobs;
mod remove;
mod schedules;
pub(crate) mod test_util;
mod user_code;
mod vector_builds;
mod verify;

pub use crate::types::{ContentSize, VerifyReport};
pub(crate) use background_worker::BackgroundWorker;
pub use export::ExportReport;
pub(crate) use export::export;
pub(crate) use jobs::Jobs;
pub use jobs::{Failure, JobName, JobState, MaintenanceJob, WaitsFor};
pub use user_code::ReportedFailure;
pub(crate) use verify::verify;

use std::sync::{Mutex, atomic::AtomicBool};

/// Work remembered between runs. No job sees the worker's list.
#[derive(Default)]
pub(crate) struct State {
    last_sweep: Mutex<Option<std::time::Duration>>,
    expiry: Mutex<std::collections::BTreeMap<crate::store::TableId, expired_rows::Scan>>,
    released: AtomicBool,
    /// The shortest file since compaction began, and the walks since that left it no shorter.
    walks: Mutex<Option<(u64, u32)>>,
    vacuum: Mutex<compaction::Vacuum>,
    due: Mutex<Vec<(Vec<crate::vector::Work>, crate::memory::Lease)>>,
    counts: test_util::Counts,
    calls: std::sync::Arc<crate::system::Threads>,
}

pub(crate) use event_delivery::skip_event;
