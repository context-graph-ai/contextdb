//! The background worker starts independent jobs. Only a job takes a step or saves work.
//! Verification and export read one committed view and change nothing.
mod background_worker;
mod compaction;
mod event_delivery;
mod expired_rows;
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
pub(crate) use jobs::Jobs;
pub use jobs::{Failure, JobName, JobState, MaintenanceJob, WaitsFor};
pub use user_code::ReportedFailure;
pub(crate) use verify::verify;

use crate::{store::Read, types::Result};
use std::sync::{Mutex, atomic::AtomicBool};

/// Work remembered between runs. No job sees the worker's list.
#[derive(Default)]
pub(crate) struct State {
    last_sweep: Mutex<Option<std::time::SystemTime>>,
    expiry: Mutex<std::collections::BTreeMap<crate::store::TableId, expired_rows::Scan>>,
    released: AtomicBool,
    vacuum: Mutex<compaction::Vacuum>,
    due: Mutex<Vec<(Vec<crate::vector::Work>, crate::memory::Lease)>>,
    counts: test_util::Counts,
    calls: std::sync::Arc<crate::system::Threads>,
}

pub(crate) use event_delivery::skip_event;

/// What a snapshot copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ExportReport {
    /// The source commit held throughout the copy.
    pub snapshot_tx: crate::TxId,
    /// Physical records copied, including slices and metadata, rather than logical rows.
    pub records: u64,
    /// Length of the completed destination data file, including physical page overhead.
    pub bytes_written: u64,
}

/// Validates and copies the same pinned moment through the store's bounded writer.
pub(crate) fn export(
    view: &crate::store::View,
    dest: &std::path::Path,
    quota: &crate::memory::Quota,
    id: crate::types::StoreId,
) -> Result<ExportReport> {
    let quota = quota.for_statement();
    let catalog = crate::schema::Catalog::load(view, &quota)?;
    verify(view, &catalog, &quota)?;
    let (records, bytes_written) = crate::store::Store::copy_view(view, dest, &quota, id)?;
    Ok(ExportReport {
        snapshot_tx: view.commit(),
        records,
        bytes_written,
    })
}
