//! Test controls for the worker. They use the same jobs as an unattended open.
use super::jobs::{Job, Jobs};
use std::sync::atomic::Ordering::SeqCst;

macro_rules! counts {
    () => {
        #[cfg(any(test, feature = "test-util"))]
        pub use maintenance::test_util::{VectorCounts, WorkCounts};
    };
}
pub(crate) use counts;
macro_rules! controls {
    () => {
        #[cfg(any(test, feature = "test-util"))]
        impl DatabaseOpenOptions {
            /// Keep the worker idle until explicitly asked for work.
            pub fn hold_background_work(&mut self) -> &mut Self {
                self.held = true;
                self
            }
        }

        #[cfg(any(test, feature = "test-util"))]
        impl Database {
            /// Take one step per ready job, without waiting for responses.
            pub fn step_background_work(
                &self,
            ) -> Result<crate::maintenance::test_util::WorkCounts> {
                let open = self.opened()?;
                open.jobs().drive(&open, true)
            }
            /// Wait until every step and callback has ended and nothing can go on.
            pub fn finish_background_work(
                &self,
            ) -> Result<crate::maintenance::test_util::WorkCounts> {
                let open = self.opened()?;
                open.jobs().drive(&open, false)
            }
        }
    };
}
pub(crate) use controls;
/// Changes and work remaining after the requested steps.
#[derive(Debug, Clone, Default)]
pub struct WorkCounts {
    /// More steps can run or wait for readers.
    #[cfg(any(test, feature = "test-util"))]
    pub work_remaining: Option<bool>,
    /// Work on vector columns.
    pub vector: VectorCounts,
    /// Events delivered.
    pub delivered: Option<u64>,
    /// Rows deleted by expiry.
    pub expired_rows: Option<u64>,
    /// Versions reclaimed.
    pub versions_removed: Option<u64>,
    /// Rows and derived records removed.
    pub removed_records: Option<u64>,
    /// There is still a range of records to remove.
    #[cfg(any(test, feature = "test-util"))]
    pub dropped_records_remain: Option<bool>,
    /// A step needed more memory.
    pub memory_refused: Option<bool>,
    /// Compaction needed more disk space.
    pub compaction_disk_refused: Option<bool>,
    /// Pages moved.
    pub compacted_pages: Option<u64>,
    /// Pages read to compact the store.
    pub compaction_pages_read: Option<u64>,
    /// Pages written to compact the store.
    pub compaction_pages_written: Option<u64>,
    /// Decrease in file length.
    #[cfg(any(test, feature = "test-util"))]
    pub reclaimed_bytes: Option<u64>,
    /// Rows still referenced.
    pub deferred_rows: Option<u64>,
    /// Deliveries waiting for code or memory.
    pub deferred_deliveries: Option<u64>,
    /// What prevents compaction.
    pub compaction_waiting_on: Option<crate::maintenance::WaitsFor>,
    /// Fraction free before the step.
    pub compaction_free_ratio: Option<f64>,
    /// Pages still to classify after a crash.
    #[cfg(any(test, feature = "test-util"))]
    pub recovery_pages_remaining: Option<u64>,
    /// The failure that stopped a job.
    pub failure: Option<String>,
}

impl WorkCounts {
    pub(crate) fn defer(&mut self, n: u64) {
        self.deferred_deliveries = self.deferred_deliveries.and_then(|v| v.checked_add(n));
    }
}

/// Vectors written into blocks and partitions with work still due.
#[derive(Debug, Clone, Default)]
pub struct VectorCounts {
    /// Vectors written into blocks.
    pub maintenance_vectors_done: Option<u64>,
    /// Vectors left to write into blocks.
    #[cfg(any(test, feature = "test-util"))]
    pub maintenance_vectors_remaining: Option<u64>,
    /// Partitions needing a build.
    #[cfg(any(test, feature = "test-util"))]
    pub remaining_partitions: Option<u64>,
    /// Builds refused memory.
    #[cfg(any(test, feature = "test-util"))]
    pub stalled_partitions: Option<u64>,
}

#[cfg(any(test, feature = "test-util"))]
impl super::jobs::Jobs {
    pub(crate) fn drive(
        &self,
        open: &crate::commit::OpenStore,
        single: bool,
    ) -> crate::types::Result<WorkCounts> {
        use crate::{
            store::Read,
            system::{locked, ordered},
        };
        let before = open.store.recovery_state()?.used_bytes;
        *ordered(&self.state.counts.work) = WorkCounts {
            deferred_deliveries: Some(0),
            ..Default::default()
        };
        self.control
            .request
            .store(if single { 1 } else { 2 }, SeqCst);
        self.signal.wake();
        let mut moved = None;
        loop {
            let seen = self.signal.changes();
            if !self.control.requested() {
                // The reader may have been another job, which has ended: compaction looks again,
                // until a look moves nothing.
                let work = ordered(&self.state.counts.work);
                if single || work.compaction_waiting_on.is_none() || work.compacted_pages == moved {
                    break;
                }
                moved = work.compacted_pages;
                self.control.request.store(2, SeqCst);
                self.signal.name(crate::commit::FREED);
                continue;
            }
            self.wait(open, seen)?;
        }
        // Another program reads the jobs as they stand now.
        let _ = self.write(open, &mut locked(&self.file));
        let mut counts = std::mem::take(&mut *ordered(&self.state.counts.work));
        let now = open.store.recovery_state()?;
        counts.reclaimed_bytes = Some(before.saturating_sub(now.used_bytes));
        counts.recovery_pages_remaining = Some(now.finding.unwrap_or(0));
        let crate::commit::CommittedState { view, catalog } = open.last_committed_state()?;
        for count in [
            &mut counts.expired_rows,
            &mut counts.removed_records,
            &mut counts.versions_removed,
            &mut counts.compacted_pages,
            &mut counts.delivered,
            &mut counts.deferred_rows,
            &mut counts.compaction_pages_read,
            &mut counts.compaction_pages_written,
            &mut counts.vector.maintenance_vectors_done,
        ] {
            count.get_or_insert(0);
        }
        counts
            .deferred_deliveries
            .ok_or_else(|| view.damaged(crate::Damage::SinkPosition))?;
        let mut remaining = view.vector_number(crate::store::VectorNumber::Pending)?;
        let (mut parts, mut stalled) = (0, 0);
        for table in catalog.tables() {
            for column in &table.vectors {
                let mut memory = open.quota.lease(0, "maintenance")?;
                let n = ordered(&open.vector_totals).live(column.id);
                for w in crate::vector::unindexed_work(&view, column, &mut memory, n)? {
                    let (left, building, blocked) =
                        crate::vector::progress(&w, &view, &catalog, &mut memory, n)?;
                    remaining = remaining
                        .checked_add(left)
                        .ok_or_else(|| view.damaged(crate::Damage::VectorCount))?;
                    parts += building;
                    stalled += blocked;
                }
            }
        }
        counts.vector.maintenance_vectors_remaining = Some(remaining);
        counts.vector.remaining_partitions = Some(parts);
        counts.vector.stalled_partitions = Some(stalled);

        counts.dropped_records_remain = Some(view.has_dropped_records()?);
        // A full drive ends only after the worker has found no job ready. One that waits for a
        // reader has work left.
        counts.work_remaining = Some(
            counts.compaction_waiting_on.is_some()
                || single
                    && !super::jobs::jobs_with_work(
                        self,
                        super::jobs::Now::read(&*open.clock),
                        self.signal.notice.runs.load(SeqCst),
                    )
                    .is_empty(),
        );
        Ok(counts)
    }
}

/// What a test has asked of the worker. Nothing sets it in a release.
#[derive(Default)]
pub(super) struct Control {
    pub(super) held: bool,
    pub(super) request: std::sync::atomic::AtomicU8,
}

impl Control {
    fn request(&self) -> u8 {
        self.request.load(SeqCst)
    }
    pub(super) fn single(&self) -> bool {
        self.request() == 1
    }
    pub(super) fn requested(&self) -> bool {
        self.request() != 0
    }
}

#[derive(Default)]
pub(super) struct Counts {
    #[cfg(any(test, feature = "test-util"))]
    work: crate::system::Ordered<WorkCounts, 4>,
    #[cfg(any(test, feature = "test-util"))]
    calling: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

pub(super) struct Calling(
    #[cfg(any(test, feature = "test-util"))] std::sync::Arc<std::sync::atomic::AtomicUsize>,
);
impl Drop for Calling {
    fn drop(&mut self) {
        #[cfg(any(test, feature = "test-util"))]
        self.0.fetch_sub(1, SeqCst);
    }
}

impl super::State {
    pub(super) fn calling(&self) -> Calling {
        #[cfg(any(test, feature = "test-util"))]
        self.counts.calling.fetch_add(1, SeqCst);
        Calling(
            #[cfg(any(test, feature = "test-util"))]
            self.counts.calling.clone(),
        )
    }

    pub(super) fn count(&self, _record: impl FnOnce(&mut WorkCounts)) {
        #[cfg(any(test, feature = "test-util"))]
        _record(&mut crate::system::ordered(&self.counts.work));
        #[cfg(not(any(test, feature = "test-util")))]
        let _ = &self.counts;
    }
}

/// In a single step, give each job that was ready at the start a turn in
/// priority order, including when there is room for only one stack.
#[derive(Default)]
pub(super) struct Steps(#[cfg(any(test, feature = "test-util"))] Option<Vec<Job>>);
impl Steps {
    pub(super) fn select(&mut self, _jobs: &Jobs, _ready: &mut Vec<Job>, _alone: bool) {
        #[cfg(any(test, feature = "test-util"))]
        {
            if _jobs.control.held && _jobs.state.vacuum_requested() {
                _ready.retain(|j| matches!(j, Job::FreePageRecovery(_) | Job::Compaction(_)));
            }
            if !_jobs.control.single() {
                return;
            }
            let first = self.0.get_or_insert_with(|| _ready.clone());
            _ready.retain(|job| first.contains(job));
            if !_alone {
                _ready.clear();
            } else {
                _ready.truncate(1);
                if let Some(job) = _ready.first() {
                    first.retain(|j| j != job);
                }
            }
        }
    }

    pub(super) fn finish(&mut self, _jobs: &Jobs, _idle: bool, _seen: u64) {
        #[cfg(any(test, feature = "test-util"))]
        if _jobs.control.requested()
            && _idle
            && !_jobs.writing.load(SeqCst)
            && (_jobs.control.single() || _jobs.state.counts.calling.load(SeqCst) == 0)
            && _jobs.signal.changes() == _seen
        {
            self.0 = None;
            _jobs.control.request.store(0, SeqCst);
            _jobs.signal.changed();
        }
    }
}
