//! What one read may take: `ReadLimits { result_rows, work, .. }`, what stops it, and what it has
//! cost.

use std::cell::{Cell, OnceCell};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::row_visibility::{self, Reader};
use super::{QueryResult, Statements};
use crate::memory::{Owned, Quota};
use crate::schema::Catalog;
use crate::store::{Read as _, View};
use crate::system::{Clock, MachineClock, Signal};
use crate::types::{Error, MemoryLimit, Result, VerifyReport};
use crate::user_texts::{OpenOption, WhyUnused};

/// The limits of one reading session; reaching a limit exactly is allowed. Result, work,
/// time, memory, cursor and table limits are enforced. `None` is no limit; `memory` says it with
/// `MemoryLimit::Unlimited`.
#[derive(Clone, Debug)]
pub struct ReadLimits {
    /// Most rows returned per statement; default 500.
    pub result_rows: Option<u64>,
    /// Most result bytes per statement; default 4 MiB.
    pub result_bytes: Option<u64>,
    /// The caller measures what it prints of `declaration`, `table_names` and `event_bus_status`.
    pub caller_checks_metadata: bool,
    /// Most [`QueryResult::rows_examined`] plus [`QueryResult::distance_evaluations`] of one
    /// statement; none unless declared.
    pub work: Option<u64>,
    /// Most active time per statement; default 5 seconds. For a request sent to the process that
    /// writes, the most time its answer is waited for.
    pub statement_timeout: Option<Duration>,
    /// Session memory; `MemoryLimit::Default` means 16 MiB. A session opened through a `Database`
    /// whose limit is below 64 MiB gets a quarter of that limit, 4 MiB at least, and then no page
    /// cache unless `cache_share` asks for one.
    /// A finite limit sizes caches from the limit. The floor is the sum of four terms: the
    /// allowance, the page cache counted with its bookkeeping, the plan cache and the room of one
    /// check, 11,018,240 bytes with no cache share.
    pub memory: MemoryLimit,
    /// Percent of `memory` given to the page cache, 0 to 100; absent keeps a quarter, 8 MiB at least.
    /// With no memory limit, any non-zero share gives 8 MiB.
    pub cache_share: Option<u64>,
    /// Rows a cursor fetch given no count returns at most; default 100.
    pub cursor_page_rows: u64,
    /// Most bytes one cursor page holds; default 1 MiB.
    pub cursor_page_bytes: u64,
    /// How long a cursor may go unfetched; default 300 seconds.
    pub cursor_idle: Option<Duration>,
    /// How long a cursor may stay open; default 1,800 seconds.
    pub cursor_lifetime: Option<Duration>,
    pub tables: Option<BTreeSet<String>>,
}
impl Default for ReadLimits {
    fn default() -> Self {
        Self {
            result_rows: Some(500),
            result_bytes: Some(4 << 20),
            caller_checks_metadata: false,
            work: None,
            statement_timeout: Some(Duration::from_secs(5)),
            memory: MemoryLimit::Default,
            cache_share: None,
            cursor_page_rows: 100,
            cursor_page_bytes: 1 << 20,
            cursor_idle: Some(Duration::from_secs(300)),
            cursor_lifetime: Some(Duration::from_secs(1_800)),
            tables: None,
        }
    }
}
/// No limit at all: the writer's own statements and what the engine reads for itself.
static UNLIMITED: ReadLimits = ReadLimits {
    result_rows: None,
    result_bytes: None,
    caller_checks_metadata: false,
    work: None,
    statement_timeout: None,
    memory: MemoryLimit::Unlimited,
    cache_share: None,
    cursor_page_rows: u64::MAX,
    cursor_page_bytes: u64::MAX,
    cursor_idle: None,
    cursor_lifetime: None,
    tables: None,
};
/// The part of a read described by a progress report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPhase {
    Executing,
}
/// Progress reported inline; bytes are the existing assembled-row memory charge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadProgress {
    pub phase: ReadPhase,
    pub rows: u64,
    pub bytes: u64,
    /// The statement's [`QueryResult::rows_examined`] plus
    /// [`QueryResult::distance_evaluations`] so far.
    pub work: u64,
    /// Active time of the statement so far.
    pub active: Duration,
}
/// Receives progress before the read returns. Observer work is part of the read's cost.
pub trait ReadProgressObserver: Send + Sync {
    fn progress(&self, progress: ReadProgress);
    /// Receives final totals once, including reads shorter than one reporting interval.
    fn completed(&self, _totals: ReadProgress) {}
    /// A `PURGE` erased rows that `export_snapshot` was copying: the copy starts over on a newer
    /// commit, now for the `times`th time.
    fn copy_starts_over(&self, _times: u64) {}
}

/// What ends a read before its last row.
#[derive(Clone, Copy)]
pub(crate) enum Stop<'a> {
    /// The count of cancels moves away from the number it had when the statement began.
    Cancel(&'a AtomicU64, u64),
    /// The store in this folder is closing.
    Closing(&'a Signal, &'a Path),
    /// Nothing: the read runs to its end.
    Never,
}
impl<'a> Stop<'a> {
    /// A cancel from now on.
    pub(crate) fn from_now(cancels: &'a AtomicU64) -> Self {
        Self::Cancel(cancels, cancels.load(Ordering::Relaxed))
    }
}

/// The most bytes read, and the bytes a row counts for beside its own, between two looks at
/// the stop: a look at the latest every 64 KiB or 1,024 rows.
const LOOK: u64 = 64 << 10;
const ROW: u64 = LOOK / 1024;

/// One statement: who runs it, what can end it early, and what it has cost.
pub(crate) struct Work<'a> {
    pub(crate) reader: &'a Reader,
    pub(crate) breaker: Breaker<'a>,
    pub(super) measurements: Measurements,
}

/// What can end a statement before its last row: its stop and its limits.
pub(crate) struct Breaker<'a> {
    pub(super) limits: &'a ReadLimits,
    clock: &'a dyn Clock,
    stop: Stop<'a>,
    /// What a session's statement reads, once it has it: a write can end it.
    view: Option<&'a OnceCell<View>>,
    /// The bytes read since the last look at the stop.
    unlooked: Cell<u64>,
    started: Duration,
    observer: Option<&'a dyn ReadProgressObserver>,
}

/// What a statement has cost.
#[derive(Default)]
pub(crate) struct Measurements {
    /// The rows and bytes of its answer.
    pub(super) rows: Cell<u64>,
    pub(super) bytes: Cell<u64>,
    /// The rows read that the caller may know of.
    pub(super) examined: Cell<u64>,
    /// Every other row read for the statement.
    pub(super) others: Cell<u64>,
    /// The distances worked out for a vector search.
    pub(super) evaluations: Cell<u64>,
    /// The pages of a session's cache, with their counts when the statement began.
    pages: Option<((u64, u64), crate::store::PageCacheCounts)>,
    /// The index the statement's path left unused, with why, for the record of statements.
    pub(super) unused: OnceCell<(String, WhyUnused)>,
}

/// What a `SHOW` or a `RESET` is answered from beside the store.
pub(crate) struct Reports<'a> {
    pub(crate) statements: Option<&'a Statements>,
    /// The whole-store check `SHOW CONTENT_SIZE` reports from.
    pub(crate) verify: Verify,
    /// Whether a sink has code connected, for `SHOW SINKS`; `None` where no writer is known.
    pub(crate) connected: Option<Connected<'a>>,
    /// Whether a live writer can dispatch schedules for this report.
    pub(crate) status_mode: crate::types::StatusMode,
    pub(crate) settings: Option<Settings<'a>>,
    /// The bytes of the empty pages of `data`, for `SHOW DISK_LIMIT`; `None` where no writer is
    /// known, who alone can count them.
    pub(crate) empty_bytes: Option<&'a dyn Fn() -> Result<Option<u64>>>,
    /// The limits a session's page cache is made from, for `SHOW READ_CACHE_SHARE`.
    pub(crate) limits: Option<&'a ReadLimits>,
}

impl<'a> Work<'a> {
    pub(crate) fn new(
        reader: &'a Reader,
        limits: &'a ReadLimits,
        clock: &'a dyn Clock,
        stop: Stop<'a>,
        observer: Option<&'a dyn ReadProgressObserver>,
    ) -> Self {
        // A read with no time limit and no observer asks the clock nothing.
        let started = match (limits.statement_timeout, observer) {
            (None, None) => Duration::ZERO,
            _ => clock.monotonic(),
        };
        let breaker = Breaker {
            limits,
            clock,
            stop,
            view: None,
            unlooked: Cell::new(0),
            started,
            observer,
        };
        Self {
            reader,
            breaker,
            measurements: Measurements::default(),
        }
    }
    /// A read under no limit, which only `stop` ends early.
    pub(crate) fn unlimited(reader: &'a Reader, stop: Stop<'a>) -> Self {
        Self::new(reader, &UNLIMITED, &MachineClock, stop, None)
    }
    /// What the engine reads for itself, with no reader who asks.
    pub(crate) fn engine(stop: Stop<'a>) -> Self {
        Self::unlimited(&row_visibility::ADMIN, stop)
    }
    /// Counts the pages the reader's cache serves from here on.
    pub(crate) fn paged(mut self, pages: crate::store::PageCacheCounts) -> Self {
        self.measurements.pages = Some((pages.counts(), pages));
        self
    }
    /// Looks from time to time whether the view that will stand here still holds.
    pub(crate) fn of(mut self, view: &'a OnceCell<View>) -> Self {
        self.breaker.view = Some(view);
        self
    }
    /// The last look at the stop of a session's statement, whose observer is given its totals.
    pub(crate) fn completed<T>(&self, result: Result<T>) -> Result<T> {
        self.breaker.report_progress(&self.measurements);
        let admitted = self.breaker.check_not_canceled();
        if let Some(observer) = self.breaker.observer {
            observer.completed(self.breaker.progress(&self.measurements));
        }
        result.and_then(|value| {
            admitted?;
            self.breaker.check_not_canceled()?;
            Ok(value)
        })
    }
    /// Ends the statement: its result is given what the caller may know of its cost, and the
    /// whole cost is for the record of statements.
    pub(crate) fn finish(
        self,
        result: Result<QueryResult>,
        quota: &Quota,
    ) -> (Result<QueryResult>, Measurements) {
        let cost = self.measurements;
        let result = result.map(|result| {
            let result = QueryResult {
                rows_examined: cost.examined.get(),
                distance_evaluations: cost.evaluations.get(),
                pages: cost.cached(),
                ..result
            };
            result.measured(quota, self.reader)
        });
        (result, cost)
    }
    /// Ends a statement that has no result of rows.
    pub(crate) fn spent(self) -> Measurements {
        self.measurements
    }
}

impl Measurements {
    /// Pages found in the cache and pages read from the file since the statement began.
    fn cached(&self) -> Option<(u64, u64)> {
        let ((hits, reads), pages) = self.pages.as_ref()?;
        let now = pages.counts();
        Some((now.0 - hits, now.1 - reads))
    }
    /// The rows and distances a limit of work is held to.
    pub(super) fn work(&self) -> u64 {
        self.examined.get().saturating_add(self.evaluations.get())
    }
    /// Rows given, every row examined and distance evaluations, for the record of statements.
    pub(crate) fn counts(&self) -> [u64; 3] {
        let examined = self.examined.get().saturating_add(self.others.get());
        [self.rows.get(), examined, self.evaluations.get()]
    }
}

impl Breaker<'_> {
    fn progress(&self, cost: &Measurements) -> ReadProgress {
        ReadProgress {
            phase: ReadPhase::Executing,
            rows: cost.rows.get(),
            bytes: cost.bytes.get(),
            work: cost.work(),
            active: self.active(),
        }
    }
    fn active(&self) -> Duration {
        self.clock.monotonic().saturating_sub(self.started)
    }
    /// Gives the observer, when the session has one, what the statement has cost so far.
    pub(super) fn report_progress(&self, cost: &Measurements) {
        if let Some(observer) = self.observer {
            observer.progress(self.progress(cost));
        }
    }
    /// Refuses a statement that is cancelled, whose store is closing or whose time is up.
    pub(crate) fn check_not_canceled(&self) -> Result<()> {
        self.unlooked.set(0);
        match self.stop {
            Stop::Cancel(cancels, begun) if cancels.load(Ordering::Relaxed) != begun => {
                return Err(Error::QueryCanceled);
            }
            Stop::Closing(signal, folder) if signal.stopped() => {
                let path = folder.to_path_buf();
                return Err(Error::StoreClosed { path });
            }
            _ => {}
        }
        if self
            .limits
            .statement_timeout
            .is_some_and(|limit| self.active() > limit)
        {
            return Err(Error::StatementTimeout);
        }
        Ok(())
    }
    /// Looks at the stop once enough has been read since the last look.
    pub(crate) fn passed(&self, rows: u64, bytes: u64) -> Result<()> {
        self.unlooked.set(self.unlooked.get() + rows * ROW + bytes);
        match self.unlooked.get() < LOOK {
            true => Ok(()),
            false => self.look(),
        }
    }
    /// Refuses as `check_not_canceled` does, and a statement whose view a `PURGE` or a write has
    /// ended. Asked every 1,024 rows or 64 KiB, for it asks the system.
    pub(super) fn look(&self) -> Result<()> {
        self.check_not_canceled()?;
        let view = self.view.and_then(OnceCell::get);
        view.map_or(Ok(()), |view| view.valid())
    }
    /// Looks once more when something was read since the last look.
    pub(crate) fn last_look(&self) -> Result<()> {
        match self.unlooked.get() {
            0 => Ok(()),
            _ => self.check_not_canceled(),
        }
    }
}
pub(crate) fn check_read_limit(option: OpenOption, actual: u64, limit: Option<u64>) -> Result<()> {
    match limit.filter(|limit| actual > *limit) {
        Some(value) => Err(Error::ReadLimitExceeded { option, value }),
        None => Ok(()),
    }
}

/// The settings of a writing handle as they stand, read only when a `SHOW` of a setting asks.
pub(crate) type Settings<'a> = &'a dyn Fn() -> Result<(View, crate::types::Ceiling)>;

/// The whole-store check `SHOW CONTENT_SIZE` reports from.
pub(crate) type Verify = fn(&View, &Catalog, &Quota) -> Result<Owned<VerifyReport>>;

/// Whether a sink has code connected, asked by declaration. A session that knows of no running writer
/// gives none, and the report prints NULL.
pub(crate) type Connected<'a> = &'a dyn Fn(&crate::types::SinkDecl) -> bool;
