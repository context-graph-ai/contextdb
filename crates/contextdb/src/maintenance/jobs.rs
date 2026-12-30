//! Independent jobs and the state each step leaves for the worker.
use super::{
    State, compaction::*, event_delivery::*, expired_rows::ExpiredRows,
    free_page_recovery::FreePageRecovery, remove::DroppedRecords, schedules::*,
    user_code::ReportedFailure, vector_builds::*,
};
use crate::{
    commit::{self, CommitKind, CommittedState, OpenStore, ScheduleAnswer},
    events::{CallOut, Calls, SinkAnswer},
    memory::Lease,
    policy::{
        IfStopped, Kind, Priority, Then,
        background::{SINK_RUNS, only_alone},
        if_stopped,
    },
    schema::Catalog,
    sql::ast::NamedDeclaration,
    store::{JobRow, View},
    system::{self, Ordered, locked, ordered},
    types::{
        Error, Result, ScheduleDecl, ScheduleKind, SinkDecl, SinkType, Value,
        event::{Change, Commit, EventId},
    },
    user_texts::{Awaited, DiskHelp, FAILURE_CLEARED},
    vector,
};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering::SeqCst},
};
use std::time::Duration;

/// The job report is written at most this often.
const REPORT_EVERY: Duration = Duration::from_secs(1);

/// One row of SHOW MAINTENANCE_JOBS.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MaintenanceJob {
    /// Which job.
    pub job: JobName,
    /// Whether it can run and what it needs.
    pub state: JobState,
    /// Consecutive saves overtaken by another write.
    pub overtaken: u32,
    /// Latest failure in this open.
    pub last_failure: Option<String>,
    /// Items finished in this open.
    pub finished: u64,
}

/// The unit of background work.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum JobName {
    /// Recover free pages after a crash.
    FreePageRecovery,
    /// Retire events past their limits.
    OldEvents,
    /// Reclaim records left by a drop or change in history.
    DroppedRecords,
    /// Remove rows past their retention time.
    ExpiredRows { table: String },
    /// Give free space back to the disk.
    Compaction,
    /// Save counts of refused writes.
    RefusedWriteCounts,
    /// Deliver events to one sink.
    Sink { sink: String },
    /// Run a schedule or emit its tick.
    Schedule { schedule: String },
    /// Find partitions due for an index build.
    DueIndexes { table: String, column: String },
    /// Move waiting vectors into blocks.
    WaitingVectors { table: String, column: String },
    /// Build one partition’s index.
    Index {
        table: String,
        column: String,
        partition: Vec<Value>,
    },
}

pub(crate) trait EngineJob {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState>;
}

pub(crate) trait CallbackJob {
    type Answer;
    fn start_call(&self, step: &mut StepContext<'_>) -> Result<JobState>;
    fn answered(&self, store: &OpenStore) -> Option<(CallOut, Self::Answer)>;
    fn finish_call(
        &self,
        call: CallOut,
        answer: Self::Answer,
        step: &mut StepContext<'_>,
    ) -> Result<JobState>;
}

#[derive(Default)]
pub(crate) struct StepCounts {
    pub(crate) finished: u64,
    pub(crate) overtaken: u32,
    pub(crate) failure: Option<String>,
    pub(crate) start: Option<(std::sync::mpsc::Sender<CallOut>, CallOut)>,
    /// The time of day of a failed schedule's next run.
    pub(crate) due_at: Option<i64>,
    /// When a failed step is tried again, on the monotonic clock.
    pub(crate) retry_at: Option<Duration>,
    /// How many of the vectors that waited when an index was found due are still to be written.
    pub(crate) waited: u64,
    needed: u64,
    /// Memory was refused at the half that runs share.
    beside: bool,
}

pub(crate) struct StepContext<'a> {
    pub(crate) store: &'a Arc<OpenStore>,
    pub(crate) memory: &'a mut Lease,
    pub(crate) state: &'a State,
    pub(crate) counts: &'a mut StepCounts,
    pub(crate) priority: Priority,
    /// What runs held when the step began.
    held: u64,
}

impl StepContext<'_> {
    /// What the job waits for after this error. A refusal of memory tells what the step takes.
    pub(crate) fn stopped_by(&mut self, error: Error) -> JobState {
        // The store is closing: the step is worked out again after the next open.
        if let Error::StoreClosed { .. } = error {
            return JobState::MoreToDo;
        }
        if let Error::MemoryLimitExceeded { limit_bytes, .. } = error {
            let [half, whole] = [false, true].map(|whole| self.store.quota.share(whole));
            self.counts.beside = limit_bytes == half && half < whole;
            // It may have given back what it did not take itself.
            let refused = self.store.maintenance_signal.notice.refused.load(SeqCst);
            self.counts.needed = (refused.wrapping_sub(self.held) as i64).max(0) as u64;
        }
        // A PURGE ended the read: the step is made again.
        if let Error::AuthoritativeErasure = error {
            return self.go_on(Saved::Overtaken, 0);
        }
        error.into()
    }
    pub(crate) fn go_on(&mut self, saved: Saved, finished: u64) -> JobState {
        match saved {
            Saved::Yes => {
                self.counts.finished += finished;
                self.counts.overtaken = 0
            }
            Saved::Overtaken => self.counts.overtaken += 1,
        }
        JobState::MoreToDo
    }
}
#[must_use]
pub(crate) enum Saved {
    Yes,
    Overtaken,
}

/// Whether a job has work to do, has finished, waits or failed.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum JobState {
    /// The job has work to do or is at work.
    MoreToDo,
    /// Nothing is due.
    Done,
    /// Any one of these conditions allows another step.
    Waits(Vec<WaitsFor>),
    /// The last attempt failed.
    Failed(Failure),
}

/// A condition under which a job can go on.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WaitsFor {
    /// Time of day in milliseconds since the epoch.
    Time { at_ms: i64 },
    /// Delay before another attempt.
    Interval { ms: u64 },
    /// A sink has this event.
    Response { event_id: EventId },
    /// A schedule is running its callback.
    EndOfCode,
    /// Code is missing in this open.
    Code,
    /// A sink has reached its own limit.
    RoomInSink { sink: String },
    /// Additional bytes the step needs.
    Memory { bytes: u64 },
    /// Space under DISK_LIMIT.
    DiskLimit,
    /// Space on the drive.
    DiskFull,
    /// Readers still hold pages.
    Readers,
    /// Free pages are being found.
    Recovery,
    /// Other rows still refer to the expired rows.
    ReferringRows,
    /// The sink or schedule is suspended.
    Resume,
}

/// Why a job stopped.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Failure {
    /// A failure of user code.
    Reported(ReportedFailure),
    /// Free page recovery needs the store to reopen.
    NeedsReopen(Arc<Error>),
    /// An engine failure, tried again after the poll interval.
    Other(Arc<Error>),
}

impl From<Error> for JobState {
    fn from(error: Error) -> JobState {
        use WaitsFor::*;
        match error {
            Error::MemoryLimitExceeded {
                requested_bytes,
                available_bytes,
                ..
            } => JobState::Waits(vec![Memory {
                bytes: requested_bytes.saturating_sub(available_bytes),
            }]),
            Error::DiskLimitExceeded { .. } => JobState::Waits(vec![DiskLimit]),
            Error::DiskFull { .. } => JobState::Waits(vec![DiskFull]),
            Error::SinkBacklogFull { sink } => JobState::Waits(vec![RoomInSink { sink }]),
            Error::CallbackMissing { .. } => JobState::Waits(vec![Code]),
            other => JobState::Failed(Failure::Other(Arc::new(other))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Job {
    FreePageRecovery(FreePageRecovery),
    OldEvents(OldEvents),
    DroppedRecords(DroppedRecords),
    ExpiredRows(ExpiredRows),
    Compaction(Compaction),
    RefusedWriteCounts(RefusedWriteCounts),
    DueIndexes(DueIndexes),
    WaitingVectors(WaitingVectors),
    IndexBuild(IndexBuild),
    SqlSink(SqlSink),
    ScheduleTick(ScheduleTick),
    ProgramSink(ProgramSink),
    ScheduleCallback(ScheduleCallback),
}

impl Job {
    pub(super) fn is_sink(&self) -> bool {
        matches!(self, Job::SqlSink(_) | Job::ProgramSink(_))
    }
    /// The partition of an index build is not there any more: no report names the key of a purged
    /// partition.
    fn is_gone(&self, view: &View, catalog: &Catalog) -> bool {
        let Job::IndexBuild(IndexBuild { work }) = self else {
            return false;
        };
        let find = |(_, column)| vector::partition::find(view, column, &work.tuple);
        matches!(catalog.vector(work.vector).map(find),
            Some(Ok(part)) if part.is_none_or(|part| part.number != work.number))
    }
    /// `None` when what the job works on is gone.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[deny(clippy::match_wildcard_for_single_variants)]
    fn name(&self, catalog: &Catalog) -> Option<JobName> {
        use JobName::*;
        let column = |id| {
            catalog
                .vector(id)
                .map(|(t, c)| (t.name.clone(), c.column.clone()))
        };
        Some(match self {
            Job::FreePageRecovery(_) => FreePageRecovery,
            Job::OldEvents(_) => OldEvents,
            Job::DroppedRecords(_) => DroppedRecords,
            Job::ExpiredRows(e) => ExpiredRows {
                table: catalog.by_id(e.table)?.name.clone(),
            },
            Job::Compaction(_) => Compaction,
            Job::RefusedWriteCounts(_) => RefusedWriteCounts,
            Job::SqlSink(s) => Sink {
                sink: s.name.clone(),
            },
            Job::ProgramSink(s) => Sink {
                sink: s.name.clone(),
            },
            Job::ScheduleTick(s) => Schedule {
                schedule: s.name.clone(),
            },
            Job::ScheduleCallback(s) => Schedule {
                schedule: s.name.clone(),
            },
            Job::DueIndexes(e) => {
                let (table, column) = column(e.column)?;
                DueIndexes { table, column }
            }
            Job::WaitingVectors(e) => {
                let (table, column) = column(e.column)?;
                WaitingVectors { table, column }
            }
            Job::IndexBuild(i) => {
                let (table, column) = column(i.work.vector)?;
                Index {
                    table,
                    column,
                    partition: i.work.tuple.values()?,
                }
            }
        })
    }
    pub(crate) fn of_sink(sink: &SinkDecl) -> Job {
        let name = sink.name.clone();
        match sink.sink_type {
            SinkType::Function { .. } => Job::SqlSink(SqlSink { name }),
            SinkType::Callback => Job::ProgramSink(ProgramSink { name }),
        }
    }
    pub(crate) fn of_schedule(schedule: &ScheduleDecl) -> Job {
        let name = schedule.name.clone();
        match schedule.kind {
            ScheduleKind::SaveTick => Job::ScheduleTick(ScheduleTick { name }),
            ScheduleKind::Callback { .. } => Job::ScheduleCallback(ScheduleCallback { name }),
        }
    }
    #[deny(clippy::wildcard_enum_match_arm)]
    #[deny(clippy::match_wildcard_for_single_variants)]
    pub(crate) fn priority(&self) -> Priority {
        match self {
            Job::FreePageRecovery(_) => Priority::AfterCrash,
            Job::OldEvents(_)
            | Job::DroppedRecords(_)
            | Job::ExpiredRows(_)
            | Job::Compaction(_) => Priority::FreesDisk,
            Job::SqlSink(_)
            | Job::ProgramSink(_)
            | Job::ScheduleTick(_)
            | Job::ScheduleCallback(_)
            | Job::RefusedWriteCounts(_) => Priority::UserWork,
            Job::DueIndexes(_) | Job::WaitingVectors(_) | Job::IndexBuild(_) => Priority::Speeds,
        }
    }
    pub(super) fn goes_on_with_full_disk(&self) -> bool {
        matches!(
            if_stopped(Kind::Background(self.priority())),
            IfStopped::CanBeDoneAgain {
                disk_short: Then::GoesOn,
                ..
            }
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OldEvents;
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RefusedWriteCounts;

impl EngineJob for OldEvents {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        if step.store.delete_old_events_past_retention(step.priority)? {
            return Ok(step.go_on(Saved::Yes, 1));
        }
        let ms = step.store.interval.load(SeqCst);
        Ok(JobState::Waits(vec![WaitsFor::Interval { ms }]))
    }
}

impl EngineJob for RefusedWriteCounts {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let open = step.store;
        let mut finished = 0;
        let more = open
            .access_denials
            .save_refused_write_counts(&mut |principal, counts| {
                let mut staged = open.acquire_commit_lock_for_job(step.priority)?.begin()?;
                let changes = staged.work().changes;
                let commit = Commit::new(changes.commit_number(), 0, principal, None);
                for denial in counts {
                    changes.put_event(
                        commit,
                        Change::AccessDenied {
                            target: &denial.target,
                            rule: denial.rule,
                            count: denial.count,
                        },
                    )?;
                }
                staged.commit(CommitKind::Refusals { principal })?;
                finished = counts.len() as u64;
                Ok(())
            })?;
        let next = step.go_on(Saved::Yes, finished);
        Ok(if more { next } else { JobState::Done })
    }
}

/// The worker is the only thread that admits a run. A change during a run leaves it named.
struct Standing {
    job: Job,
    state: JobState,
    counts: StepCounts,
    running: bool,
    /// Notifications during this run, or None if its declaration went away.
    during: Option<u32>,
    named: bool,
    since: i64,
    /// The time of day of a schedule's next run or a row's expiry.
    due_at: i64,
    /// When an interval ends, on the monotonic clock.
    retry_at: Duration,
    memory: Option<Lease>,
}

impl Standing {
    fn new(job: Job) -> Self {
        Self {
            job,
            state: JobState::MoreToDo,
            counts: StepCounts::default(),
            running: false,
            during: Some(0),
            named: true,
            since: 0,
            due_at: i64::MAX,
            retry_at: Duration::MAX,
            memory: None,
        }
    }
    /// What this job is known to take. The opening allowance covers the stack of a run alone.
    fn asks(&self, alone: bool) -> u64 {
        let needed = if self.named { 0 } else { self.counts.needed };
        needed.saturating_add(if alone { 0 } else { STACK })
    }
    fn memory_wait(&self) -> bool {
        !self.running
            && self
                .state
                .waits()
                .iter()
                .any(|w| matches!(w, WaitsFor::Memory { .. }))
    }

    fn waits_no_later_than(&self, due: i64) -> bool {
        !self.running
            && self
                .state
                .waits()
                .iter()
                .any(|w| matches!(w, WaitsFor::Time { at_ms } if *at_ms <= due))
    }

    fn notified(&self, work: u32) -> bool {
        self.state.waits().iter().any(|wait| match wait {
            WaitsFor::RoomInSink { .. } => work & commit::ROOM != 0,
            WaitsFor::DiskLimit | WaitsFor::ReferringRows => {
                work & (commit::FREED | commit::SPACE) != 0
            }
            _ => false,
        })
    }

    fn ready(&self, now: Now, free: u64, recovered: bool, alone: bool) -> bool {
        if self.running {
            return false;
        }
        // If the time of day was set back, look again at what is due at a time of day.
        let due = now.elapsed >= self.retry_at
            || now.time_of_day >= self.due_at
            || now.time_of_day < self.since && self.due_at != i64::MAX;
        match &self.state {
            JobState::MoreToDo => true,
            JobState::Done => self.named,
            JobState::Failed(Failure::NeedsReopen(_)) => false,
            JobState::Failed(Failure::Other(_)) => self.named || due,
            JobState::Failed(Failure::Reported(_)) => due,
            JobState::Waits(on) => on.iter().any(|w| match w {
                WaitsFor::Response { .. } | WaitsFor::EndOfCode => true,
                WaitsFor::Recovery => recovered,
                WaitsFor::Memory { .. } => {
                    free >= self.asks(alone) || alone && self.counts.beside || due
                }
                _ => self.named || due,
            }),
        }
    }
}

pub(crate) struct Jobs {
    pub(super) state: State,
    pub(super) store: Weak<OpenStore>,
    pub(super) signal: Arc<system::Signal>,
    sink_calls: Arc<Calls<SinkAnswer>>,
    schedule_calls: Arc<Calls<ScheduleAnswer>>,
    list: Ordered<Vec<Standing>, 6>,
    dirty: AtomicBool,
    pub(super) writing: AtomicBool,
    /// Held while the saved report is written. Says whether that report names values of rows: the
    /// text of a failure, or the key of a partition.
    pub(super) file: Mutex<bool>,
    vacuum: Mutex<()>,
    runs: Arc<system::Threads>,
    /// A ready job was put off: every place of a sink's run is taken, or one run has the whole
    /// room.
    pub(super) put_off: AtomicBool,
    pub(super) control: super::test_util::Control,
}

impl Jobs {
    pub(super) fn new(open: &Arc<OpenStore>) -> Self {
        Self {
            store: Arc::downgrade(open),
            signal: open.maintenance_signal.clone(),
            state: State::default(),
            sink_calls: open.sink_calls.clone(),
            schedule_calls: open.schedule_calls.clone(),
            list: Ordered::default(),
            dirty: true.into(),
            writing: false.into(),
            file: Mutex::default(),
            vacuum: Mutex::default(),
            runs: system::Threads::with_stack(STACK as usize),
            put_off: false.into(),
            control: super::test_util::Control {
                held: open.held,
                ..Default::default()
            },
        }
    }

    fn refresh(&self, open: &OpenStore, work: u32) {
        let expiry =
            (work & commit::EXPIRY != 0).then(|| std::mem::take(&mut *locked(&open.expiry)));
        let routed =
            (work & commit::ROUTED != 0).then(|| std::mem::take(&mut *locked(&open.routed)));
        let due = std::mem::take(&mut *locked(&self.state.due));
        let catalog =
            (work == u32::MAX).then(|| ordered(&open.last_committed_state).catalog.clone());
        let mut list = ordered(&self.list);
        if let Some(catalog) = catalog {
            let count = list.len();
            let mut all = vec![
                Job::FreePageRecovery(FreePageRecovery),
                Job::OldEvents(OldEvents),
                Job::DroppedRecords(DroppedRecords),
                Job::Compaction(Compaction),
                Job::RefusedWriteCounts(RefusedWriteCounts),
            ];
            for table in catalog.tables() {
                if table.meta.retain.is_some() {
                    all.push(Job::ExpiredRows(ExpiredRows { table: table.id }));
                }
                for vector in &table.vectors {
                    let column = vector.id;
                    all.push(Job::DueIndexes(DueIndexes { column }));
                    all.push(Job::WaitingVectors(WaitingVectors { column }));
                }
            }
            for (decl, _) in catalog.named_values() {
                match decl {
                    NamedDeclaration::Schedule(d) => all.push(Job::of_schedule(d)),
                    NamedDeclaration::Sink(d) => all.push(Job::of_sink(d)),
                    _ => {}
                }
            }
            list.retain_mut(|s| {
                let present = match &s.job {
                    Job::IndexBuild(i) => catalog.vector(i.work.vector).is_some(),
                    job => all.contains(job),
                };
                s.during = present.then_some(0);
                present || s.running
            });
            for job in all {
                if !list.iter().any(|s| s.job == job) {
                    list.push(Standing::new(job));
                }
            }
            if list.len() != count {
                self.dirty.store(true, SeqCst);
            }
        }
        for (found, _held) in due {
            for work in found {
                let job = Job::IndexBuild(IndexBuild { work });
                if let Some(s) = list.iter_mut().find(|s| s.job == job) {
                    s.named = true
                } else {
                    list.push(Standing::new(job));
                }
            }
        }
        for s in &mut *list {
            if matches!(s.state, JobState::Failed(Failure::NeedsReopen(_))) {
                continue;
            }
            if s.running
                && let Some(during) = &mut s.during
            {
                *during |= work;
            }
            let mask = match &s.job {
                Job::ExpiredRows(e) => {
                    let at = expiry.as_ref().and_then(|times| times.get(&e.table));
                    if at.is_some_and(|due| !s.waits_no_later_than(*due)) {
                        s.named = true;
                    }
                    0
                }
                Job::DroppedRecords(_) => commit::DROPPED,
                Job::Compaction(_) if !s.running && rests(open, &s.state) => 0,
                Job::Compaction(_) => commit::FREED,
                Job::OldEvents(_) => commit::RETIRE,
                Job::RefusedWriteCounts(_) => commit::REFUSED,
                Job::ProgramSink(ProgramSink { name }) | Job::SqlSink(SqlSink { name }) => {
                    if let Some(routed) = &routed {
                        s.named |= routed.events.contains(name);
                        if routed.changed.contains(name) {
                            self.dirty.store(true, SeqCst);
                            s.named = true;
                            s.retry_at = Duration::ZERO;
                        }
                    }
                    0
                }
                Job::WaitingVectors(_) => commit::VECTORS,
                Job::DueIndexes(_) => commit::VECTORS | system::INDEX_DAMAGE,
                _ => 0,
            };
            s.named |= work == u32::MAX
                || work & mask != 0
                || work & commit::MAKE_ROOM != 0 && s.job.priority() == Priority::FreesDisk
                || s.notified(work);
        }
    }
    fn place_is_wanted(&self, by: Priority, quota: &crate::memory::Quota) -> bool {
        let list = ordered(&self.list);
        let first = |s: &Standing| s.job.priority() <= by && s.memory_wait();
        list.iter().any(first) || next_alone(&list, quota).is_some()
    }
    /// Whether every place of a sink's run is taken.
    pub(super) fn sinks_full(&self) -> bool {
        let list = ordered(&self.list);
        let running = list.iter().filter(|s| s.running && s.job.is_sink());
        running.count() >= SINK_RUNS
    }
    fn stands(&self, job: &Job, mut state: JobState, purges: usize) {
        let Some(open) = self.store.upgrade() else {
            return;
        };
        let now = system::sample(&*open.clock, Now::read).unwrap_or_default();
        if let JobState::Waits(on) = &state
            && on.iter().any(|w| matches!(w, WaitsFor::Memory { .. }))
        {
            self.state
                .count(|counts| counts.memory_refused = Some(true));
        }
        if let JobState::Failed(f) = &state {
            self.state.count(|counts| counts.failure = Some(f.text()));
        }
        if matches!(job, Job::Compaction(_)) {
            let readers = state.waits().contains(&WaitsFor::Readers);
            self.state.count(|counts| {
                counts.compaction_waiting_on = readers.then_some(WaitsFor::Readers);
                counts.compaction_disk_refused.get_or_insert(false);
            });
        }
        let mut list = ordered(&self.list);
        let at = list.iter().position(|s| s.job == *job).unwrap();
        // Return this job at the back so its peers get the next turn.
        let mut entry = list.remove(at);
        let Some(during) = entry.during.replace(0) else {
            self.dirty.store(true, SeqCst);
            return;
        };
        entry.memory = None;
        entry.running = false;
        if matches!(job, Job::Compaction(_)) {
            let mut request = locked(&self.state.vacuum);
            if matches!(*request, Vacuum::Running)
                && (matches!(state, JobState::Done | JobState::Failed(_))
                    || state.waits().contains(&WaitsFor::Readers))
            {
                *request = Vacuum::Answer(state.clone());
            }
        }
        entry.since = now.time_of_day;
        let ends = |ms| now.elapsed.saturating_add(Duration::from_millis(ms));
        let poll = ends(open.interval.load(SeqCst));
        let mut retry = match &state {
            JobState::Waits(on) => on
                .iter()
                .map(|w| match w {
                    WaitsFor::Interval { ms } => ends(*ms),
                    WaitsFor::Memory { .. }
                    | WaitsFor::Readers
                    | WaitsFor::DiskLimit
                    | WaitsFor::DiskFull
                    | WaitsFor::ReferringRows => poll,
                    _ => Duration::MAX,
                })
                .min()
                .unwrap_or(Duration::MAX),
            JobState::Failed(_) => poll,
            _ => Duration::MAX,
        };
        let times = state.waits().iter().filter_map(|w| match w {
            WaitsFor::Time { at_ms } => Some(*at_ms),
            _ => None,
        });
        entry.due_at = times.min().unwrap_or(i64::MAX);
        if let JobState::Failed(f) = &state {
            entry.counts.failure = Some(f.text());
            if let Some(next) = entry.counts.due_at.take() {
                entry.due_at = next;
            }
            if let Some(next) = entry.counts.retry_at.take() {
                retry = retry.min(next);
            }
        }
        if self.signal.purges.load(SeqCst) != purges {
            entry.counts.failure = None;
            state.clear_text();
        }
        if !matches!((&entry.state, &state), (JobState::Waits(a), JobState::Waits(b)) if a == b) {
            self.dirty.store(true, SeqCst);
        }
        // New code or a change of place may have arrived while this run ended.
        entry.retry_at = entry.retry_at.min(retry);
        entry.state = state;
        entry.named = !matches!(entry.state, JobState::Failed(Failure::NeedsReopen(_)))
            && (entry.named || entry.notified(during));
        let start = entry.counts.start.take();
        if !matches!(entry.job, Job::IndexBuild(_))
            || entry.named
            || !matches!(entry.state, JobState::Done)
        {
            list.push(entry);
        }
        drop(list);
        drop(open);
        if let Some((start, ticket)) = start {
            let _ = start.send(ticket);
        }
        self.signal.changed();
    }
    /// How long the worker sleeps when nothing wakes it: until the next job is due, at most
    /// `interval`.
    pub(super) fn delay(&self, now: Now, interval: Duration) -> Duration {
        let until = |s: &Standing| {
            let due = u64::try_from(s.due_at.saturating_sub(now.time_of_day)).ok();
            let left = [
                s.retry_at.checked_sub(now.elapsed),
                due.map(Duration::from_millis),
            ];
            left.into_iter().flatten().filter(|d| !d.is_zero()).min()
        };
        let list = ordered(&self.list);
        let idle = list.iter().filter(|s| !s.running);
        idle.filter_map(until).fold(interval, Duration::min)
    }
}

impl Failure {
    pub(crate) fn text(&self) -> String {
        match self {
            Self::Reported(r) => r.to_string(),
            Self::NeedsReopen(_) => DiskHelp::ReopenStore.to_string(),
            Self::Other(error) => error.to_string(),
        }
    }
}

/// Both readings of a program's clock, for one look at the jobs.
#[derive(Clone, Copy, Default)]
pub(crate) struct Now {
    time_of_day: i64,
    elapsed: Duration,
}
impl Now {
    pub(crate) fn read(clock: &dyn system::Clock) -> Now {
        Now {
            time_of_day: system::now_millis(clock),
            elapsed: clock.monotonic(),
        }
    }
}
/// The first job refused memory beside others that gets on only if it runs alone.
fn next_alone<'a>(list: &'a [Standing], quota: &crate::memory::Quota) -> Option<&'a Standing> {
    let share = quota.share(true).saturating_sub(quota.share(false));
    let last = list.iter().filter(|s| s.running).map(|s| s.job.priority());
    let last = last.max();
    list.iter().find(|s| {
        let stuck = only_alone(s.asks(false), share, last < Some(s.job.priority()));
        s.memory_wait() && s.counts.beside && stuck
    })
}
/// What runs may still take, less what those at work are known to ask for.
fn room(list: &[Standing], open: &OpenStore, whole: bool) -> u64 {
    let claims = list.iter().filter(|s| s.running).map(|s| s.counts.needed);
    let taken = claims.fold(open.quota.used(), u64::saturating_add);
    open.quota.share(whole).saturating_sub(taken)
}
pub(crate) fn jobs_with_work(jobs: &Jobs, now: Now, running: usize) -> Vec<Job> {
    let Some(open) = jobs.store.upgrade() else {
        return vec![];
    };
    // Transfer notices to the job list without a gap in which a writer can see neither.
    let work = {
        let mut disk = ordered(&open.disk_jobs);
        let work = jobs.signal.work.swap(0, SeqCst);
        disk.can_go_on |= work != 0;
        work
    };
    jobs.refresh(&open, work);
    let mut disk = ordered(&open.disk_jobs);
    let list = ordered(&jobs.list);
    let recovered = list
        .iter()
        .any(|s| matches!(s.job, Job::FreePageRecovery(_)) && matches!(s.state, JobState::Done));
    open.quota
        .wake_on_return(list.iter().any(Standing::memory_wait));
    let free = room(&list, &open, running == 0);
    let mut found: Vec<_> = list
        .iter()
        .filter(|s| s.ready(now, free, recovered, running == 0))
        .map(|s| s.job.clone())
        .collect();
    // The runs at work end after their step. Then this one starts, and nothing beside it.
    if let Some(s) = next_alone(&list, &open.quota) {
        found.retain(|job| running == 0 && *job == s.job);
    }
    let frees = |s: &&Standing| s.job.goes_on_with_full_disk();
    let busy = list
        .iter()
        .filter(frees)
        .any(|s| s.running || found.contains(&s.job));
    let finished = disk.can_go_on && !busy;
    disk.can_go_on = busy;
    disk.no_memory = list.iter().filter(frees).any(Standing::memory_wait);
    disk.reopen = list
        .iter()
        .any(|s| matches!(s.state, JobState::Failed(Failure::NeedsReopen(_))));
    drop(list);
    drop(disk);
    if finished {
        jobs.signal.changed();
    }
    found.retain(|job| match job {
        Job::ProgramSink(s) => !jobs.sink_calls.unanswered(&s.name),
        Job::ScheduleCallback(s) => !jobs.schedule_calls.unanswered(&s.name),
        _ => true,
    });
    found.sort_by_key(Job::priority);
    found
}

/// What a start did with a job.
pub(super) enum Started {
    /// One run has the whole room, so the job waits for its place.
    PutOff,
    /// The job runs, and it had waited for memory.
    AfterWaiting,
    Other,
}

/// Stacks are leased before launch. The final share remains available to statements.
pub(super) const STACK: u64 = 2 << 20;
impl Jobs {
    /// The first stack fits in the opening allowance, even at the smallest limit.
    // Model: models/memory_limit/background_jobs.qnt
    pub(super) fn start(self: &Arc<Self>, job: Job, open: &OpenStore, alone: bool) -> Started {
        let stack = if alone { 0 } else { STACK };
        let mut list = ordered(&self.list);
        // A step that may take the whole room keeps it. Its run then ends and wakes the worker.
        if !alone && self.signal.notice.whole.load(SeqCst) {
            return Started::PutOff;
        }
        self.signal.notice.runs.fetch_add(1, SeqCst);
        let free = room(&list, open, false);
        let entry = list.iter_mut().find(|s| s.job == job).unwrap();
        let waited = entry.memory_wait();
        let bytes = entry.asks(alone).saturating_sub(free);
        let memory = if alone || bytes == 0 {
            open.quota
                .lease(stack, "background work")
                .map_err(Into::into)
        } else {
            entry.counts.beside = true;
            Err(JobState::Waits(vec![WaitsFor::Memory { bytes }]))
        };
        let whole = alone && (entry.counts.beside || bytes > 0);
        entry.named = false;
        (entry.due_at, entry.retry_at) = (i64::MAX, Duration::MAX);
        let memory = match memory {
            Ok(m) => m,
            Err(e) => {
                drop(list);
                self.signal.notice.runs.fetch_sub(1, SeqCst);
                self.stands(&job, e, self.signal.purges.load(SeqCst));
                return Started::Other;
            }
        };
        entry.memory = Some(memory);
        entry.running = true;
        self.signal.notice.whole.store(whole, SeqCst);
        if matches!(job, Job::Compaction(_)) {
            let mut request = locked(&self.state.vacuum);
            if matches!(*request, Vacuum::Asked) {
                *request = Vacuum::Running;
                *locked(&self.state.walks) = None;
            }
        }
        // An interval check leaves the report alone until it saves work.
        if !matches!(entry.state.waits(), [WaitsFor::Interval { .. }]) {
            entry.state = JobState::MoreToDo;
            self.dirty.store(true, SeqCst);
        }
        drop(list);
        let jobs = self.clone();
        let weak = self.store.clone();
        let next = job.clone();
        let started = self.runs.launch(move || {
            jobs.signal.notice.enter(true);
            run(next, weak, jobs.clone());
            jobs.signal.notice.runs.fetch_sub(1, SeqCst);
            jobs.signal.changed();
        });
        if let Err(e) = started {
            self.signal.notice.runs.fetch_sub(1, SeqCst);
            self.stands(
                &job,
                Error::MaintenanceFailed {
                    reason: e.to_string(),
                }
                .into(),
                self.signal.purges.load(SeqCst),
            );
            return Started::Other;
        }
        if waited {
            Started::AfterWaiting
        } else {
            Started::Other
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
#[deny(clippy::match_wildcard_for_single_variants)]
pub(crate) fn run(job: Job, store: Weak<OpenStore>, jobs: Arc<Jobs>) {
    let purges = jobs.signal.purges.load(SeqCst);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let (store, jobs) = (&store, &*jobs);
        match &job {
            Job::FreePageRecovery(j) => run_engine_job(j, &job, store, jobs),
            Job::OldEvents(j) => run_engine_job(j, &job, store, jobs),
            Job::DroppedRecords(j) => run_engine_job(j, &job, store, jobs),
            Job::ExpiredRows(j) => run_engine_job(j, &job, store, jobs),
            Job::Compaction(j) => run_engine_job(j, &job, store, jobs),
            Job::RefusedWriteCounts(j) => run_engine_job(j, &job, store, jobs),
            Job::DueIndexes(j) => run_engine_job(j, &job, store, jobs),
            Job::WaitingVectors(j) => run_engine_job(j, &job, store, jobs),
            Job::IndexBuild(j) => run_engine_job(j, &job, store, jobs),
            Job::SqlSink(j) => run_engine_job(j, &job, store, jobs),
            Job::ScheduleTick(j) => run_engine_job(j, &job, store, jobs),

            Job::ProgramSink(j) => run_callback_job(j, &job, store, jobs),
            Job::ScheduleCallback(j) => run_callback_job(j, &job, store, jobs),
        }
    }));
    let state = result.unwrap_or_else(|p| system::panicked(&*p).into());
    jobs.stands(&job, state, purges);
}

fn run_engine_job<J: EngineJob>(
    job: &J,
    key: &Job,
    store: &Weak<OpenStore>,
    jobs: &Jobs,
) -> JobState {
    steps(key, store, jobs, |step| job.run_step(step))
}
fn run_callback_job<J: CallbackJob>(
    job: &J,
    key: &Job,
    store: &Weak<OpenStore>,
    jobs: &Jobs,
) -> JobState {
    steps(key, store, jobs, |step| match job.answered(step.store) {
        Some((call, answer)) => job.finish_call(call, answer, step),
        None => job.start_call(step),
    })
}
// Model: models/memory_limit/background_jobs.qnt
fn steps(
    key: &Job,
    store: &Weak<OpenStore>,
    jobs: &Jobs,
    one: impl Fn(&mut StepContext<'_>) -> Result<JobState>,
) -> JobState {
    let (mut memory, mut again, mut waited) = {
        let mut list = ordered(&jobs.list);
        let entry = list.iter_mut().find(|s| s.job == *key).unwrap();
        let again = entry.counts.needed > 0 && !entry.counts.beside;
        (entry.memory.take().unwrap(), again, entry.counts.waited)
    };
    let (stack, priority) = (memory.bytes(), key.priority());
    let mut generation = None;
    while !jobs.signal.stopped()
        && let Some(open) = store.upgrade()
    {
        let now = open.cancels_so_far();
        if *generation.get_or_insert(now) != now {
            return Error::QueryCanceled.into();
        }
        if matches!(
            key,
            Job::IndexBuild(_) | Job::WaitingVectors(_) | Job::Compaction(_)
        ) && open
            .store
            .recovery_state()
            .is_ok_and(|s| s.finding.is_some())
        {
            return JobState::Waits(vec![WaitsFor::Recovery]);
        }
        let purges = jobs.signal.purges.load(SeqCst);
        let free = open.quota.share(true).saturating_sub(open.quota.used());
        let mut counts = StepCounts {
            waited,
            ..StepCounts::default()
        };
        let mut step = StepContext {
            store: &open,
            memory: &mut memory,
            state: &jobs.state,
            counts: &mut counts,
            priority,
            held: jobs.signal.notice.own.load(SeqCst),
        };
        let state = one(&mut step).unwrap_or_else(|error| step.stopped_by(error));
        memory.shrink(memory.bytes() - stack);
        if counts.finished > 0 && priority <= Priority::FreesDisk {
            open.maintenance_signal.name(commit::SPACE);
        }
        if matches!(key, Job::IndexBuild(_) | Job::WaitingVectors(_)) {
            jobs.state.count(|report| {
                *report.vector.maintenance_vectors_done.get_or_insert(0) += counts.finished
            });
        }
        let mut list = ordered(&jobs.list);
        let entry = list.iter_mut().find(|s| s.job == *key).unwrap();
        if counts.finished > 0 {
            entry.state = JobState::MoreToDo;
        }
        let saved = &mut entry.counts;
        if counts.finished > 0 || counts.overtaken > 0 || counts.failure.is_some() {
            jobs.dirty.store(true, SeqCst);
        }
        saved.finished += counts.finished;
        waited = counts.waited;
        saved.waited = waited;
        if counts.finished > 0 || counts.overtaken > 0 {
            saved.overtaken = if counts.overtaken > 0 {
                saved.overtaken.saturating_add(counts.overtaken)
            } else {
                0
            };
        }
        if counts.failure.is_some() && jobs.signal.purges.load(SeqCst) == purges {
            saved.failure = counts.failure;
        }
        // Refused again although it had what it needs: the program takes it meanwhile. Then the
        // job waits until more is free than was, or for the next check.
        if again && counts.needed > 0 {
            counts.needed = counts.needed.max(free + 1);
        }
        again &= counts.needed > 0;
        (saved.needed, saved.beside) = (counts.needed, counts.beside);
        saved.start = counts.start;
        (saved.due_at, saved.retry_at) = (counts.due_at, counts.retry_at);
        let notice = &jobs.signal.notice;
        if counts.beside && notice.runs.load(SeqCst) == 1 {
            // A start needs the list too, so nothing runs beside this step's next try.
            notice.whole.store(true, SeqCst);
            continue;
        }
        drop(list);
        if !matches!(state, JobState::MoreToDo)
            || jobs.control.single()
            || jobs.place_is_wanted(priority, &open.quota)
            || (key.is_sink() || notice.whole.load(SeqCst)) && jobs.put_off.load(SeqCst)
        {
            return state;
        }
    }
    JobState::Done
}

impl WaitsFor {
    fn text(&self) -> String {
        use WaitsFor::*;
        match self {
            Time { at_ms } => at_ms.to_string(),
            Interval { ms } => format!("{ms} ms"),
            Response { event_id } => format!("response to {event_id}"),
            EndOfCode => Awaited::EndOfCode.to_string(),
            Code => "code".into(),
            RoomInSink { sink } => Awaited::RoomInSink { sink: sink.clone() }.to_string(),
            Memory { bytes } => format!("memory: {bytes} bytes"),
            DiskLimit => "DISK_LIMIT".into(),
            DiskFull => "disk full".into(),
            Readers => "readers".into(),
            Recovery => "recovery".into(),
            ReferringRows => "referring rows".into(),
            Resume => "RESUME".into(),
        }
    }
}

impl MaintenanceJob {
    fn row(self, can_run: Option<bool>) -> JobRow {
        use JobName::*;
        let name = match self.job {
            FreePageRecovery => "free page recovery".into(),
            OldEvents => "old events".into(),
            DroppedRecords => "dropped records".into(),
            ExpiredRows { table } => format!("expired rows {table}"),
            Compaction => "compaction".into(),
            RefusedWriteCounts => "refused write counts".into(),
            Sink { sink } => format!("sink {sink}"),
            Schedule { schedule } => format!("schedule {schedule}"),
            DueIndexes { table, column } => format!("due indexes {table}.{column}"),
            WaitingVectors { table, column } => format!("waiting vectors {table}.{column}"),
            Index {
                table,
                column,
                partition,
            } => format!("index {table}.{column} {}", crate::types::shown(&partition))
                .trim_end()
                .into(),
        };
        let (state, waits) = match self.state {
            JobState::MoreToDo => ("more_to_do", None),
            JobState::Done => ("done", None),
            JobState::Waits(on) => (
                "waits",
                Some(on.iter().map(WaitsFor::text).collect::<Vec<_>>().join(", ")),
            ),
            JobState::Failed(_) => ("failed", None),
        };
        JobRow {
            name,
            state: state.into(),
            waits,
            overtaken: self.overtaken,
            failure: self.last_failure,
            finished: self.finished,
            can_run,
        }
    }
}

impl Jobs {
    pub(crate) fn report(&self, open: &OpenStore, held: &mut Lease) -> Result<Vec<MaintenanceJob>> {
        let mut listed = vec![];
        for s in ordered(&self.list).iter() {
            held.reserve(&mut listed)?;
            held.grow(s.counts.failure.as_ref().map_or(0, |t| t.len() as u64 * 2) + 128)?;
            let (failure, finished) = (s.counts.failure.clone(), s.counts.finished);
            let counts = (s.counts.overtaken, failure, finished);
            listed.push((s.job.clone(), s.state.clone(), counts));
        }
        // Only a build asks the store for its partition. A write or a VACUUM that needs room
        // meanwhile takes this view for a reader.
        if listed
            .iter()
            .any(|(job, ..)| matches!(job, Job::IndexBuild(_)))
        {
            let CommittedState { view, catalog } = open.last_committed_state()?;
            listed.retain(|(job, ..)| !job.is_gone(&view, &catalog));
        }
        let catalog = ordered(&open.last_committed_state).catalog.clone();
        let mut rows = vec![];
        for (job, state, (overtaken, last_failure, finished)) in listed {
            held.reserve(&mut rows)?;
            if let Some(job) = job.name(&catalog) {
                rows.push(MaintenanceJob {
                    job,
                    state,
                    overtaken,
                    last_failure,
                    finished,
                });
            }
        }
        Ok(rows)
    }
    pub(super) fn rows(&self, open: &OpenStore, jobs: Vec<MaintenanceJob>) -> Vec<JobRow> {
        let catalog = ordered(&open.last_committed_state).catalog.clone();
        let can_run = |job: &JobName| match job {
            JobName::Sink { sink } => {
                let (_, sink) = catalog.sink(sink)?;
                Some(sink.can_run(open.deliveries.connected(sink)))
            }
            JobName::Schedule { schedule } => {
                let (schedule, _) = super::schedules::schedule(&catalog, schedule)?;
                Some(schedule.kind.can_run(!open.triggers.without_code))
            }
            _ => None,
        };
        jobs.into_iter()
            .map(|job| {
                let can_run = can_run(&job.job);
                job.row(can_run)
            })
            .collect()
    }
}

impl JobState {
    pub(super) fn waits(&self) -> &[WaitsFor] {
        match self {
            JobState::Waits(on) => on,
            _ => &[],
        }
    }

    fn clear_text(&mut self) {
        match self {
            JobState::Failed(Failure::Reported(r)) => r.clear_text(),
            JobState::Failed(Failure::Other(error)) => {
                *error = Arc::new(Error::MaintenanceFailed {
                    reason: FAILURE_CLEARED.into(),
                })
            }
            _ => (),
        }
    }
}

impl Jobs {
    pub(super) fn write(&self, open: &OpenStore, names_values: &mut bool) -> std::io::Result<()> {
        let snapshot = || {
            let mut held = open.quota.lease(0, "jobs").ok()?;
            let jobs = self.report(open, &mut held).ok()?;
            let named = |job: &MaintenanceJob| {
                job.last_failure.is_some() || matches!(job.job, JobName::Index { .. })
            };
            let named = jobs.iter().any(named);
            Some((serde_json::to_vec(&self.rows(open, jobs)).ok()?, named))
        };
        let report = snapshot();
        *names_values |= matches!(report, Some((_, true)));
        *names_values = match report {
            Some((bytes, named)) if open.store.write_jobs(&bytes).is_ok() => named,
            _ => {
                open.store.remove_jobs()?;
                false
            }
        };
        Ok(())
    }
    /// Erases what the jobs say of rows, here and in the saved report.
    pub(crate) fn purge(&self, open: &OpenStore) -> Result<()> {
        let mut names_values = locked(&self.file);
        for entry in ordered(&self.list).iter_mut() {
            entry.counts.failure = None;
            entry.state.clear_text();
        }
        if !*names_values {
            return Ok(());
        }
        self.write(open, &mut names_values)
            .map_err(|e| Error::StoreIo {
                operation: "purge",
                path: open.path().to_owned(),
                reason: e.to_string(),
            })
    }
    pub(super) fn publish(self: &Arc<Self>, after: &mut Duration, delay: Duration) -> Duration {
        // Whoever steps the jobs writes the report after the steps, so nothing runs beside them.
        if self.control.held || !self.dirty.load(SeqCst) || self.writing.load(SeqCst) {
            return delay;
        }
        let now = system::machine_clock().monotonic();
        if now < *after {
            return delay.min(*after - now);
        }
        *after = now + REPORT_EVERY;
        self.writing.store(true, SeqCst);
        self.dirty.store(false, SeqCst);
        let jobs = self.clone();
        if system::launch(None, move || {
            {
                let mut names_values = locked(&jobs.file);
                if let Some(open) = jobs.store.upgrade() {
                    let _ = jobs.write(&open, &mut names_values);
                }
            }
            jobs.writing.store(false, SeqCst);
            jobs.signal.changed();
        })
        .is_err()
        {
            self.writing.store(false, SeqCst);
            self.dirty.store(true, SeqCst);
        }
        delay.min(REPORT_EVERY)
    }

    pub(super) fn wait(&self, open: &OpenStore, seen: u64) -> Result<()> {
        self.signal.wait(seen, Duration::from_secs(60));
        if self.signal.stopped() {
            return Err(Error::StoreClosed {
                path: open.path().into(),
            });
        }
        Ok(())
    }
    pub(crate) fn vacuum(&self, open: &OpenStore) -> Result<(u64, bool)> {
        let generation = open.cancels_so_far();
        let _one = locked(&self.vacuum);
        let before = open.store.recovery_state()?.used_bytes;
        {
            let mut list = ordered(&self.list);
            *locked(&self.state.vacuum) = Vacuum::Asked;
            for s in list.iter_mut() {
                s.named |= matches!(s.job, Job::Compaction(_))
                    || matches!(s.job, Job::FreePageRecovery(_))
                        && matches!(s.state, JobState::Failed(Failure::Other(_)));
            }
        }
        self.signal.changed();
        let done = loop {
            let seen = self.signal.changes();
            {
                let list = ordered(&self.list);
                let recovery = list
                    .iter()
                    .find(|s| matches!(s.job, Job::FreePageRecovery(_)));
                let compact = list.iter().find(|s| matches!(s.job, Job::Compaction(_)));
                if open.cancels_so_far() != generation {
                    // Stop asking for more pages, but let a save already moving them finish.
                    *locked(&self.state.vacuum) = Vacuum::Idle;
                    if !compact.is_some_and(|s| s.running) {
                        break Err(Error::QueryCanceled);
                    }
                }
                if let Some(s) = recovery
                    && let JobState::Failed(f) = &s.state
                    && !s.named
                {
                    break Err(Error::MaintenanceFailed { reason: f.text() });
                }
                if let Vacuum::Answer(answer) = &*locked(&self.state.vacuum) {
                    if let JobState::Failed(f) = answer {
                        break Err(Error::MaintenanceFailed { reason: f.text() });
                    }
                    if recovery.is_some_and(|s| matches!(s.state, JobState::Done)) {
                        break Ok(answer.waits().contains(&WaitsFor::Readers));
                    }
                }
            }
            if let Err(e) = self.wait(open, seen) {
                break Err(e);
            }
        };
        *locked(&self.state.vacuum) = Vacuum::Idle;
        let waits = done?;
        Ok((
            before.saturating_sub(open.store.recovery_state()?.used_bytes),
            waits,
        ))
    }
}
