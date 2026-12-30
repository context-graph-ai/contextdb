//! The worker waits for changes and starts runs. It never takes a step or waits for code.
use super::jobs::{Jobs, Now, Started, jobs_with_work};
use crate::{
    commit::OpenStore,
    system::{self, Signal},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread::JoinHandle,
    time::Duration,
};

pub(crate) struct BackgroundWorker {
    pub(crate) jobs: Arc<Jobs>,
    started: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl BackgroundWorker {
    pub(crate) fn start(store: &Arc<OpenStore>) -> std::io::Result<Self> {
        let jobs = Arc::new(Jobs::new(store));
        store.store.remove_jobs()?;
        let weak = Arc::downgrade(&jobs);
        let path = store.path().to_owned();
        store.store.report_jobs(move |held| {
            let closed = || crate::types::Error::StoreClosed { path: path.clone() };
            let jobs = weak.upgrade().ok_or_else(closed)?;
            let open = jobs.store.upgrade().ok_or_else(closed)?;
            Ok(jobs.rows(&open, jobs.report(&open, held)?))
        });
        let started = Arc::new(AtomicBool::new(false));
        let worker = jobs.clone();
        let gate = started.clone();
        let thread = system::launch(None, move || listen(&worker, &gate))?;
        Ok(Self {
            jobs,
            started,
            thread: Some(thread),
        })
    }
    pub(crate) fn let_jobs_start(&self) {
        self.started.store(true, SeqCst);
        self.jobs.signal.wake();
    }
}

impl Drop for BackgroundWorker {
    fn drop(&mut self) {
        self.jobs.signal.stop();
        if let Some(thread) = self.thread.take()
            && !self.jobs.signal.notice.running_here()
        {
            let _ = thread.join();
        }
    }
}

// Model: models/memory_limit/background_jobs.qnt
// Model: models/event_delivery/sink_turns.qnt
fn listen(jobs: &Arc<Jobs>, started: &AtomicBool) {
    let signal: &Signal = &jobs.signal;
    signal.notice.enter(true);
    let mut steps = super::test_util::Steps::default();
    let mut after = Duration::ZERO;
    loop {
        let seen = signal.changes();
        if signal.stopped() {
            break;
        }
        if jobs.control.held && !jobs.control.requested() && !jobs.state.vacuum_requested() {
            signal.wait(seen, Duration::from_secs(60));
            continue;
        }
        let Some(open) = jobs.store.upgrade() else {
            break;
        };
        let interval = Duration::from_millis(open.interval.load(SeqCst));
        let now = system::sample(&*open.clock, Now::read).unwrap_or_default();
        // Read once for the whole look: were a run to end between two reads, a job that gave up
        // its place would start again past those refused memory.
        let running = signal.notice.runs.load(SeqCst);
        let mut alone = running == 0;
        let mut ready = jobs_with_work(jobs, now, running);
        if !started.load(SeqCst) {
            // Opening with a lower limit may itself have to wait for disk space.
            ready.retain(super::jobs::Job::goes_on_with_full_disk);
        }
        steps.select(jobs, &mut ready, alone);
        let idle = alone && ready.is_empty();
        let mut first = None;
        // Runs read the shared flag at any time, so it is written once, when this look knows whether
        // a job was put off. A look that was cut short did not see every job and leaves it raised.
        let (mut put_off, mut cut_short) = (false, false);
        for job in ready {
            let priority = job.priority();
            if signal.stopped() || first.is_some_and(|p| p < priority) {
                cut_short = true;
                break;
            }
            if job.is_sink() && (put_off || jobs.sinks_full()) {
                put_off = true;
                continue;
            }
            match jobs.start(job, &open, std::mem::take(&mut alone)) {
                Started::PutOff => put_off = true,
                Started::AfterWaiting => first = Some(priority),
                Started::Other => {}
            }
        }
        if put_off || !cut_short {
            jobs.put_off.store(put_off, SeqCst);
        }
        steps.finish(jobs, idle, seen);
        let delay = jobs.publish(&mut after, jobs.delay(now, interval));
        drop(open);
        signal.wait(seen, delay);
    }
    let _change = crate::memory::Place::<7>::take();
    let mut active = crate::system::locked(&signal.notice.changes);
    while signal.notice.runs.load(SeqCst) != 0 || jobs.writing.load(SeqCst) {
        active = signal
            .notice
            .woken
            .wait(active)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }
    drop((active, _change));
    if let Some(open) = jobs.store.upgrade() {
        let _ = open.store.remove_jobs();
    }
}
