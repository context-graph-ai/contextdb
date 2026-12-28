// What a test does to a background job in the middle of its work.

/// Calls `act` each time a background job reads the clock, on the job's thread, before the time
/// is told, with whether the job asked for a sync since its last reading, even one that failed. A
/// job reads the clock under the commit lock just before it saves, and with no lock when its run
/// ends. A panic of `act` is the clock's.
///
/// The clock and the storage door of `options` stay in use. With no clock given, time stands
/// still before today, so that no event saved by the machine's clock is old. The test's own thread
/// and the worker that starts the jobs are left alone.
pub fn at_jobs(options: &mut DatabaseOpenOptions, act: impl Fn(bool) + Send + Sync + 'static) {
    let still = || Arc::new(At(Arc::new(1_700_000_000.into()))) as Arc<dyn Clock>;
    let saved: Arc<Mutex<HashSet<std::thread::ThreadId>>> = Arc::default();
    let saves = saved.clone();
    let plain: WrapStorage = Arc::new(|file| Ok(Box::new(Plain(file))));
    let door = options.storage.take().unwrap_or(plain);
    options.storage = Some(watched(door, move |call| {
        if matches!(call, Call::Sync) {
            saves.lock().unwrap().insert(std::thread::current().id());
        }
        Ok(())
    }));
    options.clock = Some(Arc::new(JobClock {
        clock: options.clock.take().unwrap_or_else(still),
        test: std::thread::current().id(),
        worker: std::sync::OnceLock::new(),
        saved,
        act,
    }));
}

/// Whether the calling thread runs code with all of these names. Jobs read the clock at the same
/// time, and only the stack tells one from another.
pub fn runs(names: &[&str]) -> bool {
    let stack = std::backtrace::Backtrace::force_capture().to_string();
    let named = stack.contains("contextdb::");
    assert!(named, "the program was built without names: {stack}");
    names.iter().all(|name| stack.contains(name))
}

struct JobClock<F> {
    clock: Arc<dyn Clock>,
    test: std::thread::ThreadId,
    /// The first to ask beside the test: it looks at the clock before it starts a job.
    worker: std::sync::OnceLock<std::thread::ThreadId>,
    /// The threads that asked for a sync since they last read the clock.
    saved: Arc<Mutex<HashSet<std::thread::ThreadId>>>,
    act: F,
}

impl<F: Fn(bool) + Send + Sync + 'static> Clock for JobClock<F> {
    fn now(&self) -> SystemTime {
        let me = std::thread::current().id();
        if me != self.test && *self.worker.get_or_init(|| me) != me {
            let saved = self.saved.lock().unwrap().remove(&me);
            (self.act)(saved);
        }
        self.clock.now()
    }

    fn monotonic(&self) -> Duration {
        self.clock.monotonic()
    }
}

/// Holds the first background job that saves something once armed, at the next clock reading of
/// that job, until the test has done its work and meets it at the barrier again. Other writers can
/// proceed when the job has ended its run there, and not when it saves again.
pub struct PausedJob {
    pub armed: AtomicBool,
    pub meet: std::sync::Barrier,
}

/// Puts a [`PausedJob`] into `options`.
pub fn paused_job(options: &mut DatabaseOpenOptions) -> Arc<PausedJob> {
    let paused = Arc::new(PausedJob {
        armed: false.into(),
        meet: std::sync::Barrier::new(2),
    });
    let pause = paused.clone();
    at_jobs(options, move |saved| {
        if saved && pause.armed.swap(false, SeqCst) {
            pause.meet.wait();
            pause.meet.wait();
        }
    });
    paused
}
