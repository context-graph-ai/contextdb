//! The engine's threads: how one is started, and which are used again.
use crate::system::locked;
use crate::types::{Error, Result};
use std::sync::{Arc, Mutex, Weak, mpsc};

/// Starts a thread of the engine. Whoever keeps the handle can wait for its end; the thread runs
/// on without it.
#[allow(clippy::disallowed_methods, reason = "engine workers start only here")]
pub(crate) fn launch(
    stack: Option<usize>,
    run: impl FnOnce() + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    let thread = std::thread::Builder::new();
    match stack {
        Some(bytes) => thread.stack_size(bytes),
        None => thread,
    }
    .spawn(run)
}

type Work = Box<dyn FnOnce() + Send>;

/// The threads one open store uses again. Those with nothing to do end when this is dropped.
#[derive(Default)]
pub(crate) struct Threads {
    stack: Option<usize>,
    idle: Mutex<Vec<mpsc::Sender<Work>>>,
}
impl Threads {
    const IDLE: usize = 4;

    pub(crate) fn with_stack(bytes: usize) -> Arc<Self> {
        let stack = Some(bytes);
        Arc::new(Self {
            stack,
            ..Self::default()
        })
    }

    /// Runs this on a thread with nothing to do, or starts one.
    pub(crate) fn launch(
        self: &Arc<Self>,
        run: impl FnOnce() + Send + 'static,
    ) -> std::io::Result<()> {
        let run: Work = Box::new(run);
        let idle = locked(&self.idle).pop();
        if let Some(thread) = idle {
            return thread
                .send(run)
                .map_err(|e| std::io::Error::other(e.to_string()));
        }
        let of = Arc::downgrade(self);
        let work = move || {
            let mut next = Ok(run);
            while let Ok(run) = next {
                run();
                let (thread, wait) = mpsc::channel();
                Self::rest(&of, thread);
                next = wait.recv();
            }
        };
        launch(self.stack, work).map(drop)
    }

    fn rest(of: &Weak<Self>, thread: mpsc::Sender<Work>) {
        if let Some(threads) = of.upgrade() {
            let mut idle = locked(&threads.idle);
            if idle.len() < Self::IDLE {
                idle.push(thread);
            }
        }
    }
}

/// Runs this on a thread of its own at a low priority, and waits for the answer. The caller keeps
/// its priority, and with it saves what came out.
pub(crate) fn run_at_low_priority<T: Send>(
    stack: usize,
    run: impl FnOnce() -> Result<T> + Send,
) -> Result<T> {
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new()
            .stack_size(stack)
            .spawn_scoped(scope, || {
                // SAFETY: both calls act on the calling thread and take only integers.
                // If refused, the computation goes on at its inherited priority.
                #[cfg(target_os = "linux")]
                unsafe {
                    libc::setpriority(libc::PRIO_PROCESS, 0, 19);
                }
                #[cfg(target_os = "macos")]
                unsafe {
                    libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0);
                }
                run()
            })
            .map_err(|e| Error::MaintenanceFailed {
                reason: e.to_string(),
            })?;
        thread
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}
