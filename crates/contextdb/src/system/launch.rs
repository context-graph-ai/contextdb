//! Engine threads and the scoped computation of an index step.
use crate::types::{Error, Result};

/// Starts an engine-owned thread; callers join it before releasing their owner.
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

/// Only this thread lowers its priority. Its caller saves at the usual priority.
pub(crate) fn prepare_index<T: Send>(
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
