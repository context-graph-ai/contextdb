//! Run code after its step lets go. Only the failures reported here count towards suspension.
use super::jobs::{CallbackJob, StepContext};
use crate::{
    events::CallOut,
    store::DeliveryFailure,
    system,
    types::{Error, Result, SinkError},
};
use std::sync::{Arc, mpsc};

pub(crate) fn call<J: CallbackJob>(
    _job: &J,
    threads: &Arc<system::Threads>,
    code: impl FnOnce() + Send + 'static,
) -> Result<()> {
    threads.launch(code).map_err(|e| Error::MaintenanceFailed {
        reason: e.to_string(),
    })
}

/// Start the thread first. The step hands it the call only after a successful save.
pub(super) fn prepare<J: CallbackJob>(
    job: &J,
    step: &StepContext<'_>,
    code: impl FnOnce(CallOut) + Send + 'static,
) -> Result<mpsc::Sender<CallOut>> {
    let (start, wait) = mpsc::channel();
    let signal = Arc::clone(&step.store.maintenance_signal);
    let running = step.state.calling();
    call(job, &step.state.calls, move || {
        signal.notice.enter(false);
        if let Ok(ticket) = wait.recv() {
            code(ticket);
        }
        drop(running);
        signal.changed();
    })?;
    Ok(start)
}

/// A failure reported by a sink or schedule. Only these count towards suspension.
#[derive(Clone, Debug)]
pub struct ReportedFailure {
    kind: DeliveryFailure,
    text: String,
}

impl ReportedFailure {
    pub(super) fn clear_text(&mut self) {
        self.text.clear();
    }
    pub(crate) fn count(&self, streak: &mut u32, limit: Option<std::num::NonZeroU32>) -> bool {
        *streak = streak.saturating_add(1);
        limit.is_some_and(|n| *streak >= n.get())
    }
    pub(crate) fn kind(&self) -> DeliveryFailure {
        self.kind
    }
    pub(crate) fn word(&self) -> &'static str {
        match self.kind {
            DeliveryFailure::Function => "code failed",
            kind => kind.as_str(),
        }
    }
    pub(crate) fn by_sink(error: SinkError) -> Self {
        let (kind, text) = match error {
            SinkError::Transient(text) => (DeliveryFailure::Transient, text),
            SinkError::OutcomeUncertain(text) => (DeliveryFailure::Uncertain, text),
        };
        Self { kind, text }
    }
    pub(crate) fn by_panic(text: String) -> Self {
        Self {
            kind: DeliveryFailure::Panicked,
            text,
        }
    }
    pub(crate) fn by_refusal(error: Error) -> Result<Self> {
        if error.is_engine_error()
            || matches!(
                error,
                Error::SinkBacklogFull { .. } | Error::CallbackMissing { .. }
            )
        {
            Err(error)
        } else {
            Ok(Self {
                kind: DeliveryFailure::Function,
                text: error.to_string(),
            })
        }
    }
}

impl std::fmt::Display for ReportedFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.text.is_empty() {
            return f.write_str(self.word());
        }
        write!(f, "{}: {}", self.word(), self.text)
    }
}
