//! Best-effort subscriptions own their queued memory and publish only after confirmation.
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{SyncSender, TrySendError};

thread_local! { static IN_PLUG_IN_CALL: RefCell<Vec<*const OpenStore>> = const { RefCell::new(Vec::new()) }; }
pub(crate) fn is_in_plug_in_call(open: &OpenStore) -> bool {
    IN_PLUG_IN_CALL.with(|held| held.borrow().contains(&(open as *const OpenStore)))
}
struct PlugInCall;
impl Drop for PlugInCall {
    fn drop(&mut self) {
        IN_PLUG_IN_CALL.with(|held| {
            held.borrow_mut().pop();
        });
    }
}

/// The open subscriptions, and how many notices were sent to them and dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionMetrics {
    pub active_channels: usize,
    pub events_sent: u64,
    pub events_dropped: u64,
}
pub(crate) enum Sent {
    Full(SyncSender<CommitEvent>),
    Scoped(SyncSender<TxId>),
}
pub(crate) type Subscribers = (Vec<(Sent, Lease)>, u64, u64);
impl OpenStore {
    pub(crate) fn call_plug_in<T>(&self, call: impl FnOnce(&dyn DatabasePlugin) -> T) -> T {
        if self.plugin.is_none() {
            return call(&CorePlugin);
        }
        IN_PLUG_IN_CALL.with(|held| held.borrow_mut().push(self as *const OpenStore));
        let _call = PlugInCall;
        let _locks = crate::memory::OuterLocks::take();
        call(self.plugin())
    }
    pub(crate) fn plugin(&self) -> &dyn DatabasePlugin {
        self.plugin.as_deref().unwrap_or(&CorePlugin)
    }
    pub(crate) fn tell_plug_in_commit_failed(
        &self,
        changes: &ChangeSet,
        source: CommitSource,
        error: &Error,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.call_plug_in(|plugin| plugin.commit_failed(changes, source, error))
        }));
    }
    pub(crate) fn run_with_query_hooks(
        &self,
        sql: &str,
        run: impl FnOnce() -> Result<QueryResult>,
    ) -> Result<QueryResult> {
        let Some(_) = &self.plugin else {
            return run();
        };
        let start = self.clock.monotonic();
        let result = self
            .call_plug_in(|plugin| plugin.on_query(sql))
            .and_then(|()| run());
        let duration = self.clock.monotonic().saturating_sub(start);
        let outcome = match &result {
            Ok(result) => QueryOutcome::Success {
                row_count: result.rows().len().max(result.rows_affected() as usize),
            },
            Err(error) => QueryOutcome::Error {
                error: error.to_string(),
            },
        };
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.call_plug_in(|plugin| plugin.post_query(sql, duration, &outcome))
        }));
        result
    }
    pub(super) fn announce_commit(&self, read: Option<&Staged>, event: CommitEvent) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            read.map(|s| self.call_plug_in(|plugin| plugin.after_commit(&s.changes, s.source)))
        }));
        let (subscribers, sent, dropped) = &mut *ordered(&self.subscribers);
        fn keep<T>(
            result: std::result::Result<(), TrySendError<T>>,
            sent: &mut u64,
            dropped: &mut u64,
        ) -> bool {
            *sent += u64::from(result.is_ok());
            *dropped += u64::from(matches!(result, Err(TrySendError::Full(_))));
            !matches!(result, Err(TrySendError::Disconnected(_)))
        }
        subscribers.retain(|(sender, _)| match sender {
            Sent::Full(tx) => keep(tx.try_send(event.clone()), sent, dropped),
            Sent::Scoped(tx) => keep(tx.try_send(event.commit), sent, dropped),
        });
    }
}
