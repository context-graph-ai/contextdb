//! Best-effort subscriptions own their queued memory and publish only after confirmation.
use super::*;
use std::sync::mpsc::{SyncSender, TrySendError};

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
    /// Counts a refused write under the principal a successful commit would record.
    pub(crate) fn note_denial(&self, reader: &query::Reader, error: &Error) {
        let principal = CommitKind::User.principal(reader);
        self.access_denials.note(&self.quota, principal, error);
        self.maintenance_signal.name(REFUSED);
    }

    /// Tells the subscribers of a saved commit.
    pub(super) fn announce_commit(&self, event: CommitEvent) {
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

    /// Names the jobs this commit can unblock, and records the sinks and tables involved.
    pub(super) fn jobs_to_wake(&self, staged: &mut Staged, vectors: bool, delivery: bool) -> u32 {
        let mut wake = 0;
        if !staged.declared.is_empty() || staged.kind == Staging::Schema {
            wake = u32::MAX;
        }
        let changes = &mut staged.changes;
        if changes.versions_dropped {
            wake |= DROPPED;
        }
        if changes.erasing
            || changes.reclaim.is_some()
            || changes
                .changed_tables()
                .any(|t| t.ops.may_include(crate::types::RowOperation::Delete))
        {
            wake |= FREED;
        }
        if !changes.expiry.is_empty() {
            let mut due = locked(&self.expiry);
            for (id, at) in std::mem::take(&mut changes.expiry) {
                let earliest = due.entry(id).or_insert(at);
                *earliest = (*earliest).min(at);
            }
            wake |= EXPIRY;
        }
        if vectors {
            wake |= VECTORS;
        }
        if delivery {
            locked(&self.routed).events.append(&mut changes.routed);
            wake |= ROUTED;
        }
        if !changes.released.events.is_empty() || changes.retention_changed {
            wake |= ROOM | RETIRE;
        }
        if changes.more_retention.is_some() {
            wake |= RETIRE;
        }
        wake
    }
}
