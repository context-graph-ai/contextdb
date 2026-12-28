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

/// What a commit has to tell once it is on the disk, made ready before it.
pub(super) struct Announcement {
    /// For the subscribers.
    pub(super) event: CommitEvent,
    pub(super) wake: JobsToWake,
}

/// The jobs a commit can unblock, with the tables whose rows expire and the sinks involved.
pub(super) struct JobsToWake {
    jobs: u32,
    expiry: std::collections::BTreeMap<crate::store::TableId, i64>,
    sinks: std::collections::BTreeSet<String>,
}

impl JobsToWake {
    /// Only the commit itself knows whether it dropped old versions of rows.
    pub(super) fn add_dropped(&mut self, versions_dropped: bool) {
        if versions_dropped {
            self.jobs |= DROPPED;
        }
    }
}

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

    pub(super) fn wake_jobs(&self, wake: JobsToWake) {
        let mut due = locked(&self.expiry);
        for (id, at) in wake.expiry {
            let earliest = due.entry(id).or_insert(at);
            *earliest = (*earliest).min(at);
        }
        drop(due);
        locked(&self.routed).events.extend(wake.sinks);
        if wake.jobs != 0 {
            self.maintenance_signal.name(wake.jobs);
        }
    }
}

impl Staged {
    /// The jobs its commit can unblock: `vectors` when an index build became due, `delivery` when
    /// a route selected an event of it.
    pub(super) fn jobs_to_wake(&mut self, vectors: bool, delivery: bool) -> JobsToWake {
        let mut wake = 0;
        if !self.declared.is_empty() || self.kind == Staging::Schema {
            wake = u32::MAX;
        }
        let changes = &mut self.changes;
        if changes.erasing
            || changes.reclaim.is_some()
            || changes
                .changed_tables()
                .any(|t| t.ops.may_include(crate::types::RowOperation::Delete))
        {
            wake |= FREED;
        }
        if !changes.expiry.is_empty() {
            wake |= EXPIRY;
        }
        if vectors {
            wake |= VECTORS;
        }
        let mut sinks = Default::default();
        if delivery {
            sinks = std::mem::take(&mut changes.routed);
            wake |= ROUTED;
        }
        if !changes.released.events.is_empty() || changes.retention_changed {
            wake |= ROOM | RETIRE;
        }
        if changes.more_retention.is_some() {
            wake |= RETIRE;
        }
        JobsToWake {
            jobs: wake,
            expiry: std::mem::take(&mut changes.expiry),
            sinks,
        }
    }
}
