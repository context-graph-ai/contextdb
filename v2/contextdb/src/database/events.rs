//! The sinks a handle connects, what an operator does about a sink — see how far it has got,
//! and send it back or forward — and the trigger history.

use super::Database;
use crate::commit::CommitKind::Bookkeeping;
use crate::events::{CASCADE_DEPTH_CAP, Deliveries, retained};
use crate::memory::Owned;
use crate::schema::Named;
use crate::store::{AUDIT, LAST_AUDIT, Read, SinkPosition, View};
use crate::system::locked;
use crate::types::event::EventId;
use crate::types::{Error, Principal, Result, SinkError, SinkEvent};
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Weak};
use std::time::Duration;

impl<A> Database<A> {
    /// Connects `deliver` as a declared sink's code, replacing any code connected to it. Every
    /// attempt uses the connecting handle's visibility; None inherits its principal. Delivery
    /// runs after commit. The code stays connected until [`SinkConnection::disconnect`] or a
    /// later connection replaces it; dropping the connection leaves it connected.
    pub fn connect_sink<F>(
        &self,
        name: &str,
        principal: Option<Principal>,
        deliver: F,
    ) -> Result<SinkConnection>
    where
        F: Fn(&SinkEvent) -> std::result::Result<(), SinkError> + Send + Sync + 'static,
    {
        let open = self.opened()?;
        let newest = || Ok(open.newest()?.1);
        let given = (&newest as &dyn Fn() -> Result<Arc<_>>, &open.quota);
        let generation =
            (open.deliveries).register(given, name, &self.inner.reader, principal, deliver)?;
        open.signal.wake();
        Ok(SinkConnection {
            deliveries: Arc::downgrade(&open.deliveries),
            sink: name.into(),
            generation,
        })
    }
}

/// Where a seek to `to` starts the sink, or its refusal.
fn start_at(view: &View, to: Option<EventId>) -> Result<EventId> {
    let oldest = view.oldest_event_mark()?;
    let Some(to) = to else {
        return Ok(oldest);
    };
    if to < oldest {
        return Err(Error::HistoryTrimmed {
            requested: to,
            oldest,
        });
    }
    match view.newest_saved_event()? {
        Some(newest) if to <= newest => Ok(to),
        newest => Err(Error::EventNotSaved {
            requested: to,
            newest,
        }),
    }
}

/// A sink's connected code, as [`Database::connect_sink`] connected it. It holds nothing of the
/// store, so it never keeps the store open.
#[must_use = "dropping the connection leaves the code connected; disconnect it to stop delivery"]
pub struct SinkConnection {
    deliveries: Weak<Deliveries>,
    sink: String,
    generation: u64,
}

impl SinkConnection {
    /// Disconnects the code, unless a later connection has replaced it or the store has closed.
    /// What the sink is owed stays, for the next code connected to it.
    pub fn disconnect(self) {
        if let Some(deliveries) = self.deliveries.upgrade() {
            deliveries.disconnect(&self.sink, self.generation);
        }
    }
}

impl Database {
    /// The deepest a trigger's writes may fire triggers again. Initial firings are at depth
    /// one; a firing beyond the cap refuses the whole commit.
    pub const TRIGGER_CASCADE_DEPTH_CAP: u32 = CASCADE_DEPTH_CAP;

    /// Sends the sink back or forward: it is handed its events from `to` on, `to` included, also
    /// those delivered before. When `to` was erased, or names no event between two that exist,
    /// the sink goes on from the next event kept after it. `None` starts at the oldest event kept,
    /// and with no event kept, at the next one saved.
    ///
    /// Deliveries still pending are dropped, and so is `missed_before`. The seek is saved when
    /// this returns. It waits for a delivery pass or a PURGE under way to end.
    ///
    /// # Errors
    ///
    /// `CallbackReentry` inside a sink's code, and `SinkNotDeclared` for an unknown sink. A `to`
    /// before where the log begins returns `HistoryTrimmed`, and a `to` past the newest saved
    /// event returns `EventNotSaved`. With the log empty, every `to` at or past where it begins
    /// returns `EventNotSaved`.
    pub fn seek_sink(&self, sink: &str, to: Option<EventId>) -> Result<()> {
        let open = self.opened()?;
        if open.deliveries.in_sink_call() {
            let operation = "seek_sink inside a sink".into();
            return Err(Error::CallbackReentry { operation });
        }
        let asked = asked_sink(open, sink)?;
        seek_declared(open, sink, asked.as_ref(), to)
    }

    /// The newest 1,024 firings, oldest first, whatever their age. A refused write's firings
    /// are stored `RolledBack` before its refusal returns, under a `firing_tx` no commit
    /// carries.
    pub fn trigger_audit_log(&self) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
        let open = self.opened()?;
        let (view, _) = open.newest()?;
        let head = view.number(LAST_AUDIT)?;
        audit(open, &view, head.saturating_sub(1024), &|_, _| true)
    }

    /// The stored firings `keep` admits, oldest first, each inside the retention period by its
    /// stamp. One the retention judged expired never returns, whatever the period or the clock
    /// later.
    pub fn trigger_audit_history(
        &self,
        keep: impl Fn(&crate::TriggerAuditEntry) -> bool,
    ) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
        let open = self.opened()?;
        let (view, _) = open.newest()?;
        let now = crate::system::now_millis(&*open.clock);
        let period = open.audit_retention.load(Relaxed);
        audit(open, &view, 0, &|stamp, e| {
            retained(stamp, now, period) && keep(e)
        })
    }

    /// Sets how long a firing stays in the history: seven days on every open, never stored.
    pub fn set_trigger_audit_retention(&self, period: Duration) -> Result<()> {
        let millis = u64::try_from(period.as_millis()).unwrap_or(u64::MAX);
        self.opened()?.audit_retention.store(millis, Relaxed);
        Ok(())
    }

    /// How long a firing stays in the history.
    pub fn trigger_audit_retention(&self) -> Result<Duration> {
        let millis = self.opened()?.audit_retention.load(Relaxed);
        Ok(Duration::from_millis(millis))
    }
}

/// The stored firings from number `from` that `keep` admits by stamp and entry, charged.
fn audit(
    open: &super::Open,
    view: &crate::store::View,
    from: u64,
    keep: &dyn Fn(i64, &crate::TriggerAuditEntry) -> bool,
) -> Result<crate::Owned<Vec<crate::TriggerAuditEntry>>> {
    let mut held = open.quota.lease(0, "trigger audit answer")?;
    let mut answer = Vec::new();
    let from = [&[AUDIT][..], &from.to_be_bytes()].concat();
    let span = (Included(&from[..]), Excluded(&[AUDIT + 1][..]));
    view.runtime_records(span, &mut |_, value| {
        let bad = || view.damaged("an invalid audit record");
        held.grow(value.len() as u64)?;
        let (stamp, entry) = crate::events::read_audit(value).ok_or_else(bad)?;
        match keep(stamp, &entry) {
            true => held
                .room(&mut answer, usize::MAX)
                .map(|()| answer.push(entry))?,
            false => held.shrink(value.len() as u64),
        }
        Ok(true)
    })?;
    Ok(crate::Owned::charged(answer, held))
}

/// The sink's declaration in force as a seek is asked for: the sink the seek is to move.
pub(super) fn asked_sink(open: &super::Open, sink: &str) -> Result<Option<Weak<Owned<Named>>>> {
    Ok(open
        .newest()?
        .1
        .sink(sink)
        .map(|(entry, _)| Arc::downgrade(entry)))
}

/// Moves the position of the sink declared as `asked` to `to`, with delivery and the writer's
/// turn held. A sink a DROP SINK removed while this waited is refused, even when one was
/// declared again under its name, and no position is made or moved. The write goes through to
/// the data file in parts, so removing a backlog of any length holds a bounded part of it in
/// memory, and still commits once.
pub(super) fn seek_declared(
    open: &super::Open,
    sink: &str,
    asked: Option<&Weak<Owned<Named>>>,
    to: Option<EventId>,
) -> Result<()> {
    let _pass = locked(&open.deliveries.active);
    let mut staged = open.turn()?.stage(true, &crate::query::Reader::admin())?;
    let current = staged
        .catalog
        .sink(sink)
        .map(|(entry, _)| Arc::as_ptr(entry));
    if current.is_none() || asked.map(Weak::as_ptr) != current {
        return Err(Error::SinkNotDeclared {
            sink_name: sink.into(),
        });
    }
    let changes = &mut *staged.work().changes;
    let base = changes.base();
    let next = start_at(base, to)?;
    let waiting = base.deliveries_from(sink, next)?;
    let mut position = changes
        .staged_position(sink)?
        .unwrap_or(SinkPosition::new(next));
    (position.next, position.waiting, position.missed_before) = (next, waiting, None);
    match changes
        .remove_pending_of(sink)
        .and_then(|()| changes.put_sink_position(sink, &position))
    {
        Err(error) if staged.changes.missing_pages.is_some() => {
            return Err(staged.release_and_delete_old_events(error).into_error());
        }
        result => result?,
    }
    staged.commit(Bookkeeping)?;
    open.deliveries.sink_moved(sink);
    open.signal.wake();
    Ok(())
}
