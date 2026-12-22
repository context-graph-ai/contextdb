//! The sinks a handle connects, what an operator does about a sink — see how far it has got,
//! and send it back or forward.

use super::{Database, lock_delivery_outside_sink};
use crate::commit::CommitKind::Bookkeeping;
use crate::events::{Deliveries, SinkMovement};
use crate::memory::Owned;
use crate::schema::Named;
use crate::store::{ChangeSet, SinkPosition, View};
use crate::types::event::EventId;
use crate::types::{Error, Principal, Result, SinkError, SinkEvent};
use std::sync::{Arc, Weak};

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
        Some(newest) if to <= newest => Ok(to.normalize_cursor()),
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
        let asked = asked_sink(open, sink)?;
        seek_declared(open, sink, asked.as_ref(), to)
    }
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
    commit_bookkeeping(
        open,
        "seek_sink",
        Some((sink, SinkMovement::Seek)),
        |changes, catalog| {
            let current = catalog.sink(sink).map(|(entry, _)| Arc::as_ptr(entry));
            if current.is_none() || asked.map(Weak::as_ptr) != current {
                return Err(Error::SinkNotDeclared {
                    sink_name: sink.into(),
                });
            }
            let base = changes.base();
            let next = start_at(base, to)?;
            let owed = base.deliveries_from(sink, next)?;
            let mut position = changes
                .staged_position(sink)?
                .unwrap_or(SinkPosition::new(next));
            position.next = next;
            position.waiting = owed.deliveries;
            position.waiting_bytes = owed.bytes;
            position.missed_before = None;
            changes.remove_pending_of(sink)?;
            changes.put_sink_position(sink, &position)
        },
    )
}

/// Stages administrative bookkeeping with `stage` and commits it, while delivery and the
/// writer's turn are held. A statement refused for room as it stages a part deletes the oldest
/// saved events that make the room it missed, as any refused write does.
pub(super) fn commit_bookkeeping(
    open: &super::Open,
    statement: &str,
    moved: Option<(&str, SinkMovement)>,
    stage: impl FnOnce(&mut ChangeSet, &crate::schema::Catalog) -> Result<()>,
) -> Result<()> {
    let _pass = lock_delivery_outside_sink(open, statement)?;
    let mut staged = open.turn()?.stage(true, &crate::query::Reader::admin())?;
    let work = staged.work();
    let result = stage(work.changes, work.catalog);
    let (staged, ()) = staged.finish_staging(result).map_err(|r| r.into_error())?;
    staged.commit(Bookkeeping)?;
    if let Some((sink, movement)) = moved {
        open.deliveries.sink_moved(sink, movement);
        open.signal.wake();
    }
    Ok(())
}
