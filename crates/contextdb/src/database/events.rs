//! The sinks a handle connects, what an operator does about a sink — see how far it has got,
//! and send it back or forward.

use super::Database;
use crate::commit::CommitKind::Bookkeeping;
use crate::events::{Deliveries, SinkMovement};
use crate::memory::Owned;
use crate::schema::Named;
use crate::store::{ChangeSet, SinkPosition, View};
use crate::types::event::EventId;
use crate::types::{Error, Principal, Result, SinkEvent, excerpt};
use std::sync::{Arc, Weak};

impl<A> Database<A> {
    /// Connects `code` to a declared sink. Each call gets a handle with this connection's
    /// visibility, one saved event and a [`crate::SinkResponse`]. `None` inherits the handle's
    /// principal. The handle holds the store only during a statement.
    ///
    /// A later connection replaces this one. [`SinkConnection::disconnect`] takes its own
    /// code off again. Dropping the connection leaves it connected.
    pub fn connect_sink<F>(
        &self,
        name: &str,
        principal: Option<Principal>,
        code: F,
    ) -> Result<SinkConnection>
    where
        F: Fn(Database<A>, SinkEvent, crate::events::SinkResponse) + Send + Sync + 'static,
    {
        let open = self.opened()?;
        let newest = || Ok(open.last_committed_state()?.catalog);
        let given = (
            &newest as &dyn Fn() -> Result<Arc<_>>,
            &open.quota,
            &*open.sink_calls,
        );
        let writer = super::Access::Sink(open.gate.clone(), Arc::downgrade(open.writer()));
        let deliver = move |reader, event, response| {
            code(
                Database::of(super::Handle {
                    writer: writer.clone(),
                    reader,
                }),
                event,
                response,
            )
        };
        let (generation, replaced) =
            (open.deliveries).register(given, name, &self.inner.reader, principal, deliver)?;
        drop(replaced);
        open.sink_changed(name);
        Ok(SinkConnection {
            gate: open.gate.clone(),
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
        Some(newest) => Err(Error::EventNotSaved {
            requested: to,
            newest,
        }),
        None => Err(Error::LogEmpty { requested: to }),
    }
}

/// A sink's connected code, as [`Database::connect_sink`] connected it. It holds nothing of the
/// store, so it never keeps the store open.
pub struct SinkConnection {
    gate: Arc<crate::commit::Gate>,
    deliveries: Weak<Deliveries>,
    sink: String,
    generation: u64,
}

impl SinkConnection {
    /// Disconnects the code, unless a later connection has replaced it or the store has closed.
    /// What waits for the sink stays, for the next code connected to it.
    pub fn disconnect(self) {
        if let Some(deliveries) = self.deliveries.upgrade()
            && deliveries.disconnect(&self.sink, self.generation)
            && let Ok(open) = self.gate.enter(false)
        {
            open.open.sink_changed(&self.sink);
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
    /// this returns. An answer still out for the old position no longer counts.
    ///
    /// # Errors
    ///
    /// `StatementInSink` inside a sink's code, and `SinkNotDeclared` for an unknown sink. A `to`
    /// before where the log begins returns `HistoryTrimmed`, and a `to` past the newest saved
    /// event returns `EventNotSaved`. With the log empty, every `to` at or past where it begins
    /// returns `LogEmpty`.
    pub fn seek_sink(&self, sink: &str, to: Option<EventId>) -> Result<()> {
        let open = self.control("seek_sink")?;
        let asked = asked_sink(&open, sink)?;
        seek_declared(&open, sink, asked.as_ref(), to)
    }
}

/// The sink's declaration in force as a seek is asked for: the sink the seek is to move.
pub(super) fn asked_sink(
    open: &super::OpenStore,
    sink: &str,
) -> Result<Option<Weak<Owned<Named>>>> {
    Ok(open
        .last_committed_state()?
        .catalog
        .sink(sink)
        .map(|(entry, _)| Arc::downgrade(entry)))
}

/// Moves the position of the sink declared as `asked` to `to`, with the writer's
/// commit lock held. A sink a DROP SINK removed while this waited is refused, even when one was
/// declared again under its name, and no position is made or moved. The write goes through to
/// the data file in parts, so removing a backlog of any length holds a bounded part of it in
/// memory, and still commits once.
pub(super) fn seek_declared(
    open: &super::OpenStore,
    sink: &str,
    asked: Option<&Weak<Owned<Named>>>,
    to: Option<EventId>,
) -> Result<()> {
    outside_sink(open, "seek_sink")?;
    commit_bookkeeping(
        open,
        Some((sink, SinkMovement::Seek)),
        |changes, catalog| {
            let current = catalog.sink(sink).map(|(entry, _)| Arc::as_ptr(entry));
            if current.is_none() || asked.map(Weak::as_ptr) != current {
                return Err(Error::SinkNotDeclared {
                    sink_name: excerpt(sink),
                });
            }
            let base = changes.base();
            let next = start_at(base, to)?;
            let backlog = base.deliveries_from(sink, next)?;
            let mut position = changes
                .staged_position(sink)?
                .unwrap_or(SinkPosition::new(next));
            position.seek(next);
            position.waiting = backlog.deliveries;
            position.waiting_bytes = backlog.bytes;
            position.missed_before = None;
            changes.remove_pending_of(sink)?;
            changes.put_sink_position(sink, &position)
        },
    )
}

pub(super) fn outside_sink(open: &super::OpenStore, statement: &str) -> Result<()> {
    if open.deliveries.in_sink_call() {
        let statement = statement.to_owned();
        return Err(Error::StatementInSink { statement });
    }
    Ok(())
}

/// Stages administrative bookkeeping and commits it while the
/// commit lock is held. A statement refused for room as it stages a part deletes the oldest
/// saved events that make the room it missed, as any refused write does.
pub(super) fn commit_bookkeeping(
    open: &super::OpenStore,
    moved: Option<(&str, SinkMovement)>,
    stage: impl FnOnce(&mut ChangeSet, &crate::schema::Catalog) -> Result<()>,
) -> Result<()> {
    let mut staged = open
        .acquire_commit_lock()?
        .begin_writing_in_parts(&crate::query::Reader::admin())?;
    let work = staged.work();
    let result = stage(work.changes, work.catalog);
    if let Some((sink, SinkMovement::Seek)) = moved {
        work.changes.void_sinks.insert(sink.into());
    }
    let (staged, ()) = staged.finish_staging(result).map_err(|r| r.into_error())?;
    staged.commit(Bookkeeping)?;
    if let Some((sink, movement)) = moved {
        open.deliveries.sink_moved(sink, movement);
        open.sink_changed(sink);
    }
    Ok(())
}
