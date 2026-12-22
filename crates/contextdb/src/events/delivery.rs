//! The sinks' code connected in this open, and the counters a delivery pass keeps for each.
//! What a sink is owed is in the store: `store/sinks.rs` keeps its position in the log and its
//! pending deliveries, and `maintenance/deliver/` hands the events over.
use super::{
    EventBusStatus, EventTypeStatus, RouteStatus, ScheduleStatus, SinkMetrics, SinkStatus,
    StatusMode,
};
use crate::memory::{Lease, Quota};
use crate::query::Reader;
use crate::schema::Catalog;
use crate::sql::ast::NamedDeclaration;
use crate::store::{PendingState, Read as _, View};
use crate::system::locked;
use crate::types::event::{CommitCause, EventId};
use crate::types::{Error, Principal, Result, SinkError, SinkEvent, TxId};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod tests;

type Handler = dyn Fn(&SinkEvent) -> std::result::Result<(), SinkError> + Send + Sync;

pub(crate) enum SinkMovement {
    Seek,
    Skip,
}

/// A sink's code, the reader it connected with, and the generation of its connection.
pub(crate) struct ConnectedSink {
    pub(crate) code: Box<Handler>,
    pub(crate) reader: Reader,
    pub(crate) generation: u64,
    _held: Lease,
}

impl ConnectedSink {
    /// Whether this is the connection of `generation`. Callers only borrow the connection to
    /// compare it and never keep their own reference to it. So a caller that holds the writer's
    /// turn can never end up with the last reference to the sink's code, whose drop would run
    /// the code's destructor while the turn is held.
    pub(crate) fn is(&self, generation: u64) -> bool {
        self.generation == generation
    }
}

/// A sink's counters in this open and, in memory, how far its scan of the log went, so an idle
/// pass reads no event twice. A seek resets the scan.
pub(crate) struct SinkCounters {
    pub(crate) metrics: SinkMetrics,
    /// Deliveries settled in this open with at least one uncertain call, and a committed
    /// watermark at which they had all settled.
    pub(crate) settled_uncertain: Option<(TxId, u64)>,
    pub(crate) scan: Option<EventId>,
    _held: Lease,
}

#[derive(Default)]
pub(crate) struct Deliveries {
    /// Shared with the refusal counts so live readers can report drops.
    pub(crate) access_denials_dropped: Arc<AtomicU64>,
    pub(crate) callbacks: Mutex<BTreeMap<String, Arc<ConnectedSink>>>,
    /// Held by a delivery pass, a `PURGE` and a seek, so that one runs at a time.
    pub(crate) active: Mutex<()>,
    active_thread: Mutex<ActiveCall>,
    counters: Mutex<BTreeMap<String, SinkCounters>>,
    /// The generation the next connection is given.
    next: AtomicU64,
    /// Goes up by one each time a delivery pass begins, or a sink is moved by a seek or
    /// dropped. A pass remembers which deliveries it tried and left owed. If this count has
    /// changed since the pass began, that list may be out of date and is ignored.
    passes_and_seeks: AtomicU64,
    /// Where the last pass that made all its calls left its sinks, for the next pass to go on
    /// from.
    resume: Mutex<Option<Resume>>,
}

/// The thread that is running a sink callback, or dropping a sink's code. Only a running
/// callback has a cause, and only a running callback has a sink's name. The caller's string
/// holding that name is moved here rather than copied, so no new memory is allocated for it,
/// and it is moved back to the caller when the call ends, even when the call panics. Dropping
/// a sink's code passes an empty string.
#[derive(Default)]
struct ActiveCall {
    thread: Option<std::thread::ThreadId>,
    sink: String,
    cause: Option<CommitCause>,
}

struct Restore<'a>(&'a Mutex<ActiveCall>, ActiveCall, &'a mut String);

impl Drop for Restore<'_> {
    fn drop(&mut self) {
        std::mem::swap(&mut *locked(self.0), &mut self.1);
        *self.2 = std::mem::take(&mut self.1.sink);
    }
}

/// Where the last delivery pass that made all its calls left each of its sinks, and which sink
/// made its last call, so that the next pass goes on from there: every sink's deliveries get
/// their turn however many calls the ones before them use.
pub(crate) struct Resume {
    /// Every sink of the pass, in the order the pass took them.
    stops: Vec<Stop>,
    /// The sink of `stops` that made the pass's last call.
    caller: usize,
    /// Charges `stops`, moved from the pass that made them.
    held: Lease,
}

/// Where a pass that made all its calls left one sink.
pub(crate) struct Stop {
    pub(crate) sink: String,
    /// For a callback sink left partway through its pending deliveries, the one it called or
    /// looked at last there: the next pass takes the ones after it first.
    pub(crate) after: Option<(EventId, String)>,
    /// The deliveries it took from the log since it last went back for its older pending ones.
    pub(crate) from_log: usize,
}

impl Resume {
    /// Where a pass left `stops`, with `caller` the one that made its last call, and the lease
    /// that charges them.
    pub(crate) fn new(stops: Vec<Stop>, caller: usize, held: Lease) -> Self {
        Self {
            stops,
            caller,
            held,
        }
    }

    /// Every sink of the pass, in its order.
    pub(crate) fn stops(&self) -> &[Stop] {
        &self.stops
    }

    /// The sink that made the pass's last call: the next pass begins at the sink after it.
    pub(crate) fn caller(&self) -> Option<&str> {
        self.stops.get(self.caller).map(|stop| stop.sink.as_str())
    }

    /// Forgets where the pass left `sink`, which a seek moved or a drop removed.
    fn reset(&mut self, sink: &str) {
        for stop in self.stops.iter_mut().filter(|stop| stop.sink == sink) {
            if let Some((_, route)) = stop.after.take() {
                self.held.shrink(route.len() as u64);
            }
            stop.from_log = 0;
        }
    }
}

impl Deliveries {
    /// Registers a callback for a callback sink and returns its generation.
    /// Rejects a function sink or a conflict with the handle's declared principal.
    ///
    /// `newest` is read while the registry is held, so a DROP SINK published before the read
    /// refuses the code, and one published after it finds the code and disconnects it.
    pub(crate) fn register<F>(
        &self,
        (newest, quota): (&dyn Fn() -> Result<Arc<Catalog>>, &Quota),
        name: &str,
        reader: &Reader,
        principal: Option<Principal>,
        deliver: F,
    ) -> Result<u64>
    where
        F: Fn(&SinkEvent) -> std::result::Result<(), SinkError> + Send + Sync + 'static,
    {
        let mut callbacks = locked(&self.callbacks);
        let catalog = newest()?;
        let sink = catalog.require_sink(name)?;
        if sink.sink_type.function().is_some() {
            return Err(Error::SinkIsSqlFunction { sink: name.into() });
        }
        // A handle that declared a principal delivers as it, and may not ask for anyone else.
        // Any principal the sink retains (supplied here or inherited from a scoped handle) is
        // charged to this sink's registration lease.
        let declared = reader.principal.as_deref();
        if let (Some(held), Some(asked)) = (declared, &principal)
            && held != asked
        {
            return Err(Error::SinkPrincipalMismatch);
        }
        let principal_bytes = declared
            .or(principal.as_ref())
            .map_or(0, |p| p.shared_bytes());
        let bytes = (name.len() + size_of::<F>() + 256) as u64 + principal_bytes;
        let held = quota.lease(bytes, "sink registration")?;
        let mut reader = reader.clone();
        reader.principal = reader.principal.or_else(|| principal.map(Arc::new));
        // Choosing a principal narrows delivery even when the connecting handle is an admin.
        reader.admin &= reader.principal.is_none();
        let generation = self.next.fetch_add(1, Relaxed);
        let entry = Arc::new(ConnectedSink {
            code: Box::new(deliver),
            reader,
            generation,
            _held: held,
        });
        let replaced = callbacks.insert(name.into(), entry);
        // Code replaced is let go with no lock held, since what it holds may run code that
        // needs one.
        drop(callbacks);
        drop(replaced);
        Ok(generation)
    }

    /// Disconnects the sink's code if it is still the connection of `generation`; what it is
    /// owed stays in the store. The code is let go with no lock held.
    pub(crate) fn disconnect(&self, name: &str, generation: u64) {
        let mut callbacks = locked(&self.callbacks);
        let current = callbacks
            .get(name)
            .is_some_and(|entry| entry.is(generation));
        let removed = current.then(|| callbacks.remove(name));
        drop(callbacks);
        drop(removed);
    }

    /// Forgets a dropped sink after publication and under the writer's turn. Registration
    /// reads the published catalog under the callback lock, so a registration for this name
    /// still belongs to the dropped sink across policy replacements. Redeclaration needs
    /// the writer's turn. A pass or readiness check that began before sees the sinks moved.
    /// Returns the removed code for the caller to let go once it holds no lock.
    pub(crate) fn forget(&self, name: &str) -> Option<Arc<ConnectedSink>> {
        let removed = locked(&self.callbacks).remove(name);
        locked(&self.counters).remove(name);
        self.forget_stop(name);
        removed
    }

    /// A seek moved the sink: the next pass scans it from its new position, and every pass
    /// running sees the sinks moved. A sink with no counters has no scan to reset.
    pub(crate) fn sink_moved(&self, sink: &str, movement: SinkMovement) {
        if let Some(counters) = locked(&self.counters).get_mut(sink) {
            counters.scan = None;
            if matches!(movement, SinkMovement::Seek) {
                counters.metrics.entries_examined = 0;
            }
        }
        self.forget_stop(sink);
    }

    /// A seek or drop invalidates the saved stop and the running pass's list of attempts.
    fn forget_stop(&self, sink: &str) {
        if let Some(resume) = locked(&self.resume).as_mut() {
            resume.reset(sink);
        }
        self.bump_passes_and_seeks();
    }

    /// The count of passes begun and sinks moved so far.
    pub(crate) fn passes_and_seeks(&self) -> u64 {
        self.passes_and_seeks.load(Relaxed)
    }

    /// Adds one to the count of passes and seeks, and answers the new count.
    pub(crate) fn bump_passes_and_seeks(&self) -> u64 {
        self.passes_and_seeks.fetch_add(1, Relaxed) + 1
    }

    /// Takes where the last pass that made all its calls left its sinks.
    pub(crate) fn take_resume(&self) -> Option<Resume> {
        locked(&self.resume).take()
    }

    /// Keeps where a pass left its sinks, `None` for one that did not make all its calls.
    pub(crate) fn keep_resume(&self, resume: Option<Resume>) {
        *locked(&self.resume) = resume;
    }

    pub(crate) fn connected(&self, sink: &crate::types::SinkDecl) -> bool {
        sink.sink_type.function().is_none() && locked(&self.callbacks).contains_key(&sink.name)
    }

    /// Whether the sink's code is the connection of `generation`. Keeps no reference to the
    /// code: the registry's entry is only borrowed for the comparison in [`ConnectedSink::is`].
    pub(crate) fn connected_as(&self, name: &str, generation: u64) -> bool {
        let callbacks = locked(&self.callbacks);
        callbacks.get(name).is_some_and(|e| e.is(generation))
    }

    /// Runs `change` on the sink's counters, making empty ones the first time and counting their
    /// memory against the memory limit.
    pub(crate) fn with_or_create_sink_counters<T>(
        &self,
        quota: &Quota,
        sink: &str,
        change: impl FnOnce(&mut SinkCounters) -> T,
    ) -> Result<T> {
        let mut counters = locked(&self.counters);
        let sink_counters = if let Some(kept) = counters.get_mut(sink) {
            kept
        } else {
            let held = quota.lease((sink.len() + 256) as u64, "sink counters")?;
            counters.entry(sink.into()).or_insert(SinkCounters {
                metrics: SinkMetrics::default(),
                settled_uncertain: None,
                scan: None,
                _held: held,
            })
        };
        Ok(change(sink_counters))
    }

    /// Changes the sink's counters when this open has them. Makes none and allocates nothing.
    pub(crate) fn update_counters(&self, sink: &str, change: impl FnOnce(&mut SinkCounters)) {
        if let Some(counters) = locked(&self.counters).get_mut(sink) {
            change(counters);
        }
    }

    /// Where the sink's scan stood at the end of the last pass that kept it. Makes no counters.
    pub(crate) fn kept_scan(&self, sink: &str) -> Option<EventId> {
        locked(&self.counters)
            .get(sink)
            .and_then(|counters| counters.scan)
    }

    /// The sink's metrics: this open's counters, and what the store says it is owed.
    pub(crate) fn metrics(&self, quota: &Quota, view: &View, sink: &str) -> Result<SinkMetrics> {
        let mut key = quota.lease(0, "sink metrics")?;
        self.sink_metrics(view, sink, true, &mut key)
    }

    /// The sink's metrics: with `live`, this open's counters, and otherwise none; and what the
    /// store says it is owed: `queued` is its `waiting`, and `uncertain` is at least its pending
    /// deliveries that may have acted. The key its position is read under is charged to `key`.
    fn sink_metrics(
        &self,
        view: &View,
        sink: &str,
        live: bool,
        key: &mut Lease,
    ) -> Result<SinkMetrics> {
        let mut metrics = SinkMetrics::default();
        let mut settled_uncertain = 0;
        if live && let Some(kept) = locked(&self.counters).get(sink) {
            metrics = kept.metrics.clone();
            if let Some((at, count)) = kept.settled_uncertain
                && at <= view.commit()
            {
                settled_uncertain = count;
            }
        }
        let position = view.sink_position(sink, key)?;
        metrics.queued = position.map_or(0, |position| position.waiting);
        metrics.waiting_bytes = position.map_or(0, |position| position.waiting_bytes);
        metrics.missed_deliveries = position.map_or(0, |position| position.missed_deliveries);
        metrics.missed_before = position.and_then(|position| position.missed_before);
        metrics.blocked_on_event = None;
        let mut pending_uncertain = 0;
        view.pending_deliveries(sink, None, &mut |id, delivery| {
            if delivery.failed() && metrics.blocked_on_event.is_none() {
                metrics.blocked_on_event = Some(id.event);
            }
            pending_uncertain += u64::from(delivery.state != PendingState::Idle);
            Ok(true)
        })?;
        // Settled and pending deliveries are disjoint. The live count can be higher if
        // a callback returned more than one uncertain outcome for the same delivery.
        metrics.uncertain = metrics
            .uncertain
            .max(settled_uncertain.saturating_add(pending_uncertain));
        Ok(metrics)
    }

    /// Lists the catalog's sources and destinations. A live writer opened
    /// without code pauses only TX schedules. Offline counts come from storage.
    pub(crate) fn status(
        &self,
        view: &View,
        catalog: &Catalog,
        quota: &Quota,
        mode: StatusMode,
    ) -> Result<crate::Owned<EventBusStatus>> {
        let live = matches!(mode, StatusMode::Live { .. });
        // A view a PURGE erased answers nothing, sinks declared or not.
        view.valid()?;
        let mut held = catalog.answering(quota, 1)?;
        let mut status = EventBusStatus {
            access_denials_dropped: if live {
                self.access_denials_dropped.load(Relaxed)
            } else {
                0
            },
            live,
            event_types: Vec::new(),
            sinks: Vec::new(),
            routes: Vec::new(),
            schedules: Vec::new(),
        };
        for (event, _) in catalog.named_values() {
            match event {
                NamedDeclaration::EventType(event) => status.event_types.push(EventTypeStatus {
                    name: event.name.clone(),
                    source: event.source.clone(),
                }),
                NamedDeclaration::Sink(sink) => {
                    // The key the sink's position is read under is lent from the answer's
                    // charge, which holds the sink's name already.
                    let mut key = held.split((2 + sink.name.len() as u64).min(held.bytes()));
                    let metrics = self.sink_metrics(view, &sink.name, live, &mut key);
                    let lent = key.bytes();
                    key.give(&mut held, lent);
                    status.sinks.push(SinkStatus {
                        name: sink.name.clone(),
                        sink_type: sink.sink_type.as_str().into(),
                        callback_registered: live && self.connected(sink),
                        metrics: metrics?,
                    });
                }
                NamedDeclaration::Route(route) => status.routes.push(RouteStatus {
                    name: route.name.clone(),
                    event_type: route.event_type.clone(),
                    sink: route.sink.clone(),
                }),
                NamedDeclaration::Schedule(d) => status.schedules.push(ScheduleStatus {
                    name: d.name.clone(),
                    state: mode.schedule_state(&d.kind),
                }),
                _ => {}
            }
        }
        Ok(crate::Owned::charged(status, held))
    }

    /// Whether this thread is inside one of this store's host sink callbacks.
    pub(crate) fn in_sink_call(&self) -> bool {
        locked(&self.active_thread).thread == Some(std::thread::current().id())
    }

    /// The cause of a commit on this thread while it handles an event.
    pub(crate) fn cause_here(&self) -> Option<CommitCause> {
        let call = locked(&self.active_thread);
        call.cause
            .filter(|_| call.thread == Some(std::thread::current().id()))
    }

    /// Copies the name only for a refused write with a cause on this thread.
    pub(crate) fn active_sink(&self) -> String {
        locked(&self.active_thread).sink.clone()
    }

    /// Runs a host sink with [`Deliveries::in_sink_call`] true for this store and catches its
    /// panic, restoring the earlier thread and cause however the sink ends.
    pub(crate) fn during_sink_call<T>(
        &self,
        name: &mut String,
        cause: Option<CommitCause>,
        run: impl FnOnce() -> T,
    ) -> std::thread::Result<T> {
        let mut call = ActiveCall {
            thread: Some(std::thread::current().id()),
            sink: std::mem::take(name),
            cause,
        };
        std::mem::swap(&mut *locked(&self.active_thread), &mut call);
        let _restore = Restore(&self.active_thread, call, name);
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
    }

    /// Lets go of `held`, which may be the last hold on a sink's callback, as a sink call is
    /// made: what the callback captured is dropped with this thread inside a sink call, so a
    /// destructor that runs a statement needing the delivery lock the caller holds is refused
    /// `CallbackReentry` instead of waiting on its own thread. A destructor's panic is caught.
    pub(crate) fn release<T>(&self, held: T) {
        let _ = self.during_sink_call(&mut String::new(), None, move || drop(held));
    }
}
