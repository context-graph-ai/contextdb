//! The sinks' code connected in this open, and the counters a delivery pass keeps for each.
//! What a sink is owed is in the store: `store/sinks.rs` keeps its place in the log and its
//! pending deliveries, and `maintenance/deliver.rs` hands the events over.
use super::*;
use crate::memory::Owned;
use crate::query::Reader;
use crate::schema::Named;
use crate::store::{PendingState, Read as _, View};
use crate::types::Kind;
use crate::types::event::EventId;
use crate::types::{Principal, SinkError, SinkEvent};
use std::sync::Weak;

type Handler = dyn Fn(&SinkEvent) -> std::result::Result<(), SinkError> + Send + Sync;

/// A sink's code, the reader it connected with, and the generation of its connection.
pub(crate) struct ConnectedSink {
    pub(crate) code: Box<Handler>,
    pub(crate) reader: Reader,
    pub(crate) generation: u64,
    /// The sink's declaration it connected to. A DROP SINK disconnects only code connected to
    /// the declaration it dropped, never code connected to one declared again since.
    declared: Weak<Owned<Named>>,
    _held: Lease,
}

/// A sink's counters in this open and, in memory, how far its scan of the log went, so an idle
/// pass reads no event twice. A seek resets the scan.
pub(crate) struct SinkCounters {
    pub(crate) metrics: SinkMetrics,
    pub(crate) scan: Option<EventId>,
    _held: Lease,
}

#[derive(Default)]
pub(crate) struct Deliveries {
    pub(crate) callbacks: Mutex<BTreeMap<String, Arc<ConnectedSink>>>,
    /// Held by a delivery pass, a `PURGE` and a seek, so that one runs at a time.
    pub(crate) active: Mutex<()>,
    /// The thread currently inside one of this store's host sink callbacks, if any.
    active_thread: Mutex<Option<std::thread::ThreadId>>,
    pub(crate) counters: Mutex<BTreeMap<String, SinkCounters>>,
    /// The generation the next connection is given.
    next: std::sync::atomic::AtomicU64,
    /// Goes up by one each time a delivery pass begins or a sink is moved by a seek. A pass
    /// remembers which deliveries it tried and left owed. If this count has changed since the
    /// pass began, that list may be out of date and is ignored.
    pub(crate) passes_and_seeks: std::sync::atomic::AtomicU64,
}

impl Deliveries {
    /// Registers host code for a callback sink and returns its generation.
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
        let declared = catalog.named.get(&(Kind::Sink, name.to_owned()));
        let sink_name = || name.to_owned();
        match declared.map(|entry| &entry.0) {
            Some(NamedDeclaration::Sink(sink)) if sink.sink_type.function().is_none() => {}
            Some(NamedDeclaration::Sink(_)) => {
                return Err(Error::SinkIsSqlFunction { sink: sink_name() });
            }
            _ => {
                return Err(Error::SinkNotDeclared {
                    sink_name: sink_name(),
                });
            }
        }
        let declared = declared.map_or_else(Weak::new, Arc::downgrade);
        // A handle that declared a principal delivers as it, and may not ask for anyone else.
        // Any principal the sink retains (supplied here or inherited from a scoped handle) is
        // charged to this sink's registration lease.
        if matches!((&reader.principal, &principal), (Some(held), Some(asked)) if **held != *asked)
        {
            return Err(Error::SinkPrincipalMismatch);
        }
        let mut reader = reader.clone();
        reader.principal = reader.principal.or_else(|| principal.map(Arc::new));
        let principal_bytes = reader
            .principal
            .as_deref()
            .map_or(0, Principal::shared_bytes);
        let bytes = (name.len() + size_of::<F>() + 256) as u64 + principal_bytes;
        let held = quota.lease(bytes, "sink registration")?;
        let generation = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let entry = Arc::new(ConnectedSink {
            code: Box::new(deliver),
            reader,
            generation,
            declared,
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
        let current = callbacks.get(name).map(|entry| entry.generation);
        let removed = (current == Some(generation)).then(|| callbacks.remove(name));
        drop(callbacks);
        drop(removed);
    }

    /// Forgets a dropped sink: the code connected to the declaration `dropped`, and the sink's
    /// counters. A pass or readiness check that began before sees the sinks moved. Answers the
    /// code taken away, for the caller to let go once it holds no lock, since what the code
    /// holds may run code that needs one.
    pub(crate) fn forget(
        &self,
        name: &str,
        dropped: &Weak<Owned<Named>>,
    ) -> Option<Arc<ConnectedSink>> {
        let mut callbacks = locked(&self.callbacks);
        let ours = callbacks
            .get(name)
            .is_some_and(|entry| entry.declared.ptr_eq(dropped));
        let removed = ours.then(|| callbacks.remove(name)).flatten();
        drop(callbacks);
        locked(&self.counters).remove(name);
        self.passes_and_seeks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        removed
    }

    pub(crate) fn connected(&self, name: &str) -> bool {
        locked(&self.callbacks).contains_key(name)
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
        let sink_counters = match counters.get_mut(sink) {
            Some(sink_counters) => sink_counters,
            None => {
                let held = quota.lease((sink.len() + 256) as u64, "sink counters")?;
                let fresh = SinkCounters {
                    metrics: SinkMetrics::default(),
                    scan: None,
                    _held: held,
                };
                counters.entry(sink.into()).or_insert(fresh)
            }
        };
        Ok(change(sink_counters))
    }

    /// Makes the sink's counters if this open has none yet, counting their memory against the
    /// memory limit.
    pub(crate) fn reserve_counters(&self, quota: &Quota, sink: &str) -> Result<()> {
        self.with_or_create_sink_counters(quota, sink, |_| ())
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
        stored_metrics(view, sink, self.live_metrics(sink), &mut key)
    }

    fn live_metrics(&self, sink: &str) -> SinkMetrics {
        let counters = locked(&self.counters);
        counters
            .get(sink)
            .map(|counters| counters.metrics.clone())
            .unwrap_or_default()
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
                    let metrics = match live {
                        true => self.live_metrics(&sink.name),
                        false => SinkMetrics::default(),
                    };
                    // The key the sink's place is read under is lent from the answer's charge,
                    // which holds the sink's name already.
                    let mut key = held.split((2 + sink.name.len() as u64).min(held.bytes()));
                    let metrics = stored_metrics(view, &sink.name, metrics, &mut key);
                    let lent = key.bytes();
                    key.give(&mut held, lent);
                    status.sinks.push(SinkStatus {
                        name: sink.name.clone(),
                        sink_type: sink.sink_type.as_str().into(),
                        callback_registered: live && self.connected(&sink.name),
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
}

/// `metrics` with what the store says the sink is owed: `queued` is its `waiting`, and
/// `uncertain` is at least its pending deliveries that may have acted. The key its place is read
/// under is charged to `key`.
fn stored_metrics(
    view: &View,
    sink: &str,
    mut metrics: SinkMetrics,
    key: &mut Lease,
) -> Result<SinkMetrics> {
    let position = view.sink_position(sink, key)?;
    metrics.queued = position.map_or(0, |position| position.waiting);
    let mut uncertain = 0;
    view.pending_deliveries(sink, None, &mut |_, delivery| {
        uncertain += u64::from(delivery.state != PendingState::Waiting);
        Ok(true)
    })?;
    metrics.uncertain = metrics.uncertain.max(uncertain);
    Ok(metrics)
}

impl Deliveries {
    /// Whether this thread is inside one of this store's host sink callbacks.
    pub(crate) fn in_sink_call(&self) -> bool {
        *locked(&self.active_thread) == Some(std::thread::current().id())
    }

    /// Runs a host sink with [`Deliveries::in_sink_call`] true for this store and catches its
    /// panic, restoring the earlier thread id however the sink ends.
    pub(crate) fn during_sink_call<T>(&self, run: impl FnOnce() -> T) -> std::thread::Result<T> {
        let earlier = locked(&self.active_thread).replace(std::thread::current().id());
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        *locked(&self.active_thread) = earlier;
        ran
    }
}
