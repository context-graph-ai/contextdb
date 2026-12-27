//! Connected code, outstanding calls and counters. Only a job saves an answer.
use super::{
    EventBusStatus, EventTypeStatus, RouteStatus, ScheduleStatus, SinkMetrics, SinkStatus,
    StatusMode,
};
use crate::memory::{Lease, Quota};
use crate::query::Reader;
use crate::schema::Catalog;
use crate::sql::ast::NamedDeclaration;
use crate::store::{OwnedPendingId, PendingState, Read as _, ReportedJobs, View};
use crate::system::{Ordered, locked, ordered};
use crate::types::event::{CommitCause, EventId};
use crate::types::{Error, Principal, Result, SinkError, SinkEvent, TxId, excerpt, run_state};
use crate::user_texts::RESPONSE_DROPPED;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod tests;

pub(crate) struct CallOut {
    pub(crate) number: u64,
    purges: usize,
    /// The event a sink's code was given. A schedule's call has none.
    pub(crate) event: Option<EventId>,
}
pub(crate) enum SinkAnswer {
    Success,
    Skip(String),
    Failure(SinkError),
    Panicked(String),
}
enum Call<A> {
    /// The code has not begun. Its delivery was in this state before.
    HandedOut(PendingState),
    /// Made void before the code began. Its delivery is in this state again.
    NeverBegan(PendingState),
    Unanswered,
    /// This delivery was erased while its code runs. The next call waits until the code has
    /// returned, or a SKIP of the event gives it up.
    Ending(OwnedPendingId),
    /// The code has returned and kept its response.
    Kept,
    Answered(CallOut, A),
    Taken,
    // Drop runs before the panic reaches the caller, which supplies the panic text when it
    // catches the unwind at the end of the call.
    Panicking(CallOut),
}
pub(crate) struct Calls<A> {
    next: AtomicU64,
    of: Ordered<BTreeMap<String, (u64, Call<A>)>, 5>,
    signal: Arc<crate::system::Signal>,
}
impl<A> Calls<A> {
    pub(crate) fn new(signal: Arc<crate::system::Signal>) -> Self {
        Self {
            next: AtomicU64::new(1),
            of: Ordered::default(),
            signal,
        }
    }

    pub(crate) fn hand_out(
        &self,
        job: &str,
        event: Option<EventId>,
        before: PendingState,
    ) -> CallOut {
        let number = self.next.fetch_add(1, Relaxed);
        ordered(&self.of).insert(job.into(), (number, Call::HandedOut(before)));
        let purges = self.signal.purges.load(Relaxed);
        CallOut {
            number,
            purges,
            event,
        }
    }
    pub(crate) fn purged(&self, call: &CallOut) -> bool {
        self.signal.purges.load(Relaxed) != call.purges
    }
    pub(crate) fn unanswered(&self, job: &str) -> bool {
        matches!(
            ordered(&self.of).get(job),
            Some((
                _,
                Call::HandedOut(_)
                    | Call::Unanswered
                    | Call::Ending(_)
                    | Call::Kept
                    | Call::Panicking(_)
            ))
        )
    }
    pub(crate) fn put_answer(&self, job: &str, call: CallOut, answer: A) {
        if let Some((out, state)) = ordered(&self.of).get_mut(job)
            && *out == call.number
            && matches!(state, Call::Taken | Call::Unanswered | Call::Kept)
        {
            *state = Call::Answered(call, answer);
            self.signal.changed();
        }
    }
    pub(crate) fn take_answer(&self, job: &str) -> Option<(CallOut, A)> {
        let mut of = ordered(&self.of);
        let (_, state) = of.get_mut(job)?;
        if !matches!(state, Call::Answered(..)) {
            return None;
        }
        match std::mem::replace(state, Call::Taken) {
            Call::Answered(call, answer) => Some((call, answer)),
            _ => None,
        }
    }
    pub(crate) fn is_out(&self, job: &str, call: &CallOut) -> bool {
        ordered(&self.of)
            .get(job)
            .is_some_and(|(out, _)| *out == call.number)
    }
    /// The code begins now, unless the call was made void.
    pub(crate) fn begin(&self, job: &str, call: &CallOut) -> bool {
        match ordered(&self.of).get_mut(job) {
            Some((out, state)) if *out == call.number => {
                *state = Call::Unanswered;
                true
            }
            _ => false,
        }
    }
    /// An erased row may be in what these calls would give. The next step chooses again.
    pub(crate) fn void_not_begun(&self) {
        for (number, call) in ordered(&self.of).values_mut() {
            call.withdraw(number);
        }
        self.signal.changed();
    }
    /// Nothing is left of the call: its job, its delivery, or the wait for its code is given up.
    pub(crate) fn make_void(&self, job: &str) {
        ordered(&self.of).remove(job);
        self.signal.changed();
    }
    /// The code was disconnected before the call began. Its delivery still waits.
    pub(crate) fn withdraw(&self, job: &str, call: &CallOut) {
        if let Some((out, state)) = ordered(&self.of).get_mut(job)
            && *out == call.number
        {
            state.withdraw(out);
        }
        self.signal.changed();
    }
    /// The event of the call was erased. Code that runs stays listed until it returns.
    pub(crate) fn void_erased(&self, delivery: OwnedPendingId) {
        let mut of = ordered(&self.of);
        match of.get_mut(&delivery.sink) {
            Some((_, call @ (Call::Unanswered | Call::Panicking(_)))) => {
                *call = Call::Ending(delivery)
            }
            Some((_, Call::Ending(_))) => {}
            _ => drop(of.remove(&delivery.sink)),
        }
        self.signal.changed();
    }
    /// Waits no more for code that runs for `event`, by `route` if one is named, which was erased.
    /// Answers whether it did.
    pub(crate) fn give_up_erased(&self, sink: &str, event: EventId, route: Option<&str>) -> bool {
        let mut of = ordered(&self.of);
        let waits = matches!(of.get(sink), Some((_, Call::Ending(erased)))
            if erased.event == event && route.is_none_or(|route| route == erased.route));
        if waits {
            of.remove(sink);
            self.signal.changed();
        }
        waits
    }
    /// The state before its last call of a delivery whose code never began.
    pub(crate) fn never_began(&self, job: &str) -> Option<PendingState> {
        match ordered(&self.of).get(job) {
            Some((_, Call::NeverBegan(before))) => Some(*before),
            _ => None,
        }
    }
}
impl<A> Call<A> {
    /// Makes a call void whose code has not begun: no ticket has the number zero. Answers whether
    /// it is one.
    fn withdraw(&mut self, number: &mut u64) -> bool {
        if let Call::HandedOut(before) = *self {
            (*number, *self) = (0, Call::NeverBegan(before));
        }
        matches!(self, Call::NeverBegan(_))
    }
}
impl Calls<SinkAnswer> {
    /// Answers for code that let go of its response as it panicked, or after it caught a panic.
    pub(crate) fn end_call(&self, job: &str, number: u64, panic: Option<String>) {
        let mut calls = ordered(&self.of);
        let Some((out, state)) = calls.get_mut(job) else {
            return;
        };
        if *out != number {
            return;
        }
        if matches!(state, Call::Ending(_)) {
            calls.remove(job);
            return self.signal.changed();
        }
        *state = match std::mem::replace(state, Call::Taken) {
            Call::Unanswered => Call::Kept,
            Call::Panicking(call) => {
                let dropped = || SinkError::OutcomeUncertain(RESPONSE_DROPPED.into());
                let answer = panic.map(SinkAnswer::Panicked);
                self.signal.changed();
                Call::Answered(
                    call,
                    answer.unwrap_or_else(|| SinkAnswer::Failure(dropped())),
                )
            }
            state => state,
        };
    }
}
/// Answers one delivery. Dropping it leaves the outcome uncertain.
pub struct SinkResponse {
    sink: String,
    thread: std::thread::ThreadId,
    call: Option<CallOut>,
    calls: std::sync::Weak<Calls<SinkAnswer>>,
}
impl SinkResponse {
    pub(crate) fn new(sink: String, call: CallOut, calls: &Arc<Calls<SinkAnswer>>) -> Self {
        Self {
            sink,
            thread: std::thread::current().id(),
            call: Some(call),
            calls: Arc::downgrade(calls),
        }
    }
    /// The work finished successfully.
    pub fn success(mut self) {
        self.say(SinkAnswer::Success)
    }
    /// Pass over this event and record the reason.
    pub fn skip(mut self, reason: impl Into<String>) {
        self.say(SinkAnswer::Skip(reason.into()))
    }
    /// Retry the same event after the poll interval.
    pub fn failure(mut self, error: SinkError) {
        self.say(SinkAnswer::Failure(error))
    }
    fn say(&mut self, answer: SinkAnswer) {
        if let (Some(call), Some(calls)) = (self.call.take(), self.calls.upgrade()) {
            calls.put_answer(&self.sink, call, answer)
        }
    }
}
impl Drop for SinkResponse {
    fn drop(&mut self) {
        if std::thread::panicking()
            && self.thread == std::thread::current().id()
            && let Some(calls) = self.calls.upgrade()
            && let Some((out, state @ Call::Unanswered)) = ordered(&calls.of).get_mut(&self.sink)
            && let Some(call) = self.call.take_if(|call| *out == call.number)
        {
            *state = Call::Panicking(call);
            return;
        }
        self.say(SinkAnswer::Failure(SinkError::OutcomeUncertain(
            RESPONSE_DROPPED.into(),
        )))
    }
}

type Handler = dyn Fn(Reader, SinkEvent, SinkResponse) + Send + Sync;

pub(crate) enum SinkMovement {
    Seek,
    Skip,
}

/// A sink's code, the reader it connected with, and the generation of its connection.
pub(crate) struct ConnectedSink {
    code: Box<Handler>,
    pub(crate) reader: Reader,
    pub(crate) generation: u64,
    _held: Lease,
}

impl ConnectedSink {
    pub(crate) fn call(&self, event: SinkEvent, response: SinkResponse) {
        (self.code)(self.reader.clone(), event, response)
    }
}

/// The sink's counters and the last event examined, so retries do not count it twice.
pub(crate) struct SinkCounters {
    pub(crate) metrics: SinkMetrics,
    /// Deliveries settled in this open with at least one uncertain call, and a committed
    /// watermark at which they had all settled.
    pub(crate) settled_uncertain: Option<(TxId, u64)>,
    pub(crate) retrying_uncertain: bool,
    pub(crate) scan: Option<EventId>,
    _held: Lease,
}

#[derive(Default)]
pub(crate) struct Deliveries {
    /// Shared with the refusal counts so live readers can report drops.
    pub(crate) access_denials_dropped: Arc<AtomicU64>,
    pub(crate) callbacks: Ordered<BTreeMap<String, Arc<ConnectedSink>>, 2>,
    causes: Mutex<Vec<(std::thread::ThreadId, CommitCause)>>,
    counters: Ordered<BTreeMap<String, SinkCounters>, 4>,
    /// The generation the next connection is given.
    next: AtomicU64,
}

impl Deliveries {
    /// Registers a callback for a callback sink and returns its generation.
    /// Rejects a function sink or a conflict with the handle's declared principal.
    ///
    /// `newest` is read while the registry is held, so a DROP SINK published before the read
    /// refuses the code, and one published after it finds the code and disconnects it.
    pub(crate) fn register<F>(
        &self,
        (newest, quota, calls): (
            &dyn Fn() -> Result<Arc<Catalog>>,
            &Quota,
            &Calls<SinkAnswer>,
        ),
        name: &str,
        reader: &Reader,
        principal: Option<Principal>,
        deliver: F,
    ) -> Result<(u64, Option<Arc<ConnectedSink>>)>
    where
        F: Fn(Reader, SinkEvent, SinkResponse) + Send + Sync + 'static,
    {
        let mut callbacks = ordered(&self.callbacks);
        let catalog = newest()?;
        let sink = catalog.require_sink(name)?;
        if sink.sink_type.function().is_some() {
            return Err(Error::SinkIsSqlFunction {
                sink: excerpt(name),
            });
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
        // Keep a completed delivery. New code may retry a failed one at once.
        let mut out = ordered(&calls.of);
        if let Some((number, call)) = out.get_mut(name)
            && !call.withdraw(number)
            && matches!(
                call,
                Call::Unanswered
                    | Call::Ending(_)
                    | Call::Kept
                    | Call::Panicking(..)
                    | Call::Answered(_, SinkAnswer::Failure(_) | SinkAnswer::Panicked(_))
            )
        {
            out.remove(name);
        }
        drop(out);
        // Code replaced is let go with no lock held, since what it holds may run code that
        // needs one.
        drop(callbacks);
        Ok((generation, replaced))
    }

    /// Disconnects the sink's code if it is still the connection of `generation`; what waits for
    /// it stays in the store. The code is let go with no lock held. Answers whether it was.
    pub(crate) fn disconnect(&self, name: &str, generation: u64) -> bool {
        let mut callbacks = ordered(&self.callbacks);
        let current = callbacks
            .get(name)
            .is_some_and(|entry| entry.generation == generation);
        let removed = current.then(|| callbacks.remove(name));
        drop(callbacks);
        drop(removed);
        current
    }

    /// Forgets a dropped sink after publication and under the commit lock. Registration
    /// reads the published catalog under the callback lock, so a registration for this name
    /// still belongs to the dropped sink across policy replacements. Redeclaration needs
    /// the commit lock.
    /// Returns the removed code for the caller to let go once it holds no lock.
    pub(crate) fn forget(&self, name: &str) -> Option<Arc<ConnectedSink>> {
        let removed = ordered(&self.callbacks).remove(name);
        ordered(&self.counters).remove(name);
        removed
    }

    /// Start counting from a sink's new position. A seek also resets the number examined.
    pub(crate) fn sink_moved(&self, sink: &str, movement: SinkMovement) {
        if let Some(counters) = ordered(&self.counters).get_mut(sink) {
            counters.scan = None;
            if matches!(movement, SinkMovement::Seek) {
                counters.metrics.entries_examined = 0;
            }
        }
    }

    pub(crate) fn connected(&self, sink: &crate::types::SinkDecl) -> bool {
        sink.sink_type.function().is_none() && ordered(&self.callbacks).contains_key(&sink.name)
    }

    /// Whether the sink's code is the connection of `generation`. Keeps no reference to the
    /// code: the registry's entry is only borrowed.
    pub(crate) fn connected_as(&self, name: &str, generation: u64) -> bool {
        let callbacks = ordered(&self.callbacks);
        callbacks
            .get(name)
            .is_some_and(|e| e.generation == generation)
    }

    /// Runs `change` on the sink's counters, making empty ones the first time and counting their
    /// memory against the memory limit.
    pub(crate) fn with_or_create_sink_counters<T>(
        &self,
        quota: &Quota,
        sink: &str,
        change: impl FnOnce(&mut SinkCounters) -> T,
    ) -> Result<T> {
        let mut counters = ordered(&self.counters);
        let sink_counters = if let Some(kept) = counters.get_mut(sink) {
            kept
        } else {
            let held = quota.lease((sink.len() + 256) as u64, "sink counters")?;
            counters.entry(sink.into()).or_insert(SinkCounters {
                metrics: SinkMetrics::default(),
                settled_uncertain: None,
                retrying_uncertain: false,
                scan: None,
                _held: held,
            })
        };
        Ok(change(sink_counters))
    }

    /// Changes the sink's counters when this open has them. Makes none and allocates nothing.
    pub(crate) fn update_counters(&self, sink: &str, change: impl FnOnce(&mut SinkCounters)) {
        if let Some(counters) = ordered(&self.counters).get_mut(sink) {
            change(counters);
        }
    }

    /// The sink's metrics: this open's counters, and what the store says waits for it.
    pub(crate) fn metrics(&self, quota: &Quota, view: &View, sink: &str) -> Result<SinkMetrics> {
        let mut key = quota.lease(0, "sink metrics")?;
        self.sink_metrics(view, sink, true, &mut key)
    }

    /// The sink's metrics: with `live`, this open's counters, and otherwise none; and what the
    /// store says waits for it: `waiting` is the count of its position, and `uncertain` is at
    /// least its pending deliveries that may have acted. The key its position is read under is
    /// charged to `key`.
    fn sink_metrics(
        &self,
        view: &View,
        sink: &str,
        live: bool,
        key: &mut Lease,
    ) -> Result<SinkMetrics> {
        let mut metrics = SinkMetrics::default();
        let mut settled_uncertain = 0;
        if live && let Some(kept) = ordered(&self.counters).get(sink) {
            metrics = kept.metrics.clone();
            if let Some((at, count)) = kept.settled_uncertain
                && at <= view.commit()
            {
                settled_uncertain = count;
            }
        }
        let position = view.sink_position(sink, key)?;
        metrics.waiting = position.map_or(0, |position| position.waiting);
        metrics.waiting_bytes = position.map_or(0, |position| position.waiting_bytes);
        metrics.missed_deliveries = position.map_or(0, |position| position.missed_deliveries);
        metrics.missed_before = position.and_then(|position| position.missed_before);
        metrics.blocked_on_event = None;
        let mut pending_uncertain = 0;
        view.pending_deliveries(sink, &mut |id, delivery| {
            if delivery.failed() && metrics.blocked_on_event.is_none() {
                metrics.blocked_on_event = Some(id.event);
            }
            pending_uncertain += u64::from(matches!(
                delivery.state,
                PendingState::InFlight | PendingState::Uncertain
            ));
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
    /// without code pauses only callback schedules. Offline, counts come from storage and a
    /// schedule's state from the report of the program that writes the store.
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
        let mut read = quota.lease(0, "event_bus_status")?;
        let reported = ReportedJobs::read(view, mode, &mut read)?;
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
                        connected: live.then(|| self.connected(sink)),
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
                    state: run_state(
                        catalog.schedules[&d.name].suspended,
                        mode.can_run(&d.kind)
                            .or_else(|| reported.can_run("schedule", &d.name)),
                    ),
                }),
                _ => {}
            }
        }
        Ok(crate::Owned::charged(status, held))
    }

    /// Refuses a statement that runs alone when a sink's own code asks for it.
    pub(crate) fn check_not_in_sink_call(&self, statement: &str) -> Result<()> {
        if self.in_sink_call() {
            let statement = statement.to_owned();
            return Err(Error::StatementInSink { statement });
        }
        Ok(())
    }

    pub(crate) fn in_sink_call(&self) -> bool {
        self.cause_here().is_some()
    }

    pub(crate) fn cause_here(&self) -> Option<CommitCause> {
        let me = std::thread::current().id();
        locked(&self.causes)
            .iter()
            .find_map(|&(id, cause)| (id == me).then_some(cause))
    }

    pub(crate) fn during_sink_call(
        &self,
        cause: CommitCause,
        run: impl FnOnce(),
    ) -> std::thread::Result<()> {
        let me = std::thread::current().id();
        locked(&self.causes).push((me, cause));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
        locked(&self.causes).retain(|&(id, _)| id != me);
        result
    }
}
