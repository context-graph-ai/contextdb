//! Transactional callbacks prepare related rows before the one commit's final validation.
//! A commit saves the rows its routes select, and a schedule's tick, as events in its own write;
//! maintenance delivers them afterwards.

mod delivery;
mod denied;
mod erase;
mod notes;
mod rows;
mod select;
mod summary;
pub use delivery::SinkResponse;
pub(crate) use delivery::{CallOut, Calls, ConnectedSink, Deliveries, SinkAnswer, SinkMovement};
pub(crate) use denied::AccessDenials;
pub(crate) use erase::{erase_gone, erase_table, erase_taken};
pub(crate) use notes::{RanDeclaration, save_statements, stage_commit_summary};
pub(crate) use rows::{primary_key, save_job_event, save_purges, stage_row_events};
pub(crate) use select::triggers_on;
pub use summary::CommitEvent;
pub(crate) use summary::summary;

/// Delivery counters for this open, with what waits for the sink read from the committed store.
/// A counter that only the program that writes the store knows is `None` seen from another one.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct SinkMetrics {
    pub delivered: Option<u64>,
    /// The deliveries still waiting for the sink, one for each saved event and route: its
    /// `waiting` in `SHOW SINKS`.
    pub waiting: u64,
    /// Bytes retained for waiting deliveries.
    pub waiting_bytes: u64,
    /// Deliveries removed before they could be delivered.
    pub missed_deliveries: u64,
    /// The boundary before which deliveries were missed.
    pub missed_before: Option<crate::types::event::EventId>,
    /// The first failed pending delivery.
    pub blocked_on_event: Option<crate::types::event::EventId>,
    pub retried: Option<u64>,
    /// The deliveries that may have acted. Another program sees only those still waiting.
    pub uncertain: u64,
    /// Matching log entries visited by this sink's scans during the current writer session.
    /// Each scan counts an entry once. Retrying a pending route adds nothing.
    /// Like [`crate::QueryResult::rows_examined`], this counts work in memory. It resets when
    /// [`crate::Database::seek_sink`] succeeds and when the store reopens.
    pub entries_examined: Option<u64>,
    pub memory_refusals: Option<u64>,
    pub memory_refused: Option<bool>,
}
impl SinkMetrics {
    /// Before anything is counted: nothing where the writer counts, and unknown elsewhere.
    pub(crate) fn uncounted(live: bool) -> SinkMetrics {
        let nothing = live.then_some(0);
        SinkMetrics {
            delivered: nothing,
            retried: nothing,
            entries_examined: nothing,
            memory_refusals: nothing,
            memory_refused: live.then_some(false),
            ..SinkMetrics::default()
        }
    }
}
/// A name a route can use and the row change or tick it selects.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct EventTypeStatus {
    /// The name used in CREATE ROUTE.
    pub name: String,
    /// The row operation and table, or the schedule that emits ticks.
    #[serde(flatten)]
    pub source: crate::types::EventSource,
}
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct SinkStatus {
    pub name: String,
    pub sink_type: String,
    /// Whether its code is connected, false for a function sink; `None` seen from another program.
    pub connected: Option<bool>,
    pub metrics: SinkMetrics,
}
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct RouteStatus {
    pub name: String,
    pub event_type: String,
    pub sink: String,
}
/// Whether a schedule runs.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct ScheduleStatus {
    /// The schedule name, which can differ from the callback name.
    pub name: String,
    /// The state that `SHOW SCHEDULES` gives. A reader in another program goes by the report of
    /// the program that writes the store.
    pub state: crate::types::ScheduleState,
}

/// Where status comes from, shared with `SHOW SCHEDULES`.
pub(crate) use crate::types::StatusMode;
/// One committed snapshot of declared events, sinks and routes.
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct EventBusStatus {
    /// True when the counts are the running writer's: on a writer handle, or on a session opened
    /// through a writer that is still open. False when they are read from the store, where
    /// connected code and live delivery counters are unavailable.
    pub live: bool,
    pub event_types: Vec<EventTypeStatus>,
    pub sinks: Vec<SinkStatus>,
    pub routes: Vec<RouteStatus>,
    pub schedules: Vec<ScheduleStatus>,
    /// Refused writes this open could not count within its memory limit; `None` where not live.
    pub access_denials_dropped: Option<u64>,
}
impl EventBusStatus {
    /// Counts the text of every reported declaration against the reader's limit.
    pub(crate) fn text_bytes(&self) -> usize {
        use crate::types::EventSource::{Purge, Row, Schedule};
        let types = self.event_types.iter().map(|e| {
            e.name.len()
                + match &e.source {
                    Row { table, operation } => {
                        "row".len() + table.len() + operation.as_str().len()
                    }
                    Purge { table } => "purge".len() + table.len(),
                    Schedule { schedule }
                    | crate::types::EventSource::ScheduleSuspended { schedule }
                    | crate::types::EventSource::ScheduleMissed { schedule } => {
                        "schedule".len() + schedule.len()
                    }
                    crate::types::EventSource::SinkSuspended { sink } => "sink".len() + sink.len(),
                }
        });
        let sinks = (self.sinks.iter()).map(|s| s.name.len() + s.sink_type.len());
        let routes = (self.routes.iter()).map(|r| r.name.len() + r.event_type.len() + r.sink.len());
        let schedules = (self.schedules.iter()).map(|s| s.name.len() + s.state.as_str().len());
        types.chain(sinks).chain(routes).chain(schedules).sum()
    }
}
