//! A commit saves one event for each row a route selects, and each sink keeps its own place in
//! that one log: a table no route selects costs nothing, a sink with no code connected is passed
//! over without reading its backlog, an operator sends a sink back or forward with `seek_sink`
//! and sees where each one is with `SHOW SINKS`, and an erased row leaves no payload behind.
use crate::support;
use crate::support::sinks::*;
use contextdb::{
    CommitCause, Database, Error, EventId, JobName, JobState, ReadSession, RowOperation,
    SinkConnection, SinkEvent, SinkMetrics, SinkPayload, Value, WaitsFor, params,
};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use support::*;

include!("sinks/routes_and_delivery.rs");

include!("sinks/concurrent_delivery_and_drop.rs");
