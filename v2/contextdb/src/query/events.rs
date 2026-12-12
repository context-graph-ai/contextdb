//! `SHOW EVENTS`: the events the store's commits saved in `data`, newest first. The condition is
//! evaluated in that order, so a statement stops when it has the rows asked for, without
//! evaluating the condition on an older event. A statement run whole and a cursor's pages read
//! through the one [`Scan`], which a cursor keeps between its pages.

use std::ops::Bound;

use super::expression::{Scope, eval};
use super::plan::{Each, Given};
use super::subquery::{self, Pass};
use super::{Values, row_overhead};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::ast::Show;
use crate::sql::plan::{EVENT_FIELDS, REPORTS};
use crate::store::{Read as _, decode_event};
use crate::types::{ColumnDef, ColumnType, Event, JSON_MEMBER, JSON_OBJECT, Result, Value};

/// The rows `SHOW EVENTS` gives without `LIMIT`.
const DEFAULT_LIMIT: u64 = 100;
/// The bytes charged for the text of the report's column names beside their definitions: the
/// fifteen names take 70, with room to spare.
const COLUMN_NAME_BYTES: u64 = 128;
/// A UUID's text, `8-4-4-4-12` hexadecimal digits and dashes.
const UUID_TEXT_BYTES: u64 = 36;

/// Where a `SHOW EVENTS` stands between the calls that read it: the number below which events
/// are still to be read, `None` before the first; the matches still to pass over and still to
/// give; and the values of the condition's subqueries, worked out before the first event is
/// read, with their charge.
pub(super) struct Scan {
    below: Option<u64>,
    offset: u64,
    left: u64,
    values: Option<(Values, Lease)>,
}

impl Scan {
    /// The scan of `show`, when it is a `SHOW EVENTS`.
    pub(super) fn of(show: &Show) -> Option<Self> {
        (REPORTS[show.report].0 == "SHOW EVENTS").then(|| Self {
            below: None,
            offset: show.offset,
            left: show.limit.unwrap_or(DEFAULT_LIMIT),
            values: None,
        })
    }

    /// Whether a later call may still give a row.
    pub(super) fn more(&self) -> bool {
        self.left > 0
    }

    /// Hands `each` the events `filter` keeps, newest first, from where the last call stopped,
    /// until `each` answers false or every row asked for is given. Each row is made under a
    /// charge taken before it is, and handed on with its charge, which `held` holds.
    pub(super) fn rows(
        &mut self,
        filter: Option<&Expr>,
        given: &Given<'_>,
        held: &mut Lease,
        each: &mut Each<'_>,
    ) -> Result<()> {
        if self.left == 0 {
            return Ok(());
        }
        let (values, _) = match &mut self.values {
            Some(values) => values,
            None => {
                let mut lease = given.quota.lease(0, "SHOW EVENTS")?;
                let mut found = Vec::new();
                filter
                    .iter()
                    .for_each(|filter| subquery::gather(filter, &mut found));
                let pass = &mut Pass {
                    lease: &mut lease,
                    run: true,
                };
                let outer = "events".to_owned();
                let values = subquery::values(found, &[&outer], 0, given, pass, false)?;
                self.values.insert((values, lease))
            }
        };
        let mut defs = given.quota.lease(0, "SHOW EVENTS")?;
        let columns = columns(&mut defs)?;
        let scope = Scope::of("events", &columns);
        let ctx = given.ctx.over(values);
        let view = given.read.committed();
        let (below, offset, left) = (&mut self.below, &mut self.offset, &mut self.left);
        let mut stopped = false;
        let range = (
            Bound::Unbounded,
            below.map_or(Bound::Unbounded, Bound::Excluded),
        );
        view.events(range, true, &mut |number, bytes| {
            *below = Some(number);
            if let Some((counter, work)) = given.examined {
                super::admit(counter, 1, work)?;
            }
            let mut lease = given.quota.lease(0, "event")?;
            let Some(event) = decode_event(number, bytes, &mut lease)? else {
                return Err(view.damaged("an invalid event record"));
            };
            lease.grow(made(&event))?;
            let row = row(event);
            if let Some(filter) = filter
                && *eval(filter, &scope, &row, &ctx)? != Value::Bool(true)
            {
                return Ok(true);
            }
            if *offset > 0 {
                *offset -= 1;
                return Ok(true);
            }
            *left -= 1;
            let charge =
                row_overhead(row.len()) + row.iter().map(crate::types::heap_bytes).sum::<u64>();
            lease.grow(charge.saturating_sub(lease.bytes()))?;
            lease.give(held, charge);
            stopped = !each(row, charge, held)? || *left == 0;
            Ok(!stopped)
        })?;
        // A scan that read to the oldest event has nothing more to give.
        if !stopped {
            self.left = 0;
        }
        Ok(())
    }
}

/// The fifteen fields of the report, as a condition reads them.
fn columns(held: &mut Lease) -> Result<Vec<ColumnDef>> {
    use ColumnType::{Boolean, Integer, Json, Text, Timestamp};
    let types = [
        Text, Timestamp, Text, Text, Text, Text, Text, Text, Text, Integer, Boolean, Text, Text,
        Integer, Json,
    ];
    held.grow((EVENT_FIELDS.len() * size_of::<ColumnDef>()) as u64 + COLUMN_NAME_BYTES)?;
    let column = |(name, column_type): (&&str, ColumnType)| ColumnDef {
        name: (*name).to_owned(),
        column_type,
        nullable: true,
        primary_key: false,
        unique: false,
        default: None,
    };
    Ok(EVENT_FIELDS.iter().zip(types).map(column).collect())
}

/// What making the row of `event` takes beyond what reading it took: the row's cells, its
/// short words and number, and the JSON object its detail becomes, with what a value grows by
/// as JSON. The texts read are moved into the row.
fn made(event: &Event) -> u64 {
    let grown = |value: &Value| match value {
        Value::Uuid(_) => UUID_TEXT_BYTES,
        Value::Vector(numbers) => (numbers.len() * size_of::<serde_json::Value>()) as u64,
        _ => 0,
    };
    let detail = event
        .detail
        .iter()
        .map(|(_, value)| JSON_MEMBER + grown(value));
    // The number as text is at most 20 digits, and the three words at most 13 letters each.
    row_overhead(EVENT_FIELDS.len()) + 20 + 3 * 13 + JSON_OBJECT + detail.sum::<u64>()
}

/// An event as a row of the report, its `detail` as one JSON object.
fn row(event: Event) -> Vec<Value> {
    let text = |text: Option<String>| text.map_or(Value::Null, Value::Text);
    let detail = event
        .detail
        .into_iter()
        .map(|(key, value)| (key, json(value)));
    vec![
        Value::Text(event.id),
        Value::Timestamp(event.at),
        text(event.moment.map(|moment| moment.as_str().into())),
        Value::Text(event.kind.as_str().into()),
        Value::Text(event.action),
        text(event.name),
        Value::Text(event.actor.as_str().into()),
        text(event.source),
        text(event.origin),
        event
            .commit
            .map_or(Value::Null, |commit| Value::Int64(commit.0 as i64)),
        Value::Bool(event.ok),
        text(event.error),
        text(event.cause),
        Value::Int64(i64::from(event.depth)),
        Value::Json(serde_json::Value::Object(detail.collect())),
    ]
}

/// A value of an event's detail as JSON.
fn json(value: Value) -> serde_json::Value {
    use serde_json::Value as J;
    match value {
        Value::Null => J::Null,
        Value::Bool(b) => J::Bool(b),
        Value::Int64(n) | Value::Timestamp(n) => J::from(n),
        Value::Float64(n) => serde_json::Number::from_f64(n).map_or(J::Null, J::Number),
        Value::Text(text) => J::String(text),
        Value::Uuid(id) => J::String(id.to_string()),
        Value::Json(json) => json,
        Value::Vector(numbers) => numbers.into_iter().map(f64::from).collect(),
        Value::TxId(id) => J::from(id.0),
    }
}
