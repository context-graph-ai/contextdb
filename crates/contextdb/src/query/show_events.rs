//! `SHOW EVENTS` prints the events the store's commits saved, newest first, one row each.
//! It is an inspection report, not a forward position-based consumer read.
//!
//! A row has nine columns. Eight come from the record's header: the commit's number, the
//! event's index in it, when it happened, its type, its subject, who made it, the event that
//! caused it and its cascade depth. The last, `body`, is the rest of the change as one JSON
//! object, and it may have to be unpacked first.
//!
//! If `WHERE` reads only header columns, the scan checks them before it decodes the body, so an
//! event the filter turns away is never unpacked or made into JSON. If `WHERE` reads `body`, the
//! scan builds the whole row first.
//!
//! Events are read newest first and the condition is asked in that order, so a statement stops
//! as soon as it has the rows it asked for. A statement run whole and a cursor's pages read
//! through the one [`Scan`]; a cursor (`query/cursor_rows.rs`) keeps it between its pages, with the
//! id of the last event it read.
//!
//! The column names are `EVENT_FIELDS` in `sql/plan.rs` and their types are in [`columns`];
//! `sql/planner.rs` refuses a column outside them. `store/events.rs` stores the events.

use super::expression::{Scope, eval, reads};
use super::select::{Each, Given};
use super::subquery::{self, Pass};
use super::{Values, row_bytes, row_overhead};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::ast::Report;
use crate::sql::ast::Show;
use crate::sql::plan::EVENT_FIELDS;
use crate::store::{EventScratch, Read as _, Saved, View};
use crate::types::event::{AccessDenialRule, Change, EventId, EventType, SettingValue};
use crate::types::{ColumnDef, ColumnType, Damage, JSON_MEMBER, JSON_OBJECT, Result, Value};

/// The rows `SHOW EVENTS` gives without `LIMIT`.
const DEFAULT_LIMIT: u64 = 100;
/// The bytes charged for the text of the report's column names beside their definitions: the
/// nine names take 59, with room to spare.
const COLUMN_NAME_BYTES: u64 = 64;
/// Where `body` is among the columns, the one column not read from the header.
const BODY: usize = EVENT_FIELDS.len() - 1;
/// The longest event type's name.
const TYPE_NAME_BYTES: u64 = EventType::LONGEST_NAME as u64;
/// An event id in decimal: 20 digits for the commit, a dot and 10 digits for the index.
const EVENT_ID_BYTES: u64 = 31;
/// The longest word a setting prints, `unlimited`.
const SETTING_WORD_BYTES: u64 = 9;

/// Where a `SHOW EVENTS` stands between the calls that read it.
///
/// - `below`: the next call reads the events older than this one. It is `None` before the
///   first call.
/// - `offset`: the matching events still to skip.
/// - `left`: the matching events still to give.
/// - `prepared`: what the first call works out, kept for the calls after it.
pub(super) struct Scan {
    below: Option<EventId>,
    offset: u64,
    left: u64,
    prepared: Option<Prepared>,
}

/// What the first call of a scan works out. `values` are the results of the condition's
/// subqueries, and `_held` is their memory charge. `reads_body` says whether the condition
/// reads the `body` column.
struct Prepared {
    values: Values,
    _held: Lease,
    reads_body: bool,
}

impl Scan {
    /// The scan of `show`, when it is a `SHOW EVENTS`.
    pub(super) fn of(show: &Show) -> Option<Self> {
        (show.report == Report::Events).then(|| Self {
            below: None,
            offset: show.offset,
            left: show.limit.unwrap_or(DEFAULT_LIMIT),
            prepared: None,
        })
    }

    /// Whether a later call may still give a row.
    pub(super) fn more(&self) -> bool {
        self.left > 0
    }

    /// Hands `each` the events that `filter` keeps, newest first.
    ///
    /// 1. The first call binds the condition and its subqueries, even under `LIMIT 0`.
    ///    With `LIMIT 0`, stop after binding: no subquery runs and no event is read.
    /// 2. With no row left to give, the call ends there.
    /// 3. Otherwise it reads on from where the last call stopped. It stops when `each` answers
    ///    false or the last row asked for is given.
    ///
    /// Each event is read under a lease of its own, which is charged as its row is made. A row
    /// that is given has that lease grown to the row's whole charge, which then moves to
    /// `held`; the row is handed on together with it.
    pub(super) fn rows(
        &mut self,
        filter: Option<&Expr>,
        given: &Given<'_>,
        held: &mut Lease,
        each: &mut Each<'_>,
    ) -> Result<()> {
        let mut defs = given.quota.lease(0, "SHOW EVENTS")?;
        let columns = columns(&mut defs)?;
        let scope = Scope::of("events", &columns);
        let prepared = match &mut self.prepared {
            Some(prepared) => prepared,
            None => self
                .prepared
                .insert(prepare(filter, &scope, given, self.left > 0)?),
        };
        if self.left == 0 {
            return Ok(());
        }
        let ctx = given.ctx.over(&prepared.values);
        let passes = |row: &[Value]| -> Result<bool> {
            let Some(filter) = filter else {
                return Ok(true);
            };
            Ok(*eval(filter, &scope, row, &ctx)? == Value::Bool(true))
        };
        let view = given.read.committed();
        let (below, offset, left) = (&mut self.below, &mut self.offset, &mut self.left);
        let reads_body = prepared.reads_body;
        let mut stopped = false;
        let mut walk = given.quota.lease(0, "SHOW EVENTS")?;
        let admit = |_| given.gateway.examined(1);
        view.walk_events_newest_first(*below, &mut walk, admit, &mut |saved| {
            *below = Some(saved.id);
            let mut lease = given.quota.lease(0, "event")?;
            let mut row = head_row(&saved, &mut lease)?;
            let load_body = |row: &mut Vec<Value>, lease: &mut Lease| -> Result<()> {
                with_body(row, (view, &saved), lease)?
                    .ok_or_else(|| view.damaged(Damage::EventRecord))
            };
            if reads_body {
                load_body(&mut row, &mut lease)?;
            }
            if !passes(&row)? {
                return Ok(true);
            }
            if *offset > 0 {
                *offset -= 1;
                return Ok(true);
            }
            if !reads_body {
                load_body(&mut row, &mut lease)?;
            }
            *left -= 1;
            let charge = row_bytes(&row);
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

/// Prepares the condition of a scan before its first event is read.
///
/// 1. Bind the subqueries. This learns the type each one gives, and reads no row.
/// 2. Bind the condition. A column or a `$name` that does not exist is refused here, before
///    any subquery reads its table.
/// 3. Let go of the memory the binding took.
/// 4. If the scan may give a row (`run`), run the subqueries for their values, under a
///    charge that the scan keeps until it ends.
fn prepare(
    filter: Option<&Expr>,
    scope: &Scope<'_>,
    given: &Given<'_>,
    run: bool,
) -> Result<Prepared> {
    let mut found = Vec::new();
    filter
        .iter()
        .for_each(|filter| subquery::gather(filter, &mut found));
    let outer = "events".to_owned();
    let mut binding = given.quota.lease(0, "SHOW EVENTS")?;
    let mut pass = Pass {
        lease: &mut binding,
        run: false,
    };
    let bound = subquery::values(&found, &[&outer], 0, given, &mut pass, false)?;
    let mut read = [false; EVENT_FIELDS.len()];
    if let Some(filter) = filter {
        reads(filter, scope, &given.ctx.over(&bound), &mut read)?;
    }
    drop(bound);
    drop(binding);
    let mut held = given.quota.lease(0, "SHOW EVENTS")?;
    let values = if run {
        let mut pass = Pass {
            lease: &mut held,
            run: true,
        };
        subquery::values(&found, &[&outer], 0, given, &mut pass, false)?
    } else {
        Vec::new()
    };
    Ok(Prepared {
        values,
        _held: held,
        reads_body: read[BODY],
    })
}

/// The columns of the report, as a condition reads them.
fn columns(held: &mut Lease) -> Result<Vec<ColumnDef>> {
    use ColumnType::{Integer, Json, Text, Timestamp};
    let types = [
        Integer, Integer, Timestamp, Text, Text, Text, Text, Integer, Json,
    ];
    // A summary has no subject, an independent commit has no cause, and the body may be unread.
    let nullable = [false, false, false, false, true, false, true, false, true];
    held.grow((EVENT_FIELDS.len() * size_of::<ColumnDef>()) as u64 + COLUMN_NAME_BYTES)?;
    let column = |((name, column_type), nullable): ((&&str, ColumnType), bool)| ColumnDef {
        name: (*name).to_owned(),
        column_type,
        nullable,
        primary_key: false,
        unique: false,
        default: None,
        word_search: Default::default(),
    };
    Ok(EVENT_FIELDS
        .iter()
        .zip(types)
        .zip(nullable)
        .map(column)
        .collect())
}

/// Puts the event's change into `row` as its `body`, unpacking the record first when it is
/// packed. What the unpacking and the JSON take is charged to `lease` before it is made;
/// `None` when the record's body is damaged.
fn with_body(
    row: &mut [Value],
    (view, saved): (&View, &Saved<'_>),
    lease: &mut Lease,
) -> Result<Option<()>> {
    let mut scratch = EventScratch::new(lease.split(0));
    let Some(change) = saved.record.change(view, &mut scratch)? else {
        return Ok(None);
    };
    use Change::{RowDelete, RowInsert, RowPurge, RowUpdate};
    let image = match change {
        RowInsert { row, .. } | RowUpdate { row, .. } | RowDelete { row, .. } => Some(("row", row)),
        RowPurge { key, .. } => Some(("key", key)),
        _ => None,
    };
    use serde_json::{Map, Value as Json};
    let json = if let Some((field, image)) = image {
        let item = size_of::<Json>() as u64;
        let cells = image.iter().map(|(name, value)| {
            let value = match value {
                Value::Vector(values) => values.len() as u64 * item,
                _ => crate::types::heap_bytes(value),
            };
            JSON_MEMBER + name.len() as u64 + item + value
        });
        lease.grow(2 * JSON_OBJECT + JSON_MEMBER + field.len() as u64 + cells.sum::<u64>())?;
        let (count, bytes) = image
            .omitted_columns()
            .fold((0, 0), |(count, bytes), name| {
                (count + 1, bytes + name.len() as u64)
            });
        let mut members = Map::new();
        if count != 0 {
            lease.grow("omitted_columns".len() as u64 + JSON_MEMBER + count * item + bytes)?;
            let mut omitted = Vec::with_capacity(count as usize);
            omitted.extend(image.omitted_columns().map(Json::from));
            members.insert("omitted_columns".to_owned(), Json::Array(omitted));
        }
        // Take the names before giving up the scratch values, then move those values into JSON.
        let names: Vec<_> = image.iter().map(|(name, _)| name.to_owned()).collect();
        let cells = names
            .into_iter()
            .zip(scratch.take_values().into_iter().map(value_json));
        members.insert(field.to_owned(), Json::Object(cells.collect()));
        Json::Object(members)
    } else {
        lease.grow(body_bytes(&change))?;
        body(&change)
    };
    row[BODY] = Value::Json(json);
    Ok(Some(()))
}

/// The row of an event as its header gives it, its `body` still NULL. The row's cells and texts
/// are charged to `lease` before they are made.
fn head_row(saved: &Saved<'_>, lease: &mut Lease) -> Result<Vec<Value>> {
    let (record, principal) = (&saved.record, saved.commit.principal());
    let subject = record.subject();
    let principal_bytes = principal.printed_len() as u64;
    let cause = saved.commit.cause();
    let texts = TYPE_NAME_BYTES
        + subject.map_or(0, |subject| subject.len() as u64)
        + cause.map_or(0, |_| EVENT_ID_BYTES);
    lease.grow(row_overhead(EVENT_FIELDS.len()) + texts + principal_bytes)?;
    let text = |text: Option<String>| text.map_or(Value::Null, Value::Text);
    Ok(vec![
        crate::settings::exact(saved.id.commit().get()),
        Value::Int64(i64::from(saved.id.index())),
        Value::Timestamp(saved.commit.at()),
        Value::Text(record.event_type().as_str().to_owned()),
        text(subject.map(str::to_owned)),
        Value::Text(principal.printed()),
        cause.map_or(Value::Null, |cause| {
            Value::Text(cause.event_id().to_string())
        }),
        Value::Int64(cause.map_or(0, |cause| i64::from(cause.depth()))),
        Value::Null,
    ])
}

/// What making the JSON object of `change` takes: the object, its members, and the texts and list
/// items it holds.
fn body_bytes(change: &Change<'_>) -> u64 {
    let item = size_of::<serde_json::Value>() as u64;
    let held = match change {
        Change::CommitSummary { tables, .. } => {
            let names = tables.iter().map(|name| item + name.len() as u64);
            "rows".len() as u64 + "tables".len() as u64 + names.sum::<u64>()
        }
        Change::Setting { .. } => "from".len() as u64 + "to".len() as u64 + 2 * SETTING_WORD_BYTES,
        Change::Schema {
            object, statement, ..
        } => {
            let keys = "object".len() + "statement".len();
            (keys + object.as_str().len() + statement.len()) as u64
        }
        Change::AccessDenied { .. } => ("rule".len() + "count".len() + "scope label".len()) as u64,
        Change::SinkSuspended { .. } | Change::ScheduleSuspended { .. } => {
            return JSON_OBJECT + JSON_MEMBER + "failures".len() as u64;
        }
        Change::ScheduleMissed { .. } => {
            return JSON_OBJECT + JSON_MEMBER + "missed_runs".len() as u64;
        }
        // A tick's body is an empty object. Row bodies use the image path above.
        Change::ScheduleDue { .. }
        | Change::RowInsert { .. }
        | Change::RowUpdate { .. }
        | Change::RowDelete { .. }
        | Change::RowPurge { .. } => return JSON_OBJECT,
    };
    JSON_OBJECT + 2 * JSON_MEMBER + held
}

/// The rest of the change as one JSON object: the rows and tables of a commit, the values
/// before and after of a setting, the object and statement of a declaration, or a refusal.
fn body(change: &Change<'_>) -> serde_json::Value {
    use serde_json::Value as J;
    let object = |members: [(&str, J); 2]| {
        let members = members
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value));
        J::Object(members.collect())
    };
    match change {
        Change::CommitSummary { row_count, tables } => object([
            ("rows", J::from(*row_count)),
            ("tables", tables.iter().map(J::from).collect()),
        ]),
        Change::Setting { from, to, .. } => {
            object([("from", setting_json(*from)), ("to", setting_json(*to))])
        }
        Change::Schema {
            object: kind,
            statement,
            ..
        } => object([
            ("object", J::from(kind.as_str())),
            ("statement", J::from(*statement)),
        ]),
        Change::AccessDenied { rule, count, .. } => {
            let rule = match rule {
                AccessDenialRule::Context => "context",
                AccessDenialRule::ScopeLabel => "scope label",
                AccessDenialRule::Grant => "grant",
                AccessDenialRule::Principal => "principal",
                AccessDenialRule::Admin => "admin",
            };
            object([("rule", J::from(rule)), ("count", J::from(*count))])
        }
        Change::SinkSuspended { failures, .. } | Change::ScheduleSuspended { failures, .. } => {
            serde_json::json!({"failures":failures})
        }
        Change::ScheduleMissed { missed_runs, .. } => {
            serde_json::json!({"missed_runs":missed_runs})
        }
        _ => J::Object(serde_json::Map::new()),
    }
}

/// A value as JSON, as Postgres's `to_json` gives it: a timestamp is its milliseconds, and a
/// `NaN` or infinite `REAL` is the string `"NaN"`, `"Infinity"` or `"-Infinity"`.
pub(super) fn value_json(value: Value) -> serde_json::Value {
    use serde_json::Value as J;
    match value {
        Value::Null => J::Null,
        Value::Bool(bool) => J::from(bool),
        Value::Int64(number) | Value::Timestamp(number) => J::from(number),
        Value::TxId(tx) => J::from(tx.get()),
        Value::Float64(number) => float_json(number),
        Value::Text(text) => J::String(text),
        Value::Uuid(uuid) => J::from(uuid.to_string()),
        Value::Json(json) => json,
        Value::Vector(vector) => vector.iter().map(|x| float_json(f64::from(*x))).collect(),
    }
}

/// A float as JSON, a non-finite one as Postgres's `to_json` spells it.
fn float_json(number: f64) -> serde_json::Value {
    match serde_json::Number::from_f64(number) {
        Some(number) => serde_json::Value::Number(number),
        None if number.is_nan() => "NaN".into(),
        None if number > 0.0 => "Infinity".into(),
        None => "-Infinity".into(),
    }
}

/// A setting's value as JSON: a number as `SHOW` prints it, or the word `default` or
/// `unlimited` that reports give.
fn setting_json(value: SettingValue) -> serde_json::Value {
    use crate::settings::Declared;
    match value {
        SettingValue::Default => Declared::Default.word().into(),
        SettingValue::Unlimited => Declared::Unlimited.word().into(),
        SettingValue::Whole(number) => value_json(crate::settings::exact(number)),
        SettingValue::Ratio(ratio) => float_json(ratio),
    }
}
