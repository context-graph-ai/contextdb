//! `SHOW EVENTS` prints the events the store's commits saved, newest first, one row each.
//! It is an inspection report, not a forward position-based consumer read.
//!
//! A row has seven columns. Six come from the record's header, which is never compressed: the
//! commit's number, the event's index in it, when it happened, its type, its subject and who
//! made it. The seventh, `body`, is the rest of the change as one JSON object, and it may have
//! to be unpacked first.
//!
//! So the condition is asked of the header first whenever it does not read `body`. An event
//! the condition turns away is never unpacked and never made into JSON. When the condition does
//! read `body`, the whole row is made before it is asked.
//!
//! Events are read newest first and the condition is asked in that order, so a statement stops
//! as soon as it has the rows it asked for. A statement run whole and a cursor's pages read
//! through the one [`Scan`]; a cursor (`query/cursor.rs`) keeps it between its pages, with the
//! id of the last event it read.
//!
//! The column names are `EVENT_FIELDS` in `sql/plan.rs` and their types are in [`columns`];
//! `sql/planner.rs` refuses a column outside them. `store/events.rs` stores the events.

use super::expression::{Scope, eval, reads};
use super::plan::{Each, Given};
use super::subquery::{self, Pass};
use super::{Values, row_overhead};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::sql::ast::Show;
use crate::sql::plan::{EVENT_FIELDS, SHOW_EVENTS};
use crate::store::{Read as _, Saved};
use crate::types::event::{Change, EventId, SettingValue};
use crate::types::{ColumnDef, ColumnType, JSON_MEMBER, JSON_OBJECT, Result, Value};

/// The rows `SHOW EVENTS` gives without `LIMIT`.
const DEFAULT_LIMIT: u64 = 100;
/// The bytes charged for the text of the report's column names beside their definitions: the
/// seven names take 37, with room to spare.
const COLUMN_NAME_BYTES: u64 = 64;
/// Where `body` is among the columns, the one column not read from the header.
const BODY: usize = 6;
/// The longest event type's name, `schema.create`, and the longest word a setting's value is
/// printed as, `unlimited`.
const TYPE_NAME_BYTES: u64 = 13;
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
        (show.report == SHOW_EVENTS).then(|| Self {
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
        view.events_newest_first(*below, &mut walk, &mut |saved| {
            *below = Some(saved.id);
            if let Some((counter, work)) = given.examined {
                super::admit(counter, 1, work)?;
            }
            let mut lease = given.quota.lease(0, "event")?;
            let mut row = head_row(&saved, &mut lease)?;
            let load_body = |row: &mut Vec<Value>, lease: &mut Lease| -> Result<()> {
                with_body(row, &saved, lease)?
                    .ok_or_else(|| view.damaged("an invalid event record"))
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
    subquery::values(found.clone(), &[&outer], 0, given, &mut pass, false)?;
    let mut read = [false; EVENT_FIELDS.len()];
    if let Some(filter) = filter {
        reads(filter, scope, given.params, &mut read)?;
    }
    drop(binding);
    let mut held = given.quota.lease(0, "SHOW EVENTS")?;
    let values = if run {
        let mut pass = Pass {
            lease: &mut held,
            run: true,
        };
        subquery::values(found, &[&outer], 0, given, &mut pass, false)?
    } else {
        Vec::new()
    };
    Ok(Prepared {
        values,
        _held: held,
        reads_body: read[BODY],
    })
}

/// The seven columns of the report, as a condition reads them.
fn columns(held: &mut Lease) -> Result<Vec<ColumnDef>> {
    use ColumnType::{Integer, Json, Text, Timestamp};
    let types = [Integer, Integer, Timestamp, Text, Text, Text, Json];
    // Only `subject`, which a summary has none of, and `body`, before it is read, are NULL.
    let nullable = [false, false, false, false, true, false, true];
    held.grow((EVENT_FIELDS.len() * size_of::<ColumnDef>()) as u64 + COLUMN_NAME_BYTES)?;
    let column = |((name, column_type), nullable): ((&&str, ColumnType), bool)| ColumnDef {
        name: (*name).to_owned(),
        column_type,
        nullable,
        primary_key: false,
        unique: false,
        default: None,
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
fn with_body(row: &mut [Value], saved: &Saved<'_>, lease: &mut Lease) -> Result<Option<()>> {
    let mut scratch = Vec::new();
    let Some(change) = saved.record.change(&mut scratch, lease)? else {
        return Ok(None);
    };
    lease.grow(body_bytes(&change))?;
    row[BODY] = Value::Json(body(&change));
    Ok(Some(()))
}

/// The row of an event as its header gives it, its `body` still NULL. The row's cells and texts
/// are charged to `lease` before they are made.
fn head_row(saved: &Saved<'_>, lease: &mut Lease) -> Result<Vec<Value>> {
    let (record, principal) = (&saved.record, saved.commit.principal());
    let subject = record.subject();
    let principal_bytes = principal.printed_len() as u64;
    let texts = TYPE_NAME_BYTES + subject.map_or(0, |subject| subject.len() as u64);
    lease.grow(row_overhead(EVENT_FIELDS.len()) + texts + principal_bytes)?;
    let text = |text: Option<String>| text.map_or(Value::Null, Value::Text);
    Ok(vec![
        crate::settings::exact(saved.id.commit().get()),
        Value::Int64(i64::from(saved.id.index())),
        Value::Timestamp(saved.commit.at()),
        Value::Text(record.event_type().as_str().to_owned()),
        text(subject.map(str::to_owned)),
        Value::Text(principal.printed()),
        Value::Null,
    ])
}

/// What making the JSON object of `change` takes: the object and its two members, and the
/// texts and list items it holds.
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
    };
    JSON_OBJECT + 2 * JSON_MEMBER + held
}

/// The rest of the change as one JSON object: the rows and tables of a commit, the values
/// before and after of a setting, and the object and statement of a declaration.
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
    }
}

/// A setting's value as JSON: a number, or the word `default` or `unlimited`.
fn setting_json(value: SettingValue) -> serde_json::Value {
    use serde_json::Value as J;
    match value {
        SettingValue::Default => J::from("default"),
        SettingValue::Unlimited => J::from("unlimited"),
        // Past i64::MAX a whole number is its digits, as `SHOW` prints the setting.
        SettingValue::Whole(number) => {
            i64::try_from(number).map_or_else(|_| J::from(number.to_string()), J::from)
        }
        SettingValue::Ratio(ratio) => {
            serde_json::Number::from_f64(ratio).map_or(J::Null, J::Number)
        }
    }
}
