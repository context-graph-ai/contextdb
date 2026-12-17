//! A commit that a user's statement, transaction or callback made saves its events in its own
//! write to `data`, so they exist exactly when the commit does.
//!
//! The events are saved in this order, each with the next index of the commit:
//!
//! 1. one for each setting the commit changed, with its value before and after;
//! 2. one for each declaration that changed the catalog, with its statement;
//! 3. last, the commit's summary: how many rows it changed and in which tables.
//!
//! The summary carries the commit layer, when the commit happened and who made it, which every
//! other event of the commit shares. Saving it last keeps it until the last of its commit's
//! events is retired, because the oldest events are retired first.
//!
//! A declaration that changed nothing, such as `CREATE TABLE IF NOT EXISTS` on a table that
//! exists, saves no event: the caller hands on only the declarations that changed the catalog.
//!
//! The settings are the rows of `settings::SETTINGS`. `store/events.rs` stores the events and
//! retires the oldest; `query/events.rs` prints them for `SHOW EVENTS`.

use super::CommitEvent;
use crate::settings::{Declared, Kind, SETTINGS};
use crate::sql::Plan;
use crate::sql::ast::EventDeclaration;
use crate::store::{ChangeSet, Read as _};
use crate::types::Result;
use crate::types::event::{Change, Commit, SchemaObject, SchemaOp, SettingValue, TableNames};
use std::borrow::Cow;

/// Saves a commit's events in `changes`: its setting changes, then the `declared` declarations
/// that changed the catalog, then its `summary`. Every event shares the commit layer `commit`.
pub(crate) fn save<'a>(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    summary: &CommitEvent,
    declared: impl Iterator<Item = (&'a Plan, &'a str)>,
) -> Result<()> {
    save_settings(changes, &commit)?;
    for (plan, statement) in declared {
        let redacted = safe_statement(plan, statement);
        if let Some(change) = schema_change(plan, &redacted) {
            changes.put_event(commit, change)?;
        }
    }
    let tables = TableNames::staged(summary.tables_changed());
    let row_count = summary.row_count as u64;
    let commit_change = Change::CommitSummary { row_count, tables };
    changes.put_event(commit, commit_change).map(drop)
}

/// Saves one event for each setting the commit changed, in the order of [`SETTINGS`].
fn save_settings(changes: &mut ChangeSet, commit: &Commit<'_>) -> Result<()> {
    for (slot, (statement, ..)) in SETTINGS.iter().enumerate() {
        let Some(to) = changes.changed_setting(slot) else {
            continue;
        };
        let from = changes.base().setting(slot)?;
        let name = setting_name(statement);
        let change = Change::Setting {
            name: &name,
            from: setting_value(slot, from),
            to: setting_value(slot, to),
        };
        changes.put_event(*commit, change)?;
    }
    Ok(())
}

/// A setting's name as events print it: `SET STORAGE_COMPACTION MIN_INTERVAL` is
/// `storage_compaction_min_interval`.
fn setting_name(statement: &str) -> String {
    let words = statement.strip_prefix("SET ").unwrap_or(statement);
    words.replace(' ', "_").to_ascii_lowercase()
}

/// A setting's declared value as an event keeps it: a ratio as its fraction, any other number
/// as a whole number.
fn setting_value(slot: usize, declared: Declared) -> SettingValue {
    match declared {
        Declared::Default => SettingValue::Default,
        Declared::Unlimited => SettingValue::Unlimited,
        Declared::Value(number) => match SETTINGS[slot].1 {
            Kind::Ratio(_) => SettingValue::Ratio(f64::from_bits(number)),
            _ => SettingValue::Whole(number),
        },
    }
}

/// A sink's URL can carry a token, so the event keeps the statement without it.
fn safe_statement<'a>(plan: &Plan, statement: &'a str) -> Cow<'a, str> {
    if let Plan::DeclareEvent(EventDeclaration::Sink(sink)) = plan
        && sink.url.is_some()
    {
        let kind = sink.sink_type.as_str();
        let name = crate::schema::quote_name(&sink.name);
        return Cow::Owned(format!("CREATE SINK {name} TYPE {kind} URL '<redacted>'"));
    }
    Cow::Borrowed(statement)
}

/// The change a declaration made, with the `statement` that made it; `None` for a plan that
/// declares nothing.
fn schema_change<'a>(plan: &'a Plan, statement: &'a str) -> Option<Change<'a>> {
    use SchemaObject::{Index, Table};
    use SchemaOp::{Alter, Create, Drop};
    let (op, object, name) = match plan {
        Plan::CreateTable(t) => (Create, Table, t.name.as_str()),
        Plan::CreateIndex(i) => (Create, Index, i.name.as_str()),
        Plan::AlterTable(t) => (Alter, Table, t.table.as_str()),
        Plan::DropTable(t) => (Drop, Table, t.name.as_str()),
        Plan::DropIndex(i) => (Drop, Index, i.name.as_str()),
        Plan::DeclareEvent(event) => {
            let (kind, name) = event.identity();
            (Create, SchemaObject::from(kind), name)
        }
        Plan::DropEvent { kind, name, .. } => (Drop, SchemaObject::from(*kind), name.as_str()),
        _ => return None,
    };
    Some(Change::Schema {
        op,
        object,
        name,
        statement,
    })
}
