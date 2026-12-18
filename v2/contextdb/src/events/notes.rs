//! A commit that a user's statement, transaction or callback made saves its events in its own
//! write to `data`, so they exist exactly when the commit does.
//!
//! The events are saved in this order, each with the next index of the commit:
//!
//! 1. one for each setting the commit changed, with its value before and after;
//! 2. one for each declaration that changed the catalog, with its statement;
//! 3. one for each row a route selected, saved by `events/rows.rs`;
//! 4. last, the commit's summary: how many rows it changed and in which tables.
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
use crate::settings::{Declared, SETTINGS};
use crate::sql::Plan;
use crate::sql::ast::NamedDeclaration;
use crate::store::{ChangeSet, Read as _};
use crate::types::Result;
use crate::types::event::{
    Change, Commit, CommitSummary, NameList, SchemaObject, SchemaOp, SettingValue,
};
use std::borrow::Cow;

/// A declaration a commit ran, with the statement that made it and whether it took the place
/// of another declaration of its kind and name.
pub(crate) struct RanDeclaration<'a> {
    pub(crate) plan: &'a Plan,
    pub(crate) statement: &'a str,
    pub(crate) replaced: bool,
}

/// Saves the commit's setting changes and the `declared` declarations that changed the catalog.
/// Every event shares the commit layer `commit`. One that replaced another is saved as
/// `schema.alter`.
pub(crate) fn save_statements<'a>(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    declared: impl Iterator<Item = RanDeclaration<'a>>,
) -> Result<()> {
    save_settings(changes, &commit)?;
    for ran in declared {
        let redacted = safe_statement(ran.plan, ran.statement);
        if let Some(change) = schema_change(ran.plan, &redacted, ran.replaced) {
            changes.put_event(commit, change)?;
        }
    }
    Ok(())
}

/// Saves the commit's summary, always its last event.
pub(crate) fn save_summary(
    changes: &mut ChangeSet,
    commit: Commit<'_>,
    summary: &CommitEvent,
) -> Result<()> {
    let tables = NameList::staged(summary.tables_changed());
    let row_count = summary.row_count as u64;
    let commit_change = Change::CommitSummary(CommitSummary::new(row_count, tables));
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
        Declared::Value(number) => crate::settings::stored_number(slot, number),
    }
}

/// A sink's URL can carry a token, so the event keeps the statement without it.
fn safe_statement<'a>(plan: &Plan, statement: &'a str) -> Cow<'a, str> {
    if let Plan::DeclareNamed(NamedDeclaration::Sink(sink), _) = plan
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
fn schema_change<'a>(plan: &'a Plan, statement: &'a str, replaced: bool) -> Option<Change<'a>> {
    use SchemaObject::{Index, Table};
    use SchemaOp::{Alter, Create, Drop};
    let (op, object, name) = match plan {
        Plan::CreateTable(t) => (Create, Table, t.name.as_str()),
        Plan::CreateIndex(i) => (Create, Index, i.name.as_str()),
        Plan::AlterTable(t) => (Alter, Table, t.table.as_str()),
        Plan::DropTable(t) => (Drop, Table, t.name.as_str()),
        Plan::DropIndex(i) => (Drop, Index, i.name.as_str()),
        Plan::DeclareNamed(event, _) => {
            let (kind, name) = event.identity();
            let op = if replaced { Alter } else { Create };
            (op, SchemaObject::from(kind), name)
        }
        Plan::DropNamed { kind, name, .. } => (Drop, SchemaObject::from(*kind), name.as_str()),
        _ => return None,
    };
    Some(Change::Schema {
        op,
        object,
        name,
        statement,
    })
}
