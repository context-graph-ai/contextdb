//! The events a user's commit saves in its own write to `data`: the commit's, each changed
//! setting's, and each declaration's, all numbered and part of the commit.

use super::CommitEvent;
use crate::memory::Lease;
use crate::settings::{Declared, SETTINGS};
use crate::sql::Plan;
use crate::store::{ChangeSet, Field, Fields, Read as _};
use crate::types::{Actor, EventKind, Moment, Result};

/// Saves a user's commit's events in `changes`, made at `at`: the commit's, with
/// the rows it changed and the names of its tables in name order from its `summary`; each
/// changed setting's, with the setting before and after; and each declaration's, with its
/// statement.
pub(crate) fn save(
    changes: &mut ChangeSet,
    at: i64,
    summary: &CommitEvent,
    declared: &[(Plan, Box<str>, Lease, i64)],
) -> Result<()> {
    let detail = [
        ("rows", Field::Int(summary.row_count as i64)),
        ("tables", Field::Json(summary.tables_json())),
    ];
    let saved = Fields {
        kind: EventKind::Commit,
        action: "commit",
        name: None,
        at,
        moment: Some(Moment::AfterCommit),
        actor: Actor::User,
        commit: Some(changes.commit_number()),
        error: None,
        detail: &detail,
    };
    changes.put_event(&saved)?;
    for (slot, (setting, ..)) in SETTINGS.iter().enumerate() {
        let Some(to) = changes.changed_setting(slot) else {
            continue;
        };
        let from = changes.base().setting(slot)?;
        let name = setting
            .strip_prefix("SET ")
            .unwrap_or(setting)
            .replace(' ', "_")
            .to_ascii_lowercase();
        let detail = [("from", shown(slot, from)), ("to", shown(slot, to))];
        let (kind, action, name) = (EventKind::Setting, "set", Some(name.as_str()));
        changes.put_event(&Fields {
            kind,
            action,
            name,
            detail: &detail,
            ..saved
        })?;
    }
    for (plan, text, ..) in declared {
        let Some((action, what, name)) = declaration(plan) else {
            continue;
        };
        let detail = [
            ("what", Field::Text(what)),
            ("statement", Field::Text(text)),
        ];
        let (kind, name) = (EventKind::Schema, Some(name));
        changes.put_event(&Fields {
            kind,
            action,
            name,
            detail: &detail,
            ..saved
        })?;
    }
    Ok(())
}

/// The setting at `at` as users read it: its number, or the word for what was declared.
fn shown(at: usize, declared: Declared) -> Field<'static> {
    declared
        .number()
        .map_or(Field::Text(declared.word()), |number| {
            Field::Value(crate::settings::value(at, number))
        })
}

/// A declaration's action, what it declares, and its name.
fn declaration(plan: &Plan) -> Option<(&'static str, &'static str, &str)> {
    Some(match plan {
        Plan::CreateTable(t) => ("create", "table", &t.name),
        Plan::CreateIndex(i) => ("create", "index", &i.name),
        Plan::AlterTable(t) => ("alter", "table", &t.table),
        Plan::DropTable(t) => ("drop", "table", &t.name),
        Plan::DropIndex(i) => ("drop", "index", &i.name),
        Plan::DeclareEvent(event) => {
            let (kind, name) = event.identity();
            ("create", kind.words().0, name)
        }
        Plan::DropEvent { kind, name, .. } => ("drop", kind.words().0, name),
        _ => return None,
    })
}
