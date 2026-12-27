//! The SQL a program gives when it opens a store: all of it in one commit, or none. It is tried
//! out first with nothing locked, so that a refused definition deletes no old event for room. A
//! store the open creates gets its name `data` only after the commit.

use std::collections::HashMap;
use std::sync::Arc;

use super::declarations::check_declared;
use super::{CommitKind, OpenStore, Staged, settings};
use crate::memory::{Lease, Quota};
use crate::query::QueryResult;
use crate::query::Reader;
use crate::schema::{self, Precedence, Standing};
use crate::settings::{Declared, DiskLimit, Setting, disk_ceiling};
use crate::sql::ast::{IfDeclared, NamedDeclaration};
use crate::sql::{self, DefinitionStatement, Plan};
use crate::store::Read;
use crate::system::locked;
use crate::types::{Definition, Error, Kind, Result};

/// The statements of the definitions, in the order given, and the memory lease, held under the
/// quota they were read with, that pays for their text and plans.
pub(crate) struct ReadDefinitions<'t> {
    statements: Vec<ReadStatement<'t>>,
    _lease: Lease,
}

impl ReadDefinitions<'_> {
    /// Leaves out what the definitions set this setting to: the open was given its own.
    pub(crate) fn pass_over(&mut self, passed: Setting) {
        for stmt in &mut self.statements {
            if matches!(stmt.statement.plan, Plan::SetSetting(setting, _) if setting == passed) {
                stmt.precedence = Precedence::Overridden;
            }
        }
    }

    /// What the definitions set this setting to, if they name it.
    pub(crate) fn setting(&self, wanted: Setting) -> Option<Declared> {
        let mut settings = self.settings();
        settings.find_map(|(setting, value, _)| (setting == wanted).then_some(value))
    }

    /// Each `SET` that counts, the last one first.
    fn settings(&self) -> impl Iterator<Item = (Setting, Declared, &ReadStatement<'_>)> {
        let statements = self.statements.iter().rev();
        statements.filter_map(|stmt| match (stmt.precedence, &stmt.statement.plan) {
            (Precedence::Counts, Plan::SetSetting(setting, value)) => {
                Some((*setting, *value, stmt))
            }
            _ => None,
        })
    }
}

/// One statement of a definition: the definition's name, the statement with its line, and
/// whether something given later takes its place (`Overridden`) or nothing does (`Counts`).
struct ReadStatement<'t> {
    definition: &'t str,
    statement: DefinitionStatement<'t>,
    precedence: Precedence,
}

impl ReadStatement<'_> {
    /// `error` as a refusal of this statement: its definition's name and its line first.
    fn refused(&self, error: Error) -> Error {
        sql::at_line(self.definition, self.statement.line, error)
    }

    /// A reference to an earlier declaration still binds when that declaration is
    /// overridden. On a new store its target first exists when the winner runs.
    /// A route can in turn need a sink or event type waiting for that winner.
    fn waiting_for(&self, earlier: &[Self], catalog: &schema::Catalog) -> Option<(Kind, String)> {
        use NamedDeclaration::*;
        let missing = |kind, name: &str| {
            let key = (kind, name.to_owned());
            let declared = |s: &Self| match &s.statement.plan {
                Plan::DeclareNamed(d, _) => d.identity() == (kind, name),
                _ => false,
            };
            (catalog.named_entry(&key).is_none() && earlier.iter().any(declared)).then_some(key)
        };
        let Plan::DeclareNamed(decl, _) = &self.statement.plan else {
            return None;
        };
        let function = |name| missing(Kind::Function, name);
        match decl {
            Trigger(d) => d.trigger_type.function().and_then(function),
            Sink(d) => d.sink_type.function().and_then(function),
            Route(d) => {
                missing(Kind::EventType, &d.event_type).or_else(|| missing(Kind::Sink, &d.sink))
            }
            EventType(d) => d.source.target().and_then(|(k, s)| missing(k, s)),
            Function(_) | Schedule(_) => None,
        }
    }
}

impl OpenStore {
    /// Reads the SQL files. A syntax error stops here, before anything is touched.
    ///
    /// Finds for each statement whether a later definition declares the same thing. The text and
    /// plans are held under `quota`; the limit a store remembers is put on it later, in `load`.
    pub(crate) fn read_definitions<'t>(
        definitions: &'t [Definition],
        quota: &Quota,
    ) -> Result<ReadDefinitions<'t>> {
        let (mut statements, mut lease) = (Vec::new(), quota.lease(0, "definitions")?);
        for definition in definitions {
            let (listed, mut taken) = sql::definition(definition, quota)?;
            taken.give(&mut lease, taken.bytes());
            statements.extend(listed.into_iter().map(|statement| ReadStatement {
                definition: &definition.name,
                statement,
                precedence: Precedence::Counts,
            }));
        }
        let objects = statements
            .iter()
            .map(|stmt| schema::declared_object(&stmt.statement.plan).map_err(|e| stmt.refused(e)));
        let order = schema::precedence(&objects.collect::<Result<Vec<_>>>()?);
        for (stmt, precedence) in statements.iter_mut().zip(order) {
            stmt.precedence = precedence;
        }
        Ok(ReadDefinitions {
            statements,
            _lease: lease,
        })
    }

    /// Tries all of them out, then saves them in one commit. If one is refused, none is saved. If
    /// the store already has all of them, nothing is written.
    ///
    /// The commit is a user's, with the host as its principal. A higher `disk_limit` given at
    /// this open is saved first, so that the definitions fit. One that a definition sets counts
    /// from before room is made, and is saved with the rest.
    pub(crate) fn apply_definitions_at_open(
        &self,
        definitions: &ReadDefinitions<'_>,
        disk_limit: Option<crate::types::DiskLimit>,
    ) -> Result<()> {
        let mut rehearsed = Staged::on_last_committed_state(self)?;
        let changed = self.stage_definitions(definitions, &mut rehearsed, true)?;
        self.triggers.check_callbacks(&rehearsed.catalog)?;
        if !changed {
            return Ok(());
        }
        self.ask_plug_in_about_commit(&rehearsed)
            .inspect_err(|error| self.tell_plug_in_commit_failed(&rehearsed, error))?;
        drop(rehearsed);
        let raised = |limit: &Declared| disk_ceiling(*limit) > *locked(&self.disk_limit);
        if let Some(limit) = disk_limit.map(Declared::from).filter(raised) {
            settings::save(self, DiskLimit, limit)?;
        }
        let raise = definitions
            .setting(DiskLimit)
            .filter(raised)
            .map(disk_ceiling);
        let _until_saved = raise.map(|limit| settings::RaisedDiskLimit::new(&self.store, limit));
        // The background worker is not started yet, so room is made without waiting for it.
        let guard = self.acquire_commit_lock()?.make_room_without_waiting()?;
        let mut under_lock = guard.begin_writing_in_parts(&Reader::admin())?;
        under_lock.staged.plug_in_approved = Some(true);
        // Tried out, so only a refusal for memory, for the disk or by a cancel is left to meet.
        let staging_result = self.stage_definitions(definitions, &mut under_lock.staged, false);
        under_lock.commit_or_roll_back(staging_result.map(drop), CommitKind::User)
    }

    /// Declares into `staged` each statement that differs from the catalog as staged so far, as
    /// `Database::execute` declares it, and each `SET` of another value than the saved one.
    /// Answers whether there was any.
    ///
    /// After all of them, each one that ran is checked against the catalog as they left it,
    /// the later statements first: when two disagree, the refusal names the later one, from
    /// the definition given last.
    ///
    /// A `rehearsal` runs the plug-in's hooks and asks for host code. For an index on a table
    /// the store holds, it checks the index without filling it; the commit fills it.
    ///
    /// A refusal carries the definition's name and the statement's line, unless it is
    /// `Error::is_engine_error`.
    fn stage_definitions(
        &self,
        definitions: &ReadDefinitions<'_>,
        staged: &mut Staged,
        rehearsal: bool,
    ) -> Result<bool> {
        let (generation, reader) = (self.cancels_so_far(), Reader::admin());
        let stored = Arc::clone(&staged.catalog);
        let saved = staged.changes.settings()?;
        // Judged before anything runs, by the settings as the definitions leave them.
        let mut left = saved;
        for (setting, value, _) in definitions.settings() {
            left[setting as usize] = value;
        }
        for (setting, value, stmt) in definitions.settings() {
            crate::settings::check(setting, value, &left).map_err(|e| stmt.refused(e))?;
        }
        let mut ran = Vec::new();
        let statements = &definitions.statements;
        let mut next = 0..statements.len();
        let mut skipped = false;
        let mut waiting: Vec<(usize, (Kind, String))> = Vec::new();
        loop {
            let ready = waiting
                .iter()
                .position(|(_, key)| staged.catalog.named_entry(key).is_some());
            let Some(at) = ready.map(|i| waiting.remove(i).0).or_else(|| next.next()) else {
                // References between named declarations are acyclic. Only names
                // already declared in these definitions can be waited for.
                debug_assert!(waiting.is_empty());
                break;
            };
            let stmt = &statements[at];
            if stmt.precedence == Precedence::Overridden {
                skipped = true;
                continue;
            }
            if skipped && let Some(key) = stmt.waiting_for(&statements[..at], &staged.catalog) {
                waiting.push((at, key));
                continue;
            }
            let (plan, text) = (&stmt.statement.plan, stmt.statement.text);
            if let Plan::SetSetting(setting, value) = *plan {
                if saved[setting as usize] != value {
                    let heard = rehearsal.then_some(text);
                    settings::stage_from_definition(self, setting, value, staged, heard)
                        .map_err(|e| stmt.refused(e))?;
                }
                continue;
            }
            let standing = schema::standing(plan, &staged.catalog, &staged.quota);
            if standing.map_err(|e| stmt.refused(e))? == Standing::Same {
                continue;
            }
            // A named declaration runs as a replacing one, so that the whole write is judged
            // together at its end and not each statement alone.
            let plan = match plan.clone() {
                Plan::DeclareNamed(declared, _) => {
                    Plan::DeclareNamed(declared, IfDeclared::Replace)
                }
                other => other,
            };
            let on_stored = schema::changed_table(&plan).is_some_and(|t| stored.table(t).is_some());
            let mut run = || {
                if let (true, Plan::CreateIndex(index), true) = (rehearsal, &plan, on_stored) {
                    // A plug-in sees the staged schema record even when the index is
                    // the only change. Neither rehearsal fills the index from rows.
                    staged.catalog = Arc::new(if self.plugin.is_some() {
                        schema::declare(
                            &plan,
                            &staged.catalog,
                            &mut staged.changes,
                            crate::system::now_millis(&*self.clock),
                            &staged.quota,
                        )?
                        .catalog
                    } else {
                        schema::catalog_with_index(index, &staged.catalog, &staged.quota)?
                    });
                    return Ok(QueryResult::affected(0));
                }
                let parsing = sql::charge(text, &staged.quota)?;
                let (text, none) = ((text, parsing, None), HashMap::new());
                let by = (&reader, generation);
                self.run_without_undo(&plan, text, &none, staged, by).0
            };
            let result = match rehearsal {
                false => run(),
                true => self.run_with_query_hooks(text, || {
                    self.ask_plug_in_about_declaration(text)?;
                    run()
                }),
            };
            result.map_err(|e| stmt.refused(e))?;
            // Keep the author's order for the saved events and for naming refusals.
            let position = ran.partition_point(|&prior| prior < at);
            ran.insert(position, at);
            if !rehearsal && position + 1 < ran.len() {
                staged.declared[position..].rotate_right(1);
            }
        }
        for &at in ran.iter().rev() {
            let stmt = &statements[at];
            let catalog = &staged.catalog;
            check_declared(&stmt.statement.plan, catalog).map_err(|e| stmt.refused(e))?;
            self.check_sink_kind_may_change(
                staged.changes.base(),
                &stored,
                &stmt.statement.plan,
                Some(catalog),
            )
            .map_err(|e| stmt.refused(e))?;
        }
        Ok(left != saved || !ran.is_empty())
    }
}
