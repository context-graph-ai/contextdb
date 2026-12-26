//! Applies the definitions a program gives when it opens a store for writing: all of them in
//! one commit, or none. They are read and rehearsed before the writer's turn is taken, so a
//! refused definition deletes no old event to make room, and a store the open creates gets its
//! name `data` only after the commit.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use super::turn::Held;
use super::{CommitKind, OpenStore, Staged};
use crate::memory::{Lease, Quota};
use crate::query::QueryResult;
use crate::query::Reader;
use crate::schema::{self, Precedence, Step};
use crate::settings::{Declared, DiskLimit};
use crate::sql::ast::{IfDeclared, NamedDeclaration};
use crate::sql::{self, DefinitionStatement, Plan};
use crate::system::locked;
use crate::types::{Definition, Error, Kind, Result};

/// The statements of the definitions, in the order given, and the memory lease, held under the
/// quota they were read with, that pays for their text and plans.
pub(crate) struct ReadDefinitions<'t> {
    statements: Vec<ReadStatement<'t>>,
    _lease: Lease,
}

/// One statement of a definition: the definition's name, the statement with its line, and
/// whether a later definition declares the same thing (`Overridden`) or none does (`Counts`).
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
    /// Reads every definition into its statements, and finds for each whether a later
    /// definition declares the same thing. The text and plans are held under `quota`, the limit
    /// the store remembers, before the writer's turn is taken.
    pub(super) fn read_definitions<'t>(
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
    /// the store already has all of them, nothing is written. `disk_limit` is saved first when it
    /// raises the limit, so that they fit.
    pub(crate) fn apply_definitions_at_open(
        &self,
        definitions: ReadDefinitions<'_>,
        disk_limit: Option<crate::types::DiskLimit>,
    ) -> Result<()> {
        if !self.rehearse(&definitions)? {
            return Ok(());
        }
        if let Some(limit) = disk_limit.map(Declared::from)
            && crate::settings::disk_ceiling(limit) > *locked(&self.disk)
        {
            self.set_and_delete_old_events(DiskLimit, limit, false)?;
        }
        // The background worker is not started yet, so room is made without waiting for it.
        let turn = self.turn()?.delete_old_events_without_waiting()?;
        self.define(turn, definitions)
    }

    /// Runs the definitions once on work that is thrown away, without the writer's turn and
    /// without writing to the disk. The plug-in hears each statement here, and every refusal a
    /// statement can meet comes here, before the turn is taken, so it deletes no old event to
    /// make room. An index on a table the store holds is compared with the store but not
    /// filled: the commit fills it, writing to the disk. Answers whether anything is to be
    /// declared.
    fn rehearse(&self, definitions: &ReadDefinitions<'_>) -> Result<bool> {
        let mut staged = self.begin()?;
        let changed = self.stage_definitions(definitions, &mut staged, true)?;
        self.triggers.check_callbacks(&staged.catalog)?;
        if !changed {
            return Ok(false);
        }
        self.host(|plugin| plugin.before_commit(&staged.changes, staged.source))
            .inspect_err(|error| self.failed(&staged.changes, staged.source, error))?;
        Ok(true)
    }

    /// Applies the definitions under the writer's `turn`, in one transaction written through to
    /// the disk and committed as a user's commit with the host as its principal. They were
    /// rehearsed, so only a refusal for memory, for the disk or by a cancel is left to meet.
    fn define(&self, turn: Held<'_>, definitions: ReadDefinitions<'_>) -> Result<()> {
        let mut stage = turn.stage(true, &Reader::admin())?;
        let result = self.stage_definitions(&definitions, &mut stage.0, false);
        let (mut stage, _) = stage.finish_staging(result).map_err(|r| r.into_error())?;
        stage.0.definitions_approved = true;
        stage.commit(CommitKind::User)
    }

    /// Declares into `staged` each statement that differs from the catalog as staged so far, as
    /// `Database::execute` declares it. Answers whether any declaration ran.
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
        let (generation, reader) = (self.cancelled.load(Relaxed), Reader::admin());
        let stored = Arc::clone(&staged.catalog);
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
            let plan = &stmt.statement.plan;
            let standing = schema::standing(plan, &staged.catalog, &staged.quota);
            let plan = match schema::step(stmt.precedence, standing.map_err(|e| stmt.refused(e))?) {
                Step::Skip => continue,
                // A named declaration runs as a replacing one, so that the whole write is
                // judged together at its end and not each statement alone.
                Step::Declare | Step::Replace => match plan.clone() {
                    Plan::DeclareNamed(declared, _) => {
                        Plan::DeclareNamed(declared, IfDeclared::Replace)
                    }
                    other => other,
                },
            };
            let on_stored = schema::subject(&plan).is_some_and(|t| stored.table(t).is_some());
            let text = stmt.statement.text;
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
                        schema::stage_index_metadata(index, &staged.catalog, &staged.quota)?
                    });
                    return Ok(QueryResult::affected(0));
                }
                let parsing = sql::charge(text, &staged.quota)?;
                self.run(
                    &plan,
                    (text, parsing, None),
                    &HashMap::new(),
                    staged,
                    &reader,
                    generation,
                )
            };
            let result = match rehearsal {
                false => run(),
                true => self.observed(text, || {
                    self.host(|plugin| plugin.on_ddl(text))?;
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
            schema::check_declared(&stmt.statement.plan, catalog).map_err(|e| stmt.refused(e))?;
            self.check_sink_kind(
                staged.changes.base(),
                &stored,
                &stmt.statement.plan,
                Some(catalog),
            )
            .map_err(|e| stmt.refused(e))?;
        }
        Ok(!ran.is_empty())
    }
}
