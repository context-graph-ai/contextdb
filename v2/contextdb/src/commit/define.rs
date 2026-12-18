//! Applies the definitions a program gives when it opens a store for writing: all of them in
//! one commit, or none. They are read and rehearsed before the writer's turn is taken, so a
//! refused definition deletes no old event to make room, and a store the open creates gets its
//! name `data` only after the commit.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use super::turn::Held;
use super::{CommitKind, Open, Staged};
use crate::memory::{Lease, Quota};
use crate::query::QueryResult;
use crate::query::Reader;
use crate::schema::{self, Precedence, Step};
use crate::sql::ast::IfDeclared;
use crate::sql::{self, DefinitionStatement, Plan};
use crate::types::{Definition, Error, Result};

/// The statements of the definitions, in the order given, and the memory lease, held under the
/// quota they were read with, that pays for their text and plans.
pub(super) struct ReadDefinitions<'t> {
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
}

impl Open {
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

    /// Runs the definitions once on work that is thrown away, without the writer's turn and
    /// without writing to the disk. The plug-in hears each statement here, and every refusal a
    /// statement can meet comes here, before the turn is taken, so it deletes no old event to
    /// make room. An index on a table the store holds is compared with the store but not
    /// filled: the commit fills it, writing to the disk. Answers whether anything is to be
    /// declared.
    pub(super) fn rehearse(&self, definitions: &ReadDefinitions<'_>) -> Result<bool> {
        let mut staged = self.begin()?;
        let ran = self.stage_definitions(definitions, &mut staged, true)?;
        Ok(!ran.is_empty())
    }

    /// Applies the definitions under the writer's `turn`, in one transaction written through to
    /// the disk and committed as a user's commit with the host as its principal. They were
    /// rehearsed, so only a refusal for memory, for the disk or by a cancel is left to meet.
    pub(super) fn define(&self, turn: Held<'_>, definitions: ReadDefinitions<'_>) -> Result<()> {
        let mut stage = turn.stage(true, &Reader::admin())?;
        self.stage_definitions(&definitions, &mut stage.1, false)?;
        stage.commit(CommitKind::User)
    }

    /// Declares into `staged` each statement that differs from the catalog as staged so far, as
    /// `Database::execute` declares it. Answers the statements that are to be declared.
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
    fn stage_definitions<'d>(
        &self,
        definitions: &'d ReadDefinitions<'d>,
        staged: &mut Staged,
        rehearsal: bool,
    ) -> Result<Vec<&'d ReadStatement<'d>>> {
        let (generation, reader) = (self.cancelled.load(Relaxed), Reader::admin());
        let stored = Arc::clone(&staged.catalog);
        let mut ran = Vec::new();
        for stmt in &definitions.statements {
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
            ran.push(stmt);
            let on_stored = schema::subject(&plan).is_some_and(|t| stored.table(t).is_some());
            let text = stmt.statement.text;
            let mut run = || {
                if let (true, Plan::CreateIndex(index), true) = (rehearsal, &plan, on_stored) {
                    staged.catalog = Arc::new(schema::stage_index_metadata(
                        index,
                        &staged.catalog,
                        &staged.quota,
                    )?);
                    return Ok(QueryResult::affected(0, 0));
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
        }
        for stmt in ran.iter().rev() {
            let catalog = &staged.catalog;
            schema::check_declared(&stmt.statement.plan, catalog).map_err(|e| stmt.refused(e))?;
            self.check_sink_kind(&stored, staged, &stmt.statement.plan)
                .map_err(|e| stmt.refused(e))?;
        }
        Ok(ran)
    }

    /// Refuses a sink switched between a callback and a SQL function while deliveries wait for
    /// it: waiting work keeps the kind it was routed to.
    fn check_sink_kind(
        &self,
        stored: &crate::schema::Catalog,
        staged: &Staged,
        plan: &Plan,
    ) -> Result<()> {
        let Plan::DeclareNamed(sql::ast::NamedDeclaration::Sink(sink), _) = plan else {
            return Ok(());
        };
        let key = (crate::types::Kind::Sink, sink.name.clone());
        let kind = |catalog: &crate::schema::Catalog| match catalog.named_entry(&key) {
            Some((sql::ast::NamedDeclaration::Sink(d), _)) => {
                Some(d.sink_type.function().is_some())
            }
            _ => None,
        };
        let (before, after) = (kind(stored), kind(&staged.catalog));
        if before.is_none() || before == after {
            return Ok(());
        }
        let waiting = staged.changes.staged_position(&sink.name)?;
        match waiting.is_some_and(|position| position.waiting > 0) {
            true => Err(Error::SchemaInvalid {
                reason: format!(
                    "sink '{}' has waiting deliveries and cannot change delivery kind",
                    sink.name
                ),
            }),
            false => Ok(()),
        }
    }
}
