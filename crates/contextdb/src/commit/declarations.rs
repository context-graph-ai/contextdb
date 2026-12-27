//! The life of a CREATE, ALTER or DROP: tried out, then staged and filled, then checked with all
//! the declarations of its transaction. When another commit got in before that, all of them run
//! again over the tables as it left them.

use super::*;
use crate::query::Gateway;
use crate::sql::ast::{AlterAction, DeclaredRoute, NamedDeclaration};
use crate::types::{Kind, SinkDecl};
use NamedDeclaration::{EventType, Route, Sink};

/// What running one declaration made: the tables after it, the indexes a `DROP COLUMN ...
/// CASCADE` dropped, and what it did to the catalog.
struct DeclarationResult {
    catalog: Catalog,
    dropped: Vec<String>,
    effect: CatalogEffect,
}

impl OpenStore {
    /// Tries the declaration out before the commit lock is taken, so that a wrong one holds nobody
    /// up. Nothing of it is kept.
    pub(super) fn rehearse_declaration(
        &self,
        plan: &Plan,
        (catalog, view): (&Catalog, &View),
        work: &query::Work<'_>,
    ) -> Result<()> {
        // An existing sink with no dependencies left can be dropped. Staging its removal here
        // would hold the whole backlog in memory instead of streaming it under the commit lock.
        if let Plan::DropNamed {
            kind: Kind::Sink,
            name,
            ..
        } = plan
            && catalog.sink(name).is_some()
        {
            return Ok(());
        }
        let mut resolved = std::borrow::Cow::Borrowed(plan);
        if matches!(plan, Plan::DropIndex(_)) {
            schema::fill_in_table_of_drop_index(resolved.to_mut(), catalog)?;
        }
        // Only a schedule can be refused by the time it reads (its first due time).
        let now = match plan {
            Plan::DeclareNamed(NamedDeclaration::Schedule(_), _) => {
                system::now_millis(&*self.clock)
            }
            _ => 0,
        };
        let mut changes = ChangeSet::new(view.clone(), &self.quota)?;
        let declared =
            Self::declare_schema(&resolved, catalog, &mut changes, (&self.quota, now, work))?;
        check_declared(&resolved, &declared.catalog)
    }

    /// Stages the declaration and fills what it needs from the rows that are there, such as a new
    /// index.
    pub(super) fn run_declaration(
        &self,
        plan: &Plan,
        (text, parsing): (&str, Lease),
        staged: &mut Staged,
        now: i64,
        work: &query::Work<'_>,
    ) -> Result<QueryResult> {
        // A declaration in its own transaction, and a definition given at open, were put to the
        // plug-in before the commit lock was taken.
        if staged.source == CommitSource::User {
            self.ask_plug_in_about_declaration(text)?;
        }
        let mut plan = plan.clone();
        schema::fill_in_table_of_drop_index(&mut plan, &staged.catalog)?;
        let (catalog, changes) = (&staged.catalog, &mut staged.changes);
        let declared =
            Self::stage_declaration(&plan, catalog, changes, (&staged.quota, now, work))?;
        let kept = Declaration {
            plan,
            text: text.into(),
            _parsing: parsing,
            now,
            effect: declared.effect,
            detached: None,
        };
        match staged.keep_declaration(declared.catalog, declared.dropped, kept)? {
            None => Ok(QueryResult::affected(0)),
            Some((rows, held)) => {
                let columns = vec!["dropped_indexes".to_owned()];
                Ok(QueryResult::answer(columns, rows, held))
            }
        }
    }

    /// At the commit: do all the declarations of this transaction fit together? What waits for a
    /// sink is looked at even if the declarations changed nothing.
    pub(super) fn check_declarations(
        &self,
        declared: &[Declaration],
        catalog: &Catalog,
        view: &View,
        stored: &Catalog,
    ) -> Result<()> {
        for declaration in declared {
            check_declared(&declaration.plan, catalog)?;
        }
        for declaration in declared {
            self.check_sink_kind_may_change(view, stored, &declaration.plan, Some(catalog))?;
        }
        Ok(())
    }

    /// Starts each `RETAIN` this write declared, in a catalog of its own.
    pub(super) fn stage_retain_start(&self, staged: &mut Staged) -> Result<()> {
        let (changes, quota) = (&mut staged.changes, &staged.quota);
        let catalog = &mut staged.catalog;
        if Arc::get_mut(catalog).is_none() {
            *catalog = Arc::new(catalog.next(quota)?);
        }
        let own = Arc::get_mut(catalog).expect("the transaction's own catalog");
        let plans = staged.declared.iter().map(|declaration| &declaration.plan);
        own.stamp_retention(plans, changes, self.now_seconds(), quota)
    }

    /// Calls that are out for a schedule or a sink that was dropped or declared anew count no
    /// more, and a sink that is gone, or runs SQL from now on, lets its code go. `before` is the
    /// catalog the commit replaced.
    pub(super) fn void_calls_of_changed_declarations(&self, staged: &mut Staged, before: &Catalog) {
        // Registration checks the published catalog while holding the callback lock. Any callback
        // registered against the old one is now ours to release after the commit lock is let go.
        for declaration in &mut staged.declared {
            if declaration.effect != CatalogEffect::Unchanged {
                match &declaration.plan {
                    Plan::DropNamed {
                        kind: Kind::Schedule,
                        name,
                        ..
                    } => self.schedule_calls.make_void(name),
                    Plan::DeclareNamed(NamedDeclaration::Schedule(d), _) => {
                        self.schedule_calls.make_void(&d.name)
                    }
                    // The sink's code goes too, so a sink declared again under the name starts
                    // disconnected and counts from nothing.
                    Plan::DropNamed {
                        kind: Kind::Sink,
                        name,
                        ..
                    } => {
                        self.sink_calls.make_void(name);
                        declaration.detached = self.deliveries.forget(name);
                    }
                    Plan::DropTable(_) => self.sink_calls.void_not_begun(),
                    Plan::DeclareNamed(Sink(d), _) => {
                        locked(&self.routed).changed.insert(d.name.clone());
                    }
                    Plan::DeclareNamed(NamedDeclaration::Function(f), _) => {
                        let mut routed = locked(&self.routed);
                        for (decl, _) in staged.catalog.named_values() {
                            if let Sink(d) = decl
                                && d.sink_type.function() == Some(&f.name)
                            {
                                routed.changed.insert(d.name.clone());
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Some(sink) =
                sink_with_changed_kind(before, &declaration.plan, Some(&staged.catalog))
            {
                self.sink_calls.make_void(&sink.name);
                if sink.sink_type.function().is_some() {
                    declaration.detached = self.deliveries.forget(&sink.name);
                }
            }
        }
    }

    /// Runs declarations again, in order, over `catalog`, staging what they stage in `changes`,
    /// and answers the catalog they make. Each declaration's effect on the catalog is written
    /// where one is named. A refusal of any one refuses them all.
    pub(super) fn declare_again<'d>(
        declared: impl Iterator<Item = (&'d Plan, i64, Option<&'d mut CatalogEffect>)>,
        mut catalog: Arc<Catalog>,
        changes: &mut ChangeSet,
        quota: &Quota,
    ) -> Result<Arc<Catalog>> {
        // The commit that asks for them has begun: no cancel is looked at.
        let work = query::Work::engine(query::Stop::Never);
        for (plan, now, effect) in declared {
            let declared = Self::stage_declaration(plan, &catalog, changes, (quota, now, &work))?;
            if let Some(effect) = effect {
                *effect = declared.effect;
            }
            catalog = Arc::new(declared.catalog);
        }
        Ok(catalog)
    }

    /// Refuses a sink switched between a callback and a SQL function while deliveries wait for
    /// it: waiting work keeps the kind it was routed to.
    pub(super) fn check_sink_kind_may_change(
        &self,
        view: &View,
        stored: &Catalog,
        plan: &Plan,
        catalog: Option<&Catalog>,
    ) -> Result<()> {
        if let Some(sink) = sink_with_changed_kind(stored, plan, catalog)
            && view
                .sink_position(&sink.name, &mut self.quota.lease(0, "sink position")?)?
                .is_some_and(|position| position.waiting > 0)
        {
            return Err(Error::SinkKindInUse {
                sink: excerpt(&sink.name),
            });
        }
        Ok(())
    }

    /// Stages one declaration, with the entries of each index and the records of each maintained
    /// count it makes for the rows already there. Returns the tables as they will be, the names
    /// of the indexes a `DROP COLUMN ... CASCADE` dropped, and what it did to the catalog.
    fn stage_declaration(
        plan: &Plan,
        catalog: &Catalog,
        changes: &mut ChangeSet,
        (quota, now, work): (&Quota, i64, &query::Work<'_>),
    ) -> Result<DeclarationResult> {
        let mark = changes.mark();
        let declared = Self::declare_schema(plan, catalog, changes, (quota, now, work))?;
        // A declaration that changes the catalog stages its schema record; a no-op stages none.
        let effect = match (changes.mark() > mark, declared.replaced) {
            (false, _) => CatalogEffect::Unchanged,
            (true, false) => CatalogEffect::Changed,
            (true, true) => CatalogEffect::Replaced,
        };
        for vector in &declared.dropped_vectors {
            let pending = vector::pending_count(changes, vector)?;
            changes.stage_drop(crate::store::Dropped::Vectors(vector.id, pending))?;
        }
        let catalog = declared.catalog;
        // A statement of SQL is judged on its own; the declarations of a write that replaces
        // (`OR REPLACE`, a definition) are judged together when the write commits.
        if let Plan::DeclareNamed(_, sql::ast::IfDeclared::Refuse) = plan {
            check_declared(plan, &catalog)?;
        }
        // What a declaration made is on its own table, which is filled.
        if let Some(table) = schema::changed_table(plan).and_then(|name| catalog.table(name)) {
            let gateway = work.gateway(&catalog);
            stage::fill_maintained_counts(&declared.counts, table, gateway, changes, quota)?;
            let mut made = declared.indexes;
            if let Plan::CreateIndex(_) = plan {
                made.push(table.index_ids[table.meta.indexes.len() - 1]);
            }
            for index in made {
                stage::fill_index(table, index, gateway, changes, quota)?;
            }
            if let Plan::AlterTable(alter) = plan
                && let AlterAction::AddColumn(added) = &alter.action
                && let Some(column) = table.vector(&added.name)
            {
                let passed = |bytes| work.breaker.passed(1, bytes);
                vector::fill_default(changes, &catalog, table, column, quota, passed)?;
            }
        }
        work.breaker.last_look()?;
        Ok(DeclarationResult {
            catalog,
            dropped: declared.dropped,
            effect,
        })
    }

    /// Stages the schema records and binds SQL against the resulting catalog, without
    /// building indexes or counts. Admission and execution use the same checks.
    fn declare_schema(
        plan: &Plan,
        catalog: &Catalog,
        changes: &mut ChangeSet,
        (quota, now, work): (&Quota, i64, &query::Work<'_>),
    ) -> Result<schema::Declared> {
        let mut declared = schema::declare(plan, catalog, changes, now, quota)?;
        let next = &mut declared.catalog;
        next.fit()?;
        if let Plan::DeclareNamed(NamedDeclaration::Function(function), _) = plan {
            let function = next.function(&function.name).expect("declared above");
            query::check_function(function, work.gateway(next), changes, quota)?;
        }
        Self::check_function_targets(plan, catalog, work.gateway(next), changes, quota)?;
        Ok(declared)
    }

    /// A firing row is supplied by a trigger or route. The tables in the SQL itself are
    /// separate dependencies, even for a sink with no route. Bind the statement when it
    /// is attached, then rebind it when a table it uses loses a name.
    fn check_function_targets(
        plan: &Plan,
        catalog: &Catalog,
        gateway: Gateway<'_>,
        changes: &ChangeSet,
        quota: &Quota,
    ) -> Result<()> {
        let next = gateway.policy();
        let check = |decl: &NamedDeclaration, changed: Option<&str>| {
            let function = match decl {
                NamedDeclaration::Trigger(d) => d.trigger_type.function(),
                NamedDeclaration::Sink(d) => d.sink_type.function(),
                _ => None,
            };
            let Some(name) = function else { return Ok(()) };
            let function = next.function_entry(name, changes)?;
            let _held = quota.lease(function.bytes(), "binding a function")?;
            if let Some(table) = changed
                && !query::tables_read(&function.plan, Some(catalog), None)?.contains(table)
            {
                return Ok(());
            }
            query::check_function(function, gateway, changes, quota).map_err(|error| {
                if error.is_engine_error() {
                    return error;
                }
                let (kind, user) = decl.identity();
                Error::FunctionCannotRun {
                    kind: kind.words().0,
                    name: excerpt(user),
                    function: excerpt(name),
                    error: Box::new(error),
                }
            })
        };
        let table = match plan {
            Plan::DeclareNamed(decl, _) => return check(decl, None),
            Plan::DropTable(drop) if catalog.table(&drop.name).is_some() => &drop.name,
            Plan::AlterTable(alter)
                if matches!(
                    alter.action,
                    AlterAction::DropColumn { .. } | AlterAction::RenameColumn { .. }
                ) =>
            {
                &alter.table
            }
            _ => return Ok(()),
        };
        // DROP TABLE removes its own triggers. Only attachments that survive can object.
        next.named_values()
            .try_for_each(|(decl, _)| check(decl, Some(table)))
    }
}

/// Does this declaration fit the `catalog` as the write leaves it?
pub(super) fn check_declared(plan: &Plan, catalog: &Catalog) -> Result<()> {
    schema::check_declared(plan, catalog)?;
    let Plan::DeclareNamed(declared, _) = plan else {
        return Ok(());
    };
    let concerns = |route: &DeclaredRoute| match declared {
        Route(d) => d.name == route.name,
        EventType(d) => d.name == route.event_type,
        _ => false,
    };
    for table in catalog.tables() {
        for (route, _) in catalog.on(table.id, Kind::Route) {
            if let Route(route) = route
                && let Some(condition) = &route.condition
                && concerns(route)
            {
                query::check_route_condition(&condition.expr, table)?;
            }
        }
    }
    Ok(())
}

/// The new sink when this write changes its delivery kind. Use the final declaration of
/// the whole write, or the replacement itself when admitting a single statement.
fn sink_with_changed_kind<'a>(
    stored: &Catalog,
    plan: &'a Plan,
    catalog: Option<&'a Catalog>,
) -> Option<&'a SinkDecl> {
    let Plan::DeclareNamed(Sink(sink), action) = plan else {
        return None;
    };
    let (_, before) = stored.sink(&sink.name)?;
    let after = match catalog {
        Some(catalog) => catalog.sink(&sink.name)?.1,
        None if *action == sql::ast::IfDeclared::Replace => sink,
        None => return None,
    };
    let function = |sink: &SinkDecl| sink.sink_type.function().is_some();
    (function(before) != function(after)).then_some(after)
}
