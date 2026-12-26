//! The bindings between declarations: what a trigger, sink, event type and route need to exist,
//! what a DROP may not take from under them, and whether the row a route supplies is the row its
//! sink's function reads. A purge reference also needs both sides in saved row events.

use super::{Catalog, Function, RowRead, Table};
use crate::memory::Quota;
use crate::sql::Plan;
use crate::sql::ast::{AlterAction, NamedDeclaration, Reference};
use crate::sql::plan::CreateTablePlan;
use crate::types::{
    ColumnType, Error, EventSource, Kind, Result, RowOperation, ScheduleDecl, ScheduleKind,
    SinkOverflowPolicy, excerpt,
};

impl Catalog {
    /// Columns of this parent named by references that follow its purge.
    pub(crate) fn purge_parent_columns<'a>(
        &'a self,
        parent: &'a Table,
    ) -> impl Iterator<Item = &'a str> {
        self.children(parent)
            .flat_map(|child| &child.rules.references)
            .filter(|r| r.follows_parent_purge && r.parent == parent.name)
            .flat_map(|r| r.parent_columns.iter().map(String::as_str))
    }
}

pub(super) fn purge_event_exclusion(table: &str, column: &str) -> Error {
    Error::PurgeColumnNotInEvents {
        table: excerpt(table),
        column: excerpt(column),
    }
}

/// A self-reference reads the declaration being made, including its event exclusions.
pub(super) fn check_purge_parent(
    reference: &Reference,
    create: &CreateTablePlan,
    catalog: Option<&Catalog>,
) -> Result<()> {
    let parent = catalog.and_then(|catalog| catalog.table(&reference.table));
    for name in &reference.columns {
        let excluded = if reference.table == create.name {
            create
                .columns
                .iter()
                .any(|c| c.name == *name && c.not_in_events)
        } else {
            parent.is_some_and(|parent| excludes(parent, name))
        };
        if excluded {
            return Err(purge_event_exclusion(&reference.table, name));
        }
    }
    Ok(())
}

fn excludes(table: &Table, column: &str) -> bool {
    table
        .rules
        .event_excluded_columns
        .iter()
        .any(|&at| table.meta.columns[at].name == column)
}

/// Refuses a declaration whose table, function, schedule, event type or sink is missing, or
/// whose source requests ticks from a callback schedule, and a DROP that would leave a user without its target: a function
/// a trigger or sink runs, a schedule an event type uses, or a sink or event type a route
/// names. A DROP of a route, a trigger or a table, which no declaration here depends on, looks
/// at nothing. Reads only the catalog supplied by the caller.
pub(crate) fn check_dependencies(plan: &Plan, catalog: &Catalog) -> Result<()> {
    use NamedDeclaration::*;
    let (kind, name) = match plan {
        Plan::DeclareNamed(decl, _) => return check_targets(decl, catalog),
        Plan::DropNamed { kind, name, .. } => (kind, name),
        _ => return Ok(()),
    };
    if !matches!(
        kind,
        Kind::Function | Kind::Schedule | Kind::Sink | Kind::EventType
    ) {
        return Ok(());
    }
    // The catalog is in kind order, so a trigger is found before a sink.
    let mut values = catalog.named_values().map(|(declared, _)| declared);
    let user = values.find(|declared| match (kind, declared) {
        (Kind::Function, Trigger(d)) => d.trigger_type.function() == Some(name),
        (Kind::Function, Sink(d)) => d.sink_type.function() == Some(name),
        (_, EventType(d)) => d.source.target() == Some((*kind, name)),
        (Kind::Sink, Route(d)) => d.sink == *name,
        (Kind::EventType, Route(d)) => d.event_type == *name,
        _ => false,
    });
    let Some((by_kind, by)) = user.map(NamedDeclaration::identity) else {
        return Ok(());
    };
    Err(Error::DeclarationStillUsed {
        kind: kind.words().0,
        name: excerpt(name),
        by_kind: by_kind.words().0,
        by: excerpt(by),
    })
}

/// Checks that every stored declaration's table, function, schedule and endpoints exist and
/// that each route's source fits its sink's function, once every record of a store is loaded.
pub(crate) fn check_stored(catalog: &Catalog) -> Result<()> {
    use NamedDeclaration::{Route, Trigger};
    for (declared, _) in catalog.named_values() {
        check_targets(declared, catalog)?;
        // Each route and trigger is checked here against the final catalog.
        if matches!(declared, Trigger(_) | Route(_)) {
            check_pairing(declared, catalog, None)?;
        }
    }
    Ok(())
}

/// Refuses a declaration whose table, function, schedule or route endpoints do not exist, or an
/// event type on a schedule that runs host code.
fn check_targets(decl: &NamedDeclaration, catalog: &Catalog) -> Result<()> {
    use NamedDeclaration::*;
    let named = |kind, name: &str| {
        catalog
            .named_entry(&(kind, name.to_owned()))
            .map(|(d, _)| d)
    };
    let missing = |kind: Kind, name: &str| Error::DeclarationNotFound {
        kind: kind.words().0,
        name: excerpt(name),
    };
    match decl {
        Trigger(d) => {
            catalog.require_table(&d.table)?;
        }
        EventType(d) => {
            if !d.include_columns.is_empty() && !matches!(d.source, EventSource::Row { .. }) {
                return Err(Error::IncludeWithoutRow);
            }
            match &d.source {
                EventSource::Row { table, .. } | EventSource::Purge { table } => {
                    let table = catalog.require_table(table)?;
                    for (index, column) in d.include_columns.iter().enumerate() {
                        let at = table.column(column)?;
                        if table.rules.event_excluded_columns.contains(&at) {
                            return Err(Error::IncludeNotInEvents {
                                event_type: excerpt(&d.name),
                                column: excerpt(column),
                            });
                        }
                        if d.include_columns[..index].contains(column) {
                            return Err(Error::NamedTwice {
                                clause: "INCLUDE",
                                name: excerpt(column),
                            });
                        }
                    }
                }
                EventSource::SinkSuspended { sink } => {
                    named(Kind::Sink, sink).ok_or_else(|| missing(Kind::Sink, sink))?;
                }
                EventSource::Schedule { schedule }
                | EventSource::ScheduleSuspended { schedule }
                | EventSource::ScheduleMissed { schedule } => match named(Kind::Schedule, schedule)
                {
                    Some(Schedule(declared)) => check_schedule_event(&d.source, declared)?,
                    _ => return Err(missing(Kind::Schedule, schedule)),
                },
            }
        }
        Sink(d)
            if d.overflow_policy == SinkOverflowPolicy::RefuseWrites
                && d.max_waiting_bytes.is_none() =>
        {
            return Err(Error::SinkNeedsWaitingBytes {
                sink: excerpt(&d.name),
            });
        }
        Route(d) => {
            for (kind, name) in [(Kind::EventType, &d.event_type), (Kind::Sink, &d.sink)] {
                if named(kind, name).is_none() {
                    return Err(missing(kind, name));
                }
            }
        }
        _ => {}
    }
    let function = match decl {
        Trigger(d) => d.trigger_type.function(),
        Sink(d) => d.sink_type.function(),
        _ => None,
    };
    match function {
        Some(f) if catalog.function(f).is_none() => Err(missing(Kind::Function, f)),
        _ => Ok(()),
    }
}

/// Refuses a tick event of a schedule that runs host code, and a callback's event of a schedule
/// that has none.
fn check_schedule_event(source: &EventSource, schedule: &ScheduleDecl) -> Result<()> {
    let tick = matches!(source, EventSource::Schedule { .. });
    match (tick, schedule.kind == ScheduleKind::SaveTick) {
        (true, false) => Err(Error::ScheduleRunsCode {
            schedule: excerpt(&schedule.name),
        }),
        (false, true) => Err(Error::ScheduleWithoutCallback {
            schedule: excerpt(&schedule.name),
        }),
        _ => Ok(()),
    }
}

/// Rejects a standalone statement that would leave an invalid binding.
/// Checks route source, table, schedule, predicate, endpoint and compatibility
/// between the function and its row reads against the supplied catalog. A declared function is
/// planned for its reads, charged to `quota` while it is checked, and the table and columns it
/// reads must exist.
pub(crate) fn check_statement_dependencies(
    plan: &Plan,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<()> {
    check_dependencies(plan, catalog)?;
    match plan {
        Plan::DeclareNamed(decl @ NamedDeclaration::Function(declared), _) => {
            let (function, _held) = Function::planned(declared, quota)?;
            function.check_reads(catalog)?;
            check_pairing(decl, catalog, Some((&declared.name, &function.reads)))
        }
        Plan::DeclareNamed(decl, _) => check_pairing(decl, catalog, None),
        _ => Ok(()),
    }
}

/// Checks the final bindings affected by this declaration, including routes
/// through a replaced sink or function or with columns changed by ALTER TABLE. A schedule
/// supplies no row.
/// A declaration removed again in the same transaction needs no check. A name a DROP removed
/// and nothing declared again is used by no declaration left.
pub(crate) fn check_declared(declared: &Plan, catalog: &Catalog) -> Result<()> {
    match declared {
        Plan::DeclareNamed(decl, _) => {
            let (kind, name) = decl.identity();
            match catalog.named_entry(&(kind, name.to_owned())) {
                Some((current, _)) => {
                    if matches!(current, NamedDeclaration::Function(_)) {
                        catalog
                            .function(name)
                            .expect("a named function has a plan")
                            .check_reads(catalog)?;
                    }
                    check_pairing(current, catalog, None)
                }
                None => Ok(()),
            }
        }
        Plan::AlterTable(alter)
            if matches!(
                alter.action,
                AlterAction::AddColumn(_)
                    | AlterAction::DropColumn { .. }
                    | AlterAction::RenameColumn { .. }
            ) =>
        {
            if let Some(table) = catalog.table(&alter.table) {
                for name in catalog.purge_parent_columns(table) {
                    if excludes(table, name) {
                        return Err(purge_event_exclusion(&table.name, name));
                    }
                }
                for (trigger, _) in catalog.on(table.id, Kind::Trigger) {
                    check_pairing(trigger, catalog, None)?;
                }
                for (route, _) in catalog.on(table.id, Kind::Route) {
                    check_pairing(route, catalog, None)?;
                }
            }
            Ok(())
        }
        Plan::DropNamed { kind, name, .. }
            if catalog.named_entry(&(*kind, name.clone())).is_none() =>
        {
            check_dependencies(declared, catalog)
        }
        _ => Ok(()),
    }
}

/// Checks the triggers and routes `decl` touches, with `decl` read in place of the catalog's
/// declaration of its name, and `planned`, a function's name and reads, in place of the
/// catalog's function of that name.
fn check_pairing(
    decl: &NamedDeclaration,
    catalog: &Catalog,
    planned: Option<(&str, &RowRead)>,
) -> Result<()> {
    use NamedDeclaration::*;
    let identity = decl.identity();
    let named = |kind, name: &str| match identity == (kind, name) {
        true => Some(decl),
        false => catalog
            .named_entry(&(kind, name.to_owned()))
            .map(|(d, _)| d),
    };
    // The function named and the table and columns it reads, when it reads a row.
    fn reads<'a>(
        catalog: &'a Catalog,
        planned: Option<(&'a str, &'a RowRead)>,
        function: Option<&'a str>,
    ) -> Option<(&'a str, &'a str, &'a [String])> {
        let function = function?;
        let read = match planned {
            Some((name, read)) if name == function => Some(read),
            _ => catalog.function(function).map(|f| &f.reads),
        };
        match read {
            Some(RowRead::Columns { table, columns }) => Some((function, table, columns)),
            _ => None,
        }
    }
    // Check a trigger on its own and a function against the triggers that run it.
    let own = matches!(decl, Trigger(_)).then_some(decl);
    let triggers = catalog.named_values().map(|(d, _)| d);
    let others = triggers.take(if matches!(decl, Function(_)) {
        usize::MAX
    } else {
        0
    });
    for trigger in others.chain(own) {
        let Trigger(trigger) = trigger else { continue };
        let function = trigger.trigger_type.function();
        if matches!(decl, Function(f) if function != Some(&f.name)) {
            continue;
        }
        let Some((f, table, columns)) = reads(catalog, planned, function) else {
            continue;
        };
        if *table != trigger.table {
            return Err(Error::TriggerFunctionTable {
                trigger: excerpt(&trigger.name),
                table: excerpt(&trigger.table),
                function: excerpt(f),
                read: excerpt(table),
            });
        }
        let found = catalog.require_table(&trigger.table)?;
        for column in columns {
            if found.column(column).is_err() {
                return Err(Error::TriggerFunctionColumn {
                    trigger: excerpt(&trigger.name),
                    table: excerpt(&trigger.table),
                    function: excerpt(f),
                    column: excerpt(column),
                });
            }
        }
    }
    // A trigger touches no route.
    if matches!(decl, Trigger(_)) {
        return Ok(());
    }
    if let Schedule(d) = decl {
        for (item, _) in catalog.named_values() {
            if let EventType(e) = item
                && e.source.target() == Some((Kind::Schedule, d.name.as_str()))
            {
                check_schedule_event(&e.source, d)?;
            }
        }
    }
    let sink_function = |sink: &str| match named(Kind::Sink, sink) {
        Some(Sink(d)) => d.sink_type.function(),
        _ => None,
    };
    // A route is checked alone: its own event type and sink are looked up by name.
    let own = match decl {
        Route(route) => Some(route),
        _ => None,
    };
    let routes = catalog
        .named_values()
        .take(if own.is_some() { 0 } else { usize::MAX })
        .filter_map(|(declared, _)| match declared {
            Route(route) => Some(route),
            _ => None,
        });
    for route in routes.chain(own) {
        if matches!(decl, EventType(d) if d.name != route.event_type)
            || matches!(decl, Sink(d) if d.name != route.sink)
        {
            continue;
        }
        let Some(EventType(event_type)) = named(Kind::EventType, &route.event_type) else {
            continue;
        };
        let function = sink_function(&route.sink);
        if matches!(decl, Function(d) if function != Some(&d.name))
            || matches!(decl, Schedule(d) if event_type.source.target()!=Some((Kind::Schedule,d.name.as_str())))
        {
            continue;
        }
        let name = || excerpt(&route.name);
        let read = reads(catalog, planned, function);
        match &event_type.source {
            source @ (EventSource::Row { table, .. } | EventSource::Purge { table }) => {
                let found = catalog.require_table(table)?;
                if let Some(where_in) = &route.where_in {
                    if matches!(source, EventSource::Purge { .. }) {
                        return Err(Error::RouteFiltersPurge { route: name() });
                    }
                    let column = &where_in.column;
                    let at = found.column(column)?;
                    if found.rules.event_excluded_columns.contains(&at) {
                        return Err(Error::RouteFilterNotInEvents {
                            route: name(),
                            table: excerpt(table),
                            column: excerpt(column),
                        });
                    }
                    if found.meta.columns[at].column_type != ColumnType::Text {
                        return Err(Error::RouteFilterNotText {
                            route: name(),
                            table: excerpt(table),
                            column: excerpt(column),
                        });
                    }
                }
                let Some((function, reads_table, columns)) = read else {
                    continue;
                };
                if reads_table != table {
                    return Err(Error::RouteFunctionTable {
                        route: name(),
                        table: excerpt(table),
                        function: excerpt(function),
                        read: excerpt(reads_table),
                    });
                }
                let purge = matches!(source, EventSource::Purge { .. });
                let delete = matches!(
                    source,
                    EventSource::Row {
                        operation: RowOperation::Delete,
                        ..
                    }
                );
                for column in columns {
                    let omitted = |at: usize| {
                        crate::store::event_omits_column(
                            found.meta.columns[at].column_type,
                            found.rules.event_excluded_columns.contains(&at),
                            event_type.include_columns.contains(column),
                        )
                    };
                    let (route, function) = (name(), excerpt(function));
                    let (table, named) = (excerpt(table), excerpt(column));
                    return Err(match found.column(column) {
                        Err(_) => Error::RouteColumnNotFound {
                            route,
                            function,
                            table,
                            column: named,
                        },
                        Ok(at) if purge && !found.key.contains(&at) => Error::RouteColumnNotInKey {
                            route,
                            function,
                            table,
                            column: named,
                        },
                        Ok(at) if delete && omitted(at) => Error::RouteColumnOmitted {
                            route,
                            function,
                            table,
                            column: named,
                        },
                        Ok(_) => continue,
                    });
                }
            }
            EventSource::Schedule { .. }
            | EventSource::SinkSuspended { .. }
            | EventSource::ScheduleSuspended { .. }
            | EventSource::ScheduleMissed { .. } => {
                let subject = if matches!(&event_type.source, EventSource::SinkSuspended { .. }) {
                    "a sink suspension"
                } else {
                    "a schedule"
                };
                if route.where_in.is_some() {
                    return Err(Error::RouteFiltersSchedule {
                        route: name(),
                        subject,
                    });
                }
                if let Some((function, read, _)) = read {
                    return Err(Error::RouteFunctionReadsRow {
                        route: name(),
                        subject,
                        function: excerpt(function),
                        read: excerpt(read),
                    });
                }
            }
        }
    }
    Ok(())
}
