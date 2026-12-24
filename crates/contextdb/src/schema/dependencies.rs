//! The bindings between declarations: what a trigger, sink, event type and route need to exist,
//! what a DROP may not take from under them, and whether the row a route supplies is the row its
//! sink's function reads. A purge reference also needs both sides in saved row events.

use super::{Catalog, Function, RowRead, Table, check};
use crate::memory::Quota;
use crate::sql::Plan;
use crate::sql::ast::{AlterAction, NamedDeclaration, Reference};
use crate::sql::plan::CreateTablePlan;
use crate::types::{
    ColumnType, Error, EventSource, Kind, Result, RowOperation, ScheduleDecl, ScheduleKind,
    SinkOverflowPolicy,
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
    check::invalid(format!(
        "column '{table}.{column}' is used by FOLLOWS PARENT PURGE and cannot declare NOT IN EVENTS"
    ))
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
    let user = values.find_map(|declared| match (kind, declared) {
        (Kind::Function, Trigger(d)) if d.trigger_type.function() == Some(name) => Some(format!(
            "function '{name}' is run by trigger '{}'; drop the trigger first",
            d.name
        )),
        (Kind::Function, Sink(d)) if d.sink_type.function() == Some(name) => Some(format!(
            "function '{name}' is run by sink '{}'; drop or replace the sink first",
            d.name
        )),
        (_, EventType(d)) if d.source.target() == Some((*kind, name)) => Some(format!(
            "{} '{name}' is used by event type '{}'; drop or replace the event type first",
            kind.words().0,
            d.name
        )),
        (Kind::Sink, Route(d)) if d.sink == *name => Some(format!(
            "sink '{name}' is the target of route '{}'; drop the route first",
            d.name
        )),
        (Kind::EventType, Route(d)) if d.event_type == *name => Some(format!(
            "event type '{name}' is used by route '{}'; drop the route first",
            d.name
        )),
        _ => None,
    });
    user.map_or(Ok(()), |reason| Err(check::invalid(reason)))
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
    let missing =
        |noun: &str, name: &str| check::invalid(format!("{noun} '{name}' does not exist"));
    match decl {
        Trigger(d) => {
            catalog
                .table(&d.table)
                .ok_or_else(|| Error::TableNotFound(d.table.clone()))?;
        }
        EventType(d) => {
            if !d.include_columns.is_empty() && !matches!(d.source, EventSource::Row { .. }) {
                return Err(check::invalid(
                    "INCLUDE requires an INSERT, UPDATE or DELETE event type".into(),
                ));
            }
            match &d.source {
                EventSource::Row { table, .. } | EventSource::Purge { table } => {
                    let table = catalog
                        .table(table)
                        .ok_or_else(|| Error::TableNotFound(table.clone()))?;
                    for (index, column) in d.include_columns.iter().enumerate() {
                        let at = table.column(column)?;
                        if table.rules.event_excluded_columns.contains(&at) {
                            return Err(check::invalid(format!(
                                "event type '{}' cannot INCLUDE column '{column}', which declares NOT IN EVENTS",
                                d.name
                            )));
                        }
                        if d.include_columns[..index].contains(column) {
                            return Err(check::invalid(format!(
                                "event type '{}' names column '{column}' twice in INCLUDE",
                                d.name
                            )));
                        }
                    }
                }
                EventSource::SinkSuspended { sink } => {
                    named(Kind::Sink, sink).ok_or_else(|| missing("sink", sink))?;
                }
                EventSource::Schedule { schedule }
                | EventSource::ScheduleSuspended { schedule }
                | EventSource::ScheduleMissed { schedule } => match named(Kind::Schedule, schedule)
                {
                    Some(Schedule(declared)) => check_schedule_event(&d.source, declared)?,
                    _ => return Err(missing("schedule", schedule)),
                },
            }
        }
        Sink(d)
            if d.overflow_policy == SinkOverflowPolicy::RefuseWrites
                && d.max_waiting_bytes.is_none() =>
        {
            return Err(check::invalid(format!(
                "sink '{}' requires MAX_WAITING_BYTES with OVERFLOW_POLICY 'refuse-writes'",
                d.name
            )));
        }
        Route(d) => {
            for (kind, name) in [(Kind::EventType, &d.event_type), (Kind::Sink, &d.sink)] {
                if named(kind, name).is_none() {
                    return Err(missing(kind.words().0, name));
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
        Some(f) if catalog.function(f).is_none() => Err(missing("function", f)),
        _ => Ok(()),
    }
}

/// Refuses a tick event of a schedule that runs host code, and a callback's event of a schedule
/// that has none.
fn check_schedule_event(source: &EventSource, schedule: &ScheduleDecl) -> Result<()> {
    let name = &schedule.name;
    let tick = matches!(source, EventSource::Schedule { .. });
    match (tick, schedule.kind == ScheduleKind::SaveTick) {
        (true, false) => Err(check::invalid(format!(
            "schedule '{name}' runs a callback and emits no schedule event"
        ))),
        (false, true) => Err(check::invalid(format!("schedule '{name}' has no callback"))),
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
            let (name, on) = (&trigger.name, &trigger.table);
            return Err(check::invalid(format!(
                "trigger '{name}' on table '{on}' runs function '{f}', which reads a row of table \
                 '{table}'"
            )));
        }
        let found = catalog
            .table(&trigger.table)
            .ok_or_else(|| Error::TableNotFound(trigger.table.clone()))?;
        for column in columns {
            if found.column(column).is_err() {
                let (name, on) = (&trigger.name, &trigger.table);
                return Err(check::invalid(format!(
                    "trigger '{name}' on table '{on}' cannot run function '{f}': column \
                     '{on}.{column}' does not exist"
                )));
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
        let name = &route.name;
        let read = reads(catalog, planned, function);
        match &event_type.source {
            source @ (EventSource::Row { table, .. } | EventSource::Purge { table }) => {
                let found = catalog
                    .table(table)
                    .ok_or_else(|| Error::TableNotFound(table.clone()))?;
                if let Some(where_in) = &route.where_in {
                    if matches!(source, EventSource::Purge { .. }) {
                        return Err(check::invalid(format!(
                            "route '{name}' cannot filter a purge event with WHERE"
                        )));
                    }
                    let column = &where_in.column;
                    let at = found.column(column)?;
                    if found.rules.event_excluded_columns.contains(&at) {
                        return Err(check::invalid(format!(
                            "route '{name}' cannot filter on column '{table}.{column}', which declares NOT IN EVENTS"
                        )));
                    }
                    if found.meta.columns[at].column_type != ColumnType::Text {
                        return Err(check::invalid(format!(
                            "route '{name}' requires a TEXT filter column, but '{table}.{column}' is not TEXT"
                        )));
                    }
                }
                let Some((function, reads_table, columns)) = read else {
                    continue;
                };
                if reads_table != table {
                    return Err(check::invalid(format!(
                        "route '{name}' supplies table '{table}' to function '{function}', which reads a \
                         row of table '{reads_table}'"
                    )));
                }
                let (operation, purge, delete) = match source {
                    EventSource::Row {
                        operation: RowOperation::Insert,
                        ..
                    } => ("INSERT", false, false),
                    EventSource::Row {
                        operation: RowOperation::Update,
                        ..
                    } => ("UPDATE", false, false),
                    EventSource::Row {
                        operation: RowOperation::Delete,
                        ..
                    } => ("DELETE", false, true),
                    EventSource::Purge { .. } => ("PURGE", true, false),
                    EventSource::Schedule { .. }
                    | EventSource::SinkSuspended { .. }
                    | EventSource::ScheduleSuspended { .. }
                    | EventSource::ScheduleMissed { .. } => continue,
                };
                for column in columns {
                    let omitted = |at: usize| {
                        crate::store::event_omits_column(
                            found.meta.columns[at].column_type,
                            found.rules.event_excluded_columns.contains(&at),
                            event_type.include_columns.contains(column),
                        )
                    };
                    let reason = match found.column(column) {
                        Err(_) => "does not exist",
                        Ok(at) if purge && !found.key.contains(&at) => "is outside the primary key",
                        Ok(at) if delete && omitted(at) => "is omitted and the row will be gone",
                        Ok(_) => continue,
                    };
                    return Err(check::invalid(format!(
                        "route '{name}' cannot run function '{function}' on {operation}: column \
                         '{table}.{column}' {reason}"
                    )));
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
                    return Err(check::invalid(format!(
                        "route '{name}' cannot filter {subject} by a row column"
                    )));
                }
                if let Some((f, read, _)) = read {
                    return Err(check::invalid(format!(
                        "route '{name}' supplies {subject} to function '{f}', which reads a row \
                         of table '{read}'"
                    )));
                }
            }
        }
    }
    Ok(())
}
