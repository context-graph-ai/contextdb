//! The bindings between declarations: what a trigger, sink, event type and route need to exist,
//! what a DROP may not take from under them, and whether the row a route supplies is the row its
//! sink's function reads.

use super::{Catalog, Function, RowRead, check};
use crate::memory::Quota;
use crate::sql::Plan;
use crate::sql::ast::NamedDeclaration;
use crate::types::{Error, EventSource, EventTypeDecl, Kind, Result, ScheduleKind};

/// Refuses a declaration whose table, function, schedule, event type or sink is missing, or
/// whose schedule runs `TX`, and a DROP that would leave a user without its target: a function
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
        (Kind::Schedule, EventType(d)) if d.source.schedule() == Some(name) => Some(format!(
            "schedule '{name}' is used by event type '{}'; drop or replace the event type first",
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
    for (declared, _) in catalog.named_values() {
        check_targets(declared, catalog)?;
        check_pairing(declared, catalog, None)?;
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
        EventType(EventTypeDecl {
            source: EventSource::Row { table, .. },
            ..
        }) => {
            catalog
                .table(table)
                .ok_or_else(|| Error::TableNotFound(table.clone()))?;
        }
        EventType(EventTypeDecl {
            source: EventSource::Schedule { schedule },
            ..
        }) => match named(Kind::Schedule, schedule) {
            None => return Err(missing("schedule", schedule)),
            Some(Schedule(d)) if d.kind != ScheduleKind::SaveTick => {
                return Err(runs_tx(schedule));
            }
            Some(_) => {}
        },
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

/// The refusal of an event type on a schedule that runs host code.
fn runs_tx(schedule: &str) -> Error {
    check::invalid(format!(
        "schedule '{schedule}' runs TX and emits no schedule event"
    ))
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
/// through a replaced sink or function. A schedule supplies no row.
/// A declaration removed again in the same transaction needs no check. A name a DROP removed
/// and nothing declared again is used by no declaration left.
pub(crate) fn check_declared(declared: &Plan, catalog: &Catalog) -> Result<()> {
    match declared {
        Plan::DeclareNamed(decl, _) => {
            let (kind, name) = decl.identity();
            match catalog.named_entry(&(kind, name.to_owned())) {
                Some((current, _)) => check_pairing(current, catalog, None),
                None => Ok(()),
            }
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
    // The function named and the table whose row it reads, when it reads one.
    fn reads<'a>(
        catalog: &'a Catalog,
        planned: Option<(&'a str, &'a RowRead)>,
        function: Option<&'a str>,
    ) -> Option<(&'a str, &'a str)> {
        let function = function?;
        let read = match planned {
            Some((name, read)) if name == function => Some(read),
            _ => catalog.function(function).map(|f| &f.reads),
        };
        match read {
            Some(RowRead::Columns { table, .. }) => Some((function, table.as_str())),
            _ => None,
        }
    }
    // Only a trigger or a function changes what a trigger runs.
    let touches_triggers = matches!(decl, Trigger(_) | Function(_));
    let triggers = catalog
        .named_values()
        .take(if touches_triggers { usize::MAX } else { 0 });
    let own = matches!(decl, Trigger(_)).then_some(decl);
    let others = triggers
        .map(|(d, _)| d)
        .filter(|d: &&NamedDeclaration| own.is_none_or(|own| own.identity() != d.identity()));
    for trigger in others.chain(own) {
        let Trigger(trigger) = trigger else { continue };
        let affected = match decl {
            Function(f) => trigger.trigger_type.function() == Some(&f.name),
            _ => true,
        };
        let Some((f, table)) =
            reads(catalog, planned, trigger.trigger_type.function()).filter(|_| affected)
        else {
            continue;
        };
        if *table != trigger.table {
            let (name, on) = (&trigger.name, &trigger.table);
            return Err(check::invalid(format!(
                "trigger '{name}' on table '{on}' runs function '{f}', which reads a row of table \
                 '{table}'"
            )));
        }
    }
    // A trigger touches no route.
    if matches!(decl, Trigger(_)) {
        return Ok(());
    }
    if let Schedule(d) = decl
        && d.kind != ScheduleKind::SaveTick
        && catalog.named_values().any(|(declared, _)| {
            matches!(declared, EventType(e) if e.source.schedule() == Some(&d.name))
        })
    {
        return Err(runs_tx(&d.name));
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
        let Some(EventType(event_type)) = named(Kind::EventType, &route.event_type) else {
            continue;
        };
        let affected = match decl {
            Route(d) => d.name == route.name,
            EventType(d) => d.name == route.event_type,
            Sink(d) => d.name == route.sink,
            Function(d) => sink_function(&route.sink) == Some(&d.name),
            Schedule(d) => event_type.source.schedule() == Some(&d.name),
            Trigger(_) => false,
        };
        if !affected {
            continue;
        }
        let name = &route.name;
        let read = reads(catalog, planned, sink_function(&route.sink));
        match &event_type.source {
            EventSource::Row { table, .. } => {
                if let Some(where_in) = &route.where_in {
                    let found = catalog.table(table);
                    found
                        .ok_or_else(|| Error::TableNotFound(table.clone()))?
                        .column(&where_in.column)?;
                }
                if let Some((f, read)) = read.filter(|(_, read)| *read != table) {
                    return Err(check::invalid(format!(
                        "route '{name}' supplies table '{table}' to function '{f}', which reads a \
                         row of table '{read}'"
                    )));
                }
            }
            EventSource::Schedule { .. } => {
                if route.where_in.is_some() {
                    return Err(check::invalid(format!(
                        "route '{name}' cannot filter a schedule by a row column"
                    )));
                }
                if let Some((f, read)) = read {
                    return Err(check::invalid(format!(
                        "route '{name}' supplies a schedule to function '{f}', which reads a row \
                         of table '{read}'"
                    )));
                }
            }
        }
    }
    Ok(())
}
