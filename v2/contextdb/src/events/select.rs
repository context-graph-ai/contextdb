//! Finds the triggers and the routes that listen to a kind of change on a table.
//! A commit asks this of each table it changed, before it looks at any row. When nothing listens,
//! no row is read and no memory is taken.

use crate::schema::Catalog;
use crate::sql::ast::NamedDeclaration;
use crate::store::TableId;
use crate::types::{EventSource, EventTypeDecl, Kind, RouteDecl, RowOperation, TriggerDecl};

/// A route, with the event type it leads from.
pub(crate) struct ListeningRoute<'c> {
    pub(crate) event_type: &'c EventTypeDecl,
    pub(crate) route: &'c RouteDecl,
}

/// Triggers listening to this statement operation on this table, in name order.
pub(crate) fn triggers_on(
    catalog: &Catalog,
    table: TableId,
    operation: RowOperation,
) -> impl Iterator<Item = &TriggerDecl> {
    catalog
        .on(table, Kind::Trigger)
        .filter_map(move |(declared, _)| match declared {
            NamedDeclaration::Trigger(trigger) if trigger.operation == operation => Some(trigger),
            _ => None,
        })
}

/// What the commit is selecting routes for.
#[derive(Clone, Copy)]
pub(crate) enum RouteChange<'a> {
    /// A net row change on a table.
    Row {
        /// The table containing the changed row.
        table: TableId,
        /// The net operation selected for the row.
        operation: RowOperation,
    },
    /// The name of the schedule whose tick will be saved.
    Schedule(&'a str),
}

/// Yields matching declarations in event-type then route-name order.
/// The caller tests row predicates against the image being saved.
pub(crate) fn routes_on<'c>(
    catalog: &'c Catalog,
    change: RouteChange<'c>,
) -> impl Iterator<Item = ListeningRoute<'c>> {
    let (row, schedule) = match change {
        RouteChange::Row { table, operation } => (Some((table, operation)), None),
        RouteChange::Schedule(name) => (None, Some(name)),
    };
    // A row's event types and routes are found by its table; a schedule's among all named.
    let on = move |kind| {
        row.into_iter()
            .flat_map(move |(table, _)| catalog.on(table, kind))
    };
    let named = move || schedule.into_iter().flat_map(|_| catalog.named_values());
    let types =
        on(Kind::EventType)
            .chain(named())
            .filter_map(move |(declared, _)| match declared {
                NamedDeclaration::EventType(event_type) => {
                    let selects = match (&event_type.source, row, schedule) {
                        (EventSource::Row { operation, .. }, Some((_, wanted)), _) => {
                            *operation == wanted
                        }
                        (EventSource::Schedule { schedule }, _, Some(wanted)) => schedule == wanted,
                        _ => false,
                    };
                    selects.then_some(event_type)
                }
                _ => None,
            });
    types.flat_map(move |event_type| {
        let routes = on(Kind::Route).chain(named());
        routes.filter_map(move |(declared, _)| match declared {
            NamedDeclaration::Route(route) if route.event_type == event_type.name => {
                Some(ListeningRoute { event_type, route })
            }
            _ => None,
        })
    })
}
