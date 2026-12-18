//! Finds the triggers and the routes that listen to a kind of change on a table.
//! A commit asks this of each table it changed, before it looks at any row. When nothing listens,
//! no row is read and no memory is taken.

use crate::schema::Catalog;
use crate::sql::ast::NamedDeclaration;
use crate::store::TableId;
use crate::types::{EventTypeDecl, EventTypeTrigger, Kind, RouteDecl, TriggerDecl};

/// A route, with the event type it leads from.
pub(crate) struct ListeningRoute<'c> {
    pub(crate) event_type: &'c EventTypeDecl,
    pub(crate) route: &'c RouteDecl,
}

/// The triggers on `table` for changes of kind `op`, by name.
pub(crate) fn triggers_on(
    catalog: &Catalog,
    table: TableId,
    op: EventTypeTrigger,
) -> impl Iterator<Item = &TriggerDecl> {
    catalog
        .on(table, Kind::Trigger)
        .filter_map(move |(declared, _)| match declared {
            NamedDeclaration::Trigger(trigger) if EventTypeTrigger::from(trigger.event) == op => {
                Some(trigger)
            }
            _ => None,
        })
}

/// The routes on `table` for changes of kind `op`, by event type and then by name. A route's
/// WHERE is not asked here, because it needs the row.
pub(crate) fn routes_on(
    catalog: &Catalog,
    table: TableId,
    op: EventTypeTrigger,
) -> impl Iterator<Item = ListeningRoute<'_>> {
    let types =
        catalog
            .on(table, Kind::EventType)
            .filter_map(move |(declared, _)| match declared {
                NamedDeclaration::EventType(event_type) if event_type.event == op => {
                    Some(event_type)
                }
                _ => None,
            });
    types.flat_map(move |event_type| {
        let routes = catalog.on(table, Kind::Route);
        routes.filter_map(move |(declared, _)| match declared {
            NamedDeclaration::Route(route) if route.event_type == event_type.name => {
                Some(ListeningRoute { event_type, route })
            }
            _ => None,
        })
    })
}
