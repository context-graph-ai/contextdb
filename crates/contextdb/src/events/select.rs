//! Finds the triggers and the routes that listen to a kind of change on a table.
//! A commit asks this of each table it changed, before it looks at any row. When nothing listens,
//! no row is read and no memory is taken.

use crate::schema::Catalog;
use crate::sql::ast::{DeclaredRoute, NamedDeclaration};
use crate::store::TableId;
use crate::types::{EventSource, EventTypeDecl, Kind, RowOperation, TriggerDecl};

/// A route, with the event type it leads from.
pub(crate) struct ListeningRoute<'c> {
    pub(crate) event_type: &'c EventTypeDecl,
    pub(crate) route: &'c DeclaredRoute,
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

/// The routes on `table` for changes of kind `operation`, by event type and then by name. A
/// route's WHERE is not asked here, because it needs the row. A purge has no row operation.
pub(crate) fn row_routes(
    catalog: &Catalog,
    table: TableId,
    operation: Option<RowOperation>,
) -> impl Iterator<Item = ListeningRoute<'_>> {
    let types = catalog
        .on(table, Kind::EventType)
        .filter_map(move |(declared, _)| {
            let NamedDeclaration::EventType(event_type) = declared else {
                return None;
            };
            match (&event_type.source, operation) {
                (
                    EventSource::Row {
                        operation: listened,
                        ..
                    },
                    Some(operation),
                ) if *listened == operation => Some(event_type),
                (EventSource::Purge { .. }, None) => Some(event_type),
                _ => None,
            }
        });
    types.flat_map(move |event_type| routes_from(catalog.on(table, Kind::Route), event_type))
}

/// Routes from a job event, by event type and then by name.
pub(crate) fn job_routes<'c>(
    catalog: &'c Catalog,
    kind: crate::types::event::EventType,
    name: &'c str,
) -> impl Iterator<Item = ListeningRoute<'c>> {
    let types = catalog
        .named_values()
        .filter_map(move |(declared, _)| match declared {
            NamedDeclaration::EventType(event_type)
                if event_type.source.job() == Some((kind, name)) =>
            {
                Some(event_type)
            }
            _ => None,
        });
    types.flat_map(move |event_type| routes_from(catalog.named_values(), event_type))
}

/// The routes among `declared` that lead from `event_type`, in the order `declared` gives them.
fn routes_from<'c>(
    declared: impl Iterator<Item = &'c (NamedDeclaration, u64)>,
    event_type: &'c EventTypeDecl,
) -> impl Iterator<Item = ListeningRoute<'c>> {
    declared.filter_map(move |(declared, _)| match declared {
        NamedDeclaration::Route(route) if route.event_type == event_type.name => {
            Some(ListeningRoute { event_type, route })
        }
        _ => None,
    })
}
