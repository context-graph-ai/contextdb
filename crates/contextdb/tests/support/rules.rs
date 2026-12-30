//! Shared by `behaviour/rules.rs` and `limits/rules.rs`.

use crate::support;
use contextdb::{Database, Uuid, params};
use support::Run;

pub const EDGES: &str = "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
                     target_id UUID NOT NULL, edge_type TEXT NOT NULL) DAG('DEPENDS_ON')";

/// Inserts the edge `id`, from node `source` to node `target`.
pub const INSERT_EDGE: &str =
    "INSERT INTO edges (id, source_id, target_id, edge_type) VALUES ($id, $source, $target, $type)";

pub fn insert_edge(
    on: &impl Run,
    id: i64,
    source: u128,
    target: u128,
    edge_type: &str,
) -> contextdb::Result<contextdb::QueryResult> {
    on.run(
        INSERT_EDGE,
        &params! {
            "id" => id, "source" => Uuid::from_u128(source), "target" => Uuid::from_u128(target),
            "type" => edge_type,
        },
    )
}

pub fn insert_fan(db: &Database, hub: u128, first_leaf: u128, first_id: i64, count: usize) {
    let numbers: Vec<usize> = (0..count).collect();
    for batch in numbers.chunks(1000) {
        let rows: Vec<String> = batch
            .iter()
            .map(|n| {
                format!(
                    "({}, '{}', '{}', 'DEPENDS_ON')",
                    first_id + *n as i64,
                    Uuid::from_u128(hub),
                    Uuid::from_u128(first_leaf + *n as u128)
                )
            })
            .collect();
        support::run(
            db,
            &format!(
                "INSERT INTO edges (id, source_id, target_id, edge_type) VALUES {}",
                rows.join(", ")
            ),
        );
    }
}
