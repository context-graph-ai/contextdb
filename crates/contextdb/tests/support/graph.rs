//! Shared by `behaviour/graph.rs` and `operation_counts/graph.rs` and `limits/graph.rs`.

use crate::support;
use contextdb::{Database, Uuid, Value, params};
use support::{Run, context};

/// An edge table whose rows are each under a Context.
pub const EDGES: &str = "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
                     target_id UUID NOT NULL, edge_type TEXT NOT NULL, context_id UUID CONTEXT_ID)";

pub fn node(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// A fresh store with these tables.
pub fn store(name: &str, tables: &[&str]) -> Database {
    let db = support::open(&support::folder(name));
    for table in tables {
        support::run(&db, table);
    }
    db
}

/// Writes edge `id`, of type `E`, from one node to another, under Context `of`.
pub fn edge(on: &impl Run, id: i64, from: u128, to: u128, of: u128) {
    typed_edge(on, id, from, to, "E", of);
}

pub fn typed_edge(on: &impl Run, id: i64, from: u128, to: u128, edge_type: &str, of: u128) {
    let values = params! {
        "id" => id, "from" => node(from), "to" => node(to), "type" => edge_type,
        "context" => context(of),
    };
    let sql = "INSERT INTO edges (id, source_id, target_id, edge_type, context_id) \
               VALUES ($id, $from, $to, $type, $context)";
    if let Err(error) = on.run(sql, &values) {
        panic!("edge {id} from {from} to {to} was refused: {error:?}");
    }
}

/// A pattern over `edges` that names its far node `b`, with the id and the depth of each node
/// reached, nearest first.
pub fn pattern(pattern: &str, filter: &str) -> String {
    format!(
        "SELECT b_id, depth FROM GRAPH_TABLE(edges MATCH {pattern} {filter} \
         COLUMNS (b.id AS b_id, depth AS depth)) ORDER BY depth, b_id"
    )
}

/// The same pattern, started at one node.
pub fn from(start: u128, pattern_text: &str) -> String {
    pattern(pattern_text, &format!("WHERE a.id = '{}'", node(start)))
}

/// The rows a pattern must return: each node's number and its depth.
pub fn reached(wanted: &[(u128, i64)]) -> Vec<Vec<Value>> {
    wanted
        .iter()
        .map(|(n, depth)| vec![Value::Uuid(node(*n)), Value::Int64(*depth)])
        .collect()
}
