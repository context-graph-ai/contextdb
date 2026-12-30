//! Measures adding links between rows where loops are forbidden, so that each new link is checked.
//!
//! `graph <folder>`: 300,000 generated edges of `edges` (`DAG('CITES')`) over 100,000 nodes in
//! groups of 100, each from a node drawn at random to a later node of its group (fixed seed),
//! 500 to a commit; each INSERT timed. Following links is not measured yet.

#[path = "support/consumer.rs"]
pub mod consumer;
#[path = "../support/mod.rs"]
pub mod support;

use std::collections::BTreeSet;
use std::path::Path;

use consumer::{PER_COMMIT, declared_store, insert};
use contextdb::{DatabaseOpenOptions, Uuid, Value, params};
use support::{Fallible, line, milliseconds, percentile, timed};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

fn dag(folder: &Path) -> Fallible<()> {
    let db = declared_store(&folder.join("dag"), DatabaseOpenOptions::default())?;
    let tx = db.transaction()?;
    let context = Uuid::from_u128(1);
    insert(
        &tx,
        "contexts",
        &params! { "id" => context, "name" => "graph", "created_at" => Value::TxId(tx.id()) },
    )?;
    tx.commit()?;
    let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next = |below: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % below
    };
    let (mut spent, mut tx) = (Vec::with_capacity(300_000), db.transaction()?);
    // Edges in the order drawn, each once: a node cites a later node of its group of 100.
    let (mut edges, mut drawn) = (Vec::with_capacity(300_000), BTreeSet::new());
    while edges.len() < 300_000 {
        let source = next(100_000);
        let room = 99 - source % 100;
        let edge = (source, source + 1 + next(room.max(1)));
        if room > 0 && drawn.insert(edge) {
            edges.push(edge);
        }
    }
    for (n, (source, target)) in edges.iter().enumerate() {
        let mut row = params! {
            "id" => Uuid::from_u128(n as u128 + 1), "source_id" => Uuid::from_u128(u128::from(*source) + (1 << 64)),
            "target_id" => Uuid::from_u128(u128::from(*target) + (1 << 64)), "edge_type" => "CITES", "context_id" => context,
        };
        row.insert("valid_from".to_owned(), Value::TxId(tx.id()));
        let (done, time) = timed(|| insert(&tx, "edges", &row));
        done?;
        spent.push(time);
        if (n + 1) % PER_COMMIT == 0 {
            std::mem::replace(&mut tx, db.transaction()?).commit()?;
        }
    }
    tx.commit()?;
    line(
        "dag_insert_p95",
        milliseconds(percentile(&spent, 0.95)),
        "ms",
    );
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [folder] => dag(support::create(Path::new(folder))?),
        _ => support::usage("graph <folder>"),
    }
}
