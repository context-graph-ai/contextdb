//! The operations counted for the subject of `behaviour/graph.rs`.

use crate::support;
use crate::support::graph::*;

#[test]
fn a_pinned_single_hop_reads_the_nodes_degree_in_rows() {
    let db = store("graph-pinned-degree", &[EDGES]);
    let tx = db.transaction().expect("begin");
    for n in 0..200 {
        edge(&tx, n, 1_000 + n as u128, 2_000 + n as u128, 1);
    }
    // Node 1 has three edges out and two in.
    for (id, from, to) in [
        (500, 1, 2),
        (501, 1, 3),
        (502, 1, 4),
        (503, 5, 1),
        (504, 6, 1),
    ] {
        edge(&tx, id, from, to, 1);
    }
    tx.commit().expect("commit the edges");

    let out = support::run(&db, &from(1, "(a)-[:E]->(b)"));
    assert_eq!(out.rows(), reached(&[(2, 1), (3, 1), (4, 1)]));
    assert_eq!(out.rows_examined(), 3, "rows read for three edges out");
    let into = support::run(&db, &from(1, "(a)<-[:E]-(b)"));
    assert_eq!(into.rows(), reached(&[(5, 1), (6, 1)]));
    assert_eq!(into.rows_examined(), 2, "rows read for two edges in");
    // A cycle after a delete leaves the degree the live edges and the store sound.
    support::run(&db, "DELETE FROM edges WHERE id = 500");
    support::cycle(&db);
    let out = support::run(&db, &from(1, "(a)-[:E]->(b)"));
    assert_eq!(out.rows(), reached(&[(3, 1), (4, 1)]));
    db.verify().expect("no edge counted that is gone");
}
