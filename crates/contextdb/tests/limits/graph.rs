//! The memory and disk limits for the subject of `behaviour/graph.rs`.

use crate::support;
use crate::support::graph::*;
use contextdb::{Error, params};

#[test]
fn a_walk_whose_visited_set_is_over_the_memory_limit_is_answered_from_disk() {
    // Node 1 has 24,000 edges out, and one of the nodes they reach has an edge to node 2. Node 3
    // has three edges out, and one of the nodes they reach has an edge to node 4. A walk of
    // exactly two steps returns one row from either start, and remembers every node it met.
    const WIDE: u128 = 24_000;
    let db = store("graph-walk-memory", &[EDGES]);
    let tx = db.transaction().expect("begin");
    for n in 0..WIDE {
        edge(&tx, n as i64, 1, 100_000 + n, 1);
    }
    edge(&tx, 200_000, 100_000, 2, 1);
    for n in 0..3 {
        edge(&tx, 300_000 + n as i64, 3, 400_000 + n, 1);
    }
    edge(&tx, 500_000, 400_000, 4, 1);
    tx.commit().expect("commit the edges");

    // 64 KiB of room: the 24,001 nodes of the wide walk take more than a mebibyte to remember,
    // and there is no room to open a store on disk.
    let (wide, every) = (
        from(1, "(a)-[:E]->{2,2}(b)"),
        pattern("(a)-[:E]->{2,2}(b)", ""),
    );
    let room = support::used(&db) + support::statement_text_bytes(&wide);
    support::close(db);
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("graph-walk-memory");
    let db = support::open_limited(&folder, room + (64 << 10));
    match db.execute(&wide, &params! {}) {
        Err(Error::MemoryLimitExceeded { .. }) => {}
        other => panic!("a walk over 24,001 nodes in 64 KiB got {other:?}"),
    }
    assert_eq!(
        support::rows(&db, &from(3, "(a)-[:E]->{2,2}(b)")),
        reached(&[(4, 2)]),
        "a walk over five nodes under the same limit"
    );
    let db = support::reopen(db, &folder); // the open's own limit is gone
    let (near, all) = (support::rows(&db, &wide), support::rows(&db, &every));
    assert_eq!(near, reached(&[(2, 2)]));
    // Three MiB of room: the nodes met go to a store in `spill/`, which a disk limit at the
    // data file's size refuses, and the walks answer as they do with room to spare.
    support::close(db);
    let db = support::open_limited(&folder, room + (3 << 20));
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    match db.execute(&wide, &params! {}) {
        Err(Error::DiskLimitExceeded {
            operation: "graph", ..
        }) => {}
        other => panic!("a walk over 24,001 nodes with no room on disk got {other:?}"),
    }
    db.set_disk_limit(u64::MAX).unwrap();
    assert_eq!(support::rows(&db, &wide), near);
    assert_eq!(support::rows(&db, &every), all);
}
