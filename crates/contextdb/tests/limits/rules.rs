//! The memory and disk limits for the subject of `behaviour/rules.rs`.

use crate::support;
use crate::support::rules::*;
use contextdb::Error;

#[test]
fn a_cycle_check_too_large_for_the_memory_limit_is_refused_by_the_limit_and_writes_nothing() {
    // Node 2 reaches 4,000 nodes. An edge into node 2 is checked by going over all of them,
    // and what that holds, 128 bytes a node, is near eight times the room the limit leaves.
    const FAN: usize = 4_000;
    const ROOM: usize = 64 * 1024;
    let db = support::open(&support::folder("cycle-check-memory-limit"));
    support::run(&db, EDGES);
    insert_fan(&db, 2, 1000, 1000, FAN);
    let count = || support::int(&db, "SELECT COUNT(*) FROM edges");
    assert_eq!(count(), FAN as i64);

    db.set_memory_limit(
        (support::used(&db)
            + support::limit_work_bytes()
            + ROOM
            + support::statement_text_bytes(INSERT_EDGE)
            + 4 * (32 + 2 * "DEPENDS_ON".len())) as u64,
    )
    .expect("set the limit");
    // The limit has room for an edge whose check goes nowhere.
    insert_edge(&db, 1, 500, 501, "DEPENDS_ON").expect("an edge between two new nodes");
    match insert_edge(&db, 2, 1, 2, "DEPENDS_ON") {
        Err(Error::MemoryLimitExceeded { .. }) => {}
        other => panic!(
            "an edge whose check goes over {FAN} nodes with {ROOM} bytes of room gave {other:?}"
        ),
    }
    assert_eq!(count(), FAN as i64 + 1);
    assert!(support::rows(&db, "SELECT id FROM edges WHERE id = 2").is_empty());

    // It was the limit that refused it: the edge closes no cycle, and is written without one.
    db.set_memory_limit(256 << 20).expect("lift the limit");
    insert_edge(&db, 2, 1, 2, "DEPENDS_ON").expect("the same edge with no limit");
    assert_eq!(count(), FAN as i64 + 2);
}
