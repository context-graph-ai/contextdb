//! The memory and disk limits for the subject of `behaviour/visibility/rows.rs`.

use crate::support;
use contextdb::{Uuid, params};
use support::named;
use support::{GRANTS, agent};

// Its size is fixed by the room: 24,000 ids are 23 times the 1,024 a statement remembers, and
// their 384,000 bytes are three times the 128 KiB the limit leaves.
#[test]
fn twenty_four_thousand_access_ids_are_read_under_a_limit_with_no_room_to_remember_them() {
    const ROWS: i64 = 24_000;
    const BATCH: i64 = 500;
    const KIB: usize = 1 << 10;
    let paper_acl = |n: i64| Uuid::from_u128(0x0A00_0000_0000 + n as u128);

    // Paper n of 24,000 is under an access id of its own, and the agent holds the id of
    // every even paper. Loaded under no limit, 500 rows a statement.
    let folder = support::folder("visibility-many-access-ids");
    let db = support::open(&folder);
    support::run(&db, GRANTS);
    // Whichever way a grant is looked up, an index that leads with the id serves it.
    support::run(&db, "CREATE INDEX acl_grants_acl ON acl_grants (acl_id)");
    support::run(
        &db,
        "CREATE TABLE papers (id INTEGER PRIMARY KEY, acl_id UUID ACL REFERENCES \
         acl_grants(acl_id), n INTEGER NOT NULL)",
    );
    for first in (1..=ROWS).step_by((BATCH * 8) as usize) {
        let tx = db.transaction().expect("begin");
        for start in (first..first + BATCH * 8).step_by(BATCH as usize) {
            let batch = start..start + BATCH;
            let papers: Vec<String> = batch
                .clone()
                .map(|n| format!("({n}, '{}', {n})", paper_acl(n)))
                .collect();
            let grants: Vec<String> = batch
                .filter(|n| n % 2 == 0)
                .map(|n| {
                    let id = Uuid::from_u128(0x0B00_0000_0000 + n as u128);
                    format!("('{id}', 'agent', 'reader', '{}')", paper_acl(n))
                })
                .collect();
            for sql in [
                format!(
                    "INSERT INTO papers (id, acl_id, n) VALUES {}",
                    papers.join(", ")
                ),
                format!(
                    "INSERT INTO acl_grants (id, issuer, subject, acl_id) VALUES {}",
                    grants.join(", ")
                ),
            ] {
                if let Err(error) = tx.execute(&sql, &params! {}) {
                    panic!("loading the rows from {start} was refused: {error:?}");
                }
            }
        }
        tx.commit().expect("commit a part of the load");
    }
    support::close(db);

    // What a store needs to open at all, and 128 KiB above it that hold the filter's
    // 64 KiB and a row eight times over, and do not hold an entry for each id: 24,000 ids of
    // 16 bytes alone are 384,000 bytes, and the 12,000 that are granted are 192,000.
    let limit = support::opening::open_floor() + 128 * KIB;
    let db = support::open_limited(&folder, limit);
    let reader = named(&db, agent("reader"));
    let in_use = support::used(&db);
    let granted = ROWS / 2;
    assert_eq!(
        support::int(&reader, "SELECT COUNT(*) FROM papers"),
        granted
    );
    // The even numbers up to 24,000: which rows were counted, not only how many.
    assert_eq!(
        support::int(&reader, "SELECT SUM(n) FROM papers"),
        granted * (granted + 1)
    );
    assert_eq!(
        support::used(&db),
        in_use
            + support::form_charge("SELECT COUNT(*) FROM papers")
            + support::form_charge("SELECT SUM(n) FROM papers"),
        "memory in use after the statements: the record's line for each of the two forms"
    );
    // A principal that holds none of the ids reads the table whole as well, and sees no row.
    let stranger = named(&db, agent("stranger"));
    assert_eq!(support::int(&stranger, "SELECT COUNT(*) FROM papers"), 0);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM papers"), ROWS);
}
