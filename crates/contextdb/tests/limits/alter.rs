//! The memory and disk limits for the subject of `behaviour/alter.rs`.

use crate::support;
use crate::support::alter::*;
use contextdb::{Error, params};
use support::{data_file, printed};

#[test]
fn a_vector_column_far_larger_than_the_memory_limit_is_dropped_under_it() {
    const DIMENSION: usize = 64;
    const VECTORS: i64 = 10_000;
    const HELD: u64 = VECTORS as u64 * DIMENSION as u64 * 4;
    const KIB: usize = 1 << 10;
    // 10,000 vectors of 64 numbers, 2,560,000 bytes of them, in four partitions, all sealed, are
    // dropped under a memory limit. Their room is free for reuse, so as many bytes of large text
    // written afterwards (3,200,000, more than were dropped) do not grow the data file.
    let folder = support::folder("drop-vector-column");
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "PARTITION_KEY (ctx)");
    for first in (1..=VECTORS).step_by(1000) {
        let tx = db.transaction().expect("begin");
        support::insert_docs(&tx, first..first + 1000, DIMENSION, |n| {
            format!("p{}", n % 4)
        });
        tx.commit().expect("commit a thousand vectors");
    }
    assert_eq!(support::seal_all(&db), VECTORS as u64);
    support::close(db);
    let held = data_file(&folder);
    // What a store needs to open at all, and 192 KiB above it: less than
    // a tenth of the vectors, which is 256,000 bytes.
    let room = 192 * KIB + support::limit_commit_bytes();
    assert!(
        room < VECTORS as usize * DIMENSION * 4,
        "no room to hold all vectors"
    );
    let db = support::open_limited(
        &folder,
        support::opening::opening_charge(&folder, None) + room,
    );
    let sql = "ALTER TABLE docs DROP COLUMN v";
    if let Err(error) = db.execute(sql, &params! {}) {
        panic!("{sql}\nof {VECTORS} vectors was refused under the limit: {error:?}");
    }
    // The column is gone, its rows are not, and a search on it is refused by name.
    assert!(!says(&printed(&db, "docs"), "v VECTOR"));
    let sql = support::nearest_sql("docs", "v", None, 10);
    match support::search(&db, &sql, &support::vector(1, DIMENSION)) {
        Err(Error::ColumnNotFound { table, column }) => {
            assert_eq!((table.as_str(), column.as_str()), ("docs", "v"));
        }
        other => panic!("a search on the dropped column answered {other:?}"),
    }
    support::close(db);
    let after_drop = data_file(&folder);
    let db = support::open(&folder);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM docs"), VECTORS);
    support::run(&db, "CREATE TABLE n0 (id INTEGER PRIMARY KEY, body TEXT)");
    fill(&db, "n0", "body", true, 0);
    support::close(db);
    let refilled = data_file(&folder);
    assert!(
        refilled <= after_drop,
        "after DROP COLUMN of {HELD} bytes of vectors the data file is {after_drop} bytes long \
         (it was {held} before), and writing {} bytes again made it {refilled}: the column's \
         room is not reused",
        PUT_IN
    );
}
