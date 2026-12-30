//! The memory and disk limits for the subject of `behaviour/vectors/reduced.rs`.

use crate::support;
use crate::support::vecsearch;
use crate::support::vectors_reduced::*;
use contextdb::{Error, Value};

#[test]
fn a_reduced_value_that_would_expand_past_the_limit_is_refused_by_name() {
    // The codes fit in 256 KiB but the codes and their expanded values do not.
    let spare = 256 << 10;
    for (numbers, pending) in [(62_500, 1), (65_536, 0)] {
        let (folder, db) = vecsearch::docs(
            &format!("reduced-over-limit-{numbers}"),
            numbers,
            &format!("{REDUCED} PARTITION_KEY (ctx)"),
        );
        if pending == 0 {
            support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        }
        support::load_docs(&db, 1..=1, "a", |n| written(n, numbers));
        let query = "SELECT id FROM docs WHERE ctx = 'b' ORDER BY v <=> $v LIMIT 1";
        let q = contextdb::params! { "v" => kept(&db, 1) };
        for step in ["insert", "update"] {
            if step == "update" {
                support::run(&db, "UPDATE docs SET ctx = 'b' WHERE id = 1");
            }
            let part = support::the_partition(&db);
            assert_eq!(
                support::whole(&part, "unindexed_vectors"),
                pending,
                "{step}"
            );
        }
        let nearest = db.execute(query, &q).unwrap();
        assert_eq!(nearest.rows(), &[[Value::Int64(1)]]);
        assert_eq!(kept(&db, 1).len(), numbers);
        support::close(db);
        let db = support::open_limited(&folder, support::opening::open_floor() + spare);
        match support::refusal(&db, "SELECT v FROM docs WHERE id = 1") {
            Error::MemoryLimitExceeded {
                requested_bytes, ..
            } if requested_bytes == 4 * numbers as u64 => {}
            other => panic!("a value that expands past the limit was refused as {other:?}"),
        }
        support::close(db);
        let room = support::opening::reader_charge(&folder, None) + spare;
        let reader = support::open_reader(&folder, Some(room));
        assert_eq!(support::ids(&reader, "SELECT id FROM docs"), [1]);
        let error = support::refusal(&reader, "SELECT v FROM docs");
        assert!(matches!(error, Error::MemoryLimitExceeded { .. }));
    }
}
