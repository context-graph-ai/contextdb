//! The operations counted for the subject of `behaviour/vectors/search.rs`.

use crate::support;
use crate::support::vecsearch;
use crate::support::vectors::*;
use contextdb::Value;

#[test]
fn vector_search_filters_before_scoring() {
    const DIMENSION: usize = 16;
    const ROWS: i64 = 5000;
    let (_, db) = vecsearch::docs("filters-before-scoring", DIMENSION, "");
    for first in (1..=ROWS).step_by(1000) {
        insert_committed(&db, first..first + 1000, DIMENSION, |_| "a".to_owned());
    }
    let stored = support::stored(&db, support::DOCS);
    let tag = |row: &[Value]| match row[2] {
        Value::Int64(tag) => tag,
        ref other => panic!("the tag {other:?}"),
    };
    // A filter that passes every row, half of them, one in fifty, and none. Row `n` has the
    // tag `n % 50`.
    type Passes = fn(i64) -> bool;
    let filters: [(Option<&str>, Passes, usize); 5] = [
        (None, |_| true, 5000),
        (Some("tag >= 0"), |_| true, 5000),
        (Some("tag < 25"), |tag| tag < 25, 2500),
        (Some("tag = 7"), |tag| tag == 7, 100),
        (Some("tag = 50"), |_| false, 0),
    ];
    let queries = [
        support::vector(40_001, DIMENSION),
        support::vector(40_002, DIMENSION),
        support::vector(17, DIMENSION),
    ];
    // Every search equals the reference; returns the rows each one read.
    let check = |state: &str| -> Vec<u64> {
        let mut examined = Vec::new();
        for (filter, passes, passing) in filters {
            for query in &queries {
                let all = stored.nearest(|row| passes(tag(row)), query, usize::MAX);
                assert_eq!(all.len(), passing, "rows that pass {filter:?}");
                let wanted = &all[..all.len().min(10)];
                let sql = support::nearest_sql("docs", "v", filter, 10);
                let what = format!("{state}, filter {filter:?}");
                let result = support::assert_nearest(&db, &sql, query, wanted, &what);
                examined.push(result.rows_examined());
            }
        }
        examined
    };

    check("unsealed");
    assert_eq!(support::seal_all(&db), ROWS as u64);
    let examined = check("everything sealed");
    // With every row passing, the one-byte copies rule nearly every row out before it is read:
    // a search reads under a tenth of the table. The first six searches are the two filters
    // that pass every row, three vectors each.
    for read in &examined[..6] {
        assert!(
            *read < ROWS as u64 / 10,
            "a search of {ROWS} sealed rows, all passing, read {read} rows"
        );
    }
}
