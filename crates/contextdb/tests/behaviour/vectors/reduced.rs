//! A column declared `WITH (quantization = 'SQ8')` keeps each vector as one scale and one
//! whole number from -127 to 127 for each of its numbers. What a SELECT returns is that kept
//! vector, every search ranks by it, and such a column is grouped and searched as any other.

use crate::support;
use crate::support::vecsearch;
use crate::support::vectors_reduced::*;
use contextdb::Value;
use std::fs;

const DIMENSION: usize = 16;

/// The bytes of the data file of a closed store of 2,000 rows of 384 numbers each.
fn file_of(name: &str, clauses: &str) -> u64 {
    let (folder, db) = vecsearch::docs(name, 384, clauses);
    support::load_docs(&db, 1..=2000, "a", |n| written(n, 384));
    support::close(db);
    fs::metadata(folder.join("data"))
        .expect("the store's data file")
        .len()
}

#[test]
fn a_reduced_column_keeps_the_nearest_one_byte_vector() {
    let (_, db) = vecsearch::docs("reduced-keeps", DIMENSION, REDUCED);
    support::load_docs(&db, 1..=20, "a", |n| written(n, DIMENSION));
    let largest = |numbers: &[f32]| numbers.iter().fold(0.0_f32, |most, x| most.max(x.abs()));
    for id in 1..=20 {
        let (put, got) = (written(id, DIMENSION), kept(&db, id));
        assert_eq!(got.len(), DIMENSION);
        // Every number is the scale times a whole code within 127, and the largest is 127.
        let scale = largest(&got) / 127.0;
        for (at, number) in got.iter().enumerate() {
            let code = (number / scale).round();
            assert!(code.abs() <= 127.0, "row {id}, number {at}: code {code}");
            assert_eq!(
                (scale * code).to_bits(),
                number.to_bits(),
                "row {id}, number {at} is {number:e}: the scale {scale:e} times {code}"
            );
        }
        let off = (largest(&got) - largest(&put)).abs();
        assert!(
            off <= largest(&put) / 127.0,
            "row {id}: the largest number was {:e} and is kept as {:e}",
            largest(&put),
            largest(&got)
        );
        assert!(got != put, "row {id} came back as it was written");
    }
    support::close(db);

    let (reduced, full) = (
        file_of("reduced-size", REDUCED),
        file_of("reduced-size-f32", ""),
    );
    assert!(
        2 * reduced < full,
        "2,000 reduced rows take {reduced} bytes and the same rows at full precision {full}"
    );
}

#[test]
fn exact_on_a_reduced_column_ranks_by_the_kept_vectors() {
    let (_, db) = vecsearch::docs("reduced-exact", DIMENSION, REDUCED);
    support::load_docs(&db, 1..=500, "a", |n| written(n, DIMENSION));
    // The reference is worked out from the vectors a SELECT returns, which are the kept ones.
    let stored = support::stored(&db, support::DOCS);
    assert!(kept(&db, 1) != written(1, DIMENSION));
    let check = |state: &str| {
        for seed in [80_001, 80_002, 80_003] {
            let query = support::vector(seed, DIMENSION);
            let wanted = stored.nearest(|_| true, &query, 25);
            let sql = support::by_mode(None, "EXACT", 25);
            support::assert_nearest(&db, &sql, &query, &wanted, state);
        }
    };
    check("pending");
    assert_eq!(support::seal_all(&db), 500);
    check("sealed");
}

#[test]
fn a_reduced_column_is_grouped_and_searched_as_any_other() {
    let clauses = format!("{REDUCED} SEARCH_MODE INDEXED");
    let (_, db) = support::built("reduced-grouped", DIMENSION, &clauses, 0);
    support::load_docs(&db, 1..=2000, "a", |n| support::gathered(n, DIMENSION));
    support::index_all(&db);
    let index = support::shown(&db, "SHOW VECTOR_INDEXES").remove(0);
    assert_eq!(support::word(&index, "quantization"), "SQ8");
    assert_eq!(
        support::whole(&index, "effective_indexing_threshold"),
        100_000
    );
    assert_eq!(
        support::field(&support::the_partition(&db), "lists"),
        &Value::Int64(45)
    );
    let stored = support::stored(&db, support::DOCS);
    for j in 0..5 {
        let query = support::gathered(81_000 + j, DIMENSION);
        let result = support::answer(&db, &support::by_mode(None, "", 10), &query);
        let state = format!("question {j} on the column's own mode");
        support::assert_sound(&result, &stored, |_| true, &query, 10, &state);
    }
}
