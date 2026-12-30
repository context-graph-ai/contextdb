//! The memory and disk limits for the subject of `behaviour/vectors/index.rs`.

use crate::support;
use crate::support::vecsearch;
use crate::support::vectors_index::*;
use contextdb::{DatabaseOpenOptions, Error, Value};

/// A tie past the LIMIT costs an exact search nothing: with one row at the query and 999 tied
/// behind it, a later ORDER BY key reads each row and then only the one answered; and the
/// rows tied at the cutoff are read again streamed, not held, so its memory does not grow with
/// the number tied. AUTO reading a narrow filter's rows directly holds no ties either.
#[test]
fn an_exact_search_with_ties_at_its_cutoff_stays_within_its_bounds() {
    let (_, db) = vecsearch::docs("tied-exact-bounds", DIMENSION, "INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=1, "a", |_| question(0));
    support::load_docs(&db, 2..=1000, "a", |_| gathered(1));
    support::index_all(&db);
    let sql =
        |order| format!("SELECT id FROM docs ORDER BY v <=> $q{order} USE VECTOR EXACT LIMIT 1");
    let near = support::answer(&db, &sql(""), &question(0));
    let ordered = support::answer(&db, &sql(", id DESC"), &question(0));
    assert_eq!(ordered.rows(), [vec![Value::Int64(1)]]);
    assert_eq!(
        ordered.rows_examined(),
        1001,
        "each row, then the one answered: {near:?}"
    );
    let peak = |top| {
        let tied = support::answer(&db, &sql(", id DESC"), &gathered(1));
        assert_eq!(tied.rows().concat(), [Value::Int64(top)]);
        tied.peak_bytes().unwrap()
    };
    let at_999 = peak(1000);
    let narrowed = |most| {
        let order = "ORDER BY v <=> $q, id DESC USE VECTOR AUTO LIMIT 1";
        let sql = format!("SELECT id FROM docs WHERE id <= {most} {order}");
        let plan = db.explain(&sql).unwrap().to_string();
        assert!(plan.contains("filter_route: direct"), "{plan}");
        let tied = support::answer(&db, &sql, &gathered(1));
        assert_eq!(tied.rows().concat(), [Value::Int64(most)]);
        tied.peak_bytes().unwrap()
    };
    assert_eq!(
        narrowed(50),
        narrowed(30),
        "AUTO read directly: 49 tied rows against 29"
    );
    support::load_docs(&db, 1001..=3000, "a", |_| gathered(1));
    assert_eq!(peak(3000), at_999, "2,999 tied rows against 999");
}

/// A search that walks the index holding rows tied at its cutoff and then reads its filter's
/// rows directly gives back the room it held them in before it reads a row again: with every
/// row tied and a 1 MiB answer its filter reads, it peaks within a kibibyte of one that read
/// directly at once.
#[test]
fn a_walk_that_turns_direct_gives_back_the_room_its_ties_took() {
    let (_, db) = support::built("tied-walk-turns-direct", DIMENSION, GROUPED, 2000);
    let big = "b".repeat(1 << 20);
    support::run(&db, &format!("UPDATE docs SET ctx = '{big}' WHERE id = 1"));
    let peak = |most, route| {
        let order = "ORDER BY v <=> $q, ctx DESC, id DESC USE VECTOR AUTO LIMIT 1";
        let sql = format!("SELECT id FROM docs WHERE id <= {most} AND ctx >= 'a' {order}");
        let plan = db.explain(&sql).unwrap().to_string();
        assert!(plan.contains(route), "{plan}");
        let tied = support::answer(&db, &sql, &[0.0; DIMENSION]);
        assert_eq!(tied.rows().concat(), [Value::Int64(1)]);
        tied.peak_bytes().unwrap()
    };
    let (walked, direct) = (
        peak(800, "filter_route: walk"),
        peak(99, "filter_route: direct"),
    );
    assert!(walked <= direct + 1024, "{walked} bytes against {direct}");
}

#[test]
fn a_search_with_no_room_for_its_codes_is_refused_by_the_memory_limit() {
    const MIB: usize = 1 << 20;
    let (folder, db) = support::built("no-room-for-codes", DIMENSION, GROUPED, 2000);
    assert_eq!(lists(&support::the_partition(&db)), Value::Int64(45));
    let stored = support::stored(&db, support::DOCS);
    support::close(db);

    // The smallest limit a store opens under leaves a search nothing to keep
    // the binary codes of its groups in.
    let query = question(7);
    let sql = support::by_mode(None, "INDEXED", 10);
    // Pay for SQL/planning first; the code-range workspace still cannot fit.
    let codes = 32 * DIMENSION.div_ceil(64) + 8 * (262_080 / (8 + DIMENSION));
    let limit = support::opening::opening_charge(&folder, None)
        + support::statement_text_bytes(&sql)
        + codes / 2;
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit as u64);
    let db = support::open_with(&folder, options).expect("open under the smallest limit");
    let before = (support::used(&db), support::watermark(&db));
    match support::search(&db, &sql, &query) {
        Err(Error::MemoryLimitExceeded {
            limit_bytes,
            requested_bytes,
            ..
        }) => {
            assert_eq!(limit_bytes, limit as u64);
            assert_eq!(
                requested_bytes, codes as u64,
                "the binary-code range workspace"
            );
        }
        other => panic!("{sql}\nunder the smallest limit got {other:?}"),
    }
    assert_eq!(
        (support::used(&db), support::watermark(&db)),
        (
            before.0 + support::form_charge(&sql.replace("LIMIT 10", "LIMIT ?")),
            before.1
        ),
        "after the refused search: the record's line for its form, and no more"
    );

    support::close(db);
    let db = support::open_limited(&folder, 64 * MIB);
    let result = support::answer(&db, &sql, &query);
    support::assert_sound(&result, &stored, all, &query, 10, "under 64 MiB");
}
