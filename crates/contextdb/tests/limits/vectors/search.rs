//! The memory and disk limits for the subject of `behaviour/vectors/search.rs`.

use crate::support;
use contextdb::{Value, params};

/// A result is charged for the rows it holds, and not for the stored keys that only told equal
/// rows apart while they were sorted.
#[test]
fn a_result_is_not_charged_for_the_keys_its_rows_were_sorted_by() {
    let db = support::open(&support::folder("result-without-sort-keys"));
    support::run(
        &db,
        "CREATE TABLE t (id TEXT PRIMARY KEY, a INTEGER, body TEXT, v VECTOR(2))",
    );
    support::run(&db, "CREATE INDEX t_words ON t USING words (body)");
    for n in 0..5 {
        let id = n.to_string().repeat(2_000);
        let row = format!("INSERT INTO t VALUES ('{id}', 1, 'refund', [1.0, {n}.0])");
        support::run(&db, &row);
    }
    // The five ids take 10,000 bytes; a second copy of them does not fit.
    let limits = contextdb::ReadLimits {
        result_bytes: Some(14_000),
        ..Default::default()
    };
    let session = db.read_session(limits).unwrap();
    let near = "v <=> [1.0, 0.0]";
    let mut wrong = Vec::new();
    for order in [
        near.to_owned(),
        format!("{near}, a"),
        "body <@> 'refund', a".into(),
        format!("best_match({near}, body <@> 'refund')"),
        format!("best_match({near}, body <@> 'refund'), a"),
    ] {
        let sql = format!("SELECT * FROM t ORDER BY {order} LIMIT 5");
        let found = session.execute(&sql, &params! {});
        let rows = found.map(|found| found.rows().len());
        if !matches!(rows, Ok(5)) {
            wrong.push(format!("{sql}: {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `result_bytes` caps the answer: what a row is ordered by, and the caller never gets, is no part of it.
#[test]
fn a_small_answer_in_the_order_of_its_words_fits_a_small_result_limit() {
    let db = support::open(&support::folder("small-result-by-words"));
    support::run(
        &db,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2))",
    );
    support::run(&db, "CREATE INDEX t_words ON t USING words (body)");
    support::run(&db, "INSERT INTO t VALUES (1, 'red', [1.0, 0.0])");
    let limits = contextdb::ReadLimits {
        result_bytes: Some(300),
        ..Default::default()
    };
    let session = db.read_session(limits).unwrap();
    let orders = [
        "",
        "ORDER BY best_match(body <@> 'red')",
        "ORDER BY body <@> 'red'",
    ];
    let answers = || {
        orders.map(|order| {
            let sql = format!("SELECT * FROM t {order} LIMIT 1");
            let found = session.execute(&sql, &params! {});
            (order, found.map(|found| found.rows().to_vec()))
        })
    };
    let row = vec![
        Value::Int64(1),
        Value::Text("red".into()),
        Value::Vector(vec![1.0, 0.0]),
    ];
    let given = answers();
    let fits = given
        .iter()
        .all(|(_, rows)| rows.as_ref().is_ok_and(|rows| *rows == [row.clone()]));
    assert!(
        fits,
        "the row takes less than 300 bytes in whatever order it is asked for: {given:#?}"
    );
    // A text that is given still counts.
    let long = format!("UPDATE t SET body = 'red {}' WHERE id = 1", "x".repeat(300));
    support::run(&db, &long);
    for (order, rows) in answers() {
        let limit = matches!(rows, Err(contextdb::Error::ReadLimitExceeded { .. }));
        assert!(
            limit,
            "a text of 304 bytes is past the limit of 300, {order}: {rows:?}"
        );
    }
}

/// The one row takes the same part of `result_bytes` in the order of its words as without an order,
/// whether the 32 rows, 8 MB, wait for their order in memory or on disk.
#[test]
fn an_answer_takes_the_same_of_the_result_limit_whether_its_rows_went_to_disk_or_not() {
    let folder = support::folder("result-from-disk");
    let db = support::open(&folder);
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT, page TEXT)";
    support::run(&db, table);
    for id in 1..=32_i64 {
        let row = params! { "id" => id, "page" => ".".repeat(256 << 10) };
        db.execute("INSERT INTO t VALUES ($id, 'red', $page)", &row)
            .unwrap();
    }
    support::run(&db, "CREATE INDEX t_words ON t USING words (body)");
    let fits = |mib: usize, order: &str, bytes: u64| {
        let mut options = support::reader_options(Some(mib << 20));
        options.limits.result_bytes = Some(bytes);
        let reader = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
        match reader.execute(&format!("SELECT * FROM t {order} LIMIT 1"), &params! {}) {
            Ok(found) => found.rows()[0][0] == Value::Int64(1),
            Err(contextdb::Error::ReadLimitExceeded { .. }) => false,
            Err(error) => panic!("{mib} MiB, {order}: {error:?}"),
        }
    };
    // The least limit that the row fits without an order.
    let (mut less, mut least) = (0, 1 << 20);
    while least - less > 1 {
        let half = (less + least) / 2;
        if fits(64, "", half) {
            least = half;
        } else {
            less = half;
        }
    }
    let mut wrong = Vec::new();
    for order in [
        "ORDER BY best_match(body <@> 'red')",
        "ORDER BY body <@> 'red'",
    ] {
        for mib in [64, 16] {
            let told = [least, least - 1].map(|bytes| fits(mib, order, bytes));
            if told != [true, false] {
                wrong.push(format!("{mib} MiB, {order}: {told:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "the row fits {least} bytes and no fewer, as without an order: {wrong:#?}"
    );
}
