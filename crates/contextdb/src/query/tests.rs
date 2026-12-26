//! How two reals compare: the evaluator's pure function.

use std::{cmp::Ordering, collections::HashMap};

use super::{EvalContext, Kept, Scope, compare, eval};
use crate::memory::Quota;
use crate::schema::Catalog;
use crate::sql::ast::Statement;
use crate::store::{ChangeSet, Key, Store};
use crate::{
    Database, DatabaseOpenOptions,
    types::{Ceiling, Value},
};

#[test]
fn a_real_compares_as_a_key_holds_it() {
    let real = Value::Float64;
    assert_eq!(compare(&real(-0.0), &real(0.0)), Some(Ordering::Equal));
    assert_eq!(
        compare(&real(f64::NAN), &real(-f64::NAN)),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare(&real(-f64::NAN), &real(f64::INFINITY)),
        Some(Ordering::Greater)
    );
    assert_eq!(compare(&Value::Int64(2), &real(2.5)), Some(Ordering::Less));
}

#[test]
fn a_json_literal_is_read_once_for_one_statement() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a statement quota");
    let folder = crate::vector::tests::fresh("json-cache");
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    let db = Database::open_with_options(&folder, options.clone()).unwrap();
    let no = crate::params! {};
    for sql in [
        "CREATE TABLE t(id INTEGER PRIMARY KEY, d JSON, e JSON, g INTEGER, UNIQUE (g, id)) MAINTAIN COUNT (g)",
        "CREATE INDEX j ON t((d -> 'k'))",
        "CREATE INDEX j2 ON t((e -> 'k'))",
        "INSERT INTO t VALUES (1, '{\"k\":1}', '{\"k\":1}', 1)",
    ] {
        db.execute(sql, &no).unwrap();
    }
    let row = db.execute("SELECT * FROM t", &no).unwrap().rows()[0].clone();
    db.close().unwrap();
    let store = Store::open_for_writing(&folder, &quota, &options)
        .and_then(Store::publish_new_file)
        .unwrap();
    let view = store.view().unwrap();
    let catalog = Catalog::load(&view, &quota).unwrap();
    let table = catalog.table("t").unwrap();
    let scope = Scope::of("t", &table.meta.columns);
    let kept = Kept::new(quota.peak_lease("literal comparison").expect("a cover"));
    let params = HashMap::from([
        ("x".to_owned(), Value::Text("1".to_owned())),
        ("y".to_owned(), Value::Text("1".to_owned())),
    ]);
    let ctx = EvalContext::new(&params, 0, &kept);
    let (statement, _parsing, _) = crate::sql::parse(
        "SELECT id FROM t WHERE d -> 'k' = $x AND e -> 'k' = $x \
             AND d -> 'k' = '1' AND e -> 'k' = $y",
        &quota,
    )
    .unwrap();
    let Statement::Select(select) = statement else {
        panic!("a SELECT")
    };
    let expression = select.filter.as_ref().unwrap();
    let columns = crate::query::filter::Columns {
        scope: &scope,
        table: Some(table),
    };
    let reading = crate::query::filter::read(Some(expression), &columns, &ctx).unwrap();
    let why = Some(crate::user_texts::WhyUnused::JsonKey);
    let held = reading.parts.iter().filter(|p| p.kept == why).count();
    let cached = || kept.values.borrow().len();
    let facts = (reading.cases.len(), reading.cases[0].len(), held, cached());
    assert_eq!(facts, (1, 2, 4, 1), "planning uses cache");
    let bytes = kept.bytes.get();
    assert!(bytes > 0, "the parsed literal is charged");
    for _ in 0..2 {
        let value = eval(expression, &scope, &row, &ctx).unwrap();
        let found = (value.as_ref(), cached(), kept.bytes.get());
        assert_eq!(found, (&Value::Bool(true), 1, bytes), "one cached parse");
    }
    // Both counts start at one. Make their stored values exceed SQL INTEGER by one.
    let mut changes = ChangeSet::new(view, &quota).unwrap();
    let key = Key::from_values(&[Value::Int64(1)], &[]).unwrap();
    changes.add_to_row_count(table.id, i64::MAX).unwrap();
    changes
        .add_to_maintained_count(table.rules.counts[0].id, key, i64::MAX)
        .unwrap();
    store.commit(changes).unwrap();
    drop(store);
    let db = Database::open_with_options(&folder, options).unwrap();
    for sql in [
        "SELECT COUNT(*) FROM t",
        "SELECT COUNT(*) FROM t WHERE g = 1",
        "SELECT g, COUNT(*) FROM t GROUP BY g",
    ] {
        let result = db.execute(sql, &no);
        assert!(
            matches!(&result, Err(crate::Error::StoreCorrupted { reason, .. })
            if *reason == crate::Damage::RowCountRange),
            "{sql}: {result:?}"
        );
    }
    db.close().unwrap();
    std::fs::remove_dir_all(&folder).unwrap();
}

#[test]
fn ties_let_go_when_a_walk_turns_direct_take_their_room_with_them() {
    use crate::query::vector_search::{keep, let_go};
    let quota = Quota::new(Ceiling::Unlimited).expect("a statement quota");
    let mut held = quota.lease(0, "query").expect("a lease");
    let mut best = Vec::new();
    for n in 0..600_u32 {
        let key = crate::store::Key::from_bytes(&n.to_be_bytes());
        let pair = (Value::Float64(1.0), &key);
        keep(&mut best, (2, Some(1)), pair, &mut held, super::sort_order).unwrap();
    }
    assert_eq!(best.len(), 600, "every pair tied at the cutoff is held");
    let_go(&mut best, 2, &mut held).expect("room");
    let slot = size_of::<(Value, crate::store::Key)>() as u64;
    assert_eq!((best.len(), best.capacity()), (2, 2));
    assert_eq!(held.bytes(), 2 * (slot + 4), "only two pairs remain");
}

/// A reader of the store in `folder` under a memory limit of `limit` bytes and no other limit.
fn reader_under(folder: &std::path::Path, limit: u64) -> crate::Result<crate::ReadSession> {
    let mut options = crate::ReadSessionOptions::default();
    options.limits = crate::ReadLimits {
        memory: crate::MemoryLimit::Bytes(limit),
        result_rows: None,
        result_bytes: None,
        work: None,
        statement_timeout: None,
        ..options.limits
    };
    crate::ReadSession::open_with_options(folder, options)
}

/// The bytes `SHOW MEMORY_LIMIT` reports `reader` uses.
fn used(reader: &crate::ReadSession) -> u64 {
    let report = reader
        .execute("SHOW MEMORY_LIMIT", &HashMap::new())
        .unwrap();
    let at = report.columns().iter().position(|name| name == "used");
    match &report.rows()[0][at.unwrap()] {
        Value::Int64(bytes) => *bytes as u64,
        other => panic!("SHOW MEMORY_LIMIT reports {other:?} as used"),
    }
}

#[test]
fn a_show_events_condition_charges_its_subqueries_values_once_directly_and_in_a_cursor() {
    let folder = crate::vector::tests::fresh("events-subquery-charge");
    let db = Database::open(&folder).unwrap();
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "INSERT INTO t VALUES (1)",
    ] {
        db.execute(sql, &HashMap::new()).unwrap();
    }
    drop(db);
    let condition = |n: usize| {
        let each = (0..n).map(|i| format!("commit <> (SELECT {})", 1000 + i));
        format!(
            "SHOW EVENTS WHERE {}",
            each.collect::<Vec<_>>().join(" AND ")
        )
    };
    // Between fetches a cursor keeps each subquery's value and the room of the list of them,
    // which grows by doubling from four places: once, not again for the condition's binding.
    let session = reader_under(&folder, 512 << 20).unwrap();
    let kept = |n: usize| {
        let base = used(&session);
        let mut cursor = session.open_cursor(&condition(n), &HashMap::new()).unwrap();
        let opened = used(&session);
        cursor.fetch(std::num::NonZeroUsize::new(1)).unwrap();
        assert!(cursor.has_more(), "the cursor stops between its two events");
        let kept = used(&session) - opened;
        drop(cursor);
        assert_eq!(used(&session), base, "a closed cursor keeps nothing");
        kept
    };
    let place = size_of::<crate::query::Subquery>() as u64;
    // Each integer subquery reserves four value slots and has no heap payload.
    let value = 4 * size_of::<Value>() as u64;
    assert_eq!(kept(2), kept(1) + value);
    assert_eq!(
        kept(400),
        400 * value + 512 * place,
        "each value and its place once"
    );
    // The rows a reader of `limit` bytes answers, `None` when it is refused for memory; any
    // other error fails the test.
    let answers = |sql: &str, limit: u64| {
        let answered = reader_under(&folder, limit)
            .and_then(|reader| reader.execute(sql, &HashMap::new()))
            .map(|result| result.rows().len());
        match answered {
            Ok(rows) => Some(rows),
            Err(crate::Error::MemoryLimitExceeded { .. }) => None,
            Err(other) => panic!("{sql} under {limit} bytes: {other:?}"),
        }
    };
    // The empty subqueries make binding and evaluation both peak when the list grows from 512
    // to 1024 places. Only evaluation holds the 400 integer results at that point.
    let direct = condition(400) + &" AND (SELECT 1 LIMIT 0) IS NULL".repeat(513 - 400);
    let none = format!("{direct} LIMIT 0");
    let (mut refused, mut enough) = (0, 64 << 20);
    assert_eq!(answers(&none, enough), Some(0), "a roomy reader answers");
    while enough - refused > 1 {
        let mid = refused + (enough - refused) / 2;
        *if answers(&none, mid).is_some() {
            &mut enough
        } else {
            &mut refused
        } = mid;
    }
    let one = format!("{direct} LIMIT 1");
    assert_eq!(
        answers(&one, enough + 400 * value),
        Some(1),
        "one row in the room of the values"
    );
    assert_eq!(answers(&one, enough + 400 * value - 1), None);
}

#[test]
fn a_hidden_row_hides_only_a_failure_of_its_values() {
    use super::of_values;
    use crate::{Error, MemoryHelp};
    for refused in [
        Error::DivisionByZero,
        Error::Raised {
            message: "private".into(),
        },
    ] {
        assert!(of_values(&refused), "{refused}");
    }
    for refused in [
        Error::TableNotAllowed {
            table: "forbidden".into(),
        },
        Error::MemoryLimitExceeded {
            operation: "a query",
            requested_bytes: 123,
            available_bytes: 12,
            limit_bytes: 234,
            help: MemoryHelp::OpenWithLimit,
        },
        Error::StatementTimeout,
        Error::QueryCanceled,
    ] {
        assert!(!of_values(&refused), "{refused}");
    }
}
