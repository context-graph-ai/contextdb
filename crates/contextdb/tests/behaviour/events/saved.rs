//! The events a commit saves are part of the store, as its rows are: a setting still saves its
//! events at the smallest memory a store promises to work in, a refused declaration saves none,
//! and a removal that cannot go on says what it waits for. Damage to a saved event is in
//! `crash/events/saved.rs`.
use crate::support;
use crate::support::saved_events::*;
use contextdb::serde_json::json;
use contextdb::{Error, Value};

/// Every event the store's commits saved, newest first.
const SAVED: &str = "SHOW EVENTS LIMIT 100000";

#[test]
fn a_setting_event_shows_a_ratio_as_its_fraction_and_default_and_unlimited_by_name() {
    let folder = support::folder("saved-events-setting-values");
    let db = support::open(&folder);
    support::run(&db, "SET STORAGE_COMPACTION START_RATIO 0.25");
    let shown = support::rows(&db, "SHOW STORAGE_COMPACTION");
    let start = vec![
        support::text("start_ratio"),
        Value::Float64(0.25),
        support::text("declared"),
    ];
    assert!(
        shown.contains(&start),
        "SHOW reads the ratio set: {shown:?}"
    );
    support::run(&db, "SET STORAGE_COMPACTION START_RATIO DEFAULT");
    support::run(&db, "SET MEMORY_LIMIT UNLIMITED");
    support::run(&db, "SET MEMORY_LIMIT 1G");
    let saved = support::shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 10");
    let changes: Vec<_> = (saved.iter())
        .map(
            |row| match (support::field(row, "subject"), support::field(row, "body")) {
                (Value::Text(name), Value::Json(body)) => {
                    (name.clone(), body["from"].clone(), body["to"].clone())
                }
                other => panic!("a setting event names its setting and holds JSON: {other:?}"),
            },
        )
        .collect();
    let (start, memory) = ("storage_compaction_start_ratio", "memory_limit");
    assert_eq!(
        changes,
        [
            (memory.into(), json!("unlimited"), json!(1 << 30)),
            (memory.into(), json!("default"), json!("unlimited")),
            (start.into(), json!(0.25), json!("default")),
            (start.into(), json!("default"), json!(0.25)),
        ],
        "a setting event shows each value as SHOW reads it, newest first"
    );
    support::close(db);
}

#[test]
fn a_refused_sink_clause_is_neither_repeated_nor_saved() {
    let folder = support::folder("sink-clause-refused");
    let db = support::open(&folder);
    let saved = format!("{:?}", support::run(&db, SAVED).rows());
    let sink = ": invalid CREATE SINK clause";
    // A URL or a quoted function in any CREATE SINK is refused at its place, and never shown.
    // One statement alone stops at the `;` after a first one, a definition reads on.
    for (sql, line, (column, read_on), tail) in [
        (
            "CREATE SINK a TYPE webhook URL 'https://x.test/?secret'",
            1,
            (15, 15),
            sink,
        ),
        ("CREATE SINK a URL 'secret'", 1, (15, 15), sink),
        (
            "create sink a TYPE callback URL 'secret'",
            1,
            (29, 29),
            sink,
        ),
        ("CREATE SINK a FUNCTION 'secret'", 1, (24, 24), sink),
        (
            "EXPLAIN explainCreateSinkx FUNCTION 'secret'",
            1,
            (37, 37),
            sink,
        ),
        (
            "/* ; */ CREATE -- ;\n SINK \"é;\"\"x\" URL 'secret",
            2,
            (15, 15),
            sink,
        ),
        (
            "SET MEMORY_LIMIT x\"; CREATE SINK s FUNCTION 'secret\"';",
            1,
            (22, 45),
            sink,
        ),
        (
            "SELECT ';'; BOGUS secret;",
            1,
            (13, 13),
            ", at or near 'BOGUS'",
        ),
        ("bad;CREATESINKx 'secret'", 1, (1, 1), ", at or near 'bad;'"),
        ("CREATE SINK ok; BOGUS", 1, (17, 17), ", at or near 'BOGUS'"),
        ("/* secret", 1, (1, 1), ""),
    ] {
        let detail = |line, column| format!("syntax error at line {line}, column {column}{tail}");
        let refused = support::refusal(&db, sql);
        assert_eq!(refused.message(), detail(line, column), "{sql}");
        if tail == sink {
            assert_eq!(refused.name(), "InvalidCreateSink");
            assert_eq!(
                refused.usage().as_deref(),
                Some(
                    contextdb::SqlStatement::CreateSink
                        .help_entry()
                        .usage
                        .as_ref()
                )
            );
        }
        assert!(!refused.to_string().contains("secret"), "{refused}");
        // In a definition, after a line of its own, the file is named once.
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.definition("base.sql", &format!("CREATE TABLE t (id INTEGER);\n{sql}"));
        let other = support::folder("sink-clause-definition");
        let Err(refused @ Error::DefinitionRefused { .. }) = support::open_with(&other, options)
        else {
            panic!("the definition `{sql}` does not read")
        };
        assert_eq!(
            refused.to_string().matches("base.sql").count(),
            1,
            "{refused}"
        );
        assert_eq!(
            refused.message(),
            format!("base.sql: {}", detail(line + 1, read_on)),
            "{sql}"
        );
        assert!(!refused.to_string().contains("secret"), "{refused}");
    }
    assert_eq!(format!("{:?}", support::run(&db, SAVED).rows()), saved);
    support::close(db);
}

#[test]
fn denied_ddl_and_empty_transactions_do_not_retire_saved_events() {
    let folder = store_with_saved_events("no-retire-on-denied-or-empty");
    let db = support::open(&folder);
    // Tighten DISK_LIMIT to current file size so a write would have to make room first.
    db.set_disk_limit(support::data_file(&folder))
        .expect("set tight disk limit");
    let before = support::run(&db, SAVED).rows().to_vec();
    let scoped = db.scoped_with_constraints(None, None, None);
    let denied = scoped.execute(
        "CREATE TABLE blocked (id INTEGER PRIMARY KEY)",
        &Default::default(),
    );
    assert!(
        matches!(denied, Err(Error::AdminRequired { .. })),
        "narrowed handle must be refused DDL: {denied:?}"
    );
    drop(scoped);
    assert_eq!(
        support::run(&db, SAVED).rows(),
        before.as_slice(),
        "denied DDL must not retire saved events"
    );
    let tx = db.transaction().expect("begin empty tx");
    tx.commit().expect("empty commit succeeds");
    assert_eq!(
        support::run(&db, SAVED).rows(),
        before.as_slice(),
        "empty transaction commit must not retire saved events"
    );
    support::close(db);
}

#[test]
fn a_schedule_callback_refuses_ddl() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let folder = support::folder("ddl-only-schedule");
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(Arc::clone(&now))));
    options.schedule("make_table", |save| {
        save.execute(
            "CREATE TABLE IF NOT EXISTS scheduled_tbl (id INTEGER PRIMARY KEY)",
            &Default::default(),
        )
        .map(drop)
    });
    let db = support::open_with(&folder, options).expect("open");
    support::run(
        &db,
        "CREATE SCHEDULE ddl_job EVERY '10 seconds' EXECUTE CALLBACK make_table",
    );
    now.store(110, SeqCst);
    let refused = db.finish_background_work().unwrap();
    assert!(
        refused
            .failure
            .as_ref()
            .is_some_and(|e| e.to_string().contains("not in a callback")
                && e.to_string()
                    .contains(&Error::MixedSchemaAndRowWrite.to_string())),
        "schedule callback runs in a row-write transaction and refuses DDL: {refused:?}"
    );
    support::close(db);
}

#[test]
fn an_unreadable_removal_mark_says_what_waits() {
    let folder = store_with_saved_events("broken-removal-mark");
    support::raw::insert_record(&folder, &[36, 0, 1], &[]);
    let error = support::open_with(&folder, Default::default())
        .err()
        .unwrap();
    assert!(
        matches!(
            error,
            Error::StoreCorrupted {
                reason: contextdb::Damage::RemovalMark,
                ..
            }
        ),
        "{error}"
    );
    assert!(
        error
            .message()
            .contains("no number in what waits to be removed"),
        "{error}"
    );
}

#[test]
fn a_removal_past_the_last_slice_says_what_waits() {
    let folder = store_with_saved_events("broken-removal-end");
    let mut key = [0; 10];
    key[..2].copy_from_slice(&[36, 5]);
    support::raw::insert_record(&folder, &key, &[255; 8]);
    let db = support::open(&folder);
    let error = db.verify().err().unwrap();
    assert!(
        matches!(
            error,
            Error::StoreCorrupted {
                reason: contextdb::Damage::RemovalPastEnd,
                ..
            }
        ),
        "{error}"
    );
    assert!(
        error.message().contains(
            "what waits to be removed of a large value ends past the last place given out"
        ),
        "{error}"
    );
}
