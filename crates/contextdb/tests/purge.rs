//! PURGE respects saved access headers and follows a selected row's historical references.
//! Refused declarations and transactions leave expired events for the next successful write.

mod support;

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use contextdb::serde_json::json;
use contextdb::{Database, DatabaseOpenOptions, Error, SinkPayload, Value, params};
use support::{Run, context, folder, ids, in_contexts, open, open_with, refusal, rows, run};

fn route_to_pending(db: &Database, name: &str, when: &str) {
    run(db, &format!("CREATE EVENT TYPE {name} WHEN {when}"));
    run(
        db,
        &format!("CREATE ROUTE {name}_route EVENT {name} TO pending"),
    );
}

#[test]
fn a_purge_with_no_matching_parent_needs_no_principal_for_its_vector_follower() {
    let db = open(&folder("purge-untouched-acl-vector"));
    db.run_all(&[
        support::GRANTS,
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parents(id) \
         FOLLOWS PARENT PURGE, acl_id UUID ACL REFERENCES acl_grants(acl_id), v VECTOR(2))",
    ]);
    support::grant(&db, 1, "agent", "child-reader", support::acl(1));
    db.execute(
        "INSERT INTO parents VALUES (1, $ctx)",
        &params! {"ctx" => context(1)},
    )
    .unwrap();
    db.execute(
        "INSERT INTO children VALUES (10, 1, $acl, [1.0, 0.0])",
        &params! {"acl" => support::acl(1)},
    )
    .unwrap();

    let scoped = in_contexts(&db, &[1]);
    assert_eq!(
        run(&scoped, "PURGE FROM parents WHERE id = 99").rows_affected(),
        0
    );
    for sql in [
        "PURGE FROM parents WHERE id = 1",
        "PURGE FROM children WHERE id = 10",
    ] {
        assert!(
            matches!(refusal(&scoped, sql), Error::PrincipalRequired { table } if table == "children")
        );
    }
    assert_eq!(ids(&db, "SELECT id FROM parents"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM children"), [10]);
}

#[test]
fn a_saved_only_purge_sends_one_key_to_the_context_of_its_newest_matching_event() {
    let db = open(&folder("purge-newest-matching-access"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, tag TEXT, \
         secret TEXT NOT IN EVENTS) HISTORY CURRENT ONLY SYNC OFF",
        "CREATE SINK pending TYPE callback",
        "CREATE EVENT TYPE erased WHEN PURGE ON notes",
    ]);
    route_to_pending(&db, "made", "INSERT ON notes");
    route_to_pending(&db, "changed", "UPDATE ON notes");
    db.execute(
        "INSERT INTO notes VALUES (1, $ctx, 'erase', 'private-token')",
        &params! {"ctx" => context(1)},
    )
    .unwrap();
    db.execute(
        "UPDATE notes SET ctx = $ctx WHERE id = 1",
        &params! {"ctx" => context(2)},
    )
    .unwrap();
    db.execute(
        "UPDATE notes SET ctx = $ctx, tag = 'keep' WHERE id = 1",
        &params! {"ctx" => context(3)},
    )
    .unwrap();
    run(&db, "DELETE FROM notes WHERE id = 1");

    let heard = Arc::new(Mutex::new(Vec::new()));
    for (ctx, sink) in [(1, "before_move"), (2, "after_move"), (3, "outside_match")] {
        run(&db, &format!("CREATE SINK {sink} TYPE callback"));
        run(
            &db,
            &format!("CREATE ROUTE {sink}_route EVENT erased TO {sink}"),
        );
        let heard = heard.clone();
        let _connected = in_contexts(&db, &[ctx])
            .connect_sink(sink, None, move |_, event, answer| {
                heard.lock().unwrap().push((ctx, event.payload.clone()));
                answer.success()
            })
            .unwrap();
    }
    assert_eq!(
        run(&db, "PURGE FROM notes WHERE tag = 'erase'").rows_affected(),
        1
    );
    let notices = support::shown(
        &db,
        "SHOW EVENTS WHERE type = 'row.purge' AND subject = 'notes'",
    );
    assert_eq!(notices.len(), 1);
    assert_eq!(
        support::json(&notices[0], "body"),
        json!({"key": {"id": 1}})
    );
    let kept = support::shown(
        &db,
        "SHOW EVENTS WHERE type IN ('row.insert', 'row.update') AND subject = 'notes'",
    );
    assert_eq!(kept.len(), 1);
    let body = support::json(&kept[0], "body");
    assert_eq!(body["row"]["tag"], "keep");
    assert_eq!(body["omitted_columns"], json!(["secret"]));
    assert!(body["row"].get("secret").is_none());

    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let heard = heard.lock().unwrap();
    let [(2, SinkPayload::Purge { table, key, .. })] = heard.as_slice() else {
        panic!("the newest matching context receives one purge notice: {heard:?}");
    };
    assert_eq!(table, "notes");
    assert_eq!(key.len(), 1);
    assert_eq!(key["id"], Value::Int64(1));
}

#[test]
fn a_purge_and_its_followers_need_no_trigger_code() {
    let path = folder("purge-without-code");
    let mut options = DatabaseOpenOptions::default();
    options.trigger("parent_deleted", |_, _| Ok(()));
    options.trigger("child_deleted", |_, _| Ok(()));
    let db = open_with(&path, options).unwrap();
    db.run_all(&[
        "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES parents(id) \
         FOLLOWS PARENT PURGE)",
        "CREATE TRIGGER parent_deleted ON parents WHEN DELETE",
        "CREATE TRIGGER child_deleted ON children WHEN DELETE",
        "INSERT INTO parents VALUES (1)",
        "INSERT INTO children VALUES (10, 1)",
    ]);
    support::close(db);

    let mut options = DatabaseOpenOptions::default();
    options.without_code();
    let db = open_with(&path, options).unwrap();
    assert!(matches!(refusal(&db, "DELETE FROM children WHERE id = 10"),
        Error::CallbackMissing { code, .. } if code == "child_deleted"));
    assert_eq!(
        run(&db, "PURGE FROM parents WHERE id = 1").rows_affected(),
        2
    );
    assert!(ids(&db, "SELECT id FROM parents").is_empty());
    assert!(ids(&db, "SELECT id FROM children").is_empty());
}

const SAVED: &str = "SHOW EVENTS LIMIT 1000";

fn retention_store(name: &str) -> (Database, Arc<AtomicU64>) {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let options = support::clock_options(Arc::new(support::At(now.clone())));
    let db = open_with(&folder(name), options).unwrap();
    db.run_all(&[
        "SET EVENT_RETENTION_AGE '1 day'",
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT)",
        "INSERT INTO ledger VALUES (1, 'first')",
    ]);
    (db, now)
}

#[test]
fn refused_standalone_declarations_leave_expired_events_saved() {
    let (db, now) = retention_store("purge-retention-refused-ddl");
    let before = rows(&db, SAVED);
    assert!(!before.is_empty());
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    let invalid_index = "CREATE INDEX ledger_bad ON ledger (absent)";
    assert!(
        matches!(refusal(&db, invalid_index), Error::ColumnNotFound { table, column }
        if table == "ledger" && column == "absent")
    );
    assert_eq!(
        rows(&db, SAVED),
        before,
        "the invalid index retires nothing"
    );
    let invalid_alter = "ALTER TABLE ledger RENAME COLUMN note TO id";
    assert!(
        matches!(refusal(&db, invalid_alter), Error::SchemaInvalid { reason }
        if reason.contains("already has a column 'id'"))
    );
    assert_eq!(
        rows(&db, SAVED),
        before,
        "the invalid ALTER retires nothing"
    );
    let invalid_function = "CREATE FUNCTION broken AS 'UPDATE nowhere SET note = NULL'";
    assert!(
        matches!(refusal(&db, invalid_function), Error::TableNotFound(table) if table == "nowhere")
    );
    assert_eq!(
        rows(&db, SAVED),
        before,
        "the invalid function retires nothing"
    );
    assert!(rows(&db, "SHOW FUNCTIONS").is_empty());

    // The retention job retires the old events and leaves the new declaration.
    run(&db, "CREATE INDEX ledger_note ON ledger (note)");
    db.finish_background_work().unwrap();
    assert_eq!(rows(&db, SAVED).len(), 2);
}

#[test]
fn a_row_transaction_overtaken_by_ddl_leaves_expired_events_saved() {
    let (db, now) = retention_store("purge-retention-overtaken-rows");
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO ledger VALUES (2, 'overtaken')");
    run(&db, "CREATE INDEX ledger_note ON ledger (note)");
    let before = rows(&db, SAVED);
    assert!(!before.is_empty());
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    assert!(
        matches!(tx.commit(), Err(Error::SchemaInvalid { reason }) if reason.contains("while this transaction was open"))
    );
    assert_eq!(rows(&db, SAVED), before);
    assert_eq!(ids(&db, "SELECT id FROM ledger ORDER BY id"), [1]);
    run(&db, "INSERT INTO ledger VALUES (3, 'fresh')");
    db.finish_background_work().unwrap();
    assert_eq!(rows(&db, SAVED).len(), 1);
}

#[test]
fn a_schema_transaction_refuses_to_remove_a_column_its_new_function_reads() {
    let db = open(&folder("function-column-removed-in-transaction"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)",
        "INSERT INTO t VALUES (1, 42)",
    ]);
    let declaration = db.declaration("t").unwrap();
    for alter in [
        "ALTER TABLE t DROP COLUMN x",
        "ALTER TABLE t RENAME COLUMN x TO y",
    ] {
        let tx = db.transaction().unwrap();
        run(&tx, "CREATE FUNCTION f AS 'SELECT $t.x'");
        run(&tx, alter);
        let error = tx.commit().unwrap_err();
        assert!(
            matches!(&error, Error::ColumnNotFound { table, column } if table == "t" && column == "x"),
            "{alter}: {error:?}"
        );

        let tx = db.transaction().unwrap();
        run(&tx, "CREATE FUNCTION f AS 'SELECT x FROM t'");
        run(&tx, alter);
        let error = refusal(&tx, "CREATE SINK stale FUNCTION f");
        assert!(
            matches!(error, Error::SchemaInvalid { .. }),
            "{alter}: {error:?}"
        );
        tx.rollback();

        assert_eq!(*db.declaration("t").unwrap(), *declaration);
        assert_eq!(ids(&db, "SELECT x FROM t"), [42]);
        assert!(rows(&db, "SHOW FUNCTIONS").is_empty());
    }
}

#[test]
fn a_saved_only_purge_tests_an_omitted_label_against_its_exact_header_value() {
    let db = open(&folder("purge-inline-omitted-label"));
    db.run_all(&[
        "SET EVENT_INLINE_LIMIT 8",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, label TEXT \
         SCOPE_LABEL_READ ('selected-label', 'another-label') WRITE ('selected-label', 'another-label')) \
         HISTORY CURRENT ONLY SYNC OFF",
        "CREATE SINK pending TYPE callback",
    ]);
    route_to_pending(&db, "made", "INSERT ON notes");
    db.run_all(&[
        "INSERT INTO notes VALUES (1, 'selected-label'), (2, 'another-label')",
        "DELETE FROM notes",
    ]);
    let inserts = "SHOW EVENTS WHERE type = 'row.insert' AND subject = 'notes'";
    let saved = support::shown(&db, inserts);
    assert_eq!(saved.len(), 2);
    for event in &saved {
        assert_eq!(
            support::json(event, "body")["omitted_columns"],
            json!(["label"])
        );
    }
    let scoped = support::with_labels(&db, &["selected-label", "another-label"]);
    assert_eq!(
        run(&scoped, "PURGE FROM notes WHERE label = 'selected-label'").rows_affected(),
        1
    );
    let kept = support::shown(&db, inserts);
    assert_eq!(kept.len(), 1);
    assert_eq!(
        support::json(&kept[0], "body"),
        json!({"row": {"id": 2}, "omitted_columns": ["label"]})
    );
}

#[test]
fn a_purge_follows_historical_unique_values_that_no_other_parent_holds() {
    for (history, parent) in [
        ("events", "live"),
        ("events", "deleted"),
        ("versions", "live"),
        ("versions", "deleted"),
    ] {
        let path = folder(&format!("purge-historical-reference-{history}-{parent}"));
        let db = open(&path);
        let clause = if history == "events" {
            "HISTORY CURRENT ONLY SYNC OFF"
        } else {
            ""
        };
        run(
            &db,
            &format!(
                "CREATE TABLE parents (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, ctx UUID CONTEXT_ID) {clause}"
            ),
        );
        db.run_all(&[
            "CREATE TABLE children (id INTEGER PRIMARY KEY, slug TEXT REFERENCES parents(slug) FOLLOWS PARENT PURGE)",
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, slug TEXT REFERENCES parents(slug) \
             FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF",
            "CREATE SINK pending TYPE callback",
        ]);
        route_to_pending(&db, "sent", "INSERT ON messages");
        if history == "events" {
            route_to_pending(&db, "made", "INSERT ON parents");
            route_to_pending(&db, "changed", "UPDATE ON parents");
        }

        db.execute(
            "INSERT INTO parents VALUES (1, 'former', $ctx)",
            &params! {"ctx" => context(1)},
        )
        .unwrap();
        db.run_all(&[
            "INSERT INTO children VALUES (10, 'former')",
            "DELETE FROM children WHERE id = 10",
            "INSERT INTO messages VALUES (30, 'former')",
            "DELETE FROM messages WHERE id = 30",
            "ALTER TABLE parents RENAME COLUMN slug TO handle",
            "ALTER TABLE messages RENAME COLUMN slug TO parent_handle",
            "UPDATE parents SET handle = 'reused' WHERE id = 1",
            "INSERT INTO children VALUES (11, 'reused')",
            "DELETE FROM children WHERE id = 11",
            "UPDATE parents SET handle = 'current' WHERE id = 1",
            "INSERT INTO children VALUES (12, 'current')",
        ]);
        db.execute(
            "INSERT INTO parents VALUES (2, 'reused', $ctx)",
            &params! {"ctx" => context(2)},
        )
        .unwrap();
        run(&db, "INSERT INTO children VALUES (20, 'reused')");
        if parent == "deleted" {
            db.run_all(&[
                "DELETE FROM children WHERE id = 12",
                "DELETE FROM parents WHERE id = 1",
            ]);
        }

        let db = support::reopen(db, &path);
        let messages = "SHOW EVENTS WHERE type = 'row.insert' AND subject = 'messages'";
        assert_eq!(rows(&db, messages).len(), 1);
        let versions = |id| {
            db.row_versions("children", &[Value::Int64(id)], 10)
                .unwrap()
                .rows
                .rows()
                .to_vec()
        };
        let saved = versions(11);
        assert!(!versions(10).is_empty() && !saved.is_empty());
        let scoped = in_contexts(&db, &[1]);
        assert_eq!(
            run(&scoped, "PURGE FROM parents WHERE id = 1").rows_affected(),
            4,
            "{history}/{parent}: parent 1, children 10 and 12 and message 30"
        );
        assert!(rows(&db, messages).is_empty());
        assert!(
            versions(10).is_empty() && versions(12).is_empty(),
            "{history}/{parent}"
        );
        assert_eq!(
            versions(11),
            saved,
            "the other parent holds the reused value"
        );
        assert_eq!(ids(&db, "SELECT id FROM parents"), [2]);
        assert_eq!(ids(&db, "SELECT id FROM children"), [20]);
    }
}

#[test]
fn a_saved_only_purge_erases_a_visible_copy_whose_filter_column_was_renamed() {
    let (db, now) = retention_store("purge-saved-renamed-column");
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, old_tag TEXT, ctx UUID CONTEXT_ID) \
         HISTORY CURRENT ONLY SYNC OFF",
        "CREATE SINK pending MAX_WAITING_BYTES 1M",
    ]);
    route_to_pending(&db, "made", "INSERT ON notes");
    db.execute(
        "INSERT INTO notes VALUES (1, 'erase', $own), (3, 'erase', $hidden), (4, 'keep', $own)",
        &params! {"own" => context(1), "hidden" => context(2)},
    )
    .unwrap();
    db.run_all(&[
        "ALTER TABLE notes RENAME COLUMN old_tag TO \"First tag\"",
        "ALTER TABLE notes ADD COLUMN old_tag TEXT DEFAULT 'new'",
        "ALTER TABLE notes RENAME COLUMN \"First tag\" TO tag",
    ]);
    db.execute(
        "INSERT INTO notes VALUES (2, 'keep', $ctx, 'new')",
        &params! {"ctx" => context(1)},
    )
    .unwrap();
    run(&db, "DELETE FROM notes");

    let scoped = in_contexts(&db, &[1]);
    // The unrelated column added under the old name reads its own default.
    assert_eq!(
        run(&scoped, "PURGE FROM notes WHERE old_tag = 'erase'").rows_affected(),
        0
    );
    assert_eq!(
        run(&scoped, "PURGE FROM notes WHERE tag = 'erase'").rows_affected(),
        1
    );
    let kept_ids = || {
        support::shown(
            &db,
            "SHOW EVENTS WHERE type = 'row.insert' AND subject = 'notes'",
        )
        .iter()
        .map(|event| support::json(event, "body")["row"]["id"].as_i64().unwrap())
        .collect::<Vec<_>>()
    };
    assert_eq!(kept_ids(), [2, 4, 3]);

    // Retention can remove the ALTERs while a sink keeps the older copies. A
    // missing filter name is then undecidable, but visibility still applies.
    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
    db.finish_background_work().unwrap();
    assert!(rows(&db, "SHOW EVENTS WHERE type = 'schema.alter'").is_empty());
    assert_eq!(kept_ids(), [2, 4, 3]);
    assert_eq!(
        run(&scoped, "PURGE FROM notes WHERE tag = 'erase'").rows_affected(),
        1
    );
    assert_eq!(kept_ids(), [2, 3]);
}
