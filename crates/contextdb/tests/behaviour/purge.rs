//! PURGE respects saved access headers and follows a selected row's historical references.
//! Refused declarations and transactions leave expired events for the next successful write.

use crate::support;
use contextdb::serde_json::json;
use contextdb::{Database, DatabaseOpenOptions, Error, SinkPayload, Value, params};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use support::{Run, context, folder, ids, in_contexts, open, open_with, refusal, rows, run};

fn route_to_pending(db: &impl support::Run, name: &str, when: &str) {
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
        matches!(refusal(&db, invalid_alter), Error::ColumnExists { column,.. } if column=="id")
    );
    assert_eq!(
        rows(&db, SAVED),
        before,
        "the invalid ALTER retires nothing"
    );
    let invalid_function = "CREATE FUNCTION broken AS 'UPDATE nowhere SET note = NULL'";
    assert!(
        matches!(refusal(&db, invalid_function), Error::TableNotFound { name: table } if table == "nowhere")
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
    assert!(matches!(tx.commit(), Err(Error::SchemaChanged)));
    assert_eq!(rows(&db, SAVED), before);
    assert_eq!(ids(&db, "SELECT id FROM ledger ORDER BY id"), [1]);
    run(&db, "INSERT INTO ledger VALUES (3, 'fresh')");
    db.finish_background_work().unwrap();
    assert_eq!(rows(&db, SAVED).len(), 1);
}

#[test]
fn a_declaration_is_refused_when_a_purge_ran_since_its_transaction_began() {
    let db = support::open(&support::folder("purge-before-a-declaration"));
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO t VALUES (1)");
    let tx = db.transaction().unwrap();
    support::run(&tx, "CREATE TABLE q (id INTEGER PRIMARY KEY)");
    support::run(&db, "PURGE FROM t WHERE id = 1");
    let refused = tx.commit().unwrap_err();
    assert!(
        matches!(refused, Error::AuthoritativeErasure),
        "{refused:?}"
    );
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
            matches!(error, Error::FunctionCannotRun { .. }),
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

/// The names that the kept versions of the row `id` hold.
fn kept_names(db: &Database, table: &str, id: i64) -> Vec<Value> {
    let kept = db.row_versions(table, &[Value::Int64(id)], 1000).unwrap();
    assert!(!kept.more);
    let at = kept
        .rows
        .columns()
        .iter()
        .position(|c| c == "name")
        .unwrap();
    let rows = kept.rows.rows().iter();
    rows.map(|row| row[at].clone()).collect()
}

/// The names that the saved row events of `table` tell, newest first.
fn names_told(db: &Database, table: &str) -> Vec<Value> {
    let sql = format!("SHOW EVENTS WHERE subject = '{table}' LIMIT 100000");
    let mut names = Vec::new();
    for event in support::shown(db, &sql) {
        if let Some(name) = support::json(&event, "body")["row"]["name"].as_str() {
            names.push(support::text(name));
        }
    }
    names
}

/// The saved `row.purge` events of `table`.
fn purge_notices(db: &Database, table: &str) -> Vec<contextdb::EventId> {
    let sql = format!("SHOW EVENTS WHERE subject = '{table}' AND type = 'row.purge' LIMIT 100000");
    support::listed_event_ids(&rows(db, &sql))
}

/// The index alone keeps a trace of a deleted child, and that does not say whose child it was. A
/// PURGE of a parent it did not have, or of none, takes nothing of the rows that name the child.
#[test]
fn a_purge_of_a_parent_leaves_grandchildren_whose_own_parent_it_did_not_take() {
    for scoped in [false, true] {
        for (parent, what) in [(999, "a parent that is not there"), (2, "another parent")] {
            let db = open(&folder(&format!("purge-grandchild-{scoped}-{parent}")));
            db.run_all(&[
                "SET UNINDEXED_VECTOR_LIMIT 1",
                "CREATE TABLE p (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID)",
                "CREATE TABLE c (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, v VECTOR(2), \
                 p INTEGER REFERENCES p(id) FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF",
                "CREATE TABLE g (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, name TEXT, \
                 c INTEGER REFERENCES c(id) FOLLOWS PARENT PURGE)",
            ]);
            for sql in [
                "INSERT INTO p VALUES (1, $ctx), (2, $ctx)",
                "INSERT INTO c VALUES (10, $ctx, [1.0, 0.0], 1), (11, $ctx, [0.0, 1.0], 1)",
                "INSERT INTO g VALUES (100, $ctx, 'old', 10), (101, $ctx, 'here', 11)",
            ] {
                db.execute(sql, &params! {"ctx" => context(1)}).unwrap();
            }
            db.finish_background_work().unwrap();
            db.run_all(&[
                "DELETE FROM g WHERE id = 100",
                "DELETE FROM c WHERE id = 10",
            ]);
            let index = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR c.v");
            assert_eq!(
                support::whole(&index[0], "tombstones"),
                1,
                "the index still holds the vector of the deleted child"
            );

            let purge = format!("PURGE FROM p WHERE id = {parent}");
            if scoped {
                run(&in_contexts(&db, &[1]), &purge);
            } else {
                run(&db, &purge);
            }
            assert_eq!(
                kept_names(&db, "g", 100),
                [support::text("old")],
                "scoped {scoped}: a PURGE of {what} keeps the version of the deleted grandchild, \
                 whose own parent was a child of parent 1"
            );
            assert_eq!(ids(&db, "SELECT id FROM c"), [11], "{what}");
            assert_eq!(ids(&db, "SELECT id FROM g"), [101], "{what}");
        }
    }
}

/// An event that leaves out the column of the condition may be of the row that is meant, and is
/// erased for that; it does not show that it is, so its row's children stay. By a condition that
/// it does tell, they go.
#[test]
fn a_purge_that_an_event_cannot_answer_leaves_the_children_of_its_row() {
    for scoped in [false, true] {
        let db = open(&folder(&format!("purge-omitted-{scoped}")));
        db.run_all(&[
            "CREATE TABLE p (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, \
             secret TEXT NOT IN EVENTS) HISTORY CURRENT ONLY SYNC OFF",
            "CREATE TABLE c (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, name TEXT, \
             p INTEGER REFERENCES p(id) FOLLOWS PARENT PURGE)",
            "CREATE SINK pending TYPE callback",
        ]);
        route_to_pending(&db, "p_made", "INSERT ON p");
        route_to_pending(&db, "c_made", "INSERT ON c");
        for sql in [
            "INSERT INTO p VALUES (1, $ctx, 'Bob')",
            "INSERT INTO c VALUES (10, $ctx, 'of Bob', 1)",
        ] {
            db.execute(sql, &params! {"ctx" => context(1)}).unwrap();
        }
        db.run_all(&["DELETE FROM c WHERE id = 10", "DELETE FROM p WHERE id = 1"]);
        let purge = |sql: &str| {
            if scoped {
                run(&in_contexts(&db, &[1]), sql);
            } else {
                run(&db, sql);
            }
        };
        let child = || (kept_names(&db, "c", 10), names_told(&db, "c"));
        let whole = (vec![support::text("of Bob")], vec![support::text("of Bob")]);
        assert_eq!(child(), whole);
        purge("PURGE FROM p WHERE secret = 'Ann'");
        assert_eq!(
            child(),
            whole,
            "scoped {scoped}: nothing shows that row 1 was Ann, so its child keeps version and event"
        );
        purge("PURGE FROM c WHERE id = 10");
        assert_eq!(
            child(),
            (vec![], vec![]),
            "a PURGE that names the child takes both"
        );
    }
}

/// The same row, by its key, which its event tells: the child goes with it.
#[test]
fn a_purge_that_an_event_answers_takes_the_children_of_its_row() {
    let db = open(&folder("purge-told"));
    db.run_all(&[
        "CREATE TABLE p (id INTEGER PRIMARY KEY, secret TEXT NOT IN EVENTS) \
         HISTORY CURRENT ONLY SYNC OFF",
        "CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT, \
         p INTEGER REFERENCES p(id) FOLLOWS PARENT PURGE)",
        "CREATE SINK pending TYPE callback",
    ]);
    route_to_pending(&db, "p_made", "INSERT ON p");
    db.run_all(&[
        "INSERT INTO p VALUES (1, 'Bob')",
        "INSERT INTO c VALUES (10, 'of Bob', 1)",
        "DELETE FROM c WHERE id = 10",
        "DELETE FROM p WHERE id = 1",
        "PURGE FROM p WHERE id = 1",
    ]);
    assert!(
        kept_names(&db, "c", 10).is_empty(),
        "the event tells the key, so row 1 is erased and its child with it"
    );
}

/// Ann was deleted while the table kept no version, Bob under her key once it did. A PURGE of Bob
/// takes what is his, and Ann's saved event, which tells her name, stays: also when hers is the
/// only event of the key that a route saved, so that no other shows where one row ended and the
/// next began.
#[test]
fn a_purge_leaves_the_event_of_a_row_deleted_before_the_table_kept_versions() {
    for (when, told) in [
        ("DELETE", &["Bob", "Ann"][..]),
        ("INSERT", &["Cid", "Bob", "Ann"]),
        ("INSERT", &["Ann"]),
    ] {
        let db = open(&folder(&format!(
            "purge-event-before-{when}-{}",
            told.len()
        )));
        let filter = match told {
            ["Ann"] => " WHERE name IN ('Ann')",
            _ => "",
        };
        db.run_all(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT) HISTORY CURRENT ONLY SYNC OFF",
            "CREATE SINK pending TYPE callback",
            &format!("CREATE EVENT TYPE saved WHEN {when} ON t"),
            &format!("CREATE ROUTE to_pending EVENT saved TO pending{filter}"),
            "INSERT INTO t VALUES (17, 'Ann')",
            "DELETE FROM t WHERE id = 17",
            "ALTER TABLE t SET HISTORY ALL",
            "INSERT INTO t VALUES (17, 'Bob')",
            "DELETE FROM t WHERE id = 17",
            "INSERT INTO t VALUES (17, 'Cid')",
        ]);
        let names = |names: &[&str]| names.iter().copied().map(support::text).collect::<Vec<_>>();
        assert_eq!(names_told(&db, "t"), names(told));
        let purged = run(&db, "PURGE FROM t WHERE name = 'Bob'").rows_affected();
        assert_eq!(purged, 1, "one Bob was there");
        let others: Vec<_> = told.iter().copied().filter(|name| *name != "Bob").collect();
        assert_eq!(
            names_told(&db, "t"),
            names(&others),
            "{when}, saved of {told:?}: Bob's event goes, and Ann's stays: she is not Bob"
        );
        assert!(kept_names(&db, "t", 17).is_empty(), "Bob's version goes");
        assert_eq!(rows(&db, "SELECT name FROM t"), [[support::text("Cid")]]);
    }
}

/// The saved events leave `secret` out and tell the name, which never changes. A PURGE that names
/// both takes Bob's event, whose secret it cannot read there, and leaves Ann's under the same key:
/// whatever her secret was, she is not Bob. So it is also when hers is the only event.
#[test]
fn a_purge_leaves_an_event_that_tells_another_name_though_it_omits_the_secret() {
    for bob_told in [true, false] {
        let db = open(&folder(&format!("purge-event-without-secret-{bob_told}")));
        db.run_all(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT IMMUTABLE, \
             secret TEXT NOT IN EVENTS) HISTORY CURRENT ONLY SYNC OFF",
            "CREATE SINK pending TYPE callback",
        ]);
        route_to_pending(&db, "changed", "UPDATE ON t");
        db.run_all(&[
            "INSERT INTO t VALUES (17, 'Ann', 'a')",
            "UPDATE t SET secret = 'b' WHERE id = 17",
            "DELETE FROM t WHERE id = 17",
            "ALTER TABLE t SET HISTORY ALL",
            "INSERT INTO t VALUES (17, 'Bob', 'x')",
        ]);
        if bob_told {
            run(&db, "UPDATE t SET secret = 'x' WHERE id = 17");
        }
        db.run_all(&[
            "DELETE FROM t WHERE id = 17",
            "INSERT INTO t VALUES (17, 'Cid', 'c')",
        ]);
        let told = if bob_told {
            &["Bob", "Ann"][..]
        } else {
            &["Ann"]
        };
        let told: Vec<_> = told.iter().copied().map(support::text).collect();
        assert_eq!(names_told(&db, "t"), told);
        let purged = run(&db, "PURGE FROM t WHERE name = 'Bob' AND secret = 'x'").rows_affected();
        assert_eq!(purged, 1, "one Bob was there");
        assert_eq!(
            names_told(&db, "t"),
            [support::text("Ann")],
            "Bob has an event: {bob_told}. His goes, and Ann's, which tells her name, stays"
        );
        assert!(kept_names(&db, "t", 17).is_empty(), "Bob's versions go");
        assert_eq!(rows(&db, "SELECT name FROM t"), [[support::text("Cid")]]);
    }
}

/// One row was named Ann first and Bob since, and its saved events leave `secret` out. When the row,
/// or a kept version of it, tells that it is the one a PURGE names, all of its events go, also the
/// one that says Ann: they are the erased row's. Where nothing but the events is left, each speaks
/// for itself: the one that says Bob goes, for its secret may be the one named, and the one that
/// says Ann stays.
#[test]
fn a_purge_of_a_renamed_row_takes_the_events_under_its_earlier_name() {
    let delete = "DELETE FROM t WHERE id = 17";
    let another = "INSERT INTO t VALUES (17, 'Cid', 'c')";
    for (keeps, since, left) in [
        ("HISTORY ALL", &[][..], &[][..]),
        ("HISTORY CURRENT ONLY", &[], &[]),
        ("HISTORY ALL", &[delete], &[]),
        ("HISTORY ALL", &[delete, another], &["Cid"]),
        ("HISTORY CURRENT ONLY", &[delete], &["Ann"]),
    ] {
        let what = format!("{keeps}, then {since:?}");
        let db = open(&folder(&format!(
            "purge-renamed-{}-{}",
            keeps.len(),
            since.len()
        )));
        db.run_all(&[
            &format!(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, \
                 secret TEXT NOT IN EVENTS) {keeps} SYNC OFF"
            ),
            "CREATE SINK pending TYPE callback",
        ]);
        route_to_pending(&db, "made", "INSERT ON t");
        route_to_pending(&db, "changed", "UPDATE ON t");
        db.run_all(&[
            "INSERT INTO t VALUES (17, 'Ann', 'x')",
            "UPDATE t SET name = 'Bob' WHERE id = 17",
        ]);
        assert_eq!(names_told(&db, "t"), ["Bob", "Ann"].map(support::text));
        db.run_all(since);
        let affected = run(&db, "PURGE FROM t WHERE name = 'Bob' AND secret = 'x'").rows_affected();
        assert_eq!(
            names_told(&db, "t"),
            left.iter().copied().map(support::text).collect::<Vec<_>>(),
            "{what}: every event of the row that is known to be the named one goes"
        );
        if left != ["Ann"] {
            assert_eq!(affected, 1, "{what}: one row, whatever it was named");
        }
        assert!(kept_names(&db, "t", 17).is_empty(), "{what}");
        assert_eq!(
            support::int(&db, "SELECT COUNT(*) FROM t WHERE name <> 'Cid'"),
            0,
            "{what}"
        );
    }
}

/// Child 10 was Ann's and is deleted; all it left is its vectors in the index, which a PURGE clears
/// and nobody reads. So nothing is followed from them: grandchild 100, deleted too, is named by no
/// statement here and keeps its version and its event: whether Ann lives with another child, or is
/// gone and Bob has her key or nobody; in whichever order the vector columns stand; and when child
/// 10 itself is purged by its key.
#[test]
fn a_purge_follows_nothing_from_the_vectors_a_deleted_child_left() {
    let told = "w VECTOR(2) PARTITION_KEY (p) INDEXING_THRESHOLD 1000 COMPACTION NONE";
    let plain = "v VECTOR(2) INDEXING_THRESHOLD 1000 COMPACTION NONE";
    for (order, vectors) in [("told first", [told, plain]), ("told last", [plain, told])] {
        for parent in ["key is free", "key is Bob's", "Ann lives"] {
            let what = format!("{order}, {parent}");
            let name = what.replace(|c: char| !c.is_ascii_alphanumeric(), "-");
            let db = open(&folder(&format!("purge-left-child-{name}")));
            let vectors = vectors.join(", ");
            db.run_all(&[
                "SET UNINDEXED_VECTOR_LIMIT 1",
                "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)",
                &format!(
                    "CREATE TABLE c (id INTEGER PRIMARY KEY, {vectors}, \
                     p INTEGER NOT NULL REFERENCES p(id) FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF"
                ),
                "CREATE TABLE g (id INTEGER PRIMARY KEY, name TEXT, \
                 c INTEGER REFERENCES c(id) FOLLOWS PARENT PURGE)",
                "CREATE SINK pending TYPE callback",
            ]);
            route_to_pending(&db, "g_made", "INSERT ON g");
            db.run_all(&[
                "INSERT INTO p VALUES (1, 'Ann'), (2, 'Lee')",
                "INSERT INTO c (id, p, v, w) VALUES (10, 1, [1.0, 0.0], [1.0, 0.0])",
                "INSERT INTO c (id, p, v, w) VALUES (11, 2, [0.0, 1.0], [0.0, 1.0])",
                "INSERT INTO g VALUES (100, 'of 10', 10), (101, 'of 11', 11)",
            ]);
            let lives = parent == "Ann lives";
            if lives {
                run(
                    &db,
                    "INSERT INTO c (id, p, v, w) VALUES (12, 1, [1.0, 1.0], [1.0, 1.0])",
                );
            }
            db.finish_background_work().unwrap();
            db.run_all(&[
                "DELETE FROM g WHERE id = 100",
                "DELETE FROM c WHERE id = 10",
            ]);
            if !lives {
                run(&db, "DELETE FROM p WHERE id = 1");
            }
            if parent == "key is Bob's" {
                run(&db, "INSERT INTO p VALUES (1, 'Bob')");
            }
            for (purge, purged) in [
                ("PURGE FROM p WHERE name = 'Ann'", 1 + u64::from(lives)),
                ("PURGE FROM c WHERE id = 10", 0),
            ] {
                let affected = run(&db, purge).rows_affected();
                assert_eq!(
                    affected, purged,
                    "{what}: {purge} counts Ann and her living child, and no leftover vector"
                );
                assert_eq!(
                    kept_names(&db, "g", 100),
                    [support::text("of 10")],
                    "{what}: {purge} names nothing of grandchild 100"
                );
                assert_eq!(
                    names_told(&db, "g"),
                    ["of 11", "of 10"].map(support::text),
                    "{what}: {purge} leaves the events of both grandchildren"
                );
            }
            assert_eq!(ids(&db, "SELECT id FROM c"), [11], "{what}");
            assert_eq!(ids(&db, "SELECT id FROM g"), [101], "{what}");
            for column in ["v", "w"] {
                let nearest = format!("SELECT id FROM c ORDER BY {column} <=> [1.0, 0.0] LIMIT 5");
                assert_eq!(
                    ids(&db, &nearest),
                    [11],
                    "{what}: the living child is found"
                );
            }
        }
    }
}

/// A PURGE route is told of each erased row, one that another deleted row followed under its key
/// too; only while a living row has the key is it not told, as the event would name that row.
#[test]
fn a_purge_route_is_told_of_an_earlier_row_whose_key_is_free() {
    for (living, notices) in [(false, 1), (true, 0)] {
        let db = open(&folder(&format!("purge-notice-earlier-{living}")));
        db.run_all(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE SINK pending TYPE callback",
        ]);
        route_to_pending(&db, "erased", "PURGE ON t");
        db.run_all(&[
            "INSERT INTO t VALUES (17, 'Ann')",
            "DELETE FROM t WHERE id = 17",
            "INSERT INTO t VALUES (17, 'Bob')",
        ]);
        if !living {
            run(&db, "DELETE FROM t WHERE id = 17");
        }
        assert_eq!(
            run(&db, "PURGE FROM t WHERE name = 'Ann'").rows_affected(),
            1
        );
        assert!(!kept_names(&db, "t", 17).contains(&support::text("Ann")));
        let told = purge_notices(&db, "t");
        assert_eq!(
            told.len(),
            notices,
            "one row was erased; a living row has its key: {living}"
        );
        assert_eq!(
            run(&db, "PURGE FROM t WHERE name = 'Bob'").rows_affected(),
            1
        );
        // His key goes whole, and Ann's notice with it.
        let mut own = purge_notices(&db, "t");
        own.retain(|notice| !told.contains(notice));
        assert_eq!(own.len(), 1, "and Bob's own erase is told");
    }
}

/// A word index knows only the row that a key has now. A PURGE also erases the earlier ones.
#[test]
fn a_purge_by_words_takes_the_earlier_row_of_a_key_in_use_again() {
    let db = open(&folder("purge-words-key-again"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE INDEX by_words ON t USING words (name)",
        "INSERT INTO t VALUES (16, 'Cy Hill'), (17, 'Ann Lee')",
        "DELETE FROM t WHERE id = 17",
        "INSERT INTO t VALUES (17, 'Bob Lee')",
    ]);
    // For a few rows the index is not asked.
    for id in 100..300 {
        run(&db, &format!("INSERT INTO t VALUES ({id}, 'Di Moss')"));
    }
    assert_eq!(kept_names(&db, "t", 17), [support::text("Ann Lee")]);
    let purged = run(&db, "PURGE FROM t WHERE name @@ 'ann'");
    assert_eq!(purged.rows_affected(), 1, "the one row that had the word");
    assert_eq!(kept_names(&db, "t", 17), [], "the earlier row is erased");
    let found = ids(&db, "SELECT id FROM t WHERE name @@ 'lee'");
    assert_eq!(found, [17], "the row that has the key now keeps its words");
}

/// One row from its INSERT to its DELETE. A key used again starts another.
struct Life {
    table: usize,
    id: i64,
    /// The life its reference names, as a place in the list of lives.
    parent: Option<usize>,
    name: String,
    living: bool,
    versions: usize,
    events: usize,
}

/// `p`, its children `c`, which have two vectors and save no event, and their children `g`, whose
/// keys are used again and again. One vector tells the parent by its `PARTITION_KEY`; it is
/// declared first for every other seed. Each table is kept in the engine and as a list of lives.
struct Family {
    db: Database,
    random: support::Fixed,
    keeps: [bool; 3],
    lives: Vec<Life>,
    what: String,
}

const TABLES: [&str; 3] = ["p", "c", "g"];

impl Family {
    fn new(seed: i64) -> Family {
        let db = open(&folder(&format!("purge-model-{seed}")));
        // No step builds the index anew, so what a deleted child left in it stays there.
        let until = "INDEXING_THRESHOLD 1000 COMPACTION NONE";
        let plain = format!("v VECTOR(2) {until}");
        let told = format!("w VECTOR(2) PARTITION_KEY (p) {until}");
        let vectors = match seed % 2 {
            0 => format!("{plain}, {told}"),
            _ => format!("{told}, {plain}"),
        };
        let tx = db.transaction().unwrap();
        tx.run_all(&[
            "SET UNINDEXED_VECTOR_LIMIT 1",
            "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT, n INTEGER) SYNC OFF",
            &format!(
                "CREATE TABLE c (id INTEGER PRIMARY KEY, name TEXT, n INTEGER, {vectors}, \
                 p INTEGER NOT NULL REFERENCES p(id) FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF"
            ),
            "CREATE TABLE g (id INTEGER PRIMARY KEY, name TEXT, n INTEGER, \
             c INTEGER REFERENCES c(id) FOLLOWS PARENT PURGE) SYNC OFF",
            "CREATE SINK pending TYPE callback",
        ]);
        for table in ["p", "g"] {
            for when in ["INSERT", "UPDATE", "DELETE"] {
                let name = format!("{when}_{table}").to_lowercase();
                route_to_pending(&tx, &name, &format!("{when} ON {table}"));
            }
        }
        route_to_pending(&tx, "purge_g", "PURGE ON g");
        tx.commit().unwrap();
        Family {
            db,
            random: support::Fixed::seeded(seed),
            keeps: [true, false, true],
            lives: Vec::new(),
            what: String::new(),
        }
    }

    fn below(&mut self, bound: usize) -> usize {
        self.random.below(bound as u64) as usize
    }

    /// One of the lives for which `of` is true, if there is one.
    fn one(&mut self, of: impl Fn(&[Life], usize) -> bool) -> Option<usize> {
        let all: Vec<_> = (0..self.lives.len())
            .filter(|at| of(&self.lives, *at))
            .collect();
        (!all.is_empty()).then(|| all[self.below(all.len())])
    }

    fn run(&mut self, sql: String) -> u64 {
        let changed = run(&self.db, &sql).rows_affected();
        self.what += &format!("{sql};\n");
        changed
    }

    fn insert(&mut self, table: usize) {
        let next = self.lives.len();
        let id = if table == 1 {
            next as i64
        } else {
            self.below(2) as i64
        };
        if (self.lives.iter()).any(|life| life.living && (life.table, life.id) == (table, id)) {
            return;
        }
        let name = format!("{}{next}", TABLES[table]);
        let parent = match table {
            0 => None,
            _ => match self.one(|all, at| all[at].living && all[at].table == table - 1) {
                None => return,
                some => some,
            },
        };
        let reference = parent.map(|at| self.lives[at].id).unwrap_or_default();
        self.run(match table {
            0 => format!("INSERT INTO p VALUES ({id}, '{name}', 0)"),
            1 => format!(
                "INSERT INTO c (id, name, n, v, w, p) \
                 VALUES ({id}, '{name}', 0, [1.0, {next}.0], [{next}.0, 1.0], {reference})"
            ),
            _ => format!("INSERT INTO g VALUES ({id}, '{name}', 0, {reference})"),
        });
        self.lives.push(Life {
            table,
            id,
            parent,
            name,
            living: true,
            versions: 0,
            events: usize::from(table != 1),
        });
    }

    /// An UPDATE of a living row, or a DELETE of one that no living row references.
    fn change(&mut self, delete: bool) {
        let table = [0, 1, 1, 2, 2, 2][self.below(6)];
        let named = |all: &[Life], at| all.iter().any(|l| l.living && l.parent == Some(at));
        let Some(at) = self
            .one(|all, at| all[at].living && all[at].table == table && !(delete && named(all, at)))
        else {
            return;
        };
        let (table, id) = (self.lives[at].table, self.lives[at].id);
        let name = TABLES[table];
        self.run(if delete {
            format!("DELETE FROM {name} WHERE id = {id}")
        } else {
            let vector = if table == 1 { ", v = [2.0, 3.0]" } else { "" };
            format!("UPDATE {name} SET n = n + 1{vector} WHERE id = {id}")
        });
        let life = &mut self.lives[at];
        life.living = !delete;
        life.versions += usize::from(self.keeps[table]);
        life.events += usize::from(table != 1);
    }

    fn change_history(&mut self) {
        let table = [1, 2, 2, 2][self.below(4)];
        self.keeps[table] = !self.keeps[table];
        let keeps = if self.keeps[table] {
            "ALL"
        } else {
            "CURRENT ONLY"
        };
        self.run(format!("ALTER TABLE {} SET HISTORY {keeps}", TABLES[table]));
        if !self.keeps[table] {
            let of = |life: &&mut Life| life.table == table;
            self.lives
                .iter_mut()
                .filter(of)
                .for_each(|life| life.versions = 0);
        }
    }

    /// The lives under the key of `at` that go with it: all that the key has left when `at` is
    /// the row that has it, or no row has it and `at` left its newest version; else `at` alone.
    fn under_key(&self, at: usize) -> Vec<usize> {
        let life = &self.lives[at];
        let same = |other: &Life| (other.table, other.id) == (life.table, life.id);
        let later = &self.lives[at + 1..];
        let last = !(later.iter()).any(|other| same(other) && (other.living || other.versions > 0));
        let whole = life.living || last && life.versions > 0;
        (0..self.lives.len())
            .filter(|other| *other == at || whole && same(&self.lives[*other]))
            .collect()
    }

    /// A PURGE by the name of one life or, where no other had it, its key; or by a name no row ever
    /// had. It takes that life, if a row, a version or an event of it is there, and all that name
    /// what it takes. A deleted child that left its vectors alone is not there: nothing goes for
    /// its sake.
    fn purge(&mut self) {
        let there = |life: &Life| life.living || life.versions + life.events > 0;
        let picked = match self.below(12) {
            0 => self.one(|all, at| all[at].living),
            1..5 => self.one(|all, at| there(&all[at]) && !all[at].living),
            5..8 => self.one(|all, at| all[at].table == 1 && !there(&all[at])),
            _ => None,
        };
        let table = match picked {
            Some(at) => self.lives[at].table,
            None => [0, 0, 1, 2][self.below(4)],
        };
        let by_key = table == 1 && self.below(4) > 0;
        let condition = match picked {
            Some(at) if by_key => format!("id = {}", self.lives[at].id),
            Some(at) => format!("name = '{}'", self.lives[at].name),
            None => "name = 'nobody'".into(),
        };
        let picked = picked.filter(|at| there(&self.lives[*at]));
        let mut selected: Vec<usize> = picked.into_iter().collect();
        let mut next = 0;
        while let Some(&at) = selected.get(next) {
            let children = (0..self.lives.len()).filter(|child| {
                self.lives[*child].parent == Some(at) && there(&self.lives[*child])
            });
            selected.extend(children);
            next += 1;
        }
        let taken: Vec<usize> = selected.iter().flat_map(|at| self.under_key(*at)).collect();

        let told = purge_notices(&self.db, "g");
        let erased = self.run(format!("PURGE FROM {} WHERE {condition}", TABLES[table]));
        if table == 2 {
            let what = &self.what;
            assert_eq!(erased, selected.len() as u64, "{what}rows erased, by name");
            let another = picked.is_some_and(|at| {
                let id = self.lives[at].id;
                (self.lives.iter().enumerate()).any(|(other, life)| {
                    other != at && life.living && (life.table, life.id) == (2, id)
                })
            });
            // A key that goes whole takes its earlier notices with it, so the new ones are counted.
            let mut notices = purge_notices(&self.db, "g");
            notices.retain(|notice| !told.contains(notice));
            assert_eq!(
                notices.len(),
                if another { 0 } else { selected.len() },
                "{what}a purge route is told of the row, unless another has its key"
            );
        }
        for at in taken {
            let life = &mut self.lives[at];
            (life.living, life.versions, life.events) = (false, 0, 0);
        }
        self.compare();
    }

    /// Asserts that rows, kept versions and saved events are those of the lives.
    fn compare(&self) {
        let what = &self.what;
        let sorted = |mut names: Vec<String>| {
            names.sort();
            names
        };
        let read = |names: Vec<Value>| {
            let name = |name| match name {
                Value::Text(name) => name,
                other => panic!("{other:?} is no name"),
            };
            sorted(names.into_iter().map(name).collect())
        };
        for column in ["v", "w"] {
            let sql = format!("SELECT name FROM c ORDER BY {column} <=> [1.0, 1.0] LIMIT 1000");
            let of = self
                .lives
                .iter()
                .filter(|life| life.table == 1 && life.living);
            assert_eq!(
                read(rows(&self.db, &sql).concat()),
                sorted(of.map(|life| life.name.clone()).collect()),
                "{what}rows of c that a search by {column} finds"
            );
        }
        for (table, called) in TABLES.into_iter().enumerate() {
            let expected = |count: &dyn Fn(&Life) -> usize| {
                let of = self.lives.iter().filter(|life| life.table == table);
                sorted(
                    of.flat_map(|life| std::iter::repeat_n(life.name.clone(), count(life)))
                        .collect(),
                )
            };
            let living = rows(&self.db, &format!("SELECT name FROM {called}"));
            assert_eq!(
                read(living.concat()),
                expected(&|life| usize::from(life.living)),
                "{what}rows of {called}"
            );
            let keys: std::collections::BTreeSet<_> = (self.lives.iter())
                .filter(|life| life.table == table)
                .map(|life| life.id)
                .collect();
            let versions = keys.iter().flat_map(|id| kept_names(&self.db, called, *id));
            assert_eq!(
                read(versions.collect()),
                expected(&|life| life.versions),
                "{what}versions of {called}"
            );
            assert_eq!(
                read(names_told(&self.db, called)),
                expected(&|life| life.events),
                "{what}events of {called}"
            );
        }
    }
}

/// After random inserts, updates, deletes, changes of history and steps of the index, over keys
/// used again, each PURGE by a name or a key takes the row it names and the rows under it: every
/// other row, version, event and living vector is there, as a plain list of the rows that were
/// tells it.
fn check_purges_against_a_plain_list(seeds: std::ops::RangeInclusive<i64>) {
    for seed in seeds {
        let mut family = Family::new(seed);
        for _ in 0..150 {
            match family.below(34) {
                at @ 0..10 => family.insert([0, 1, 1, 2, 2, 2, 2, 2, 2, 2][at]),
                10 => family.change(false),
                11..20 => family.change(true),
                20..23 => family.change_history(),
                23..28 => {
                    family.db.finish_background_work().unwrap();
                }
                _ => family.purge(),
            }
        }
        family.compare();
        family.db.verify().expect("the store agrees with itself");
    }
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_1() {
    check_purges_against_a_plain_list(1..=10);
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_2() {
    check_purges_against_a_plain_list(11..=20);
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_3() {
    check_purges_against_a_plain_list(21..=30);
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_4() {
    check_purges_against_a_plain_list(31..=40);
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_5() {
    check_purges_against_a_plain_list(41..=50);
}

#[test]
fn a_purge_takes_what_a_plain_list_of_rows_says_it_takes_part_6() {
    check_purges_against_a_plain_list(51..=60);
}
