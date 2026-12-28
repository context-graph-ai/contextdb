//! Callbacks need a Rust host; no existing test exercises their commit or cascade rules.
mod support;
use support::workev;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use contextdb::{
    DatabaseOpenOptions, Error, InSave, IssuedSubject, Principal, RowOperation, ScopedDatabase,
    SinkError, SinkEvent, Subject, TriggerContext, Value, params,
};
use support::*;
use workev::{open, open_with, reopen};

const RECORDS: [&str; 3] = ["entities", "incidents", "notifications"];

#[test]
fn trigger_writes_and_the_firing_rows_commit_or_roll_back_together() {
    for event in [RowOperation::Insert, RowOperation::Update] {
        let updating = event == RowOperation::Update;
        let outcomes = "commit rollback refused narrowed reentry panic control rewind self streaming overtaken swap";
        for outcome in outcomes.split_whitespace() {
            let swap = outcome == "swap";
            if (matches!(outcome, "overtaken" | "streaming") && !updating) || (swap && updating) {
                continue;
            }
            let folder = folder(&format!("trigger-{event:?}-{outcome}"));
            let payload = large_text(Kind::Scattered, 1, 2048);
            let seen = Arc::new(Mutex::new(Vec::new()));
            let observed = seen.clone();
            let expected_event = event;
            let body = payload.clone();
            // Handles the code uses, made once the store is open.
            let writer: Arc<Mutex<std::sync::Weak<ScopedDatabase>>> = Default::default();
            let other: Arc<Mutex<Option<ScopedDatabase>>> = Default::default();
            let (behind, reentering) = (writer.clone(), other.clone());
            let callback = move |host: &InSave<'_>, ctx: &TriggerContext| {
                let id = ctx.values["id"].clone();
                observed.lock().unwrap().push((ctx.tx, id, ctx.operation));
                if ctx.table != "notes" || ctx.trigger_name != "derive" || swap {
                    return Ok(());
                }
                assert_eq!(ctx.operation, expected_event);
                assert_eq!(ctx.depth, 1, "sibling rows start at depth one");
                assert_eq!(ctx.values["payload"], text(&body));
                let writer = behind.lock().unwrap().upgrade().unwrap();
                let refused = std::thread::scope(|s| {
                    s.spawn(|| writer.execute("INSERT INTO parents VALUES (97)", &params! {}))
                        .join()
                        .unwrap()
                })
                .unwrap_err();
                assert!(
                    matches!(&refused, Error::CallbackActive { callback, waited_ms } if callback == "derive" && *waited_ms >= 10),
                    "a write behind a callback is refused by the limit, naming the trigger"
                );
                if outcome == "self" {
                    let e = refusal(host, "DROP TRIGGER derive");
                    assert!(
                        matches!(&e, Error::CallbackReentry { operation } if operation == "DROP TRIGGER"),
                        "a callback's own DROP TRIGGER is reentry, as SET: {e}"
                    );
                }
                let Value::Int64(pid) = ctx.values["pid"] else {
                    panic!("pid is an integer")
                };
                let parent = pid + if outcome == "refused" { 100 } else { 0 };
                host.execute(
                    "INSERT INTO parents (id) VALUES ($p)",
                    &params! { "p" => parent },
                )?;
                if let Some(other) = reentering.lock().unwrap().take() {
                    other.execute("INSERT INTO parents VALUES (99)", &params! {})?;
                }
                for table in RECORDS {
                    let sql = format!("INSERT INTO {table} (id) VALUES ($p)");
                    host.execute(&sql, &params! { "p" => parent })?;
                }
                match outcome {
                    "panic" => panic!("{}", "x".repeat(4096)),
                    "control" => {
                        host.execute("SET MEMORY_LIMIT 256M", &params! {})?;
                    }
                    "rewind" => {
                        refusal(host, "INSERT INTO parents VALUES (99), (99)");
                        refusal(host, "INSERT INTO parents VALUES (NULL)");
                    }
                    "self" | "streaming" => {
                        host.execute(
                            "UPDATE notes SET pid = 0 WHERE id = $id",
                            &params! { "id" => ctx.values["id"].clone() },
                        )?;
                    }
                    _ => {}
                }
                Ok(())
            };
            let coded = |mut options: DatabaseOpenOptions| {
                for name in ["derive", "other"] {
                    options.trigger(name, callback.clone());
                }
                options
            };
            let mut options = clock_options(Observer::new(Default::default(), 1000, false));
            options.callback_wait = Some(std::time::Duration::from_millis(10));
            let db = open_with(&folder, coded(options)).unwrap();
            let strong = Arc::new(db.scoped_with_constraints(None, None, None));
            *writer.lock().unwrap() = Arc::downgrade(&strong);
            *other.lock().unwrap() =
                (outcome == "reentry").then(|| db.scoped_with_constraints(None, None, None));
            let parents = if outcome == "narrowed" {
                "CREATE TABLE parents (id INTEGER PRIMARY KEY, label TEXT DEFAULT 'private' SCOPE_LABEL ('private'))"
            } else {
                "CREATE TABLE parents (id INTEGER PRIMARY KEY)"
            };
            run(&db, parents);
            for table in RECORDS {
                run(
                    &db,
                    &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY)"),
                );
            }
            let schema = format!(
                "CREATE TABLE notes (id INT PRIMARY KEY, pid INT REFERENCES parents(id), payload TEXT DEFAULT '{}')",
                payload.replace(char::from(39), "''")
            );
            run(&db, &schema);
            run(&db, "INSERT INTO parents (id) VALUES (0)");
            if updating || matches!(outcome, "commit" | "rewind") {
                run(&db, "INSERT INTO notes (id, pid) VALUES (1, 0), (2, 0)");
            }
            run(&db, "INSERT INTO notes (id, pid) VALUES (99, 0)");
            let tx = db.transaction().unwrap();
            let when = if updating { "UPDATE" } else { "INSERT" };
            run(&tx, &format!("CREATE TRIGGER derive ON notes WHEN {when}"));
            // Policy 31: rollback or final validation failure leaves no deliverable action.
            for when in ["INSERT", "UPDATE"] {
                run(
                    &tx,
                    &format!("CREATE EVENT TYPE changed_{when} WHEN {when} ON notes"),
                );
            }
            run(&tx, "CREATE SINK audit TYPE callback");
            for when in ["INSERT", "UPDATE"] {
                run(
                    &tx,
                    &format!("CREATE ROUTE notify_{when} EVENT changed_{when} TO audit"),
                );
            }
            let when = if updating { "INSERT" } else { "UPDATE" };
            run(&tx, &format!("CREATE TRIGGER other ON notes WHEN {when}"));
            run(&tx, "CREATE EVENT TYPE edited WHEN UPDATE ON notes");
            tx.commit().unwrap();
            let delivered = connect(&db, "audit").events;
            let refused = db
                .connect_sink("undeclared", None, |_, _, answer| answer.success())
                .err()
                .unwrap();
            assert!(matches!(refused, Error::SinkNotDeclared { .. }));
            let words = "sink not declared: undeclared; declare it with CREATE SINK";
            assert_eq!(refused.to_string(), words);
            run(&db, "DELETE FROM notes WHERE id = 99");
            assert!(seen.lock().unwrap().is_empty());
            if swap {
                run(&db, "ALTER TABLE notes ADD COLUMN slug TEXT UNIQUE");
                run(&db, "INSERT INTO notes (id, slug) VALUES (2, 'beta')");
                seen.lock().unwrap().clear();
                let tx = db.transaction().unwrap();
                run(&tx, "INSERT INTO notes (id, slug) VALUES (1, 'alpha')");
                let p = params! { "s" => serde_json::json!([null, "beta", "alpha"]) };
                tx.execute("UPDATE notes SET slug = $s ->> id", &p).unwrap();
                tx.commit().unwrap();
                assert_eq!(
                    rows(&db, "SELECT id, slug FROM notes ORDER BY id"),
                    vec![
                        vec![Value::Int64(1), text("beta")],
                        vec![Value::Int64(2), text("alpha")]
                    ]
                );
                let calls = seen.lock().unwrap();
                let order: Vec<_> = calls.iter().map(|(_, id, op)| (id, *op)).collect();
                assert_eq!(
                    order,
                    [
                        (&Value::Int64(1), RowOperation::Insert),
                        (&Value::Int64(2), RowOperation::Update),
                        (&Value::Int64(1), RowOperation::Update),
                    ]
                );
                continue;
            }
            let before = rows(&db, "SELECT * FROM notes ORDER BY id");
            let sql = if updating {
                "UPDATE notes SET pid = id + 10"
            } else {
                "INSERT INTO notes (id, pid) VALUES (1, 11), (2, 12)"
            };
            let handle = if outcome == "narrowed" {
                with_labels(&db, &["public"])
            } else {
                db.scoped_with_constraints(None, None, None)
            };
            if outcome == "reentry" {
                let error = refusal(&handle, sql);
                assert!(matches!(error, Error::ControlInCallback));
                assert_eq!(rows(&handle, "SELECT * FROM notes ORDER BY id"), before);
                assert_eq!(int(&handle, "SELECT COUNT(*) FROM parents"), 1);
                run(&handle, "INSERT INTO parents VALUES (99)");
                continue;
            }
            if outcome == "streaming" {
                assert_eq!(run(&handle, sql).rows_affected(), 2);
            } else {
                let tx = handle.transaction().expect("begin");
                if !updating && outcome == "rewind" {
                    run(&tx, "UPDATE notes SET pid = 0");
                }
                if !updating && matches!(outcome, "commit" | "rewind") {
                    run(&tx, "DELETE FROM notes");
                }
                run(&tx, sql);
                assert!(seen.lock().unwrap().is_empty(), "only fires at commit");
                if outcome == "overtaken" {
                    run(&db, "DELETE FROM notes WHERE id = 1");
                    let result = tx.commit();
                    assert!(
                        matches!(result, Err(Error::ConditionalUpdateConflict { count: 1 })),
                        "{result:?}"
                    );
                    assert!(seen.lock().unwrap().is_empty());
                    continue;
                }
                if outcome == "rollback" {
                    tx.rollback();
                } else if matches!(outcome, "panic" | "control") {
                    let error = tx.commit().unwrap_err();
                    let shown = error.to_string();
                    if outcome == "panic" {
                        let Error::TriggerCallbackFailed {
                            trigger_name,
                            panic,
                        } = error
                        else {
                            panic!("{outcome}: {shown}");
                        };
                        assert_eq!(trigger_name, "derive");
                        assert_eq!(panic, format!("{}... (4096 bytes)", "x".repeat(64)));
                        assert!(
                            shown.contains(&format!("derive: panic: {panic}")),
                            "{shown}"
                        );
                    } else {
                        assert!(matches!(error, Error::CallbackReentry { .. }), "{shown}");
                        assert!(shown.contains("refused in a callback"), "{shown}");
                    }
                } else if outcome == "refused" {
                    let result = tx.commit();
                    assert!(matches!(result, Err(Error::ParentRowMissing { .. })));
                } else if outcome == "narrowed" {
                    assert!(
                        matches!(tx.commit(), Err(Error::ScopeLabelViolation { table }) if table == "parents")
                    );
                } else {
                    tx.commit().expect("callback supplies referenced parents");
                }
            }
            let committed = matches!(outcome, "commit" | "rewind" | "self" | "streaming");
            assert!(delivered.lock().unwrap().is_empty());
            let expected = usize::from(committed) * 2;
            assert_eq!(
                db.finish_background_work().unwrap().delivered,
                Some(expected as u64)
            );
            assert_eq!(delivered.lock().unwrap().len(), expected);
            let calls = seen.lock().unwrap().clone();
            let count: usize = match outcome {
                "rollback" => 0,
                "self" if !updating => 4,
                "narrowed" | "panic" | "control" => 1,
                _ => 2,
            };
            let primary_count = calls.iter().filter(|call| call.2 == event).count();
            assert_eq!(
                (primary_count, calls.len() - primary_count),
                (count.min(2), count.saturating_sub(2))
            );
            if count >= 2 {
                assert!(calls.iter().all(|call| call.0 == calls[0].0));
                let primary: Vec<_> = calls.iter().filter(|call| call.2 == event).collect();
                assert_ne!(primary[0].1, primary[1].1, "each changed row fires once");
                if outcome == "streaming" {
                    assert!(primary.iter().any(|call| call.1 == Value::Int64(1)));
                    assert!(primary.iter().any(|call| call.1 == Value::Int64(2)));
                }
            }
            let v = |n| Value::Int64(n);
            let mut expected = if committed {
                vec![vec![v(1), v(11)], vec![v(2), v(12)]]
            } else {
                before
            };
            if matches!(outcome, "self" | "streaming") {
                expected.iter_mut().for_each(|row| row[1] = v(0));
            }
            if committed {
                expected.iter_mut().for_each(|row| row.push(text(&payload)));
            }
            if outcome == "commit" && !updating {
                run(&db, "CREATE TABLE tags (id INT PRIMARY KEY)");
                for rolled_back in [true, false] {
                    let tx = db.transaction().unwrap();
                    run(&tx, "DROP TRIGGER derive");
                    if rolled_back {
                        tx.rollback();
                    } else {
                        run(&tx, "CREATE TRIGGER derive ON tags WHEN UPDATE");
                        run(&db, "DROP TABLE tags");
                        assert!(tx.commit().is_err());
                    }
                }
                run(&db, "CREATE TABLE tags (id INT PRIMARY KEY)");
                run(&db, "INSERT INTO tags VALUES (1)");
                run(&db, "DROP TRIGGER derive");
                run(&db, "CREATE TRIGGER derive ON tags WHEN UPDATE");
                for ddl in ["DROP TRIGGER derive", "DROP TABLE tags"] {
                    let before = seen.lock().unwrap().len();
                    run(&db, "UPDATE tags SET id = id");
                    assert_eq!(seen.lock().unwrap().len(), before + 1);
                    let tx = db.transaction().unwrap();
                    run(&tx, ddl);
                    if ddl == "DROP TRIGGER derive" {
                        run(&tx, "CREATE TRIGGER derive ON tags WHEN UPDATE");
                    }
                    tx.commit().unwrap();
                }
            }
            drop((handle, strong));
            close(db);
            let db = open_with(&folder, coded(DatabaseOpenOptions::default())).unwrap();
            assert_eq!(rows(&db, "SELECT * FROM notes ORDER BY id"), expected);
            let parents = int(&db, "SELECT COUNT(*) FROM parents");
            assert_eq!(parents, if committed { 3 } else { 1 });
            for table in RECORDS {
                let records = int(&db, &format!("SELECT COUNT(*) FROM {table}"));
                assert_eq!(
                    records,
                    parents - 1,
                    "{table} commit or vanish with the firing row"
                );
            }
        }
    }
}

#[test]
fn callback_writes_fire_triggers_through_the_cap_and_refuse_the_whole_commit_beyond_it() {
    for extra in [-1_i64, 0, 1] {
        let folder = folder(&format!("trigger-depth-{extra}"));
        let cap = 16_u32;
        let end = i64::from(cap) + extra;
        let depths = Arc::new(Mutex::new(Vec::new()));
        let observed = depths.clone();
        let mut options = DatabaseOpenOptions::default();
        options.trigger("next", move |host, ctx| {
            observed.lock().unwrap().push(ctx.depth);
            let Value::Int64(id) = ctx.values["id"] else {
                panic!("id is an integer")
            };
            assert_eq!(i64::from(ctx.depth), id);
            if id < end {
                host.execute(
                    "INSERT INTO chain VALUES ($id)",
                    &params! { "id" => id + 1 },
                )?;
            }
            Ok(())
        });
        options.trigger("lone", |_, _| Ok(()));
        options.trigger("kin", |_, _| Ok(()));
        let open = || open_with(&folder, options.clone()).expect("open the store for writing");
        let reopen = |db| {
            close(db);
            open()
        };
        let db = open();
        run(&db, "CREATE TABLE chain (id INTEGER PRIMARY KEY)");
        run(&db, "CREATE TRIGGER next ON chain WHEN INSERT");
        let result = db.execute("INSERT INTO chain VALUES (1)", &params! {});
        if extra > 0 {
            assert!(
                matches!(result, Err(Error::TriggerCascadeDepthExceeded { trigger_name, depth })
                if trigger_name == "next" && depth == cap + 1)
            );
        } else {
            result.expect("every depth through the cap commits");
        }
        assert_eq!(
            *depths.lock().unwrap(),
            (1..=cap.min(end as u32)).collect::<Vec<_>>()
        );
        let expected = if extra > 0 { 0 } else { end };
        run(&db, "DROP TRIGGER next");
        let db = reopen(db);
        assert_eq!(int(&db, "SELECT COUNT(*) FROM chain"), expected);
        if extra == 0 {
            // Opened without code, a table whose only trigger has no code refuses ordinary
            // writes at the statement, both inside and outside a transaction.
            run(&db, "CREATE TRIGGER lone ON chain WHEN INSERT");
            run(&db, "CREATE TABLE plain (id INTEGER PRIMARY KEY)");
            run(&db, "CREATE TABLE parent (id INTEGER PRIMARY KEY)");
            let kid = "pid INTEGER REFERENCES parent(id) FOLLOWS PARENT PURGE";
            run(
                &db,
                &format!("CREATE TABLE kid (id INTEGER PRIMARY KEY, {kid})"),
            );
            run(&db, "CREATE TRIGGER kin ON kid WHEN INSERT");
            run(&db, "INSERT INTO parent VALUES (1)");
            run(&db, "INSERT INTO kid VALUES (1, 1)");
            close(db);
            let mut bare = DatabaseOpenOptions::default();
            bare.without_code();
            let db = open_with(&folder, bare).unwrap();
            let delete = "DELETE FROM chain WHERE id = 1";
            let unready = |e: Error| matches!(e, Error::CallbackMissing { .. });
            assert!(unready(refusal(&db, delete)));
            run(&db, "PURGE FROM chain WHERE id = 3");
            assert_eq!(int(&db, "SELECT COUNT(*) FROM chain WHERE id = 3"), 0);
            assert!(
                unready(refusal(&db.transaction().unwrap(), delete)),
                "at the statement"
            );
            run(&db, "INSERT INTO plain VALUES (1)");
            assert_eq!(
                int(&db, "SELECT COUNT(*) FROM chain WHERE id = 1"),
                1,
                "the row survives"
            );
            let none = refusal(&db, "UPDATE kid SET pid = 1 WHERE false");
            assert!(unready(none), "a write of no row");
            // A purge can reach a triggered child without its callback.
            run(&db, "PURGE FROM parent");
            let counts = ["parent", "kid"].map(|t| int(&db, &format!("SELECT COUNT(*) FROM {t}")));
            assert_eq!(counts, [0, 0], "the parent and child rows are erased");
            run(&db, "INSERT INTO parent VALUES (1)");
            // A drop and a row write never share a transaction; a rolled-back drop keeps the
            // refusal, and a committed one ends it.
            let write = "INSERT INTO kid VALUES (2, 1)";
            let tx = db.transaction().unwrap();
            run(&tx, "DROP TRIGGER kin");
            assert!(matches!(refusal(&tx, write), Error::MixedSchemaAndRowWrite));
            tx.rollback();
            assert!(
                unready(refusal(&db, write)),
                "the rolled-back drop left the trigger"
            );
            run(&db, "DROP TRIGGER kin");
            run(&db, write);
            let db = reopen(db);
            let tx = db.transaction().unwrap();
            run(&tx, "DELETE FROM chain WHERE id = 2");
            tx.commit().unwrap();
            run(&db, delete);
        }
    }
}

#[test]
fn a_sink_is_delivered_to_once_for_each_event() {
    // Runnable sinks bypass pending work; deletes keep defaults; JSON stays inside the limit.
    for case in "delivered transient uncertain skipped pending denied dropped replacement
                    connected starved settled evolved json json12"
        .split_whitespace()
    {
        let folder = folder(&format!("delivery-{case}"));
        let db = if case == "settled" {
            contextdb::Database::open(&folder).unwrap()
        } else {
            open(&folder)
        };
        run(&db, GRANTS);
        run(
            &db,
            "CREATE TABLE notices (id INT PRIMARY KEY,
                  acl_id UUID ACL REFERENCES acl_grants(acl_id), lane TEXT DEFAULT 'a', doc JSON)",
        );
        let when = ["INSERT", "DELETE"][usize::from(case == "evolved")];
        let sql = format!("CREATE EVENT TYPE added WHEN {when} ON notices INCLUDE (doc)");
        run(&db, &sql);
        run(&db, "CREATE SINK outgoing TYPE callback");
        let route = "CREATE ROUTE notify EVENT added TO outgoing WHERE lane IN ('a')";
        run(&db, route);
        if case == "starved" {
            run(&db, "CREATE SINK absent TYPE callback");
            let route = "CREATE ROUTE backlog EVENT added TO absent WHERE lane IN ('b')";
            run(&db, route);
            let rows: Vec<_> = (1..=300).map(|id| format!("(-{id}, 'b')")).collect();
            let sql = format!("INSERT INTO notices (id, lane) VALUES {}", rows.join(","));
            run(&db, &sql);
        }
        if case == "settled" {
            let (sent, received) = std::sync::mpsc::channel();
            let _connected = db
                .connect_sink("outgoing", None, move |_, event, answer| {
                    if event.values()["id"] != Value::Int64(1) {
                        return answer.skip("bad");
                    }
                    sent.send(event.event_id).unwrap();
                    answer.success()
                })
                .unwrap();
            let refused: String = (1..=256).map(|id| format!("(-{id}),")).collect();
            run(
                &db,
                &format!("INSERT INTO notices (id) VALUES {refused}(1)"),
            );
            // Row 1 is the commit's last row event, after the 256 the sink refused.
            let event = received.recv().expect("worker continues");
            assert_eq!(event.index(), 256);
            continue;
        }
        if case == "replacement" {
            replacing_a_sink_repeats_the_event_in_flight(&db);
            continue;
        }
        if case == "connected" {
            a_connection_disconnects_only_its_own_code(&db);
            continue;
        }
        let (measured, measurement) = std::sync::mpsc::channel();
        let charged = Arc::new(Mutex::new((0, None::<ScopedDatabase>)));
        let attempts = Arc::new(Mutex::new(Vec::<SinkEvent>::new()));
        let register = |db: &contextdb::Database, case: &'static str| {
            let seen = attempts.clone();
            let charge = charged.clone();
            let measured = measured.clone();
            charged.lock().unwrap().1 = Some(db.scoped_with_constraints(None, None, None));
            let contexts = (case == "denied").then(|| context_set(&[]));
            let _connected = db
                .scoped_with_constraints(contexts, None, None)
                .connect_sink("outgoing", None, move |_, event, answer| {
                    let mut charge = charge.lock().unwrap();
                    charge.0 = charge.1.as_ref().unwrap().memory_used().unwrap();
                    measured.send(()).unwrap();
                    seen.lock().unwrap().push(event.clone());
                    match case {
                        "transient" | "json" | "json12" => {
                            answer.failure(SinkError::Transient("retry".into()))
                        }
                        "uncertain" => answer.failure(SinkError::OutcomeUncertain("retry".into())),
                        "skipped" => answer.skip("refused"),
                        _ => answer.success(),
                    }
                })
                .unwrap();
        };
        if case != "pending" {
            register(&db, case);
        }
        // Policy 31: commit preserves pending work without invoking the external handler.
        let count = if case == "delivered" { 257 } else { 1 };
        let bytes = if case == "json12" { 3 << 20 } else { 2 << 20 };
        let doc = Value::Json(serde_json::json!("x".repeat(bytes)));
        let json = case.starts_with("json");
        if json {
            run(&db, "SET EVENT_INLINE_LIMIT UNLIMITED");
        }
        if json {
            run(&db, "SET MEMORY_LIMIT 64M");
        }
        let baseline = used(&db) as u64;
        let skipped = db.transaction().unwrap();
        let rows: Vec<_> = (1..=count).map(|id| format!("({id}, $doc)")).collect();
        let sql = format!("INSERT INTO notices (id, doc) VALUES {}", rows.join(","));
        let value = if json { doc.clone() } else { Value::Null };
        let result = db.execute(&sql, &params! { "doc" => value }).unwrap();
        let ceiling = baseline + 2 * bytes as u64 + (1 << 20);
        assert!(!json || result.peak_bytes().unwrap() <= ceiling);
        let mut commits = vec![watermark(&db); count as usize];
        skipped.rollback();
        if case == "evolved" {
            let sql = "ALTER TABLE notices ADD COLUMN status TEXT DEFAULT 'open'";
            run(&db, sql);
            run(&db, "DELETE FROM notices WHERE id = 1");
            commits[0] = watermark(&db);
        }
        if json {
            let huge = Value::Json(serde_json::json!(vec![serde_json::json!({}); 100_000]));
            let sql = "INSERT INTO notices (id, doc) VALUES (2, $doc)";
            let refused = db.execute(sql, &params! { "doc" => huge });
            assert!(matches!(refused, Err(Error::MemoryLimitExceeded { .. })));
        }
        if case == "dropped" {
            run(&db, "DROP TABLE notices");
        }
        assert!(attempts.lock().unwrap().is_empty());
        let success = ["delivered", "starved", "evolved"].contains(&case);
        if json {
            // Measure one delivery without stacks leased to concurrent engine jobs.
            db.step_background_work().unwrap();
            measurement.recv().unwrap();
        }
        let pass = db.finish_background_work().unwrap();
        let ceiling = baseline + bytes as u64 + (1 << 20);
        assert!(!json || charged.lock().unwrap().0 <= ceiling);
        assert!(case != "dropped" || pass.deferred_deliveries == Some(0));
        assert!(case != "starved" || pass.deferred_deliveries == Some(300));
        let first = count as u64;
        assert_eq!(pass.delivered, Some(if success { first } else { 0 }));
        let attempted =
            usize::from(!matches!(case, "pending" | "denied" | "dropped")) * first as usize;
        assert_eq!(attempts.lock().unwrap().len(), attempted);
        if matches!(case, "pending" | "transient" | "uncertain" | "skipped") {
            let metrics = db.sink_metrics("outgoing").unwrap();
            assert_eq!(metrics.waiting, u64::from(!success && case != "skipped"));
            assert_eq!(metrics.delivered, Some(u64::from(success)));
            assert_eq!(metrics.uncertain, u64::from(case == "uncertain"));
            let sinks = support::shown(&db, "SHOW SINKS");
            assert_eq!(
                sinks[0]["skipped"],
                Value::Int64(i64::from(case == "skipped"))
            );
            let status = db.event_bus_status().unwrap();
            assert_eq!(status.event_types[0].name, "added");
            assert_eq!(status.sinks[0].metrics, metrics);
            assert_eq!(status.sinks[0].connected, Some(case != "pending"));
            assert_eq!(status.routes[0].sink, "outgoing");
        }
        // K9: delivered disappears, skipped is terminal, other cases stay pending.
        charged.lock().unwrap().1.take();
        let db = reopen(db, &folder);
        register(&db, "delivered");
        let retry = matches!(case, "transient" | "uncertain" | "pending") || json;
        let delivered = db.finish_background_work().unwrap().delivered;
        assert_eq!(delivered, Some(u64::from(retry)));
        assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
        if case != "dropped" {
            let kept = count + 300 * i64::from(case == "starved") - i64::from(case == "evolved");
            assert_eq!(int(&db, "SELECT COUNT(*) FROM notices"), kept);
        }
        charged.lock().unwrap().1.take();
        let calls = attempts.lock().unwrap();
        assert_eq!(calls.len(), attempted + usize::from(retry));
        for (index, event) in calls.iter().enumerate() {
            assert_eq!(event.route, "notify");
            assert_eq!(event.event_type, "added");
            assert_eq!(event.table(), "notices");
            let default = Value::Text("open".into());
            assert!(case != "evolved" || event.values()["status"] == default);
            assert!(!json || event.values()["doc"] == doc);
            let row = if count > 256 { index as i64 + 1 } else { 1 };
            assert_eq!(event.values()["id"], Value::Int64(row));
            assert_eq!(event.event_id.commit(), commits[row as usize - 1]);
            if retry {
                assert_eq!(event.event_id, calls[0].event_id, "stable retry identity");
            } else if index > 0 {
                assert!(calls[index - 1].event_id < event.event_id);
            }
        }
    }
}

#[test]
fn purge_and_drop_keep_event_byte_counts_across_write_through_parts() {
    for (row_count, erase) in [
        (400, "PURGE FROM notes WHERE id > 0"),
        (2048, "DROP TABLE notes"),
    ] {
        let folder = folder(&format!("erase-routed-events-{row_count}"));
        let db = open(&folder);
        db.run_all(&[
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            "CREATE EVENT TYPE added WHEN INSERT ON notes INCLUDE (body)",
            "SET EVENT_RETENTION_SIZE UNLIMITED",
        ]);
        // Staging eight sink positions per row fills a write-through part during erasure.
        let sinks: Vec<_> = (0..8).map(|n| format!("audit_{n}")).collect();
        for sink in &sinks {
            run(&db, &format!("CREATE SINK {sink} TYPE callback"));
            run(
                &db,
                &format!("CREATE ROUTE route_{sink} EVENT added TO {sink}"),
            );
        }
        for first in (1..=row_count).step_by(128) {
            let last = (first + 127).min(row_count);
            let values: Vec<_> = (first..=last)
                .map(|id| format!("({id}, 'saved body {id}')"))
                .collect();
            run(
                &db,
                &format!("INSERT INTO notes VALUES {}", values.join(",")),
            );
        }
        let saved = insert_events(&db);
        assert_eq!(saved.len(), row_count as usize);
        for sink in &sinks {
            assert_eq!(db.sink_metrics(sink).unwrap().waiting, row_count as u64);
        }
        db.verify().expect("the routed log before erasure");

        run(&db, erase);

        assert!(insert_events(&db).is_empty());
        for sink in &sinks {
            assert_eq!(db.sink_metrics(sink).unwrap().waiting, 0);
        }
        db.verify().expect("the event count after erasure");
        close(db);
        let records = raw::saved_event_records(&folder);
        for id in saved {
            assert_eq!(records[&id], [0], "event {id}");
        }
    }
}

// The connection row: a disconnected sink's actions wait for the next code, a connection a later
// one replaced disconnects nothing, and a dropped connection leaves its code connected.
fn a_connection_disconnects_only_its_own_code(db: &contextdb::Database) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let connect = |code: &'static str| {
        let calls = calls.clone();
        db.connect_sink("outgoing", None, move |_, event, answer| {
            calls
                .lock()
                .unwrap()
                .push((code, event.values()["id"].clone()));
            answer.success()
        })
        .unwrap()
    };
    let deliver = |id: i64| {
        run(db, &format!("INSERT INTO notices (id) VALUES ({id})"));
        db.finish_background_work().unwrap().delivered
    };
    let first = connect("first");
    assert_eq!(deliver(1), Some(1));
    first.disconnect();
    assert_eq!(deliver(2), Some(0));
    assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 1);
    assert_eq!(
        db.event_bus_status().unwrap().sinks[0].connected,
        Some(false)
    );
    let stale = connect("stale");
    let _ = connect("replacing");
    stale.disconnect();
    assert_eq!(deliver(3), Some(2), "the queued action and the new one");
    assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 0);
    let id = Value::Int64;
    let wanted = [("first", id(1)), ("replacing", id(2)), ("replacing", id(3))];
    assert_eq!(*calls.lock().unwrap(), wanted);
}

// The replacement row shares the outcome table's declarations and caller-driven store.
fn replacing_a_sink_repeats_the_event_in_flight(db: &contextdb::Database) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let (active, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let enter = |active: &AtomicUsize, peak: &AtomicUsize| {
        peak.fetch_max(active.fetch_add(1, SeqCst) + 1, SeqCst);
    };
    let (running, high) = (active.clone(), peak.clone());
    let (started, entered) = std::sync::mpsc::sync_channel(0);
    let (release, resume) = std::sync::mpsc::sync_channel(0);
    let resume = Mutex::new(resume);
    let _connected = db
        .connect_sink("outgoing", None, move |_, event, answer| {
            enter(&running, &high);
            seen.lock().unwrap().push(event.event_id);
            started.send(()).unwrap();
            resume.lock().unwrap().recv().unwrap();
            running.fetch_sub(1, SeqCst);
            answer.success()
        })
        .unwrap();
    run(db, "INSERT INTO notices (id) VALUES (1)");
    std::thread::scope(|scope| {
        let pass = scope.spawn(|| db.finish_background_work().unwrap());
        entered.recv().unwrap();
        let (replay, replayed) = std::sync::mpsc::channel();
        let (seen, running, high) = (calls.clone(), active.clone(), peak.clone());
        let _connected = db
            .connect_sink("outgoing", None, move |_, event, answer| {
                enter(&running, &high);
                replay.send(()).unwrap();
                seen.lock().unwrap().push(event.event_id);
                running.fetch_sub(1, SeqCst);
                answer.success()
            })
            .unwrap();
        run(db, "INSERT INTO notices (id) VALUES (2)");
        replayed.recv().unwrap();
        release.send(()).unwrap();
        assert_eq!(pass.join().unwrap().delivered, Some(2));
    });
    assert_eq!(
        peak.load(SeqCst),
        2,
        "new code runs while the voided call is out"
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0], calls[1]);
    assert!(calls[1] < calls[2]);
}
#[test]
fn an_unloadable_head_holds_later_deliveries_in_order() {
    let path = folder("unloadable-head");
    let db = queue_sizes_on(open(&path), [2 << 20, 2 << 20, 2 << 20, 2 << 20, 8]);
    let seen = connect(&db, "outgoing").events;
    run(&db, "CREATE TABLE points(id INT PRIMARY KEY,v VECTOR(2))");
    run(&db, "INSERT INTO points VALUES(1,[1,0])");
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    // Read before the limit is lowered: listing an event reads its 2 MiB body.
    let saved = insert_events(&db);
    let limit = (support::opening::open_floor() + (1 << 20)) as u64;
    db.set_memory_limit(limit).unwrap();
    let first = db.finish_background_work().unwrap();
    assert_eq!(
        (first.delivered, first.deferred_deliveries),
        (Some(0), Some(1))
    );
    assert_eq!(first.vector.maintenance_vectors_done, Some(1));
    assert!(row_ids(&seen).is_empty());
    let m = || db.sink_metrics("outgoing").unwrap();
    assert_eq!((m().memory_refusals, m().waiting), (Some(1), 5));
    assert_eq!(
        db.finish_background_work().unwrap().deferred_deliveries,
        Some(1)
    );
    assert_eq!(
        (m().memory_refusals, m().memory_refused),
        (Some(2), Some(true))
    );
    assert_eq!(m().entries_examined, Some(1), "only the head was examined");
    db.set_memory_limit(128 << 20).unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(5));
    assert_eq!(row_ids(&seen), [1, 2, 3, 4, 5]);
    assert_eq!(m().entries_examined, Some(5));
    for event in seen.lock().unwrap().iter() {
        let Value::Int64(id) = event.values()["id"] else {
            panic!("integer id")
        };
        assert_eq!(event.event_id, saved[id as usize - 1]);
        assert_eq!(event.route, "notify");
        assert_eq!(
            event.values()["body"],
            text(&"x".repeat(if id == 5 { 8 } else { 2 << 20 }))
        );
    }
    assert_eq!(
        (m().memory_refusals, m().memory_refused),
        (Some(2), Some(false))
    );
    assert_eq!(m().waiting, 0);

    // Keep compaction from starting between the two passes.
    let options = clock_options(Arc::new(At(Default::default())));
    let tail = open_with(&path.join("unloadable-tail"), options).unwrap();
    let tail = queue_sizes_on(tail, [8; 256].into_iter().chain([2 << 20]));
    connect(&tail, "outgoing");
    tail.set_memory_limit(limit).unwrap();
    let first = tail.finish_background_work().unwrap();
    assert_eq!(first.delivered, Some(256));
    assert_eq!(first.work_remaining, Some(false));
    let second = tail.finish_background_work().unwrap();
    assert_eq!(second.deferred_deliveries, Some(1));
    assert_eq!(second.work_remaining, Some(false));
}
#[test]
fn retry_keeps_body_and_slice_cleanup_is_atomic() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    for terminal in ["success", "skipped", "purge"] {
        let path = folder(&format!("delivery-slices-{terminal}"));
        let db = queue_sizes_on(open(&path), [1 << 20]);
        close(db);
        let bytes = Arc::new(AtomicU64::new(0));
        let writes = bytes.clone();
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.storage = Some(storage(move |call| {
            if let Call::Write(_, b) = call {
                writes.fetch_add(b.len() as u64, SeqCst);
            }
        }));
        let db = open_with(&path, options).unwrap();
        let tried = Arc::new(Mutex::new(None));
        let first = tried.clone();
        let _connected = db
            .connect_sink("outgoing", None, move |_, event, answer| {
                *first.lock().unwrap() = Some(event.event_id);
                answer.failure(SinkError::OutcomeUncertain("retry".into()))
            })
            .unwrap();
        bytes.store(0, SeqCst);
        assert_eq!(
            db.finish_background_work().unwrap().deferred_deliveries,
            Some(1)
        );
        let tried = tried.lock().unwrap().expect("the sink was called");
        assert!(bytes.load(SeqCst) < 256 << 10, "retry rewrote the body");
        let db = reopen(db, &path);
        assert_eq!(db.sink_metrics("outgoing").unwrap().uncertain, 1);
        if terminal == "purge" {
            for _ in 0..128 {
                run(&db, "DELETE FROM queued");
                // Action 257 is selected, past the first 256-record batch.
                run(&db, "INSERT INTO queued VALUES(2,'small'),(1,'small')");
            }
            assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 257);
        }
        run(&db, "DROP ROUTE notify");
        if terminal == "purge" {
            run(&db, "UPDATE queued SET body='small'");
            db.set_memory_limit((support::opening::open_floor() + (1 << 20)) as u64)
                .unwrap();
            run(&db, "PURGE FROM queued WHERE id=1");
            let _connected = db
                .connect_sink("outgoing", None, |_, event, answer| {
                    assert_eq!(event.values()["id"], Value::Int64(2));
                    answer.success()
                })
                .unwrap();
            assert_eq!(db.finish_background_work().unwrap().delivered, Some(128));
            run(&db, "DELETE FROM queued");
        } else {
            run(&db, "DELETE FROM queued");
            let _connected = db
                .connect_sink("outgoing", None, move |_, event, answer| {
                    assert_eq!(event.event_id, tried, "the retry keeps the event's id");
                    assert_eq!(event.values()["body"], text(&"x".repeat(1 << 20)));
                    if terminal == "success" {
                        answer.success()
                    } else {
                        answer.skip("stop")
                    }
                })
                .unwrap();
            db.finish_background_work().unwrap();
        }
        db.set_memory_limit(256 << 20).unwrap();
        assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 0);
        let empty = queue_sizes_on(open(&path.join("empty")), []);
        let before = empty.export_snapshot(path.join("empty-export")).unwrap();
        let after = db.export_snapshot(path.join("clean-export")).unwrap();
        // Each store's export also copies the events its commits saved, one record each.
        let saved = |db: &contextdb::Database| {
            let sql = "SHOW EVENTS LIMIT 100000";
            support::rows(db, sql).len() as u64
        };
        // A kept event keeps its large body in 243-byte slices beside the log. An erased one
        // leaves no slice, only its id: row 1's first event and its 128 later ones, which SHOW
        // EVENTS does not list. A delivery that finished leaves nothing of its own.
        let apart = match terminal {
            "purge" => 129,
            _ => (1_u64 << 20).div_ceil(243),
        };
        let extra = (after.records - saved(&db)) - (before.records - saved(&empty));
        assert!(
            (apart..=apart + 4).contains(&extra),
            "{terminal}: {extra} records besides the events listed, {apart} expected"
        );
        open(&path.join("clean-export")).verify().unwrap();
    }
}

/// A PURGE from inside a sink callback, which the delivery drive is running, is refused by name
/// instead of waiting for the drive that is waiting for it.
#[test]
fn a_purge_is_refused_inside_a_sink() {
    let db = Arc::new(delivery_queue(&folder("purge-sink"), 8, 2));
    let refusal = Arc::new(Mutex::new(None));
    let (weak, seen) = (Arc::downgrade(&db), refusal.clone());
    let _connected = db
        .connect_sink("outgoing", None, move |_, _, answer| {
            let own = weak
                .upgrade()
                .unwrap()
                .execute("PURGE FROM queued", &params! {});
            *seen.lock().unwrap() = Some(own.err());
            answer.success()
        })
        .unwrap();
    db.finish_background_work().expect("the drive completes");
    assert!(
        matches!(
            refusal.lock().unwrap().take(),
            Some(Some(Error::StatementInSink { statement })) if statement == "PURGE"
        ),
        "a PURGE from inside a sink must be refused as StatementInSink"
    );
    db.execute("PURGE FROM queued", &params! {})
        .expect("a PURGE outside the sink completes");
    assert_eq!(
        int(&*db, "SELECT COUNT(*) FROM queued"),
        0,
        "a read after the PURGE saw a row"
    );
}

/// The event bus status is an answer charged to the writer: by its entries, held while it is
/// held, given back when dropped, and refused when it does not fit.
#[test]
fn the_event_bus_status_is_charged_by_entry_and_given_back() {
    let db = open_limited(&folder("bus-status"), 256 << 20);
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let tx = db.transaction().unwrap();
    for n in 0..120 {
        let (event, sink) = (
            format!("event_with_a_long_name_{n:04}"),
            format!("sink_with_a_long_name_{n:04}"),
        );
        tx.run_all(&[
            &format!("CREATE EVENT TYPE {event} WHEN INSERT ON notes"),
            &format!("CREATE SINK {sink} TYPE callback"),
            &format!("CREATE ROUTE route_with_a_long_name_{n:04} EVENT {event} TO {sink}"),
        ]);
    }
    tx.commit().unwrap();
    let limits = contextdb::ReadLimits {
        result_bytes: Some(1024),
        ..Default::default()
    };
    let reader = db.read_session(limits).unwrap();
    assert!(matches!(
        reader.event_bus_status(),
        Err(Error::ReadLimitExceeded {
            option: contextdb::OpenOption::ResultBytes,
            value: 1024
        })
    ));
    drop(db.event_bus_status().unwrap());
    let base = used(&db);
    let status = db.event_bus_status().unwrap();
    let held = used(&db) - base;
    let text: usize = status
        .event_types
        .iter()
        .map(|e| e.name.len() + serde_json::to_string(&e.source).unwrap().len())
        .sum::<usize>()
        + status.sinks.iter().map(|s| s.name.len()).sum::<usize>()
        + status
            .routes
            .iter()
            .map(|r| r.name.len() + r.event_type.len() + r.sink.len())
            .sum::<usize>();
    assert!(
        held >= text,
        "a status of {text} bytes of names was charged {held}: entries are not charged"
    );
    drop(status);
    assert_eq!(used(&db), base, "the status kept memory after drop");
    // Setting a limit takes room of its own, so the room is set first and then used up by held
    // statuses until one byte less (or exactly) one status's charge is left.
    let whole = (1 << 20) / held + 1;
    for (spare, fits) in [(held - 1, false), (held, true)] {
        db.set_memory_limit((base + whole * held + spare) as u64)
            .unwrap();
        assert_eq!(used(&db), base, "setting the limit changed memory in use");
        let kept: Vec<_> = (0..whole)
            .map(|_| db.event_bus_status().expect("room"))
            .collect();
        let last = db.event_bus_status();
        assert_eq!(
            last.is_ok(),
            fits,
            "a status with {spare} bytes of room, its charge being {held}, must {}be admitted",
            if fits { "" } else { "not " }
        );
        drop((kept, last));
        assert_eq!(used(&db), base, "statuses were not all given back");
    }
}

#[test]
fn a_cancel_during_a_writers_statement_refuses_it() {
    // The trigger's code cancels through a handle made once the store is open.
    let handle: Arc<Mutex<Option<ScopedDatabase>>> = Default::default();
    let mut options = DatabaseOpenOptions::default();
    let cancelling = handle.clone();
    options.trigger("stop", move |_, _| {
        cancelling.lock().unwrap().as_ref().map_or(Ok(()), |db| {
            db.cancel();
            Ok(())
        })
    });
    let db = open_with(&folder("cancel-a-statement"), options).unwrap();
    db.cancel(); // with nothing running, it ends nothing: every statement below runs
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    run(&db, "CREATE TRIGGER stop ON t WHEN INSERT");
    *handle.lock().unwrap() = Some(db.scoped_with_constraints(None, None, None));
    let e = refusal(&db, "INSERT INTO t VALUES (1)");
    handle.lock().unwrap().take();
    assert!(matches!(e, Error::QueryCanceled), "{e}");
    assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), 0, "left nothing");
}

#[test]
fn delivery_reads_a_long_backlog_in_batches_from_the_store_under_a_small_limit() {
    let path = folder("long-queue");
    let db = delivery_queue(&path, 8, 0);
    let (tx, body) = (db.transaction().unwrap(), "x".repeat(4096));
    for id in 1..=600 {
        let values = params! { "id" => id, "body" => body.clone() };
        tx.execute("INSERT INTO queued VALUES ($id, $body)", &values)
            .unwrap();
    }
    tx.commit().unwrap();
    let db = reopen(db, &path);
    assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 600);
    assert_eq!(
        db.event_bus_status().unwrap().sinks[0].connected,
        Some(false)
    );
    let saved = insert_events(&db);
    let limit = support::opening::open_floor() + (2 << 20);
    db.set_memory_limit(limit as u64).unwrap();
    let kept = connect(&db, "outgoing").events;
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(600));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert!(row_ids(&kept).into_iter().eq(1..=600));
    let kept = kept.lock().unwrap();
    // Across the batches, each row comes with its own saved event's id, by the one route.
    let event_ids = kept.iter().map(|e| e.event_id).collect::<Vec<_>>();
    assert_eq!(event_ids, saved);
    assert!(kept.iter().all(|e| e.route == "notify"));
}

#[test]
fn a_commit_a_trigger_or_the_disk_refuses_queues_and_delivers_nothing() {
    for outcome in ["trigger", "disk"] {
        let path = folder(&format!("refused-{outcome}"));
        let db = delivery_queue(&path, 8, 0);
        if outcome == "trigger" {
            run(&db, "CREATE FUNCTION refuse AS 'SELECT RAISE(''refused'')'");
            run(
                &db,
                "CREATE TRIGGER judge AFTER INSERT ON queued FOR EACH ROW \
                 EXECUTE FUNCTION refuse()",
            );
        }
        close(db);
        let (broken, mut options) = (
            Arc::new(AtomicBool::new(false)),
            DatabaseOpenOptions::default(),
        );
        let armed = broken.clone();
        options.storage = Some(failing_storage(move |call| match call {
            Call::Sync if armed.load(SeqCst) => Err(std::io::Error::other("disk")),
            _ => Ok(()),
        }));
        let db = open_with(&path, options).unwrap();
        broken.store(outcome == "disk", SeqCst);
        let sql = "INSERT INTO queued VALUES (1, 'x')";
        // A refusal leaves the statement's form in the capped record, once; used is read after it.
        let _ = (outcome == "trigger").then(|| db.execute(sql, &params! {}));
        let used = memory_used(&db);
        let insert = db.execute(sql, &params! {});
        if outcome == "trigger" {
            assert!(
                matches!(insert, Err(Error::TriggerFunctionFailed { .. })),
                "the trigger's refusal: {insert:?}"
            );
            assert_eq!(
                memory_used(&db),
                used,
                "the memory of the refused write is given back"
            );
        }
        assert!(insert.is_err(), "{outcome}");
        // After the disk refused a sync the commit's outcome is unknown: once reopened the row and
        // its event are both there, delivered once, or both absent.
        // A close after the drive refused a sync returns that failure.
        let closed = db.close().map_err(contextdb::CloseError::into_error);
        assert!(
            outcome == "trigger" && closed.is_ok()
                || matches!(&closed, Err(Error::StoreIo { reason, .. }) if reason.contains("disk")),
            "{outcome}: {closed:?}"
        );
        let db = open(&path);
        let heard = connect(&db, "outgoing").events;
        db.finish_background_work().unwrap();
        let metrics = db.sink_metrics("outgoing").unwrap();
        let rows = int(&db, "SELECT COUNT(*) FROM queued");
        assert!(
            rows <= 1 && (rows == 0 || outcome == "disk"),
            "{outcome}: {rows}"
        );
        assert_eq!(
            heard.lock().unwrap().len() as i64,
            rows,
            "{outcome}: the event goes with its row"
        );
        assert_eq!(
            metrics.delivered,
            Some(rows as u64),
            "{outcome}: delivered once"
        );
    }
}

#[test]
fn sliced_event_that_cannot_fit_preserves_the_saved_log() {
    let path = folder("sliced-event-disk-limit");
    let db = delivery_queue(&path, 0, 0);
    run(&db, "INSERT INTO queued VALUES (1, 'saved')");
    db.set_disk_limit(4 << 20).unwrap();
    let saved = saved_events(&db);
    // There is room to begin writing the event's slices, but saving the whole body
    // would need far more room than retiring the saved events could make.
    let body = large_text(Kind::Scattered, 2, 8 << 20);
    let error = db
        .execute(
            "INSERT INTO queued VALUES (2, $body)",
            &params! { "body" => body },
        )
        .unwrap_err();

    assert!(
        matches!(&error, Error::DiskLimitExceeded { operation: "commit", help, .. }
            if help.to_string() == "the write needs more room than deleting every saved event makes; raise the disk limit"),
        "{error:?}"
    );
    assert_eq!(saved_events(&db), saved);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM queued WHERE id = 2"), 0);
    db.verify().unwrap();
}

#[test]
fn hidden_events_are_settled_and_only_visible_events_are_delivered() {
    let db = open(&folder("hidden-events"));
    let table = "CREATE TABLE notes (id INT PRIMARY KEY, c UUID CONTEXT_ID, label TEXT \
                 SCOPE_LABEL_READ ('public', 'secret') WRITE ('public', 'secret'))";
    db.run_all(&[
        table,
        "CREATE EVENT TYPE added WHEN INSERT ON notes",
        "CREATE SINK outgoing TYPE callback",
        "CREATE ROUTE notify EVENT added TO outgoing",
    ]);
    // Note 1 is hidden by its context, note 2 by its label, note 3 is visible.
    for (id, c, label) in [(1, 2, "public"), (2, 1, "secret"), (3, 1, "public")] {
        let values = params! { "id" => id, "c" => context(c), "label" => label };
        db.execute("INSERT INTO notes VALUES ($id, $c, $label)", &values)
            .unwrap();
    }
    let narrowed = connect(
        &with_labels(&in_contexts(&db, &[1]), &["public"]),
        "outgoing",
    );
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&narrowed.events), [3]);
    assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 0);
    let whole = connect(&db, "outgoing");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert!(row_ids(&whole.events).is_empty());
}

#[test]
fn a_sink_connected_as_a_principal_is_held_to_its_grants_and_to_its_handle() {
    let folder = folder("sink-principal-grants");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE acl_grants (id INTEGER PRIMARY KEY, issuer TEXT, \
         subject TEXT, acl_id UUID)",
    );
    run(
        &db,
        "CREATE TABLE notices (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES acl_grants(acl_id))",
    );
    let grant = "INSERT INTO acl_grants VALUES (1, 'agent', 'a', $acl)";
    db.execute(grant, &params! { "acl" => acl(1) })
        .expect("grant access id 1");
    run(&db, "CREATE EVENT TYPE added WHEN INSERT ON notices");
    run(&db, "CREATE SINK outgoing TYPE callback");
    run(&db, "CREATE ROUTE notify EVENT added TO outgoing");
    // A handle that names someone connects as itself, and never as anyone else.
    let a = agent("a");
    let wire = serde_json::json!({
        "actor": {"Id": {"issuer": "agent", "name": "a"}},
        "on_behalf_of": null,
    });
    assert_eq!(serde_json::to_value(&a).unwrap(), wire);
    let borrowed: contextdb::PrincipalRef<'_> = a.as_deref();
    assert_eq!(serde_json::to_value(borrowed).unwrap(), wire);
    let restored: Principal = serde_json::from_value(wire).unwrap();
    assert_eq!(restored, a);
    for invalid in [
        serde_json::json!({"actor": "System", "on_behalf_of": "Host"}),
        serde_json::json!({"actor": "Host", "on_behalf_of": "System"}),
        serde_json::json!({"actor": "System", "on_behalf_of": null}),
    ] {
        assert!(serde_json::from_value::<Principal>(invalid).is_err());
    }
    assert!(serde_json::from_value::<Subject>(serde_json::json!("System")).is_err());
    for (issuer, name) in [("", "a"), ("agent", "")] {
        let id = serde_json::json!({"issuer": issuer, "name": name});
        assert!(serde_json::from_value::<IssuedSubject>(id.clone()).is_err());
        let subject = serde_json::json!({"Id": id});
        assert!(serde_json::from_value::<Subject>(subject.clone()).is_err());
        assert!(
            serde_json::from_value::<Principal>(serde_json::json!({
                "actor": subject, "on_behalf_of": null,
            }))
            .is_err()
        );
    }
    let as_a = named(&db, restored.clone());
    let refused = as_a.connect_sink("outgoing", Some(agent("b")), |_, _, answer| {
        answer.success()
    });
    assert!(refused.is_err_and(|error| matches!(error, Error::SinkPrincipalMismatch)));
    let _as_itself = as_a
        .connect_sink("outgoing", Some(agent("a")), |_, _, answer| {
            answer.success()
        })
        .expect("the handle's own principal");
    // The full handle's sink, connected as agent `a`, is delivered only the row `a` holds a
    // grant for, although the full handle itself sees both.
    let delivered = connect_as(&db, "outgoing", Some(restored)).events;
    for n in [1_u128, 2] {
        let id = i64::try_from(n).expect("small");
        let insert = "INSERT INTO notices VALUES ($id, $acl)";
        db.execute(insert, &params! { "id" => id, "acl" => acl(n) })
            .expect("a notice");
    }
    db.finish_background_work().expect("a maintenance cycle");
    assert_eq!(row_ids(&delivered), [1]);
    // Connected as the host, declared, the sink holds no grants and is delivered nothing.
    let as_host = connect_as(&db, "outgoing", Some(contextdb::Principal::HOST)).events;
    let insert = "INSERT INTO notices VALUES (3, $acl)";
    db.execute(insert, &params! { "acl" => acl(1) })
        .expect("a notice");
    db.finish_background_work().expect("a maintenance cycle");
    assert!(as_host.lock().unwrap().is_empty());
    assert_eq!(
        row_ids(&delivered),
        [1],
        "reconnecting as the host replaced agent a's callback"
    );
}

#[test]
fn a_sink_connected_as_a_large_principal_is_charged_for_it() {
    let db = open(&folder("sink-principal-charged"));
    run(&db, "CREATE SINK outgoing TYPE callback");
    let used = || db.memory_used().expect("memory used");
    let room = 1 << 20;
    db.set_memory_limit(used() + room).expect("a tight limit");
    let long = "n".repeat(2 << 20);
    let actor = Subject::agent(long.clone()).expect("named");
    let large = Principal::delegated(actor, Subject::human(long).expect("named"));
    let refused = db.connect_sink("outgoing", Some(large.clone()), |_, _, answer| {
        answer.success()
    });
    assert!(refused.is_err_and(|e| matches!(e, Error::MemoryLimitExceeded { .. })));
    let scoped = db.scoped_with_constraints(None, None, Some(large));
    let refused_inherited = scoped.connect_sink("outgoing", None, |_, _, answer| answer.success());
    assert!(refused_inherited.is_err_and(|e| matches!(e, Error::MemoryLimitExceeded { .. })));
    run(&db, "CREATE SINK second TYPE callback");
    let small = Principal::agent("a").expect("named");
    let _connected = db
        .connect_sink("outgoing", Some(small), |_, _, answer| answer.success())
        .expect("a small principal fits");
    // An explicitly supplied `Principal::HOST` also allocates its own `Arc<Principal>`, so it is
    // charged on registration and released when disconnected.
    let before_host = used();
    let as_none = db
        .connect_sink("second", None, |_, _, answer| answer.success())
        .unwrap();
    let none_charge = used() - before_host;
    as_none.disconnect();
    assert_eq!(used(), before_host);
    let as_host = db
        .connect_sink("second", Some(Principal::HOST), |_, _, answer| {
            answer.success()
        })
        .unwrap();
    assert!(used() - before_host > none_charge);
    as_host.disconnect();
    assert_eq!(used(), before_host);
}

#[test]
fn a_delete_trigger_is_handed_the_row_as_the_delete_found_it() {
    use RowOperation::{Delete as D, Insert as I, Update as U};
    let fired = Arc::new(Mutex::new(Vec::new()));
    let mut options = DatabaseOpenOptions::default();
    for (name, op) in [("gone", D), ("added", I), ("changed", U)] {
        let log = fired.clone();
        options.trigger(name, move |_, ctx| {
            assert_eq!(ctx.operation, op);
            let vals: Vec<_> = ctx
                .values
                .iter()
                .map(|(k, v)| format!("{k}={v:?}"))
                .collect();
            log.lock()
                .unwrap()
                .push(format!("{op:?} {}", vals.join(" ")));
            Ok(())
        });
    }
    let db = open_with(&folder("trigger-delete"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, place INTEGER UNIQUE)",
        "INSERT INTO notes VALUES (1, 'one', 1), (2, 'two', 2), (6, 'six', 6), (9, 'nine', 9)",
        "ALTER TABLE notes ADD COLUMN lane TEXT DEFAULT 'a'",
        "CREATE TRIGGER gone ON notes WHEN DELETE",
        "CREATE TRIGGER added ON notes WHEN INSERT",
        "CREATE TRIGGER changed ON notes WHEN UPDATE",
        "DELETE FROM notes WHERE id = 1",
    ]);
    let commit = |stmts: &[&str]| {
        let tx = db.transaction().unwrap();
        tx.run_all(stmts);
        tx.commit().unwrap();
    };
    let check = |want: &[(RowOperation, i64, &str, i64)]| {
        let row = |&(op, id, b, at): &_| {
            format!("{op:?} body=Text({b:?}) id=Int64({id}) lane=Text(\"a\") place=Int64({at})")
        };
        assert_eq!(
            std::mem::take(&mut *fired.lock().unwrap()),
            want.iter().map(row).collect::<Vec<_>>()
        );
    };
    // DELETE sees stored defaults and staged edits. A transient insert and PURGE fire neither trigger.
    commit(&[
        "UPDATE notes SET body = 'edited' WHERE id = 2",
        "DELETE FROM notes WHERE id = 2",
        "INSERT INTO notes (id, body) VALUES (2, 'brief')",
        "DELETE FROM notes WHERE id = 2",
        "INSERT INTO notes (id, body) VALUES (3, 'brief')",
        "DELETE FROM notes WHERE id = 3",
        "INSERT INTO notes (id, body, place) VALUES (3, 'kept', 3), (4, 'brief', 4)",
        "DELETE FROM notes WHERE id = 4",
    ]);
    run(&db, "PURGE FROM notes WHERE id = 3");
    check(&[(D, 1, "one", 1), (D, 2, "edited", 2), (I, 3, "kept", 3)]);
    // Rows 5 and 9 wait for the places 6 and 10 to be left. Only 6 and 9 existed.
    commit(&[
        "INSERT INTO notes (id, body, place) VALUES (5, 'brief', 5), (10, 'brief', 10)",
        "UPDATE notes SET place = place + 1, body = 'moved' WHERE id >= 5",
        "DELETE FROM notes WHERE id >= 5",
    ]);
    check(&[(D, 6, "moved", 7), (D, 9, "moved", 10)]);
    // A row that takes a place another left fires as its own row, once.
    commit(&["INSERT INTO notes (id, body, place) VALUES (15, 'five', 15), (16, 'six', 16)"]);
    fired.lock().unwrap().clear();
    commit(&[
        "UPDATE notes SET place = place + 1 WHERE id >= 15",
        "INSERT INTO notes (id, body, place) VALUES (17, 'fresh', 15)",
    ]);
    check(&[
        (U, 16, "six", 17),
        (U, 15, "five", 16),
        (I, 17, "fresh", 15),
    ]);
}

/// A store with the table `p` and a route for each change of its rows.
fn store_that_saves_every_change(name: &str) -> contextdb::Database {
    let db = open(&folder(name));
    db.run_all(&[
        "CREATE TABLE p (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE EVENT TYPE put WHEN INSERT ON p",
        "CREATE EVENT TYPE changed WHEN UPDATE ON p",
        "CREATE EVENT TYPE gone WHEN DELETE ON p",
        "CREATE SINK s TYPE callback",
        "CREATE ROUTE put_to_s EVENT put TO s",
        "CREATE ROUTE changed_to_s EVENT changed TO s",
        "CREATE ROUTE gone_to_s EVENT gone TO s",
    ]);
    db
}

/// The kinds of the saved events of rows, oldest first, with the row each holds.
fn row_events(db: &contextdb::Database) -> Vec<(String, String)> {
    let events = shown(db, "SHOW EVENTS WHERE subject = 'p' LIMIT 100");
    let row = |event: &Shown| (word(event, "type"), format!("{event:?}"));
    let rows = events.iter().rev().map(row);
    rows.filter(|(kind, _)| kind.starts_with("row.")).collect()
}

#[test]
fn a_row_put_in_the_place_of_a_deleted_one_in_one_commit_is_saved_as_a_delete_and_an_insert() {
    let db = store_that_saves_every_change("delete-and-insert");
    run(&db, "INSERT INTO p VALUES (17, 'Ann')");
    let tx = db.transaction().unwrap();
    tx.run_all(&[
        "DELETE FROM p WHERE id = 17",
        "INSERT INTO p VALUES (17, 'Bob')",
        "UPDATE p SET name = 'Bobby' WHERE id = 17",
    ]);
    tx.commit().unwrap();
    let saved = row_events(&db);
    let kinds: Vec<_> = saved.iter().map(|(kind, _)| kind.as_str()).collect();
    assert_eq!(kinds, ["row.insert", "row.delete", "row.insert"]);
    assert!(
        saved[1].1.contains("Ann") && saved[2].1.contains("Bobby"),
        "{saved:?}"
    );
}

#[test]
fn a_purge_of_a_deleted_row_leaves_the_event_of_the_row_put_in_its_place() {
    let db = store_that_saves_every_change("purge-after-delete-and-insert");
    run(&db, "INSERT INTO p VALUES (17, 'Ann')");
    let tx = db.transaction().unwrap();
    run(&tx, "DELETE FROM p WHERE id = 17");
    run(&tx, "INSERT INTO p VALUES (17, 'Bob')");
    tx.commit().unwrap();
    run(&db, "PURGE FROM p WHERE name = 'Ann'");
    let saved = row_events(&db);
    assert!(
        saved.iter().all(|(_, row)| !row.contains("Ann")),
        "{saved:?}"
    );
    assert!(
        saved
            .iter()
            .any(|(kind, row)| kind == "row.insert" && row.contains("Bob")),
        "{saved:?}"
    );
}

/// The table `p` with 20,000 rows, more than a write keeps in memory, whose SQL trigger on
/// `operation` runs `sql` for each row. A write of all rows goes to the store in parts.
fn rows_written_in_parts(name: &str, operation: &str, sql: &str) -> contextdb::Database {
    let db = store_that_saves_every_change(name);
    let name = "n".repeat(900);
    let rows: Vec<_> = (0..20_000).map(|id| format!("({id}, '{name}')")).collect();
    for part in rows.chunks(500) {
        run(&db, &format!("INSERT INTO p VALUES {}", part.join(", ")));
    }
    run(&db, &format!("CREATE FUNCTION again AS '{sql}'"));
    run(
        &db,
        &format!(
            "CREATE TRIGGER put_again AFTER {operation} ON p FOR EACH ROW EXECUTE FUNCTION again()"
        ),
    );
    db
}

#[test]
fn rows_changed_twice_by_a_write_in_parts_are_each_saved_as_one_update() {
    let sql = "UPDATE p SET name = ''again'' WHERE id = $p.id";
    let db = rows_written_in_parts("updated-twice-in-parts", "UPDATE", sql);
    let before = listed(&db, "row.insert");
    run(&db, "UPDATE p SET name = 'once'");
    let saved = ["row.delete", "row.insert", "row.update"].map(|kind| listed(&db, kind));
    assert_eq!(saved, [0, before, 20_000]);
    let again = "SELECT COUNT(*) FROM p WHERE name = 'again'";
    assert_eq!(int(&db, again), 20_000, "the trigger changed each row");
}

#[test]
fn rows_put_in_the_place_of_deleted_ones_by_a_write_in_parts_are_saved_as_deletes_and_inserts() {
    let sql = "INSERT INTO p VALUES ($p.id, ''new'')";
    let db = rows_written_in_parts("delete-and-insert-in-parts", "DELETE", sql);
    let before = listed(&db, "row.insert");
    run(&db, "DELETE FROM p");
    let saved = ["row.delete", "row.insert", "row.update"].map(|kind| listed(&db, kind));
    assert_eq!(saved, [20_000, before + 20_000, 0]);
}
