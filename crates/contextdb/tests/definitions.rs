//! Definitions given when a store is opened, and functions a trigger runs: the camera walkthrough
//! of the docs, with no Rust code behind its trigger. Everything a definition declares is saved
//! in one commit or not at all, and a reopen with the same definitions changes nothing.
mod support;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use contextdb::{
    ChangeSet, CommitSource, Create, Database, DatabaseOpenOptions, DatabasePlugin, DiskLimit,
    Error, Value, params,
};
use support::*;

/// Opens `folder` with these definitions, as named files.
fn defined(folder: &std::path::Path, files: &[(&str, &str)]) -> contextdb::Result<Database> {
    let mut options = DatabaseOpenOptions::default();
    for (name, text) in files {
        options.definition(name, text);
    }
    open_with(folder, options)
}

/// The note of the check `id`.
fn note(db: &Database, id: i64) -> Value {
    let sql = "SELECT notes FROM camera_checks WHERE id = $id";
    let found = db.execute(sql, &params! { "id" => id }).unwrap();
    found.rows()[0][0].clone()
}

#[test]
fn the_camera_walkthrough_runs_from_definitions_with_no_code() {
    // The table alone: the row is kept as written and no row event is saved.
    let plain = folder("definitions-base");
    let db = defined(&plain, &CAMERA_FILES[..1]).unwrap();
    run(&db, &camera_insert(7, 4));
    assert_eq!(note(&db, 7), Value::Null);
    assert_eq!(listed(&db, "row.insert"), 0);
    close(db);

    let path = folder("definitions-camera");
    let db = defined(&path, &CAMERA_FILES[..2]).unwrap();
    let before = db.read_session(Default::default()).unwrap();
    let pinned = before.into_one_moment().unwrap();
    run(&db, &camera_insert(7, 4));
    assert_eq!(note(&db, 7), Value::Text("Check camera connection".into()));
    // The row, its note and its row event came in one commit: a reader pinned before sees none.
    assert!(rows(&pinned, "SELECT id FROM camera_checks").is_empty());
    assert_eq!(listed(&pinned, "row.insert"), 0);
    let after = db.read_session(Default::default()).unwrap();
    assert_eq!(
        rows(&after, "SELECT notes FROM camera_checks")[0][0],
        note(&db, 7)
    );
    assert!(listed(&after, "row.insert") > 0);
    assert_eq!(
        listed(&db, "row.update"),
        0,
        "the note is part of the insert"
    );
    // Each sink reads from its own place: the audit log's reading leaves the alert desk owed.
    let audit = connect(&db, "audit_log").events;
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&audit), [7]);
    // A seek sends the audit log back to its oldest kept event, and it is handed row 7 again.
    db.seek_sink("audit_log", None).unwrap();
    db.finish_background_work().unwrap();
    assert_eq!(row_ids(&audit), [7, 7]);
    let desk = sink_row(&db, "alert_desk");
    assert_eq!(desk["waiting"], Value::Int64(1));
    close(db);

    // Replaced by the site's text, the next row gets the site's note and row 7 keeps its own.
    let db = defined(&path, &CAMERA_FILES).unwrap();
    let alerts = connect(&db, "alert_desk").events;
    assert_eq!(
        db.finish_background_work().unwrap().delivered,
        Some(1),
        "caught up after a restart"
    );
    assert_eq!(row_ids(&alerts), [7]);
    run(&db, &camera_insert(8, 3));
    assert_eq!(note(&db, 8), Value::Text("Inspect camera cable".into()));
    assert_eq!(note(&db, 7), Value::Text("Check camera connection".into()));
    assert_eq!(listed(&db, "schema.alter"), 1, "the replaced function");
    // The same definitions again make no commit.
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let db = defined(&path, &CAMERA_FILES).unwrap();
    assert_eq!(db.committed_watermark().unwrap(), watermark);
    close(db);

    // Without the site's definition, the camera's text is back.
    let db = defined(&path, &CAMERA_FILES[..2]).unwrap();
    run(&db, &camera_insert(9, 6));
    assert_eq!(note(&db, 9), Value::Text("Check camera connection".into()));
    assert_eq!(note(&db, 8), Value::Text("Inspect camera cable".into()));
    assert_eq!(listed(&db, "schema.alter"), 2);
    db.verify().expect("sound");
}

#[test]
fn a_refused_definition_saves_nothing_and_names_its_file_and_line() {
    let path = folder("definitions-refused");
    let db = defined(&path, &CAMERA_FILES[..1]).unwrap();
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let reason = |refused: contextdb::Result<Database>| match refused {
        Err(error @ (Error::DefinitionLineRefused { .. } | Error::DefinitionNamedTwice { .. })) => {
            error.to_string()
        }
        other => panic!("a refused definition is named: {:?}", other.err()),
    };
    // A later statement's refusal takes back the camera's declarations before it.
    let missing = "broken.sql, line 3: event type 'nothing' does not exist";
    let broken = "CREATE SINK extra;\n\nCREATE ROUTE lost EVENT nothing TO extra;\n";
    let [base, camera, _] = CAMERA_FILES;
    let files = [base, camera, ("broken.sql", broken)];
    let said = reason(defined(&path, &files));
    assert_eq!(said, missing);
    // When two statements disagree, the refusal names the later one: the trigger moved.
    let elsewhere = "CREATE TABLE sites (id INTEGER PRIMARY KEY);\nCREATE TRIGGER note_on_insert \
                     AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION fill_camera_note();\n";
    let files = [base, camera, ("move.sql", elsewhere)];
    let said = reason(defined(&path, &files));
    assert!(
        said.starts_with("move.sql, line 2: trigger 'note_on_insert' on table 'sites'"),
        "{said}"
    );
    // A table that differs from the store is refused, quoting the two lines, even when a later
    // file declares it as the store has it.
    let other = "CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER);\n";
    let said = reason(defined(&path, &[("other.sql", other), base]));
    assert!(
        said.starts_with(
            "other.sql, line 1: 'camera_checks' differs from the store: \
                              the store has \""
        ),
        "{said}"
    );
    // Text that does not read is a DefinitionRefused that names the file before the line.
    let unread = defined(&path, &[("bad.sql", "CREATE TABLE (;")]);
    assert!(
        matches!(&unread, Err(error @ Error::DefinitionRefused { .. }) if error.to_string().starts_with("bad.sql: "))
    );
    // A statement that is not a declaration is refused, and so are two files of one name.
    let insert = "INSERT INTO camera_checks VALUES (1, 1, NULL);";
    let said = reason(defined(&path, &[("rows.sql", insert)]));
    assert!(
        said.starts_with("rows.sql, line 1: a definition holds only CREATE TABLE"),
        "{said}"
    );
    let said = reason(defined(&path, &[("a.sql", WALKTHROUGH_BASE); 2]));
    assert_eq!(said, "two definitions are named 'a.sql'");
    // A reserved event type name is refused as a handle's statement is.
    let reserved = "CREATE EVENT TYPE commit WHEN INSERT ON camera_checks;";
    let said = reason(defined(&path, &[base, ("names.sql", reserved)]));
    assert!(
        said.starts_with("names.sql, line 1: event type 'commit' is a name kept"),
        "{said}"
    );
    // None of it reached the store.
    let db = open(&path);
    assert_eq!(db.committed_watermark().unwrap(), watermark);
    assert!(rows(&db, "SHOW FUNCTIONS").is_empty());
    close(db);

    // An open that would have created the store leaves no `data`; a fresh one keeps the old.
    let created = folder("definitions-refused-created");
    let files = [base, ("broken.sql", broken)];
    let said = reason(defined(&created, &files));
    assert_eq!(said, missing);
    assert!(!created.join("data").exists(), "{:?}", listing(&created));
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.definition("broken.sql", broken);
    let said = reason(open_with(&path, fresh));
    assert_eq!(said, missing);
    let db = open(&path);
    assert_eq!(db.committed_watermark().unwrap(), watermark);
    assert_eq!(names(&db), ["camera_checks"]);
}

#[test]
fn declarations_that_depend_on_each_other_are_replaced_together() {
    let path = folder("definitions-together");
    let first = format!(
        "{WALKTHROUGH_BASE}CREATE TABLE sites (id INTEGER PRIMARY KEY, name TEXT);\n{WALKTHROUGH_CAMERA}"
    );
    let first = format!(
        "{first}CREATE ROUTE urgent EVENT check_added TO alert_desk WHERE notes IN ('x');\n"
    );
    let db = defined(&path, &[("first.sql", &first)]).unwrap();
    close(db);
    // The trigger moves to sites and its function reads sites: both in one open.
    let moved = "\
CREATE OR REPLACE FUNCTION fill_camera_note AS 'UPDATE sites SET name = ''seen'' WHERE id = $sites.id';
CREATE OR REPLACE TRIGGER note_on_insert AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION fill_camera_note();
";
    // `CREATE OR REPLACE TRIGGER` is not a statement: a definition replaces by name instead.
    let moved = moved.replace("CREATE OR REPLACE TRIGGER", "CREATE TRIGGER");
    let db = defined(&path, &[("first.sql", &first), ("moved.sql", &moved)]).unwrap();
    run(&db, "INSERT INTO sites (id) VALUES (1)");
    assert_eq!(rows(&db, "SELECT name FROM sites")[0][0], text("seen"));
    close(db);
    // The function alone, read from another table than its trigger's, is refused by the trigger.
    let alone = "CREATE OR REPLACE FUNCTION fill_camera_note AS 'SELECT 1 FROM camera_checks WHERE id = $camera_checks.id';\n";
    match defined(
        &path,
        &[
            ("first.sql", &first),
            ("moved.sql", &moved),
            ("alone.sql", alone),
        ],
    ) {
        Err(error @ Error::DefinitionLineRefused { .. }) => {
            let reason = error.to_string();
            assert!(reason.contains("trigger 'note_on_insert'"), "{reason}")
        }
        other => panic!("refused by the trigger: {:?}", other.err()),
    }
    // A route and its event type moved to sites together, in either order.
    let route = "CREATE ROUTE urgent EVENT check_added TO alert_desk WHERE name IN ('x');\n";
    let event = "CREATE EVENT TYPE check_added WHEN INSERT ON sites;\n";
    for (name, text) in [
        ("route-first.sql", format!("{route}{event}")),
        ("event-first.sql", format!("{event}{route}")),
    ] {
        let files = [
            ("first.sql", first.as_str()),
            ("moved.sql", &moved),
            (name, &text),
        ];
        let db = defined(&path, &files).unwrap_or_else(|e| panic!("{name}: {e}"));
        close(db);
        let db = defined(&path, &[("first.sql", &first), ("moved.sql", &moved)]).unwrap();
        close(db);
    }
}

#[test]
fn only_the_final_triggers_and_schedules_need_code_at_open() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let path = folder("definitions-replace-code");
    let mut rust = DatabaseOpenOptions::default();
    rust.trigger("note_on_insert", |_, _| Ok(()))
        .schedule("check", |_| Ok(()))
        .definition("base.sql", WALKTHROUGH_BASE)
        .definition(
            "rust.sql",
            "CREATE TRIGGER note_on_insert ON camera_checks WHEN INSERT;
             CREATE SCHEDULE timer EVERY 60 SECONDS EXECUTE CALLBACK check;",
        );
    let db = open_with(&path, rust).unwrap();
    let before = db.committed_watermark().unwrap();
    close(db);

    // Replacing just one still requires the other. An unchanged definition also
    // checks all remaining registrations. None of these attempts saves anything.
    let timer = "CREATE SCHEDULE timer EVERY 60 SECONDS;";
    for (sql, missing) in [
        (WALKTHROUGH_CAMERA, "check"),
        (timer, "note_on_insert"),
        (WALKTHROUGH_BASE, "note_on_insert"),
    ] {
        let refused = defined(&path, &[("partial.sql", sql)]).err();
        assert!(
            matches!(&refused, Some(Error::CallbackMissing {code, ..}) if code == missing),
            "{refused:?}"
        );
    }
    let mut admin = DatabaseOpenOptions::default();
    admin
        .without_code()
        .definition("base.sql", WALKTHROUGH_BASE);
    let db = open_with(&path, admin).unwrap();
    assert_eq!(db.committed_watermark().unwrap(), before);
    assert!(matches!(
        refusal(&db, &camera_insert(1, 4)),
        Error::CallbackMissing { .. }
    ));
    close(db);

    let now = Arc::new(AtomicU64::new(100));
    let mut options = clock_options(Arc::new(At(now.clone())));
    options
        .definition("camera.sql", WALKTHROUGH_CAMERA)
        .definition("timer.sql", timer);
    let db = open_with(&path, options).unwrap();
    assert_eq!(listed(&db, "schema.alter"), 2);
    now.store(160, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(listed(&db, "schedule.due"), 1);
    let db = reopen(db, &path);
    run(&db, &camera_insert(1, 4));
    assert_eq!(note(&db, 1), text("Check camera connection"));
}

#[test]
fn an_overridden_declaration_needs_no_code_or_targets_and_saves_no_event() {
    let path = folder("definitions-winners");
    let early = "CREATE TRIGGER note_on_insert ON absent WHEN INSERT;
                   CREATE SCHEDULE timer EVERY 60 SECONDS EXECUTE CALLBACK missing;
                   CREATE ROUTE to_audit EVENT absent TO missing;
                   CREATE SINK audit_log;
                   CREATE EVENT TYPE tick WHEN SCHEDULE timer;
                   CREATE ROUTE pulse EVENT tick TO audit_log;";
    let mut options = DatabaseOpenOptions::default();
    let heard = Arc::new(Heard::default());
    options.plugin = Some(heard.clone());
    options.definition("early.sql", early);
    for (name, sql) in CAMERA_FILES {
        options.definition(name, sql);
    }
    options.definition("timer.sql", "CREATE SCHEDULE timer EVERY 60 SECONDS;");
    let db = open_with(&path, options.clone()).unwrap();
    assert_eq!(
        heard.0.lock().unwrap().len(),
        22,
        "one query and DDL per winner"
    );
    let events = shown(&db, "SHOW EVENTS WHERE type = 'schema.create'");
    assert_eq!(events.len(), 11);
    assert!(events.iter().all(|row| word(row, "principal") == "host"));
    assert_eq!(word(&events[1], "subject"), "fill_camera_note");
    assert_eq!(word(&events[7], "subject"), "note_on_insert");
    assert_eq!(word(&events[9], "subject"), "pulse");
    assert_eq!(word(&events[10], "subject"), "tick");
    assert_eq!(listed(&db, "schema.alter"), 0);
    assert_eq!(listed(&db, "commit"), 1);
    run(&db, &camera_insert(1, 4));
    assert_eq!(note(&db, 1), text("Inspect camera cable"));
    let before = db.committed_watermark().unwrap();
    close(db);
    heard.0.lock().unwrap().clear();
    let db = open_with(&path, options).unwrap();
    assert!(heard.0.lock().unwrap().is_empty());
    assert_eq!(db.committed_watermark().unwrap(), before);
}

#[test]
fn an_update_after_an_insert_of_one_key_fires_the_update_trigger() {
    let path = folder("definitions-insert-then-update");
    let fill = "\
CREATE TABLE marks (id INTEGER PRIMARY KEY, n INTEGER, seen TEXT);
CREATE FUNCTION saw_update AS 'UPDATE marks SET seen = ''updated'' WHERE id = $marks.id AND seen IS NULL';
CREATE TRIGGER on_update AFTER UPDATE ON marks FOR EACH ROW EXECUTE FUNCTION saw_update();
";
    let db = defined(&path, &[("marks.sql", fill)]).unwrap();
    let tx = db.transaction().unwrap();
    tx.execute("INSERT INTO marks (id, n) VALUES (1, 1)", &params! {})
        .unwrap();
    tx.execute("UPDATE marks SET n = 2 WHERE id = 1", &params! {})
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(rows(&db, "SELECT seen FROM marks")[0][0], text("updated"));
}

/// Refuse the requested commit attempt, counting from one, or none for zero.
#[derive(Default)]
struct Approvals {
    refuse: usize,
    calls: Mutex<Vec<&'static str>>,
}

impl DatabasePlugin for Approvals {
    fn before_commit(&self, changes: &ChangeSet, source: CommitSource) -> contextdb::Result<()> {
        assert!(!changes.is_empty());
        assert_eq!(source, CommitSource::AutoCommit);
        let mut calls = self.calls.lock().unwrap();
        calls.push("before");
        if calls.iter().filter(|call| **call == "before").count() == self.refuse {
            return Err(Error::Raised {
                message: "commit veto".into(),
            });
        }
        Ok(())
    }

    fn after_commit(&self, _: &ChangeSet, _: CommitSource) {
        self.calls.lock().unwrap().push("after");
    }

    fn commit_failed(&self, changes: &ChangeSet, source: CommitSource, error: &Error) {
        assert!(!changes.is_empty());
        assert_eq!(source, CommitSource::AutoCommit);
        assert!(
            matches!(error, Error::Raised { message: reason } if reason.as_ref() == "commit veto")
        );
        self.calls.lock().unwrap().push("failed");
    }
}

/// A plug-in that keeps every statement its two hooks hear.
#[derive(Default)]
struct Heard(Mutex<Vec<String>>);

impl DatabasePlugin for Heard {
    fn on_ddl(&self, sql: &str) -> contextdb::Result<()> {
        if sql.starts_with("CREATE SINK refused_by_host") || sql.starts_with("CREATE INDEX refused")
        {
            return Err(Error::Raised {
                message: "refused by the host".into(),
            });
        }
        self.0.lock().unwrap().push(format!(
            "ddl {}",
            sql.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
        ));
        Ok(())
    }

    fn on_query(&self, sql: &str) -> contextdb::Result<()> {
        let words: Vec<_> = sql.split_whitespace().take(2).collect();
        let heard = format!("query {}", words.join(" "));
        self.0.lock().unwrap().push(heard);
        match sql.starts_with("SELECT 'refuse me'") {
            true => Err(Error::Raised {
                message: "refused by the host".into(),
            }),
            false => Ok(()),
        }
    }
}

#[test]
fn a_plug_in_hears_each_definition_and_each_function_it_runs() {
    let path = folder("definitions-plug-in");
    let heard = Arc::new(Heard::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(heard.clone());
    for (name, text) in &CAMERA_FILES[..2] {
        options.definition(name, text);
    }
    let db = open_with(&path, options).unwrap();
    let ddl: Vec<String> = heard
        .0
        .lock()
        .unwrap()
        .drain(..)
        .filter(|s| s.starts_with("ddl"))
        .collect();
    assert_eq!(ddl.len(), 8, "{ddl:?}");
    assert_eq!(ddl[1], "ddl CREATE FUNCTION fill_camera_note");
    // `on_ddl` may refuse a definition's statement, which refuses the open.
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(heard.clone());
    options.definition("host.sql", "CREATE SINK refused_by_host;");
    match open_with(&folder("definitions-plug-in-refused"), options) {
        Err(error @ Error::DefinitionLineRefused { .. }) => {
            let reason = error.to_string();
            assert!(reason.starts_with("host.sql, line 1: "), "{reason}")
        }
        other => panic!("the plug-in refuses the open: {:?}", other.err()),
    }
    run(&db, &camera_insert(7, 4));
    assert!(
        heard
            .0
            .lock()
            .unwrap()
            .contains(&"query UPDATE camera_checks".to_owned())
    );
    // The plug-in may refuse a function's statement, which refuses the write.
    let refuse = "CREATE OR REPLACE FUNCTION fill_camera_note AS 'SELECT ''refuse me'' FROM camera_checks WHERE id = $camera_checks.id'";
    run(&db, refuse);
    let refused = refusal(&db, &camera_insert(8, 4));
    assert!(
        matches!(refused, Error::TriggerFunctionFailed { .. }),
        "{refused:?}"
    );
    assert_eq!(ids(&db, "SELECT id FROM camera_checks"), [7]);
    // The refused write saved no row event, so neither sink is handed anything of it.
    assert_eq!(listed(&db, "row.insert"), 1);
    let (audit, desk) = (
        connect(&db, "audit_log").events,
        connect(&db, "alert_desk").events,
    );
    db.finish_background_work().unwrap();
    assert_eq!((row_ids(&audit), row_ids(&desk)), (vec![7], vec![7]));
}

#[test]
fn a_refused_definition_deletes_no_old_event_when_the_store_is_short_of_room() {
    let path = folder("definitions-at-the-disk-limit");
    let t = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO t VALUES (1, 0)",
    ];
    close(filled(&path, &t));
    // Updates until the store is short of room when a writer's turn is taken, which a copy shows:
    // a write there deletes the oldest events before a plug-in refuses it. In that same state,
    // definitions refused for a missing event type, sink or function, a route's WHERE column, a
    // trigger on another table than its function reads, or a differing table delete none.
    let refused = [
        "CREATE ROUTE lost EVENT nothing TO nowhere;",
        "CREATE EVENT TYPE changed WHEN UPDATE ON t;\nCREATE ROUTE lost EVENT changed TO nowhere;",
        "CREATE TRIGGER t_set AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION nothing();",
        "CREATE EVENT TYPE changed WHEN UPDATE ON t;\nCREATE SINK s;\n\
         CREATE ROUTE r EVENT changed TO s WHERE missing IN ('x');",
        "CREATE FUNCTION f AS 'SELECT id FROM fill WHERE id = $fill.id';\n\
         CREATE TRIGGER t_set AFTER UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f();",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT);",
        "CREATE INDEX t_missing ON t (missing);",
    ];
    let probe = folder("definitions-at-the-disk-limit-probe");
    for n in 1..=200 {
        let (before, _) = raw::saved_event_numbers(&path);
        for text in refused {
            match defined(&path, &[("refused.sql", text)]) {
                Err(error @ Error::DefinitionLineRefused { .. }) => {
                    let reason = error.to_string();
                    assert!(reason.starts_with("refused.sql, line "), "{reason}")
                }
                other => panic!("{text}: refused, not {:?}", other.err()),
            }
            let after = raw::saved_event_numbers(&path).0;
            assert_eq!(
                after, before,
                "{text}: the refused open deleted no old event"
            );
        }
        std::fs::copy(path.join("data"), probe.join("data")).unwrap();
        let mut options = DatabaseOpenOptions::default();
        options.plugin = Some(refusing_plugin(|| Some("refused by the host")));
        let db = open_with(&probe, options).unwrap();
        let refused = db.execute("UPDATE t SET n = -1 WHERE id = 1", &params! {});
        assert!(matches!(refused, Err(Error::Raised { .. })), "{refused:?}");
        close(db);
        if raw::saved_event_numbers(&probe).0 > before {
            let saved = raw::saved_event_ids(&path);
            for limit in [None, Some(DiskLimit::Unlimited)] {
                let host = Arc::new(Approvals {
                    refuse: 1,
                    ..Default::default()
                });
                let mut options = DatabaseOpenOptions::default();
                options.disk_limit = limit;
                options.plugin = Some(host.clone());
                options.definition("veto.sql", "CREATE SINK extra;");
                let error = open_with(&path, options).err();
                assert!(
                    matches!(error, Some(Error::Raised { message: s }) if s.as_ref() == "commit veto")
                );
                assert_eq!(*host.calls.lock().unwrap(), ["before", "failed"]);
                assert_eq!(raw::saved_event_ids(&path), saved);
            }
            return;
        }
        let db = open(&path);
        run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
        close(db);
    }
    panic!("the store never came short of room at an open");
}

#[test]
fn an_open_with_definitions_short_of_room_is_refused_and_waits_for_no_maintenance() {
    let path = folder("definitions-short-of-room");
    let db = filled(&path, &[]);
    // A copy taken while the store is open opens as after a crash, its free space not yet
    // found: a write there waits for the engine's maintenance worker to find it.
    let copy = folder("definitions-short-of-room-copy");
    std::fs::copy(path.join("data"), copy.join("data")).unwrap();
    let raised = folder("definitions-raised-at-open");
    std::fs::copy(path.join("data"), raised.join("data")).unwrap();
    close(db);
    // The worker is not started until the open returns, so the open's own write is refused at
    // once and waits for none.
    let mut engine = DatabaseOpenOptions::default();
    engine.definition("sink.sql", "CREATE SINK extra;");
    let refused = Database::open_with_options(&copy, engine).map(drop);
    support::assert_disk_refusal(refused);
    assert!(open(&copy).declared_events().unwrap().sinks.is_empty());

    // A raise gives the very same definition room. The raise is saved first,
    // and neither commit is repeated when the options are given again.
    let mut options = DatabaseOpenOptions::default();
    options.disk_limit = Some(DiskLimit::Unlimited);
    let host = Arc::new(Approvals::default());
    options.plugin = Some(host.clone());
    options.definition("sink.sql", "CREATE SINK extra;");
    let db = open_with(&raised, options.clone()).unwrap();
    let events = shown(&db, "SHOW EVENTS LIMIT 4");
    assert_eq!(word(&events[1], "type"), "schema.create");
    assert_eq!(word(&events[3], "type"), "setting.set");
    let before = db.committed_watermark().unwrap();
    close(db);
    let db = open_with(&raised, options).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::Unlimited);
    assert_eq!(db.committed_watermark().unwrap(), before);
    assert_eq!(db.declared_events().unwrap().sinks[0].name, "extra");
    assert_eq!(
        *host.calls.lock().unwrap(),
        ["before", "before", "after", "after"],
        "approve definitions, commit the raise, then confirm definitions"
    );
}

#[test]
fn a_plug_in_refuses_an_index_a_definition_adds_to_a_stored_table() {
    let path = folder("definitions-plug-in-index");
    let vectors = "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, v VECTOR(2) PARTITION_KEY (ctx));";
    let files = [CAMERA_FILES[0], ("notes.sql", vectors)];
    close(defined(&path, &files).unwrap());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(Arc::new(Heard::default()));
    let index = "CREATE INDEX refused ON camera_checks (missed_checks);";
    options.definition("index.sql", index);
    match open_with(&path, options) {
        Err(error @ Error::DefinitionLineRefused { .. }) => {
            let reason = error.to_string();
            assert!(reason.starts_with("index.sql, line 1: "), "{reason}")
        }
        other => panic!("the plug-in refuses the open: {:?}", other.err()),
    }
    // The same index without the plug-in is declared, and filled from the stored rows.
    let db = open(&path);
    run(&db, "INSERT INTO camera_checks VALUES (1, 5, NULL)");
    run(&db, "CREATE INDEX notes_by_ctx ON notes (ctx)");
    run(&db, "DROP INDEX notes_by_ctx ON notes");
    close(db);
    let host = Arc::new(Approvals::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(host.clone());
    options
        .definition(files[1].0, files[1].1)
        .definition("index.sql", index);
    let db = open_with(&path, options.clone()).unwrap();
    assert_eq!(*host.calls.lock().unwrap(), ["before", "after"]);
    close(db);
    let db = open_with(&path, options).unwrap();
    assert_eq!(*host.calls.lock().unwrap(), ["before", "after"]);
    assert_eq!(
        ids(&db, "SELECT id FROM camera_checks WHERE missed_checks = 5"),
        [1]
    );
}

#[test]
fn a_refused_fresh_open_leaves_the_folders_disk_count_as_it_was() {
    let path = folder("definitions-fresh-disk-count");
    let db = defined(&path, &CAMERA_FILES[..1]).unwrap();
    run(&db, "INSERT INTO camera_checks VALUES (1, 5, NULL)");
    db.set_disk_limit(data_file(&path) * 2).unwrap();
    close(db);
    // The page every program that grows the folder shares: whether it is counted, the limit,
    // and the bytes used.
    let told =
        |path: &std::path::Path| std::fs::read(path.join("disk_usage")).unwrap()[..24].to_vec();
    let before = told(&path);
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.definition("broken.sql", "CREATE ROUTE lost EVENT nothing TO nowhere;");
    let refused = open_with(&path, fresh).err();
    assert!(
        matches!(
            &refused,
            Some(error @ Error::DefinitionLineRefused { .. }) if error.to_string().starts_with("broken.sql, line 1:")
        ),
        "expected broken.sql line 1 refusal, got {refused:?}"
    );
    assert_eq!(told(&path), before, "the page describes the store there");
    assert!(
        !path.join("disk_usage.creating").exists(),
        "its own page is removed"
    );
    // The definition commits to the unnamed file, then the host refuses the
    // disk limit. Even with an engine worker, neither temporary file survives.
    let absent = folder("definitions-refused-limit");
    for (dir, create) in [(&path, Create::Fresh), (&absent, Create::IfMissing)] {
        let host = Arc::new(Approvals {
            refuse: 2,
            ..Default::default()
        });
        let mut options = DatabaseOpenOptions::default();
        options.create = create;
        options.disk_limit = Some(DiskLimit::from_mib(64));
        options.plugin = Some(host.clone());
        options.definition("new.sql", "CREATE SINK extra;");
        let error = Database::open_with_options(dir, options).err();
        assert!(matches!(error, Some(Error::Raised { message: s }) if s.as_ref() == "commit veto"));
        assert_eq!(
            *host.calls.lock().unwrap(),
            ["before", "after", "before", "failed"]
        );
        for file in ["disk_usage.creating", "data.creating"] {
            assert!(!dir.join(file).exists(), "{:?}", listing(dir));
        }
    }
    assert!(!absent.join("data").exists());
    assert!(!absent.join("disk_usage").exists());
    assert_eq!(told(&path), before);
    let db = open(&path);
    assert_eq!(ids(&db, "SELECT id FROM camera_checks"), [1]);
    assert!(db.declared_events().unwrap().sinks.is_empty());
    close(db);
    // Accepted, the new store is counted once it is `data`, and the count is marked as made.
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.disk_limit = Some(DiskLimit::from_mib(64));
    fresh.definition(CAMERA_FILES[0].0, CAMERA_FILES[0].1);
    let db = open_with(&path, fresh).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::from_mib(64));
    let page = told(&path);
    assert_eq!(&page[..8], b"counted1");
    let used = u64::from_ne_bytes(page[16..24].try_into().unwrap());
    assert_eq!(used, data_file(&path), "the bytes of the new `data`");
    close(db);
}

/// A declaration in a transaction of a handle that may not run it is refused before the
/// plug-in's `on_ddl` hears it; one the handle may run reaches `on_ddl` once. `on_query` hears
/// each statement.
#[test]
fn a_plug_in_never_hears_a_declaration_the_handle_may_not_run() {
    let path = folder("definitions-plug-in-authority");
    let heard = Arc::new(Heard::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(heard.clone());
    let db = open_with(&path, options).unwrap();
    let scoped = named(&db, agent("a"));
    let tx = scoped.transaction().unwrap();
    let denied = tx.execute("CREATE SINK denied TYPE callback", &params! {});
    assert!(
        matches!(&denied, Err(Error::AdminRequired { .. })),
        "{denied:?}"
    );
    drop(tx);
    let tx = db.transaction().unwrap();
    tx.execute("CREATE SINK allowed TYPE callback", &params! {})
        .unwrap();
    tx.commit().unwrap();
    let heard = heard.0.lock().unwrap().clone();
    assert_eq!(
        heard,
        [
            "query CREATE SINK",
            "query CREATE SINK",
            "ddl CREATE SINK allowed"
        ],
        "the denied declaration never reaches on_ddl"
    );
    drop(scoped);
    close(db);
}

/// Told first to run the statement alone, he would do so and only then learn that he may not.
#[test]
fn a_handle_that_may_not_run_a_statement_is_told_so_in_a_transaction_too() {
    let db = open(&folder("definitions-authority-in-transaction"));
    let scoped = named(&db, agent("a"));
    for (sql, named) in [
        ("DROP SINK s", "DROP SINK"),
        ("ALTER SINK s SKIP EVENT '1.0'", "ALTER SINK"),
        ("ALTER SINK s SEEK OLDEST", "ALTER SINK"),
        ("REGENERATE STORE_ID", "REGENERATE STORE_ID"),
    ] {
        let tx = scoped.transaction().unwrap();
        let denied = tx.execute(sql, &params! {}).map(drop);
        assert!(
            matches!(&denied, Err(Error::AdminRequired { statement }) if statement.starts_with(named)),
            "{sql}: a narrowed handle may not run it, in a transaction or alone: {denied:?}"
        );
    }
}

/// A store whose event type `seen` leads by a route with a condition from the table `sure`, where
/// `confidence` is a number. It is a text in the table `told`.
fn routed_from_sure(name: &str) -> PathBuf {
    let path = folder(name);
    let db = open(&path);
    db.run_all(&[
        "CREATE TABLE sure (id INTEGER PRIMARY KEY, confidence REAL)",
        "CREATE TABLE told (id INTEGER PRIMARY KEY, confidence TEXT)",
        "CREATE SINK out",
        "CREATE EVENT TYPE seen WHEN INSERT ON sure",
        "CREATE ROUTE r EVENT seen TO out WHERE confidence > 0.9",
    ]);
    close(db);
    path
}

#[test]
fn an_event_type_is_not_moved_to_a_table_where_a_routes_condition_does_not_fit() {
    let path = routed_from_sure("definitions-moved-under-a-condition");
    let moved = "CREATE EVENT TYPE seen WHEN INSERT ON told;";
    let refused = defined(&path, &[("events.sql", moved)]).err();
    let Some(Error::DefinitionLineRefused { error, .. }) = &refused else {
        panic!("the condition compares a TEXT with a number now: {refused:?}")
    };
    assert!(matches!(**error, Error::NotComparable { .. }), "{error:?}");
}

#[test]
fn an_event_type_moves_together_with_a_condition_that_fits_its_new_table() {
    let path = routed_from_sure("definitions-moved-with-a-condition");
    let moved = "CREATE EVENT TYPE seen WHEN INSERT ON told;\n\
        CREATE ROUTE r EVENT seen TO out WHERE confidence = 'high';";
    let db = defined(&path, &[("events.sql", moved)]).unwrap();
    let sent = connect(&db, "out").events;
    run(&db, "INSERT INTO told VALUES (2, 'high'), (3, 'low')");
    db.finish_background_work().unwrap();
    assert_eq!(row_ids(&sent), [2]);
    close(db);
}

#[test]
fn a_reserved_index_name_in_a_file_is_refused_even_when_the_index_matches() {
    let path = folder("definition-reserved-index");
    let db = open(&path);
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    let index = "CREATE INDEX __pk_id ON t (id)";
    let typed = refusal(&db, index);
    assert_eq!(
        typed.to_string(),
        "reserved index name: t.__pk_id uses reserved prefix `__pk_`"
    );
    close(db);

    let file = format!("CREATE TABLE earlier (id INT);\n{index};");
    let error = defined(&path, &[("keys.sql", &file)])
        .err()
        .expect("reserved index");
    assert_eq!(error.to_string(), format!("keys.sql, line 2: {typed}"));
    let Error::DefinitionLineRefused {
        definition,
        line,
        error: cause,
    } = error
    else {
        panic!("expected a refusal with a file and line: {error:?}");
    };
    assert_eq!(definition, "keys.sql");
    assert_eq!(line, 2);
    assert!(matches!(*cause, Error::ReservedIndexName { .. }), "{cause}");
    assert_eq!(open(&path).table_names().unwrap().as_slice(), ["t"]);
}

/// What a folder holds, by path from it: each file's bytes, `None` for a folder in it. `None` in
/// all when there is no such folder.
fn held_on_disk(folder: &std::path::Path) -> Option<Vec<(std::path::PathBuf, Option<Vec<u8>>)>> {
    fn add(at: &std::path::Path, all: &mut Vec<(std::path::PathBuf, Option<Vec<u8>>)>) {
        for name in listing(at) {
            let path = at.join(name);
            if path.is_dir() {
                all.push((path.clone(), None));
                add(&path, all);
            } else {
                all.push((path.clone(), std::fs::read(&path).ok()));
            }
        }
    }
    folder.exists().then(|| {
        let mut all = Vec::new();
        add(folder, &mut all);
        all
    })
}

/// The definition files are read before a file of the store is touched. So a file that cannot be
/// parsed is what the open tells of, whatever is wrong with the store beside it, and nothing on
/// the disk is made or changed.
#[test]
fn a_definition_file_that_does_not_read_is_told_before_any_fault_of_the_store() {
    let at = folder("definitions-before-the-store");
    let (missing, damaged, open_already) = (at.join("none"), at.join("damaged"), at.join("open"));
    let under_a_file = at.join("file").join("store");
    std::fs::write(at.join("file"), b"no folder").unwrap();
    close(open(&damaged));
    std::fs::write(damaged.join("data"), [7; 8192]).unwrap();
    let written = open(&open_already);

    let opened = |store: &std::path::Path, create, text: &str| {
        let mut options = DatabaseOpenOptions::default();
        options.create = create;
        options.definition("site.sql", text);
        open_with(store, options).map(close)
    };
    let sound = "CREATE TABLE sites (id INTEGER PRIMARY KEY);";
    for (what, store, create) in [
        ("no store is there", &missing, Create::Never),
        ("no store is there to replace", &missing, Create::Fresh),
        (
            "a new store cannot be made",
            &under_a_file,
            Create::IfMissing,
        ),
        ("its data is damaged", &damaged, Create::IfMissing),
        ("this program has it open", &open_already, Create::IfMissing),
        (
            "nothing is wrong, and it would be made",
            &missing,
            Create::IfMissing,
        ),
    ] {
        let before = held_on_disk(&at);
        let refused = opened(store, create, "CREATE TABEL sites;");
        assert!(
            matches!(&refused, Err(error @ Error::DefinitionRefused { .. })
                if error.to_string().starts_with("site.sql: ")),
            "{what}: the definition file that does not read is told first: {refused:?}"
        );
        assert!(
            held_on_disk(&at) == before,
            "{what}: an open refused for its definition file made or changed a file"
        );
        // The same open with a file that reads tells of the store.
        let refused = opened(store, create, sound);
        let of_the_store = match &refused {
            Err(Error::StoreMissing { .. }) => "missing",
            Err(Error::StoreIo { .. }) => "io",
            Err(Error::StoreCorrupted { .. }) => "corrupted",
            Err(Error::DatabaseOpenInThisProcess { .. }) => "open",
            Ok(()) => "made",
            Err(other) => panic!("{what}: {other:?}"),
        };
        let wanted = match create {
            Create::IfMissing if *store == missing => "made",
            Create::IfMissing if *store == damaged => "corrupted",
            Create::IfMissing if *store == open_already => "open",
            Create::IfMissing => "io",
            _ => "missing",
        };
        assert_eq!(of_the_store, wanted, "{what}: {refused:?}");
    }
    close(written);
}

/// The value of a setting whose SHOW has one number.
fn setting(db: &Database, name: &str) -> i64 {
    whole(&shown(db, &format!("SHOW {name}"))[0], "limit")
}

/// The store at `folder` opened with one definition file of this text.
fn with_file(folder: &std::path::Path, text: &str) -> contextdb::Result<Database> {
    defined(folder, &[("settings.sql", text)])
}

/// The reason why this text is refused as a definition of the store at `folder`.
fn refusal_of_file(folder: &std::path::Path, text: &str) -> String {
    with_file(folder, text).err().expect("refused").to_string()
}

const TABLE_AND_SETTINGS: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY);\n\
                                  SET CASCADE_DEPTH_LIMIT 5;\nSET DISK_LIMIT 1G;";

#[test]
fn the_settings_of_a_definition_are_saved_in_one_commit_with_what_it_declares() {
    let db = with_file(&folder("definitions-set"), TABLE_AND_SETTINGS).unwrap();
    let events = shown(&db, "SHOW EVENTS");
    let mut kinds: Vec<_> = events.iter().map(|event| word(event, "type")).collect();
    kinds.sort();
    assert_eq!(
        kinds,
        ["commit", "schema.create", "setting.set", "setting.set"]
    );
    let first = &events[0]["commit"];
    assert!(events.iter().all(|event| event["commit"] == *first));
}

#[test]
fn a_setting_that_the_store_has_already_makes_no_commit() {
    let path = folder("definitions-set-again");
    let db = with_file(&path, TABLE_AND_SETTINGS).unwrap();
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let db = with_file(&path, TABLE_AND_SETTINGS).unwrap();
    assert_eq!(db.committed_watermark().unwrap(), watermark);
}

#[test]
fn a_setting_changed_by_hand_goes_back_to_what_the_definition_says() {
    let path = folder("definitions-set-by-hand");
    let db = with_file(&path, TABLE_AND_SETTINGS).unwrap();
    run(&db, "SET CASCADE_DEPTH_LIMIT 9");
    close(db);
    let db = with_file(&path, TABLE_AND_SETTINGS).unwrap();
    assert_eq!(setting(&db, "CASCADE_DEPTH_LIMIT"), 5);
}

#[test]
fn a_setting_stays_when_its_definition_is_left_out() {
    let path = folder("definitions-set-left-out");
    close(with_file(&path, TABLE_AND_SETTINGS).unwrap());
    assert_eq!(setting(&open(&path), "CASCADE_DEPTH_LIMIT"), 5);
}

#[test]
fn of_definitions_that_set_the_same_the_last_counts() {
    let files = [
        (
            "a.sql",
            "SET CASCADE_DEPTH_LIMIT 4; SET CASCADE_DEPTH_LIMIT 6;",
        ),
        ("b.sql", "SET CASCADE_DEPTH_LIMIT 7;"),
    ];
    let db = defined(&folder("definitions-set-twice"), &files).unwrap();
    assert_eq!(setting(&db, "CASCADE_DEPTH_LIMIT"), 7);
}

#[test]
fn a_refused_definition_saves_none_of_its_settings() {
    let path = folder("definitions-set-refused");
    close(with_file(&path, TABLE_AND_SETTINGS).unwrap());
    let text = "SET CASCADE_DEPTH_LIMIT 7;\nCREATE ROUTE lost EVENT nothing TO nowhere;";
    let reason = refusal_of_file(&path, text);
    assert!(reason.starts_with("settings.sql, line 2: "), "{reason}");
    assert_eq!(setting(&open(&path), "CASCADE_DEPTH_LIMIT"), 5);
}

#[test]
fn a_value_out_of_range_is_refused_at_its_line() {
    let path = folder("definitions-set-out-of-range");
    let reason = refusal_of_file(&path, "\nSET STORAGE_COMPACTION START_RATIO 1.5;");
    assert!(reason.starts_with("settings.sql, line 2: "), "{reason}");
}

#[test]
fn two_compaction_ratios_that_fit_each_other_may_stand_in_either_order() {
    for (start, stop) in [("0.90", "0.85"), ("0.50", "0.40")] {
        let start = format!("SET STORAGE_COMPACTION START_RATIO {start};");
        let stop = format!("SET STORAGE_COMPACTION STOP_RATIO {stop};");
        for text in [format!("{start}\n{stop}"), format!("{stop}\n{start}")] {
            close(with_file(&folder("definitions-set-ratios"), &text).unwrap());
        }
    }
}

#[test]
fn of_two_compaction_ratios_that_disagree_the_later_line_is_refused() {
    let path = folder("definitions-set-ratios-refused");
    let start = "SET STORAGE_COMPACTION START_RATIO 0.50;";
    let stop = "SET STORAGE_COMPACTION STOP_RATIO 0.60;";
    for text in [format!("{start}\n{stop}"), format!("{stop}\n{start}")] {
        let reason = refusal_of_file(&path, &text);
        assert!(reason.starts_with("settings.sql, line 2: "), "{reason}");
    }
}

#[test]
fn of_two_disagreeing_ratios_the_later_line_is_refused_also_when_the_store_has_its_value() {
    let path = folder("definitions-set-ratio-stored");
    let stop = "SET STORAGE_COMPACTION STOP_RATIO 0.60;";
    let start = "SET STORAGE_COMPACTION START_RATIO 0.90;";
    close(with_file(&path, &format!("{start}{stop}")).unwrap());
    let text = format!("SET STORAGE_COMPACTION START_RATIO 0.50;\n{stop}");
    let reason = refusal_of_file(&path, &text);
    assert!(reason.starts_with("settings.sql, line 2: "), "{reason}");
}

#[test]
fn a_disk_limit_given_to_the_open_goes_before_a_definitions() {
    let mut options = DatabaseOpenOptions::default();
    options.disk_limit = Some(DiskLimit::from_mib(512));
    options.definition("settings.sql", TABLE_AND_SETTINGS);
    let db = open_with(&folder("definitions-disk-option"), options).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::from_mib(512));
}

#[test]
fn a_memory_limit_given_to_the_open_goes_before_a_definitions() {
    let path = folder("definitions-memory-option");
    let db = open(&path);
    run(&db, "SET MEMORY_LIMIT 128M");
    close(db);
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::from_mib(96);
    options.definition("settings.sql", "SET MEMORY_LIMIT 64M;");
    let db = open_with(&path, options).unwrap();
    assert_eq!(setting(&db, "MEMORY_LIMIT"), 96 << 20);
    close(db);
    assert_eq!(setting(&open(&path), "MEMORY_LIMIT"), 128 << 20);
}

#[test]
fn a_plug_in_hears_each_set_that_changes_something_in_the_order_of_the_file() {
    let path = folder("definitions-set-heard");
    close(with_file(&path, "SET CASCADE_DEPTH_LIMIT 5;").unwrap());
    let heard = Arc::new(Heard::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(heard.clone());
    let text = "SET DISK_LIMIT 1G; SET CASCADE_DEPTH_LIMIT 5; CREATE SINK s ; \
                SET EVENT_RETENTION_AGE '1 day';";
    options.definition("settings.sql", text);
    let _db = open_with(&path, options).unwrap();
    let heard = heard.0.lock().unwrap();
    let order = [
        "query SET DISK_LIMIT",
        "query CREATE SINK",
        "ddl CREATE SINK s",
        "query SET EVENT_RETENTION_AGE",
    ];
    assert_eq!(*heard, order);
}

/// A plug-in that keeps every statement it is told has succeeded.
#[derive(Default)]
struct Succeeded(Mutex<Vec<String>>);

impl DatabasePlugin for Succeeded {
    fn post_query(&self, sql: &str, _: std::time::Duration, outcome: &contextdb::QueryOutcome) {
        if matches!(outcome, contextdb::QueryOutcome::Success { .. }) {
            self.0.lock().unwrap().push(sql.to_owned());
        }
    }
}

#[test]
fn a_plug_in_hears_no_success_for_a_set_that_the_open_refuses() {
    let succeeded = Arc::new(Succeeded::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(succeeded.clone());
    // Above the default start ratio, so refused beside it.
    options.definition("ratio.sql", "SET STORAGE_COMPACTION STOP_RATIO 0.60;");
    let refused = open_with(&folder("definitions-set-no-success"), options);
    assert!(refused.is_err());
    assert_eq!(*succeeded.0.lock().unwrap(), [""; 0]);
}

#[test]
fn a_memory_limit_in_a_definition_holds_from_the_start_of_its_open() {
    let path = folder("definitions-memory-first");
    let refused = with_file(&path, "SET MEMORY_LIMIT 2M;").err();
    assert!(
        matches!(refused, Some(Error::MemoryLimitExceeded { limit_bytes, .. }) if limit_bytes == 2 << 20),
        "{refused:?}"
    );
    assert!(!path.join("data").exists(), "{:?}", listing(&path));
}

#[test]
fn the_default_memory_limit_in_a_definition_sizes_the_page_cache_of_that_open() {
    let path = folder("definitions-memory-default");
    close(with_file(&path, "SET MEMORY_LIMIT 512M;").unwrap());
    let used = || {
        let db = with_file(&path, "SET MEMORY_LIMIT DEFAULT;").unwrap();
        db.memory_used()
    };
    assert_eq!(used(), used());
}

/// A closed store with four million bytes of text to index, whose disk limit leaves an index no
/// room, and that limit.
fn full_store(name: &str) -> (std::path::PathBuf, u64) {
    let path = folder(name);
    let db = open(&path);
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 0..40 {
        let rows = (n * 500..(n + 1) * 500).map(|id| format!("({id}, '{}')", letters(id, 200)));
        let rows: Vec<_> = rows.collect();
        run(&db, &format!("INSERT INTO t VALUES {}", rows.join(", ")));
    }
    let limit = data_file(&path) + (1 << 20);
    db.set_disk_limit(DiskLimit::Bytes(limit)).unwrap();
    close(db);
    (path, limit)
}

const INDEX: &str = "CREATE INDEX by_body ON t (body);";

#[test]
fn an_index_has_the_room_that_its_own_definition_gives() {
    let (path, _) = full_store("definitions-room");
    let oldest = raw::saved_event_numbers(&path).0;
    close(with_file(&path, &format!("{INDEX}\nSET DISK_LIMIT 1G;")).unwrap());
    assert_eq!(
        raw::saved_event_numbers(&path).0,
        oldest,
        "no event gave way"
    );
}

#[test]
fn a_disk_limit_refused_with_its_definition_gives_no_room() {
    let (path, limit) = full_store("definitions-room-refused");
    let text = "SET DISK_LIMIT 1G;\nCREATE INDEX missing ON t (missing);";
    refusal_of_file(&path, text);
    assert_eq!(open(&path).disk_limit().unwrap(), DiskLimit::Bytes(limit));
}

#[test]
fn a_setting_beside_an_index_built_in_parts_is_saved_with_its_event() {
    let (path, limit) = full_store("definitions-set-in-parts");
    let db = with_file(&path, &format!("{INDEX}\nSET DISK_LIMIT 1G;")).unwrap();
    assert_eq!(db.disk_limit().unwrap(), DiskLimit::from_mib(1024));
    let events = shown(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 1");
    let body = Value::Json(serde_json::json!({"from": limit, "to": 1u64 << 30}));
    assert_eq!(events[0]["body"], body);
}

#[test]
fn a_word_index_in_a_definition_file_is_declared_once_and_a_changed_one_is_refused() {
    let path = folder("definition-word-index");
    let body = "CREATE INDEX body_words ON notes USING words (body) WITH (language = 'english');";
    let file = format!(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT);\n{body}\n\
         CREATE INDEX title_words ON notes USING words (title);\n"
    );
    let db = defined(&path, &[("notes.sql", &file)]).expect("a file may declare word indexes");
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let db = defined(&path, &[("notes.sql", &file)]).expect("the file declares what is there");
    assert_eq!(
        db.committed_watermark().unwrap(),
        watermark,
        "the same file a second time is no change"
    );
    close(db);
    // An index of the same name and column that finds other rows is another index.
    for other in [
        "CREATE INDEX body_words ON notes USING words (body) WITH (language = 'german');",
        "CREATE INDEX body_words ON notes USING words (body);",
        "CREATE INDEX body_words ON notes (body);",
    ] {
        let error = defined(&path, &[("notes.sql", &file.replace(body, other))])
            .err()
            .unwrap_or_else(|| panic!("a user is told that {other} is not what the store has"));
        assert_eq!(
            error.to_string(),
            format!(
                "notes.sql, line 2: 'body_words' differs from the store: the store has \
                 \"{body}\", the file has \"{other}\""
            ),
            "a user reads both declarations, each with its kind and language"
        );
    }
}
