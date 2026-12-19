//! Definitions given when a store is opened, and functions a trigger runs: the camera walkthrough
//! of the docs, with no Rust code behind its trigger. Everything a definition declares is saved
//! in one commit or not at all, and a reopen with the same definitions changes nothing.
mod support;

use std::sync::{Arc, Mutex};

use contextdb::{
    ChangeSet, CommitSource, Create, Database, DatabaseOpenOptions, DatabasePlugin, Error, Value,
    params,
};
use support::*;

/// Opens `folder` with these definitions, as named files.
fn defined(
    folder: &std::path::Path,
    files: &[(&str, &str)],
) -> contextdb::Result<contextdb::Database> {
    let mut options = DatabaseOpenOptions::default();
    for (name, text) in files {
        options.definition(name, text);
    }
    open_with(folder, options)
}

/// The note of the check `id`.
fn note(db: &contextdb::Database, id: i64) -> Value {
    let sql = "SELECT notes FROM camera_checks WHERE id = $id";
    let found = db.execute(sql, &params! { "id" => id }).unwrap();
    found.rows()[0][0].clone()
}

#[test]
fn the_camera_walkthrough_runs_from_definitions_with_no_code() {
    // The table alone: the row is kept as written and no row event is saved.
    let plain = folder("definitions-base");
    let db = defined(&plain, &[("base.sql", WALKTHROUGH_BASE)]).unwrap();
    run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4)",
    );
    assert_eq!(note(&db, 7), Value::Null);
    assert_eq!(listed(&db, "row.insert"), 0);
    close(db);

    let path = folder("definitions-camera");
    let db = defined(
        &path,
        &[
            ("base.sql", WALKTHROUGH_BASE),
            ("camera.sql", WALKTHROUGH_CAMERA),
        ],
    )
    .unwrap();
    let before = db.read_session(Default::default()).unwrap();
    let pinned = before.into_one_moment().unwrap();
    run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4)",
    );
    assert_eq!(note(&db, 7), Value::Text("Check camera connection".into()));
    // The row, its note and its row event came in one commit: a reader pinned before sees none.
    assert!(rows(&pinned, "SELECT id FROM camera_checks").is_empty());
    assert_eq!(listed(&pinned, "row.insert"), 0);
    let after = db.read_session(Default::default()).unwrap();
    assert_eq!(
        rows(&after, "SELECT notes FROM camera_checks")[0][0],
        note(&db, 7)
    );
    let saved = listed(&after, "row.insert");
    assert!(saved > 0);
    assert_eq!(
        listed(&db, "row.update"),
        0,
        "the note is part of the insert"
    );
    // Each sink reads from its own place: the audit log's reading leaves the alert desk owed.
    let audit = connect(&db, "audit_log").events;
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&audit), [7]);
    // A seek sends the audit log back to its oldest kept event, and it is handed row 7 again.
    db.seek_sink("audit_log", None).unwrap();
    db.run_maintenance_cycle().unwrap();
    assert_eq!(row_ids(&audit), [7, 7]);
    let desk = shown(&db, "SHOW SINKS");
    let desk = desk
        .iter()
        .find(|row| row["name"] == text("alert_desk"))
        .unwrap();
    assert_eq!(desk["waiting"], Value::Int64(1));
    close(db);

    // Replaced by the site's text, the next row gets the site's note and row 7 keeps its own.
    let db = defined(
        &path,
        &[
            ("base.sql", WALKTHROUGH_BASE),
            ("camera.sql", WALKTHROUGH_CAMERA),
            ("site.sql", WALKTHROUGH_SITE),
        ],
    );
    let db = db.unwrap();
    let alerts = connect(&db, "alert_desk").events;
    assert_eq!(
        db.run_maintenance_cycle().unwrap().delivered,
        Some(1),
        "caught up after a restart"
    );
    assert_eq!(row_ids(&alerts), [7]);
    run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (8, 3)",
    );
    assert_eq!(note(&db, 8), Value::Text("Inspect camera cable".into()));
    assert_eq!(note(&db, 7), Value::Text("Check camera connection".into()));
    assert_eq!(listed(&db, "schema.alter"), 1, "the replaced function");
    // The same definitions again make no commit.
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let files = [
        ("base.sql", WALKTHROUGH_BASE),
        ("camera.sql", WALKTHROUGH_CAMERA),
        ("site.sql", WALKTHROUGH_SITE),
    ];
    let db = defined(&path, &files).unwrap();
    assert_eq!(db.committed_watermark().unwrap(), watermark);
    close(db);

    // Without the site's definition, the camera's text is back.
    let db = defined(
        &path,
        &[
            ("base.sql", WALKTHROUGH_BASE),
            ("camera.sql", WALKTHROUGH_CAMERA),
        ],
    )
    .unwrap();
    run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (9, 6)",
    );
    assert_eq!(note(&db, 9), Value::Text("Check camera connection".into()));
    assert_eq!(note(&db, 8), Value::Text("Inspect camera cable".into()));
    assert_eq!(listed(&db, "schema.alter"), 2);
    db.verify().expect("sound");
}

#[test]
fn a_refused_definition_saves_nothing_and_names_its_file_and_line() {
    let path = folder("definitions-refused");
    let db = defined(&path, &[("base.sql", WALKTHROUGH_BASE)]).unwrap();
    let watermark = db.committed_watermark().unwrap();
    close(db);
    let reason = |refused: contextdb::Result<contextdb::Database>| match refused {
        Err(Error::SchemaInvalid { reason }) => reason,
        other => panic!("a refused open is SchemaInvalid: {:?}", other.err()),
    };
    // A later statement's refusal takes back the camera's declarations before it.
    let broken = "CREATE SINK extra;\n\nCREATE ROUTE lost EVENT nothing TO extra;\n";
    let files = [
        ("base.sql", WALKTHROUGH_BASE),
        ("camera.sql", WALKTHROUGH_CAMERA),
        ("broken.sql", broken),
    ];
    let said = reason(defined(&path, &files));
    assert_eq!(
        said,
        "broken.sql, line 3: event type 'nothing' does not exist"
    );
    // When two statements disagree, the refusal names the later one: the trigger moved.
    let elsewhere = "CREATE TABLE sites (id INTEGER PRIMARY KEY);\nCREATE TRIGGER note_on_insert \
                     AFTER INSERT ON sites FOR EACH ROW EXECUTE FUNCTION fill_camera_note();\n";
    let files = [
        ("base.sql", WALKTHROUGH_BASE),
        ("camera.sql", WALKTHROUGH_CAMERA),
        ("move.sql", elsewhere),
    ];
    let said = reason(defined(&path, &files));
    assert!(
        said.starts_with("move.sql, line 2: trigger 'note_on_insert' on table 'sites'"),
        "{said}"
    );
    // A table that differs from the store is refused, quoting the two lines, even when a later
    // file declares it as the store has it.
    let other = "CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER);\n";
    let said = reason(defined(
        &path,
        &[("other.sql", other), ("base.sql", WALKTHROUGH_BASE)],
    ));
    assert!(
        said.starts_with(
            "other.sql, line 1: table 'camera_checks' differs from the store: \
                              the store has \""
        ),
        "{said}"
    );
    // Text that does not read is a ParseError that names the file before the line.
    let unread = defined(&path, &[("bad.sql", "CREATE TABLE (;")]);
    assert!(matches!(&unread, Err(Error::ParseError(words)) if words.starts_with("bad.sql: ")));
    // A statement that is not a declaration is refused, and so are two files of one name.
    let insert = "INSERT INTO camera_checks VALUES (1, 1, NULL);";
    let said = reason(defined(&path, &[("rows.sql", insert)]));
    assert!(
        said.starts_with("rows.sql, line 1: a definition holds only CREATE TABLE"),
        "{said}"
    );
    let said = reason(defined(
        &path,
        &[("a.sql", WALKTHROUGH_BASE), ("a.sql", WALKTHROUGH_BASE)],
    ));
    assert_eq!(said, "two definitions are named 'a.sql'");
    // A reserved event type name is refused as a handle's statement is.
    let reserved = "CREATE EVENT TYPE commit WHEN INSERT ON camera_checks;";
    let said = reason(defined(
        &path,
        &[("base.sql", WALKTHROUGH_BASE), ("names.sql", reserved)],
    ));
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
    let files = [("base.sql", WALKTHROUGH_BASE), ("broken.sql", broken)];
    let said = reason(defined(&created, &files));
    assert_eq!(
        said,
        "broken.sql, line 3: event type 'nothing' does not exist"
    );
    assert!(!created.join("data").exists(), "{:?}", listing(&created));
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.definition("broken.sql", broken);
    let said = reason(open_with(&path, fresh));
    assert_eq!(
        said,
        "broken.sql, line 3: event type 'nothing' does not exist"
    );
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
        Err(Error::SchemaInvalid { reason }) => {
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

/// A plug-in that keeps every statement its two hooks hear.
#[derive(Default)]
struct Heard(Mutex<Vec<String>>);

impl DatabasePlugin for Heard {
    fn on_ddl(&self, sql: &str) -> contextdb::Result<()> {
        if sql.starts_with("CREATE SINK refused_by_host") || sql.starts_with("CREATE INDEX refused")
        {
            return Err(Error::PlanError("refused by the host".into()));
        }
        self.0.lock().unwrap().push(format!(
            "ddl {}",
            sql.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
        ));
        Ok(())
    }

    fn on_query(&self, sql: &str) -> contextdb::Result<()> {
        self.0.lock().unwrap().push(format!(
            "query {}",
            sql.split_whitespace().next().unwrap_or("")
        ));
        match sql.starts_with("SELECT 'refuse me'") {
            true => Err(Error::PlanError("refused by the host".into())),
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
    options.definition("base.sql", WALKTHROUGH_BASE);
    options.definition("camera.sql", WALKTHROUGH_CAMERA);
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
        Err(Error::SchemaInvalid { reason }) => {
            assert!(reason.starts_with("host.sql, line 1: "), "{reason}")
        }
        other => panic!("the plug-in refuses the open: {:?}", other.err()),
    }
    run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4)",
    );
    assert!(heard.0.lock().unwrap().contains(&"query UPDATE".to_owned()));
    // The plug-in may refuse a function's statement, which refuses the write.
    let refuse = "CREATE OR REPLACE FUNCTION fill_camera_note AS 'SELECT ''refuse me'' FROM camera_checks WHERE id = $camera_checks.id'";
    run(&db, refuse);
    let refused = refusal(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (8, 4)",
    );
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
    db.run_maintenance_cycle().unwrap();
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
                Err(Error::SchemaInvalid { reason }) => {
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
        options.plugin = Some(Arc::new(RefusesEveryCommit));
        let db = open_with(&probe, options).unwrap();
        let refused = db.execute("UPDATE t SET n = -1 WHERE id = 1", &params! {});
        assert!(matches!(refused, Err(Error::PlanError(_))), "{refused:?}");
        close(db);
        if raw::saved_event_numbers(&probe).0 > before {
            return;
        }
        let db = open(&path);
        run(&db, &format!("UPDATE t SET n = {n} WHERE id = 1"));
        close(db);
    }
    panic!("the store never came short of room at an open");
}

/// The store at `path` with `tables` and a table `fill` filled to a disk limit of the file's
/// own length.
fn filled(path: &std::path::Path, tables: &[&str]) -> Database {
    let db = open(path);
    for sql in tables
        .iter()
        .chain(&["CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)"])
    {
        run(&db, sql);
    }
    db.set_disk_limit(data_file(path)).unwrap();
    for id in 0.. {
        let row = params! { "id" => id, "body" => letters(id, 3000) };
        match db.execute("INSERT INTO fill VALUES ($id, $body)", &row) {
            Ok(_) => assert!(id < 1024, "the free pages of a small file run out"),
            Err(Error::DiskLimitExceeded { .. }) => break,
            Err(other) => panic!("a fill row failed for another reason: {other:?}"),
        }
    }
    db
}

/// A plug-in that refuses every write after the writer's turn is taken.
struct RefusesEveryCommit;

impl DatabasePlugin for RefusesEveryCommit {
    fn before_commit(&self, _: &ChangeSet, _: CommitSource) -> contextdb::Result<()> {
        Err(Error::PlanError("refused by the host".into()))
    }
}

#[test]
fn an_open_with_definitions_short_of_room_is_refused_and_waits_for_no_maintenance() {
    let path = folder("definitions-short-of-room");
    let db = filled(&path, &[]);
    // A copy taken while the store is open opens as after a crash, its free space not yet
    // found: a write there waits for the engine's maintenance worker to find it.
    let copy = folder("definitions-short-of-room-copy");
    std::fs::copy(path.join("data"), copy.join("data")).unwrap();
    close(db);
    // The worker is not started until the open returns, so the open's own write is refused at
    // once and waits for none.
    let mut engine = DatabaseOpenOptions::default();
    engine.definition("sink.sql", "CREATE SINK extra;");
    let refused = Database::open_with_options(&copy, engine).map(drop);
    assert!(
        matches!(refused, Err(Error::DiskLimitExceeded { .. })),
        "{refused:?}"
    );
    assert!(open(&copy).declared_events().unwrap().sinks.is_empty());
}

#[test]
fn a_plug_in_refuses_an_index_a_definition_adds_to_a_stored_table() {
    let path = folder("definitions-plug-in-index");
    let vectors = "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, v VECTOR(2) PARTITION_KEY (ctx));";
    let files = [("base.sql", WALKTHROUGH_BASE), ("notes.sql", vectors)];
    close(defined(&path, &files).unwrap());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(Arc::new(Heard::default()));
    let index = "CREATE INDEX refused ON camera_checks (missed_checks);";
    options.definition("index.sql", index);
    match open_with(&path, options) {
        Err(Error::SchemaInvalid { reason }) => {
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
    let db = defined(&path, &[files[1], ("index.sql", index)]).unwrap();
    assert_eq!(
        ids(&db, "SELECT id FROM camera_checks WHERE missed_checks = 5"),
        [1]
    );
}

#[test]
fn a_refused_fresh_open_leaves_the_folders_disk_count_as_it_was() {
    let path = folder("definitions-fresh-disk-count");
    let db = defined(&path, &[("base.sql", WALKTHROUGH_BASE)]).unwrap();
    run(&db, "INSERT INTO camera_checks VALUES (1, 5, NULL)");
    db.set_disk_limit(data_file(&path) * 2).unwrap();
    close(db);
    // The page every program that grows the folder shares: whether it is counted, the limit,
    // and the bytes used.
    let told = |path: &std::path::Path| std::fs::read(path.join("room")).unwrap()[..24].to_vec();
    let before = told(&path);
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.definition("broken.sql", "CREATE ROUTE lost EVENT nothing TO nowhere;");
    let refused = open_with(&path, fresh).err();
    assert!(
        matches!(
            &refused,
            Some(Error::SchemaInvalid { reason }) if reason.starts_with("broken.sql, line 1:")
        ),
        "expected broken.sql line 1 refusal, got {refused:?}"
    );
    assert_eq!(told(&path), before, "the page describes the store there");
    assert!(
        !path.join("room.creating").exists(),
        "its own page is removed"
    );
    // Accepted, the new store is counted once it is `data`, and the count is marked as made.
    let mut fresh = DatabaseOpenOptions::default();
    fresh.create = Create::Fresh;
    fresh.definition("base.sql", WALKTHROUGH_BASE);
    let db = open_with(&path, fresh).unwrap();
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
        ["query CREATE", "query CREATE", "ddl CREATE SINK allowed"],
        "the denied declaration never reaches on_ddl"
    );
    drop(scoped);
    close(db);
}
