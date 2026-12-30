//! The memory and disk limits for the subject of `behaviour/definitions.rs`.

use crate::support;
use crate::support::definitions::INDEX;
use crate::support::definitions::*;
use contextdb::{Create, Database, DatabaseOpenOptions, DiskLimit, Error};
use std::sync::Arc;
use support::*;

#[test]
fn a_refused_definition_deletes_no_old_event_when_the_store_is_short_of_room() {
    let path = folder("definitions-at-the-disk-limit");
    let t = [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
        "INSERT INTO t VALUES (1, 0)",
    ];
    close(filled(&path, &t));
    // Updates until the store is short of room when a writer's turn is taken, which a copy shows:
    // a write there deletes the oldest events before it is refused for its key. In that same state,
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
        let ids_before = raw::saved_event_ids(&path);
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
            // With a higher disk limit given, the store's own stays as it was.
            let mut raised = DatabaseOpenOptions::default();
            raised.disk_limit = Some(DiskLimit::Unlimited);
            raised.definition("refused.sql", text);
            let refused = open_with(&path, raised).err();
            let of_the_line = matches!(refused, Some(Error::DefinitionLineRefused { .. }));
            assert!(of_the_line, "{text}: refused, not {refused:?}");
            assert_eq!(raw::saved_event_ids(&path), ids_before, "{text}");
        }
        std::fs::copy(path.join("data"), probe.join("data")).unwrap();
        let db = open(&probe);
        let refused = refusal(&db, "INSERT INTO t VALUES (1, -1)");
        let there = matches!(refused, Error::UniqueViolation { .. });
        assert!(there, "row 1 is there: {refused:?}");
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
}

#[test]
fn a_refused_fresh_open_leaves_the_folders_disk_count_as_it_was() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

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
    // The definition commits to the unnamed file, then the save of the disk limit fails. Even
    // with an engine worker, neither temporary file survives.
    let absent = folder("definitions-refused-limit");
    for (dir, create) in [(&path, Create::Fresh), (&absent, Create::IfMissing)] {
        let mut options = failing_limit_save(DiskLimit::from_mib(64));
        // 1 once the definition was written, and then once it was synced.
        let (saved, seen) = (Arc::new(AtomicU64::new(0)), AtomicU64::new(0));
        let defined = saved.clone();
        options.storage = Some(watched(options.storage.take().unwrap(), move |call| {
            match call {
                Call::Write(_, data) if holds(data, b"CREATE SINK extra") => {
                    seen.store(1, SeqCst);
                }
                Call::Sync => defined.store(seen.load(SeqCst), SeqCst),
                _ => {}
            }
            Ok(())
        }));
        options.create = create;
        options.definition("new.sql", "CREATE SINK extra;");
        let refused = Database::open_with_options(dir, options).err().unwrap();
        assert!(refused.to_string().contains("limit refused"), "{refused}");
        assert_eq!(saved.load(SeqCst), 1, "the definition was saved first");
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
