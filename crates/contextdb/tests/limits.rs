//! Store-wide reports, history memory and the handoff of purge-sensitive reads.

mod support;

use contextdb::{Database, DatabaseOpenOptions, Error, ReadLimits, ReadSession, Value, params};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn store_wide_reports_require_an_unrestricted_table_list() {
    let folder = support::folder("store-wide-reports");
    let db = support::open(&folder);
    for sql in [
        "CREATE TABLE admitted (id INTEGER PRIMARY KEY)",
        "CREATE TABLE private (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION add_row AS 'INSERT INTO private VALUES (2)'",
        "CREATE SCHEDULE beat EVERY 60 SECONDS",
        "CREATE EVENT TYPE added WHEN INSERT ON private",
        "CREATE SINK outgoing TYPE callback",
        "CREATE ROUTE outbound EVENT added TO outgoing",
        "INSERT INTO private VALUES (1)",
    ] {
        support::run(&db, sql);
    }
    let unrestricted = db.read_session(ReadLimits::default()).unwrap();
    let status = unrestricted.event_bus_status().unwrap();
    assert!(status.event_types.iter().any(|event| event.name == "added"));
    assert!(status.sinks.iter().any(|sink| sink.name == "outgoing"));
    assert!(
        status
            .schedules
            .iter()
            .any(|schedule| schedule.name == "beat")
    );
    let limits = ReadLimits {
        tables: Some(["admitted".into()].into()),
        ..ReadLimits::default()
    };
    let limited = db.read_session(limits.clone()).unwrap();
    let scoped = support::in_contexts(&db, &[1])
        .read_session(limits)
        .unwrap();
    for sql in [
        "SHOW EVENTS",
        "SHOW FUNCTIONS",
        "SHOW SCHEDULES",
        "SHOW SINKS",
    ] {
        assert!(!support::run(&unrestricted, sql).rows().is_empty(), "{sql}");
        assert!(
            matches!(
                limited.execute(sql, &params! {}),
                Err(Error::ReportNotAllowed)
            ),
            "{sql}"
        );
        assert!(
            matches!(
                scoped.execute(sql, &params! {}),
                Err(Error::AdminRequired { statement }) if statement == sql
            ),
            "{sql}"
        );
    }
    assert!(matches!(
        limited.event_bus_status(),
        Err(Error::ReportNotAllowed)
    ));
    assert!(matches!(
        scoped.event_bus_status(),
        Err(Error::AdminRequired { statement }) if statement == "event_bus_status"
    ));
    support::run(&limited, "SELECT id FROM admitted");
}

#[test]
fn versions_check_visibility_and_more_before_loading_unused_values() {
    const READER_MEMORY: usize = 16 << 20;
    let folder = support::folder("limits-row-versions");
    let db = support::open_limited(&folder, 256 << 20);
    support::run(
        &db,
        "CREATE TABLE notes (id INT PRIMARY KEY, context_id UUID CONTEXT_ID, body TEXT)",
    );
    db.execute(
        "INSERT INTO notes VALUES (1, $context, $body)",
        &params! { "context" => support::context(2), "body" => "x".repeat(READER_MEMORY + 1) },
    )
    .unwrap();
    db.execute(
        "UPDATE notes SET context_id = $context, body = 'small'",
        &params! { "context" => support::context(1) },
    )
    .unwrap();
    support::run(&db, "UPDATE notes SET body = 'current'");

    let mut options = support::reader_options(Some(READER_MEMORY));
    options.limits.cache_share = Some(0);
    let reader = ReadSession::open_with_options(&folder, options.clone()).unwrap();
    let key = [Value::Int64(1)];
    let page = reader.row_versions("notes", &key, 1).unwrap();
    assert!(page.more);
    assert_eq!(page.rows.rows().len(), 1);
    assert_eq!(page.rows.rows()[0][3], Value::Text("small".into()));
    assert!(matches!(
        reader.row_versions("notes", &key, 2),
        Err(Error::MemoryLimitExceeded { .. })
    ));

    options.contexts = Some(support::context_set(&[1]));
    let scoped = ReadSession::open_with_options(&folder, options).unwrap();
    for limit in [1, 2] {
        let page = scoped.row_versions("notes", &key, limit).unwrap_or_else(|error| {
            panic!("limit {limit}: the hidden version is passed by, its large value not loaded: {error:?}")
        });
        let bodies: Vec<_> = page.rows.rows().iter().map(|row| &row[3]).collect();
        assert_eq!(bodies, [&Value::Text("small".into())], "limit {limit}");
        assert!(
            !page.more,
            "limit {limit}: `more` tells of a hidden version"
        );
    }
}

#[test]
fn event_bus_status_refuses_a_sweep_that_left_its_frozen_reader_file_intact() {
    let folder = support::folder("limits-frozen-event-status");
    let aside = folder.join("aside");
    let fault = Arc::new(Mutex::new(None));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let (fault, aside) = (fault.clone(), aside.clone());
        let header_written = AtomicBool::new(false);
        move |call| {
            if matches!(call, support::Call::Write(0, _)) && fault.lock().unwrap().is_some() {
                header_written.store(true, Ordering::SeqCst);
            }
            if matches!(call, support::Call::Sync)
                && header_written.swap(false, Ordering::SeqCst)
                && let Some(path) = fault.lock().unwrap().take()
            {
                // The purge wrote its commit header. Block its sweep at the reader's old name.
                std::fs::rename(&path, &aside).unwrap();
                std::fs::create_dir(path).unwrap();
            }
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    support::run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    support::run(&db, "INSERT INTO t VALUES (1)");
    let readers = folder.join("readers");
    let before = support::listing(&readers);
    let frozen = support::snapshot_reader(&db);
    frozen.event_bus_status().unwrap();
    let own: Vec<_> = support::listing(&readers)
        .into_iter()
        .filter(|name| !before.contains(name))
        .collect();
    assert_eq!(own.len(), 1);

    let path = readers.join(&own[0]);
    *fault.lock().unwrap() = Some(path.clone());
    let purge = db.execute("PURGE FROM t", &params! {});
    let status = frozen.event_bus_status();
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&aside, &path).unwrap();

    assert!(matches!(purge, Err(Error::StoreIo { .. })));
    assert!(matches!(status, Err(Error::AuthoritativeErasure)));
}

#[test]
fn database_row_versions_rechecks_erasure_after_reading_its_last_value() {
    let folder = support::folder("limits-writer-history-purge");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    let body = support::large_text(support::Kind::Scattered, 1, 256 << 10);
    db.execute(
        "INSERT INTO t VALUES (1, $body)",
        &params! { "body" => body.clone() },
    )
    .unwrap();
    support::run(&db, "UPDATE t SET body = 'current'");
    support::close(db);

    let needle = body.as_bytes()[123_456..123_488].to_vec();
    let purger: Arc<Mutex<Option<Database>>> = Arc::new(Mutex::new(None));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let purger = purger.clone();
        move |call| {
            if let support::Call::Read(_, bytes) = call
                && bytes
                    .windows(needle.len())
                    .any(|part| part == needle.as_slice())
            {
                let db = purger.lock().unwrap().take();
                if let Some(db) = db {
                    assert_eq!(support::run(&db, "PURGE FROM t").rows_affected(), 1);
                }
            }
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    *purger.lock().unwrap() = Some(db.clone());
    let versions = db.row_versions("t", &[Value::Int64(1)], 1);
    assert!(
        purger.lock().unwrap().is_none(),
        "purged while reading the old value"
    );
    assert!(matches!(versions, Err(Error::AuthoritativeErasure)));
}
