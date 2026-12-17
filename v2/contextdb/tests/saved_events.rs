//! The events a commit saves are part of the store, as its rows are: `verify` reads every one of
//! them and calls a store that holds them sound, calls a damaged one damage, and an export copies
//! them so that the copy prints the same saved events. At the smallest memory a store promises to
//! work in, the commit of a setting still saves its two events and both read back.
mod support;

use contextdb::serde_json::json;
use contextdb::{Error, QueryResult, Value};

/// Every event the store's commits saved, newest first.
const SAVED: &str = "SHOW EVENTS LIMIT 100000";

/// The value of the field `name` in row `at` of a `SHOW EVENTS` answer.
fn field(answer: &QueryResult, at: usize, name: &str) -> Value {
    let column = answer
        .columns()
        .iter()
        .position(|column| column == name)
        .unwrap_or_else(|| panic!("SHOW EVENTS has no field {name}"));
    answer.rows()[at][column].clone()
}

/// The `type` of every row of a `SHOW EVENTS` answer, in its order.
fn types(answer: &QueryResult) -> Vec<Value> {
    (0..answer.rows().len())
        .map(|at| field(answer, at, "type"))
        .collect()
}

/// A closed store whose commits saved six events: the `CREATE TABLE`'s commit and schema event,
/// an `INSERT`'s commit, a `SET`'s commit and setting event, and a transaction's commit.
fn store_with_saved_events(name: &str) -> std::path::PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT)",
    );
    support::run(&db, "INSERT INTO ledger VALUES (1, 'first')");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 777");
    let tx = db.transaction().expect("begin");
    support::run(&tx, "INSERT INTO ledger VALUES (2, 'second')");
    support::run(&tx, "INSERT INTO ledger VALUES (3, 'third')");
    tx.commit().expect("commit two rows together");
    support::close(db);
    folder
}

#[test]
fn a_store_with_saved_events_verifies_sound_and_its_export_prints_the_same_saved_events() {
    let folder = store_with_saved_events("saved-events-export");
    let db = support::open(&folder);
    let saved = support::run(&db, SAVED);
    // Every user commit saves its `commit` event, and a setting or schema change saves its own
    // beside it.
    let text = |kind: &str| support::text(kind);
    let mut found = types(&saved);
    found.sort_by_key(|kind| format!("{kind:?}"));
    let mut wanted = vec![text("commit"); 4];
    wanted.extend([text("schema.create"), text("setting.set")]);
    wanted.sort_by_key(|kind| format!("{kind:?}"));
    assert_eq!(
        found,
        wanted,
        "four user commits save four commit events, one schema and one setting event: {:?}",
        saved.rows()
    );

    // `verify` reads the saved events as the records they are, never as damage.
    let checked = db
        .verify()
        .expect("a store holding the events its commits saved is sound");

    // The export copies the saved events: the copy prints the same rows, ids and details alike.
    let around = support::folder("saved-events-export-copy");
    let dest = around.join("copy");
    db.export_snapshot(&dest)
        .expect("export a store holding saved events");
    let copy = support::open(&dest);
    assert_eq!(
        *copy
            .verify()
            .expect("the export of a store with saved events is sound"),
        *checked,
        "the copy verifies as its source does"
    );
    assert_eq!(
        support::run(&copy, SAVED).rows(),
        saved.rows(),
        "an export copies every event its source's commits saved, with the same id and detail"
    );
    support::close(copy);
    support::close(db);
}

#[test]
fn a_damaged_saved_event_is_reported_as_damage_by_verify() {
    let folder = store_with_saved_events("saved-events-damaged");
    // Cut the last byte off the setting's saved event, through the storage library itself so
    // that its page checks still pass and the damage is the event's alone.
    support::raw::change_saved_event(&folder, b"statement_statistics_limit", |bytes| {
        bytes.pop();
    });

    let db = support::open(&folder);
    match db.verify().map(drop) {
        Err(Error::StoreCorrupted { path, reason }) => {
            assert_eq!(path, folder);
            assert!(
                reason.contains("event"),
                "the damage is named as the saved event's: {reason}"
            );
        }
        other => panic!(
            "a saved event whose bytes are damaged must be reported as damage by verify, \
             but verify gave {other:?}"
        ),
    }
}

#[test]
fn a_saved_ratio_that_is_no_fraction_from_0_to_1_is_damage_to_verify_and_show_events() {
    // A ratio setting is saved as its fraction, the last 8 bytes of its event. In place of 0.2,
    // each number `SET` refuses as a ratio is damage that verify and `SHOW EVENTS` report.
    for (at, ratio) in [f64::NAN, f64::INFINITY, -0.5, 1.5].into_iter().enumerate() {
        let folder = support::folder(&format!("saved-events-ratio-{at}"));
        let db = support::open(&folder);
        support::run(&db, "SET STORAGE_COMPACTION START_RATIO 0.2");
        support::close(db);
        support::raw::change_saved_event(&folder, b"storage_compaction_start_ratio", |bytes| {
            let fraction = bytes.len() - 8;
            assert_eq!(
                bytes[fraction..],
                0.2f64.to_le_bytes(),
                "the fraction ends the event"
            );
            bytes[fraction..].copy_from_slice(&ratio.to_le_bytes());
        });
        let db = support::open(&folder);
        let verified = db.verify().map(drop);
        let shown = db.execute("SHOW EVENTS", &Default::default()).map(drop);
        for (path, outcome) in [("verify", verified), ("SHOW EVENTS", shown)] {
            assert!(
                matches!(&outcome, Err(Error::StoreCorrupted { reason, .. }) if reason.contains("event")),
                "{path} with a saved ratio of {ratio}: {outcome:?}"
            );
        }
        support::close(db);
    }
}

#[test]
fn at_the_smallest_memory_a_setting_commits_and_its_two_saved_events_read_back() {
    let folder = support::folder("saved-events-smallest-memory");
    support::close(support::open(&folder));
    // The smallest limit a writer is promised to work in: what its open holds and the room to
    // commit one setting, which covers the setting's two saved events.
    let smallest = support::opening::opening_charge(&folder, None) + support::limit_commit_bytes();
    let db = support::open_limited(&folder, smallest);

    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 2 HOURS");
    let shown = support::rows(&db, "SHOW STORAGE_COMPACTION");
    let interval = vec![
        support::text("min_interval"),
        Value::Int64(2 * 3600 * 1000),
        support::text("declared"),
    ];
    assert!(
        shown.contains(&interval),
        "the setting committed at the smallest memory reads back as declared: {shown:?}"
    );

    // A LIMIT far above the events there are costs the memory of the events read, not of the
    // LIMIT asked.
    let saved = support::run(&db, SAVED);
    assert_eq!(
        types(&saved),
        [support::text("commit"), support::text("setting.set")],
        "the commit of one setting saves the setting's event and its own last, newest first: \
         {:?}",
        saved.rows()
    );
    let commit = field(&saved, 0, "commit");
    assert!(
        matches!(commit, Value::Int64(_)),
        "a saved commit event carries its commit's number: {commit:?}"
    );
    assert_eq!(
        (field(&saved, 1, "commit"), field(&saved, 1, "index")),
        (commit, Value::Int64(0)),
        "the setting's event comes first in the same commit"
    );
    // The setting's name is its words after SET, joined by `_`, in lower case; `to` is the
    // value it was set to.
    assert_eq!(
        field(&saved, 1, "subject"),
        support::text("storage_compaction_min_interval"),
        "the setting event names the setting"
    );
    match field(&saved, 1, "body") {
        Value::Json(body) => assert_eq!(
            body["to"],
            json!(2 * 3600 * 1000),
            "the setting event's body holds the value set: {body}"
        ),
        other => panic!("the setting event's body is JSON: {other:?}"),
    }
    support::close(db);
}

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
    let saved = support::run(&db, "SHOW EVENTS WHERE type = 'setting.set' LIMIT 10");
    let changes: Vec<_> = (0..saved.rows().len())
        .map(
            |at| match (field(&saved, at, "subject"), field(&saved, at, "body")) {
                (Value::Text(name), Value::Json(body)) => {
                    (name, body["from"].clone(), body["to"].clone())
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
fn a_webhook_sink_url_is_redacted_in_saved_events_and_exports() {
    let source = support::folder("webhook-url-redacted");
    let around = support::folder("webhook-url-redacted-export");
    let exported = around.join("copy");
    let db = support::open(&source);
    let secret = "super-secret-webhook-token-991";
    support::run(
        &db,
        &format!(
            "CREATE SINK alerts TYPE WEBHOOK   URL 'https://hooks.example.test/in?token={secret}'"
        ),
    );
    support::run(
        &db,
        &format!(
            "CREATE SINK \"My Callback\" TYPE callback URL 'https://cb.example.test/in?token={secret}'"
        ),
    );
    let shown = support::run(
        &db,
        "SHOW EVENTS WHERE type = 'schema.create' AND subject = 'alerts'",
    );
    assert_eq!(shown.rows().len(), 1);
    let body = format!("{:?}", field(&shown, 0, "body"));
    assert!(
        body.contains("TYPE webhook URL '<redacted>'")
            && !body.contains(secret)
            && !body.contains("hooks.example.test"),
        "saved schema event must redact webhook URL: {body}"
    );
    let cb_shown = support::run(
        &db,
        "SHOW EVENTS WHERE type = 'schema.create' AND subject = 'My Callback'",
    );
    assert_eq!(cb_shown.rows().len(), 1);
    let cb_body = format!("{:?}", field(&cb_shown, 0, "body"));
    assert!(
        cb_body.contains("\\\"My Callback\\\"")
            && cb_body.contains("TYPE callback URL '<redacted>'")
            && !cb_body.contains(secret)
            && !cb_body.contains("cb.example.test"),
        "saved callback sink event must preserve type and quoted name while redacting URL: {cb_body}"
    );
    let all_source = format!("{:?}", support::run(&db, SAVED).rows());
    assert!(
        !all_source.contains(secret) && !all_source.contains("hooks.example.test"),
        "no saved event may contain webhook URL: {all_source}"
    );
    db.export_snapshot(&exported).expect("export snapshot");
    support::close(db);

    let copy = support::open(&exported);
    let exported_shown = support::run(
        &copy,
        "SHOW EVENTS WHERE type = 'schema.create' AND subject = 'alerts'",
    );
    assert_eq!(exported_shown.rows().len(), 1);
    let exported_body = format!("{:?}", field(&exported_shown, 0, "body"));
    assert!(
        exported_body.contains("<redacted>")
            && !exported_body.contains(secret)
            && !exported_body.contains("hooks.example.test"),
        "exported snapshot must not contain webhook URL: {exported_body}"
    );
    let all_exported = format!("{:?}", support::run(&copy, SAVED).rows());
    assert!(
        !all_exported.contains(secret) && !all_exported.contains("hooks.example.test"),
        "no exported saved event may contain webhook URL: {all_exported}"
    );
    support::close(copy);
}

#[test]
fn denied_ddl_and_empty_transactions_do_not_retire_saved_events() {
    let folder = store_with_saved_events("no-retire-on-denied-or-empty");
    let db = support::open(&folder);
    // Tighten DISK_LIMIT to current file size so any `writing_turn()` would attempt reclamation.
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
fn a_schedule_callback_refuses_ddl_and_saves_no_schema_event() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let folder = support::folder("ddl-only-schedule");
    let now = Arc::new(AtomicU64::new(100));
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.clock = Some(Arc::new(support::At(Arc::clone(&now))));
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
        "CREATE SCHEDULE ddl_job EVERY '10 seconds' TX (make_table)",
    );
    now.store(110, SeqCst);
    let refused = db.run_maintenance_cycle();
    assert!(
        matches!(refused, Err(Error::MixedSchemaAndRowWrite)),
        "schedule callback runs in a row-write transaction and refuses DDL: {refused:?}"
    );
    let created = support::run(
        &db,
        "SHOW EVENTS WHERE type = 'schema.create' AND subject = 'scheduled_tbl'",
    );
    assert!(
        created.rows().is_empty(),
        "refused schedule DDL must save no schema event"
    );
    support::close(db);
}
