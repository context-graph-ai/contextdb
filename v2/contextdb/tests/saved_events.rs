//! The events a commit saves are part of the store, as its rows are: `verify` reads every one of
//! them and calls a store that holds them sound, calls a damaged one damage, and an export copies
//! them so that the copy prints the same saved events. At the smallest memory a store promises to
//! work in, the commit of a setting still saves its two events and both read back.
mod support;

use contextdb::serde_json::json;
use contextdb::{Error, QueryResult, Value};

/// Every event the store's commits saved, newest first.
const SAVED: &str = "SHOW EVENTS WHERE moment = 'after_commit' LIMIT 100000";

/// The value of the field `name` in row `at` of a `SHOW EVENTS` answer.
fn field(answer: &QueryResult, at: usize, name: &str) -> Value {
    let column = answer
        .columns()
        .iter()
        .position(|column| column == name)
        .unwrap_or_else(|| panic!("SHOW EVENTS has no field {name}"));
    answer.rows()[at][column].clone()
}

/// The `kind` of every row of a `SHOW EVENTS` answer, in its order.
fn kinds(answer: &QueryResult) -> Vec<Value> {
    (0..answer.rows().len())
        .map(|at| field(answer, at, "kind"))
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
    let mut found = kinds(&saved);
    found.sort_by_key(|kind| format!("{kind:?}"));
    let mut wanted = vec![text("commit"); 4];
    wanted.extend([text("schema"), text("setting")]);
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
    support::raw::cut_saved_event(&folder, b"statement_statistics_limit");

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
        kinds(&saved),
        [support::text("setting"), support::text("commit")],
        "the commit of one setting saves its own event and the setting's, newest first: {:?}",
        saved.rows()
    );
    let commit = field(&saved, 1, "commit");
    assert!(
        matches!(commit, Value::Int64(_)),
        "a saved commit event carries its commit's number: {commit:?}"
    );
    assert_eq!(
        field(&saved, 0, "commit"),
        commit,
        "the setting's event belongs to the same commit"
    );
    // The setting's name is its words after SET, joined by `_`, in lower case; `to` is the
    // value it was set to.
    assert_eq!(
        field(&saved, 0, "name"),
        support::text("storage_compaction_min_interval"),
        "the setting event names the setting"
    );
    match field(&saved, 0, "detail") {
        Value::Json(detail) => assert_eq!(
            detail["to"],
            json!(2 * 3600 * 1000),
            "the setting event's detail holds the value set: {detail}"
        ),
        other => panic!("the setting event's detail is JSON: {other:?}"),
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
    let saved = support::run(&db, "SHOW EVENTS WHERE kind = 'setting' LIMIT 10");
    let changes: Vec<_> = (0..saved.rows().len())
        .map(
            |at| match (field(&saved, at, "name"), field(&saved, at, "detail")) {
                (Value::Text(name), Value::Json(detail)) => {
                    (name, detail["from"].clone(), detail["to"].clone())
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
