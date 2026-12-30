//! The memory and disk limits for the subject of `behaviour/events/sinks.rs`.

use crate::support;
use crate::support::sinks::*;
use contextdb::{Database, Error, Value, params};
use support::*;

/// Opens `folder` with the Rust code of trigger `audited`, or without any code.
fn open_audited(folder: &std::path::Path, code: bool) -> Database {
    let mut options = contextdb::DatabaseOpenOptions::default();
    match code {
        true => options.trigger("audited", |_, _| Ok(())),
        false => options.without_code(),
    };
    open_with(folder, options).expect("open the audited store")
}

/// At a full disk limit, where any write first deletes the oldest saved events, five writes are
/// refused before anything is deleted. A function replaced by one that reads a row its route
/// does not supply, or a column its table lacks, is refused at once, and so is a DROP of the
/// sink or the event type a route still uses. Opened without Rust code, a delivery whose
/// function writes a table with a Rust trigger is refused with `CallbackMissing`, and the sink
/// still owes it: the saved events, the waiting count and the sink's failure fields are as they
/// were. With the code back and the limit raised, it is delivered.
#[test]
fn at_a_full_disk_a_refused_declaration_or_missing_code_deletes_no_saved_event() {
    let folder = folder("full-disk-refusals");
    let db = open_audited(&folder, true);
    db.run_all(&[
        "CREATE TABLE jobs (id INT PRIMARY KEY)",
        "CREATE TABLE other (id INT PRIMARY KEY)",
        "CREATE TABLE audit (id INT PRIMARY KEY)",
        "CREATE TABLE fill (id INT PRIMARY KEY, body TEXT)",
        "CREATE TRIGGER audited ON audit WHEN INSERT",
        "CREATE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($jobs.id)'",
        "CREATE EVENT TYPE job_made WHEN INSERT ON jobs",
        "CREATE SINK recorder FUNCTION record",
        "CREATE ROUTE jobs_to_recorder EVENT job_made TO recorder",
    ]);
    fill_to_limit(&db, &folder);
    run(&db, "INSERT INTO jobs VALUES (1)");
    let saved = saved_events(&db);
    let replaced = refusal(
        &db,
        "CREATE OR REPLACE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($other.id)'",
    );
    let reason = "route 'jobs_to_recorder' supplies table 'jobs' to function 'record', which \
                  reads a row of table 'other'";
    assert!(
        matches!(&replaced, Error::RouteFunctionTable { .. }) && replaced.to_string() == reason,
        "{replaced:?}"
    );
    assert_eq!(saved_events(&db), saved, "the replacement deleted nothing");
    let functions = rows(&db, "SHOW FUNCTIONS");
    let unknown = db.execute(
        "CREATE OR REPLACE FUNCTION record AS 'INSERT INTO audit (id) VALUES ($jobs.nonexistent)'",
        &params! {},
    );
    assert!(
        matches!(&unknown, Err(Error::ColumnNotFound { column, .. }) if column == "nonexistent"),
        "a column the table lacks is refused at the statement: {unknown:?}"
    );
    assert_eq!(
        rows(&db, "SHOW FUNCTIONS"),
        functions,
        "the old function is kept"
    );
    assert_eq!(
        saved_events(&db),
        saved,
        "the unknown column deleted nothing"
    );
    for drop in ["DROP SINK recorder", "DROP EVENT TYPE job_made"] {
        let refused = refusal(&db, drop);
        assert!(
            matches!(&refused, Error::DeclarationStillUsed { .. } if refused.to_string().ends_with("drop route 'jobs_to_recorder' first")),
            "{drop}: {refused:?}"
        );
        assert_eq!(saved_events(&db), saved, "{drop} deleted nothing");
    }
    close(db);
    let db = open_audited(&folder, false);
    db.finish_background_work().unwrap();
    assert!(
        matches!(sink_state(&db,"recorder"),contextdb::JobState::Waits(w) if matches!(&w[..],[contextdb::WaitsFor::Code]))
    );
    assert_eq!(saved_events(&db), saved, "the delivery deleted nothing");
    let shown = sink_row(&db, "recorder");
    assert_eq!(shown["waiting"], Value::Int64(1));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);
    assert_eq!(shown["missed_before"], Value::Null);
    close(db);
    // With the code back and room to write, the delivery is made.
    let db = open_audited(&folder, true);
    db.set_disk_limit(data_file(&folder) + (1 << 20)).unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(rows(&db, "SELECT id FROM audit"), [[Value::Int64(1)]]);
    close(db);
}

/// A seek and a DROP SINK of a sink owed a backlog of pending deliveries each remove the whole
/// backlog in one write, under one fixed memory limit however long the backlog is.
#[test]
fn a_seek_or_drop_removes_a_backlog_of_any_length_under_one_memory_limit() {
    let limit = (support::opening::open_floor() + (2 << 20)) as u64;
    for rows in [1_000, 4_000, 16_000] {
        let folder = folder(&format!("backlog-under-one-limit-{rows}"));
        let db = open(&folder);
        db.run_all(&[
            "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
            "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
            "CREATE EVENT TYPE made WHEN INSERT ON t",
            "CREATE SINK out TYPE callback",
            "CREATE ROUTE r_out EVENT made TO out",
        ]);
        pending_backlog(&db, rows, 1000);
        run(&db, "DROP ROUTE r_out");
        close(db);
        assert!(raw::pending_deliveries(&folder).is_empty());
        type Removal = fn(&Database) -> contextdb::Result<()>;
        let seek: Removal = |db| db.seek_sink("out", None);
        let drop_sink: Removal = |db| db.execute("DROP SINK out", &params! {}).map(drop);
        for (name, removal) in [("seek", seek), ("drop", drop_sink)] {
            let copy = support::folder("backlog-under-one-limit-copy");
            std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
            let db = open_limited(&copy, limit as usize);
            assert_eq!(db.sink_metrics("out").unwrap().waiting, rows as u64);
            let removed = removal(&db);
            if name == "seek" {
                assert_eq!(db.sink_metrics("out").unwrap().waiting, rows as u64);
            } else {
                assert!(shown(&db, "SHOW SINKS").is_empty());
            }
            close(db);
            let left = raw::pending_deliveries(&copy).len();
            assert!(
                removed.is_ok() && left == 0,
                "{name} of {rows}: {removed:?}, {left} left"
            );
        }
    }
    // Even at the disk limit, moving one offset over a long backlog fits without
    // spending a record for each delivery or discarding events to make room.
    let folder = folder("many-routes");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
    );
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
    );
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK out TYPE callback");
    let tx = db.transaction().unwrap();
    for n in 0..40 {
        tx.execute(
            &format!("CREATE ROUTE r{n:x<62} EVENT made TO out"),
            &params! {},
        )
        .unwrap();
    }
    tx.commit().unwrap();
    pending_backlog(&db, 8000, 8000);
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 320_000);
    close(db);
    let oldest = raw::saved_event_ids(&folder)[0];
    let db = open(&folder);
    let limit = data_file(&folder);
    db.set_disk_limit(limit).unwrap();
    db.seek_sink("out", None).unwrap();
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 320_000);
    assert!(data_file(&folder) <= limit);
    assert!(still_saved(&db, oldest));
    close(db);
    assert!(raw::pending_deliveries(&folder).is_empty());
}

/// A grant lookup that exceeds the remaining quota leaves all routes owed.
/// The principal is shared. The filter would have to make several copies of its name.
fn pending_backlog(db: &Database, rows: usize, batch: usize) {
    let other = context(2);
    for first in (0..rows).step_by(batch) {
        let values: Vec<_> = (first..first + batch)
            .map(|id| format!("({id}, '{other}')"))
            .collect();
        run(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    }
    let room = if rows == 8000 { 256 } else { 24 };
    let principal = agent(&"x".repeat(room << 19));
    let code = db
        .connect_sink("out", Some(principal), |_, _, _| {
            panic!("grant lookup should fail")
        })
        .unwrap();
    db.set_memory_limit(db.memory_used().unwrap() + (room << 20) as u64)
        .unwrap();
    assert_eq!(
        db.finish_background_work().unwrap().memory_refused,
        Some(true)
    );
    code.disconnect();
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
}

/// Row 7 of `seen` has 12 MiB of JSON, and a sink `out` gets the updates that `condition` takes.
/// Under the limit of 24 MiB the row fits, and a second copy of it to look into does not.
fn large_row_under_a_route(name: &str, condition: &str) -> Database {
    let db = open(&folder(name));
    db.run_all(&[
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, camera TEXT, details JSON)",
        "CREATE SINK out",
        "CREATE EVENT TYPE changed WHEN UPDATE ON seen",
        &format!("CREATE ROUTE r EVENT changed TO out WHERE {condition}"),
    ]);
    let large = contextdb::serde_json::json!({ "zone": "garden", "x": "ab".repeat(6 << 20) });
    let large = params! { "details" => Value::Json(large) };
    db.execute("INSERT INTO seen VALUES (7, 'yard', $details)", &large)
        .unwrap();
    drop(large);
    db.finish_background_work().unwrap();
    run(&db, "SET MEMORY_LIMIT '24M'");
    db
}

/// The one case in which a condition refuses a write: it has to look into a value that does not
/// fit in the memory left.
#[test]
fn a_write_is_refused_whole_when_its_route_must_read_a_value_that_does_not_fit() {
    let db = large_row_under_a_route("route-condition-memory", "details->>'zone' = 'garden'");
    let refused = refusal(&db, "UPDATE seen SET camera = 'gate'");
    assert!(
        matches!(refused, Error::MemoryLimitExceeded { .. }),
        "{refused:?}"
    );
    assert_eq!(rows(&db, "SELECT camera FROM seen"), [[text("yard")]]);
    close(db);
}

#[test]
fn the_refusal_of_a_value_that_does_not_fit_says_what_to_do() {
    let db = large_row_under_a_route("route-condition-memory-help", "details->>'zone' = 'garden'");
    let refused = refusal(&db, "UPDATE seen SET camera = 'gate'");
    let (says, help) = (refused.to_string(), refused.help().join(" "));
    assert!(says.contains("route's WHERE"), "{says}");
    assert!(
        help.contains("a column of its own") && help.contains("MEMORY_LIMIT"),
        "{help}"
    );
    close(db);
}

/// Asserts that an update of the large row reaches the sink through `condition`.
fn assert_a_large_row_is_sent(name: &str, condition: &str) {
    let db = large_row_under_a_route(name, condition);
    let sent = connect(&db, "out").events;
    run(&db, "UPDATE seen SET camera = 'gate'");
    db.finish_background_work().unwrap();
    assert_eq!(row_ids(&sent), [7], "{condition}");
    close(db);
}

#[test]
fn a_large_value_is_not_read_to_say_that_it_is_there() {
    assert_a_large_row_is_sent("route-condition-there", "details IS NOT NULL");
}

#[test]
fn a_large_value_is_not_read_once_another_test_has_decided() {
    assert_a_large_row_is_sent(
        "route-condition-or",
        "id = 7 OR details->>'zone' = 'garden'",
    );
    let and = "NOT (id <> 7 AND details->>'zone' = 'garden')";
    assert_a_large_row_is_sent("route-condition-and", and);
}

/// A row of two texts of 8 MiB, under a limit that leaves room for one of them beside it.
fn update_of_two_large_texts(name: &str, routes: &[&str]) -> Vec<i64> {
    let db = open(&folder(name));
    db.run_all(&[
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, camera TEXT, a TEXT, b TEXT)",
        "CREATE SINK out",
        "CREATE EVENT TYPE changed WHEN UPDATE ON seen",
    ]);
    db.run_all(routes);
    let large = params! { "large" => text(&"x".repeat(8 << 20)) };
    db.execute(
        "INSERT INTO seen VALUES (7, 'yard', $large, $large)",
        &large,
    )
    .unwrap();
    drop(large);
    db.finish_background_work().unwrap();
    let sent = connect(&db, "out").events;
    run(&db, "SET MEMORY_LIMIT '24M'");
    run(&db, "UPDATE seen SET camera = 'gate'");
    run(&db, "SET MEMORY_LIMIT UNLIMITED");
    db.finish_background_work().unwrap();
    let ids = row_ids(&sent);
    close(db);
    ids
}

#[test]
fn what_one_route_reads_is_let_go_before_the_next_reads() {
    let routes = [
        "CREATE ROUTE by_a EVENT changed TO out WHERE a LIKE 'x%'",
        "CREATE ROUTE by_b EVENT changed TO out WHERE b LIKE 'x%'",
    ];
    assert_eq!(
        update_of_two_large_texts("route-condition-two-routes", &routes),
        [7, 7]
    );
}

#[test]
fn what_one_test_reads_is_let_go_before_the_next_reads() {
    let route = "CREATE ROUTE r EVENT changed TO out WHERE a LIKE 'x%' AND b LIKE 'x%'";
    assert_eq!(
        update_of_two_large_texts("route-condition-two-tests", &[route]),
        [7]
    );
}
