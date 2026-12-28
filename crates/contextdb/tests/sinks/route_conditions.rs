// What a route's WHERE takes. It takes the rows that a SELECT with the same WHERE takes: the
// SELECT is asked beside it for every condition here, so no list of rows is written down.

/// A table with a column of each type a condition is about.
const SEEN: &str = "CREATE TABLE seen (id INTEGER PRIMARY KEY, camera TEXT, confidence REAL, \
    n INTEGER, active BOOLEAN, person UUID, at TIMESTAMP, details JSON, spot VECTOR(2), note TEXT, \
    secret TEXT NOT IN EVENTS)";

/// Conditions of every form that a route promises to take, each on a column of a type it fits.
const TAKEN: [&str; 39] = [
    "confidence > 0.9",
    "confidence >= 0.9",
    "0.9 < confidence",
    "confidence BETWEEN 0.45 AND 0.9",
    "confidence NOT BETWEEN 0.45 AND 0.9",
    "confidence > 0.9 AND camera <> 'garage'",
    "n = -5",
    "n <> 5",
    "n IN (5, -5)",
    "n NOT IN (5, -5)",
    "n > 0.5",
    "n = 9223372036854775807",
    "camera = 'O''Brien'",
    "camera IN ('garage', 'front door')",
    "camera NOT IN ('garage', 'front door')",
    "camera <= 'garage'",
    "camera LIKE 'front%'",
    "camera LIKE '%zz'",
    "camera NOT LIKE 'g%'",
    "camera IS NULL",
    "camera IS NOT NULL",
    "active",
    "NOT active",
    "active = TRUE",
    "active IS NULL OR active",
    "person = '00000000-0000-0000-0000-000000000001'",
    "person IS NULL AND at IS NOT NULL",
    "at < '2026-02-01T00:00:00Z'",
    "details->>'zone' = 'garden'",
    "details->>'zone' <> 'garden'",
    "details->>'zone' LIKE 's%'",
    "details->>'zone' IS NULL",
    "details->'in'->'a'->>1 = '2'",
    "details IS NULL",
    "spot IS NOT NULL",
    "NOT (confidence > 0.9 AND active) OR n = 5",
    "(camera = 'garage' OR n > 0) AND confidence < 0.9",
    "(n) = (5) OR (details->>'zone') = 'garden'",
    "n = 5 -- why\n AND active",
];

/// One of `values`, or NULL as often as any of them.
fn one_of<const N: usize>(fixed: &mut Fixed, values: [Value; N]) -> Value {
    let at = fixed.below(N as u64 + 1) as usize;
    values.into_iter().nth(at).unwrap_or(Value::Null)
}

/// Row `id`, drawn from `fixed`. A long text and a long JSON are kept beside their row in the
/// store, so a condition on them has to look there.
fn seen_row(fixed: &mut Fixed, id: i64) -> std::collections::HashMap<String, Value> {
    use contextdb::serde_json::json;
    let long = letters(id, 3000);
    let uuid = |n| Value::Uuid(uuid::Uuid::from_u128(n));
    let january = 1_767_225_600_000;
    let zone = ["garden", "street", "yard"][fixed.below(3) as usize];
    let camera = one_of(
        fixed,
        [
            text("front door"),
            text("garage"),
            text("O'Brien"),
            text(""),
            text(&format!("front {long}zz")),
            text(&format!("garage {long}")),
        ],
    );
    let details = one_of(
        fixed,
        [
            Value::Json(json!({ "zone": zone, "in": { "a": [1, id % 3] } })),
            Value::Json(json!({ "before": long, "zone": zone, "in": { "a": [1, id % 3] } })),
            Value::Json(json!({ "zone": null })),
            Value::Json(json!({ "zone": { "of": "garden" } })),
            Value::Json(json!([1, "zone"])),
            Value::Json(json!(null)),
        ],
    );
    params! {
        "id" => id,
        "camera" => camera,
        "confidence" => one_of(fixed, [0.45, 0.6, 0.9, 0.95].map(Value::Float64)),
        "n" => one_of(fixed, [-5, 0, 5, i64::MAX].map(Value::Int64)),
        "active" => one_of(fixed, [true, false].map(Value::Bool)),
        "person" => one_of(fixed, [uuid(1), uuid(2)]),
        "at" => one_of(fixed, [january, january + 90 * 86_400_000].map(Value::Timestamp)),
        "details" => details,
        "spot" => one_of(fixed, [Value::Vector(vec![1.0, 2.0])]),
    }
}

/// An open store with a route `r_n` to the sink `out` for each condition of `TAKEN`, for the rows
/// of `seen` that `operation` changes.
fn routed_by_each_condition(operation: &str) -> Database {
    let path = folder(&format!("route-conditions-{operation}"));
    let db = open(&path);
    db.run_all(&[
        SEEN,
        &format!("CREATE EVENT TYPE changed WHEN {operation} ON seen"),
        "CREATE SINK out",
    ]);
    for (at, taken) in TAKEN.iter().enumerate() {
        run(&db, &format!("CREATE ROUTE r_{at} EVENT changed TO out WHERE {taken}"));
    }
    // The routes that are asked are those read from the store.
    reopen(db, &path)
}

/// Inserts 60 rows into `seen`.
fn insert_seen(db: &Database) {
    let mut fixed = Fixed::seeded(35);
    for id in 0..60 {
        let row = seen_row(&mut fixed, id);
        let insert = "INSERT INTO seen (id, camera, confidence, n, active, person, at, details, spot) \
            VALUES ($id, $camera, $confidence, $n, $active, $person, $at, $details, $spot)";
        db.execute(insert, &row).expect("no route refuses a row");
    }
}

/// The ids of the rows of `seen` that a SELECT with each condition of `TAKEN` gives.
fn selected_by_each_condition(db: &Database) -> Vec<Vec<i64>> {
    let select = |taken| format!("SELECT id FROM seen WHERE {taken}\n ORDER BY id");
    TAKEN.iter().map(|taken| ids(db, &select(taken))).collect()
}

fn assert_each_route_sent(db: &Database, sent: &Mutex<Vec<SinkEvent>>, wanted: &[Vec<i64>]) {
    db.finish_background_work().unwrap();
    let sent = sent.lock().unwrap();
    for (at, (wanted, taken)) in wanted.iter().zip(TAKEN).enumerate() {
        assert!((1..60).contains(&wanted.len()), "some rows, not all: {taken}");
        let route = format!("r_{at}");
        let sent: Vec<_> = (sent.iter().filter(|event| event.route == route))
            .map(|event| event.values()["id"].clone())
            .collect();
        let wanted: Vec<_> = wanted.iter().map(|&id| Value::Int64(id)).collect();
        assert_eq!(sent, wanted, "the rows a SELECT gives for {taken}");
    }
}

#[test]
fn a_route_sends_the_inserted_rows_that_a_select_with_its_where_gives() {
    let db = routed_by_each_condition("INSERT");
    let sent = connect(&db, "out").events;
    insert_seen(&db);
    assert_each_route_sent(&db, &sent, &selected_by_each_condition(&db));
    close(db);
}

/// The new values decide, those the UPDATE left alone too: a large one of these stays beside its
/// row in the store.
#[test]
fn a_route_sends_the_updated_rows_that_a_select_with_its_where_gives() {
    let db = routed_by_each_condition("UPDATE");
    let sent = connect(&db, "out").events;
    insert_seen(&db);
    run(&db, "UPDATE seen SET active = NOT active");
    assert_each_route_sent(&db, &sent, &selected_by_each_condition(&db));
    close(db);
}

/// A deleted row is judged by the values it had.
#[test]
fn a_route_sends_the_deleted_rows_that_a_select_with_its_where_gave() {
    let db = routed_by_each_condition("DELETE");
    let sent = connect(&db, "out").events;
    insert_seen(&db);
    let wanted = selected_by_each_condition(&db);
    run(&db, "DELETE FROM seen");
    assert_each_route_sent(&db, &sent, &wanted);
    close(db);
}

/// The refusal of a route with this condition for the rows inserted into `seen`.
fn refused_condition(db: &Database, condition: &str) -> Error {
    let sql = format!("CREATE ROUTE r EVENT made TO out WHERE {condition}");
    refusal(db, &sql)
}

fn seen_without_a_route(name: &str) -> Database {
    let db = open(&folder(name));
    db.run_all(&[
        SEEN,
        "CREATE SINK out",
        "CREATE EVENT TYPE made WHEN INSERT ON seen",
    ]);
    db
}

/// The refusal shows the first comparison that a route cannot take, which stands second here.
#[test]
fn a_condition_that_is_no_test_of_a_column_is_refused_when_declared() {
    let db = seen_without_a_route("route-condition-form");
    for (condition, refuses) in [
        ("confidence > 0.4 + 0.5", "confidence > 0.4 + 0.5"),
        ("n = 5 AND lower(camera) = 'garage'", "lower(camera) = 'garage'"),
        ("NOT (n = 5 OR at < NOW()) AND active", "at < NOW()"),
        ("n > (SELECT 1)", "n > (SELECT 1)"),
        ("n = $x", "n = $x"),
        ("camera = note", "camera = note"),
        ("camera LIKE note", "camera LIKE note"),
        ("n IN (5, id)", "n IN (5, id)"),
        ("n BETWEEN id AND 6", "n BETWEEN id AND 6"),
        ("n BETWEEN 5 AND id", "n BETWEEN 5 AND id"),
        ("confidence = NULL", "confidence = NULL"),
        ("null = 5", "null = 5"),
        ("true", "true"),
        ("5 BETWEEN n AND 6", "5 BETWEEN n AND 6"),
        ("(n = 5) IS NULL", "(n = 5) IS NULL"),
        ("camera", "camera"),
        ("NOT n", "n"),
        ("details->>'zone'", "details->>'zone'"),
        ("n = 5 OR (details->>'zone')", "details->>'zone'"),
        ("details->>camera = 'x'", "details->>camera = 'x'"),
        ("details->'zone' = '1'", "details->'zone' = '1'"),
        ("spot <=> '[1,2]' < 1", "spot <=> '[1,2]' < 1"),
        ("camera = 'a\u{a0}b' + 1", "camera = 'a\u{a0}b' + 1"),
    ] {
        let refused = refused_condition(&db, condition);
        assert!(
            matches!(&refused, Error::RouteConditionNotTaken { part } if part == refuses),
            "{condition}: refused, showing {refuses}: {refused:?}"
        );
    }
    close(db);
}

#[test]
fn the_refusal_of_a_condition_says_what_a_route_takes() {
    let db = seen_without_a_route("route-condition-help");
    assert_eq!(
        refused_condition(&db, "confidence * 2 > 0.9").to_string(),
        "a route's WHERE cannot take what begins with `confidence * 2 > 0.9`; the route was not \
         declared; compare a column with a fixed value, as in confidence > 0.45, test it with IS \
         NULL, LIKE or ->>, or name a BOOLEAN column alone"
    );
    close(db);
}

#[test]
fn a_condition_of_the_wrong_type_is_refused_in_the_words_of_a_select() {
    let db = seen_without_a_route("route-condition-type");
    for condition in [
        "n = 'five'",
        "camera > 5",
        "active = 'yes'",
        "person = 'nobody'",
        "at < 'yesterday'",
        "n LIKE '5%'",
        "n->>'zone' = 'garden'",
        "details->>'score' > 0.9",
        "missing = 1",
    ] {
        let selected = refusal(&db, &format!("SELECT id FROM seen WHERE {condition}"));
        let refused = refused_condition(&db, condition);
        assert_eq!(refused.to_string(), selected.to_string(), "{condition}");
    }
    close(db);
}

#[test]
fn a_condition_on_all_of_a_json_column_is_refused_when_declared() {
    let db = seen_without_a_route("route-condition-json");
    for condition in ["details = '{}'", "NOT ('{}' = details)", "details IN ('{}')"] {
        let refused = refused_condition(&db, condition);
        assert!(
            matches!(&refused, Error::RouteComparesJson { column, .. } if column == "details"),
            "{condition}: {refused:?}"
        );
    }
    close(db);
}

#[test]
fn a_condition_on_a_column_kept_out_of_events_is_refused_when_declared() {
    let db = seen_without_a_route("route-condition-secret");
    for condition in ["secret = 'x'", "n = 5 OR secret IS NULL"] {
        let refused = refused_condition(&db, condition);
        assert!(
            matches!(&refused, Error::RouteFilterNotInEvents { column, .. } if column == "secret"),
            "{condition}: {refused:?}"
        );
    }
    close(db);
}

/// A column may be called as a word of SQL is: the route goes on testing the column.
#[test]
fn a_route_tests_its_column_under_any_name_it_is_given() {
    for name in ["null", "true", "not", "The \"Zone\"", "nullable", "case"] {
        let path = folder("route-condition-renamed");
        let db = open(&path);
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        db.run_all(&[
            "CREATE TABLE seen (id INTEGER PRIMARY KEY, zone TEXT)",
            "CREATE SINK out",
            "CREATE EVENT TYPE made WHEN INSERT ON seen",
            "CREATE ROUTE by_zone EVENT made TO out WHERE zone IN ('hall', 'zone')",
            &format!("ALTER TABLE seen RENAME COLUMN zone TO {quoted}"),
        ]);
        let db = reopen(db, &path);
        let sent = connect(&db, "out").events;
        run(&db, "INSERT INTO seen VALUES (1, 'hall'), (2, 'yard'), (3, 'zone')");
        db.finish_background_work().unwrap();
        assert_eq!(row_ids(&sent), [1, 3], "{name}");
        close(db);
    }
}

/// A rename changes the column a route tests, and no text or JSON key that reads the same. No
/// space stands before `=`: the column and the comparison then begin and end at one place.
#[test]
fn a_rename_leaves_the_fixed_values_of_a_condition_alone() {
    let db = open(&folder("route-condition-values"));
    db.run_all(&[
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, zone TEXT, details JSON)",
        "CREATE SINK out",
        "CREATE EVENT TYPE made WHEN INSERT ON seen",
        "CREATE ROUTE r EVENT made TO out WHERE zone='zone' AND details->>'zone' = 'zone'",
        "ALTER TABLE seen RENAME COLUMN zone TO place",
    ]);
    let told = db.declared_events().unwrap().routes[0].condition.clone();
    let kept = r#""place"='zone' AND details->>'zone' = 'zone'"#;
    assert_eq!(told.as_deref(), Some(kept));
    close(db);
}

#[test]
fn a_column_a_route_tests_cannot_be_dropped() {
    let db = open(&folder("route-condition-dropped"));
    db.run_all(&[
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, zone TEXT, details JSON)",
        "CREATE SINK out",
        "CREATE EVENT TYPE made WHEN INSERT ON seen",
        "CREATE ROUTE r EVENT made TO out WHERE zone = 'hall' OR details->>'zone' = 'hall'",
    ]);
    for column in ["zone", "details"] {
        let refused = refusal(&db, &format!("ALTER TABLE seen DROP COLUMN {column}"));
        assert!(
            matches!(&refused, Error::ColumnInRoute { route, .. } if route == "r"),
            "{column}: {refused:?}"
        );
    }
    close(db);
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
    db.execute("INSERT INTO seen VALUES (7, 'yard', $details)", &large).unwrap();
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
    assert!(matches!(refused, Error::MemoryLimitExceeded { .. }), "{refused:?}");
    assert_eq!(rows(&db, "SELECT camera FROM seen"), [[text("yard")]]);
    close(db);
}

#[test]
fn the_refusal_of_a_value_that_does_not_fit_says_what_to_do() {
    let db = large_row_under_a_route("route-condition-memory-help", "details->>'zone' = 'garden'");
    let refused = refusal(&db, "UPDATE seen SET camera = 'gate'");
    let (says, help) = (refused.to_string(), refused.help().join(" "));
    assert!(says.contains("route's WHERE"), "{says}");
    assert!(help.contains("a column of its own") && help.contains("MEMORY_LIMIT"), "{help}");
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
    assert_a_large_row_is_sent("route-condition-or", "id = 7 OR details->>'zone' = 'garden'");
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
    db.execute("INSERT INTO seen VALUES (7, 'yard', $large, $large)", &large).unwrap();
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
    assert_eq!(update_of_two_large_texts("route-condition-two-routes", &routes), [7, 7]);
}

#[test]
fn what_one_test_reads_is_let_go_before_the_next_reads() {
    let route = "CREATE ROUTE r EVENT changed TO out WHERE a LIKE 'x%' AND b LIKE 'x%'";
    assert_eq!(update_of_two_large_texts("route-condition-two-tests", &[route]), [7]);
}
