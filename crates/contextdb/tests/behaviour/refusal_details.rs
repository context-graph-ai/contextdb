use crate::support;
use contextdb::Error;

#[test]
fn a_limit_names_the_option_of_its_reader() {
    use contextdb::OpenOption;
    let error = Error::ReadLimitExceeded {
        option: OpenOption::ResultRows,
        value: 23,
    };
    assert_eq!(error.name(), "ReadLimitExceeded");
    assert_eq!(error.class(), "io");
    for (name, shown) in [
        ("ReadLimits::result_rows", error.diagnostic()),
        (
            "--read-result-rows",
            error.diagnostic_with(OpenOption::flag),
        ),
        (
            "page length",
            error.diagnostic_with(|option| {
                assert_eq!(option, OpenOption::ResultRows);
                "page length"
            }),
        ),
    ] {
        assert_eq!(shown.message, format!("read limit {name} exceeded (23)"));
        assert_eq!(shown.help, [format!("raise {name}")]);
        assert_eq!(shown.note, None);
        assert_eq!(shown.usage, None);
    }
    assert_eq!(
        error.to_string(),
        "read limit ReadLimits::result_rows exceeded (23); raise ReadLimits::result_rows"
    );
}

#[test]
fn a_wrapped_error_keeps_each_part_of_its_cause_once() {
    let cause = contextdb::Diagnostic {
        message: "bad interval".into(),
        note: Some("whole seconds only".into()),
        help: vec!["change the interval".into(), "try again".into()],
        usage: Some("CREATE SCHEDULE ...".into()),
    };
    let source = Error::OwnerRefused {
        reason: cause.clone(),
    };
    let error = Error::DefinitionRefused {
        definition: "notes.sql".into(),
        error: Box::new(source),
    };
    let shown = error.diagnostic();
    assert_eq!(shown.message, "notes.sql: the writer refused: bad interval");
    assert_eq!(shown.note, cause.note);
    assert_eq!(shown.help, cause.help);
    assert_eq!(shown.usage, cause.usage);
    assert_eq!(error.message(), shown.message);
}

#[test]
fn a_long_table_name_stops_at_a_character_boundary() {
    let folder = support::folder("bounded-error");
    let db = support::open(&folder);
    let name = format!("z{}", "é".repeat(1 << 19));
    let error = db
        .row_versions(&name, &[contextdb::Value::Int64(1)], 1)
        .err()
        .unwrap();
    assert_eq!(error.name(), "TableNotFound");
    let text = error.to_string();
    assert!(text.contains(&name[..63]));
    assert!(!text.contains(&name[..65]));
    assert!(text.len() < 4096);
}

#[test]
fn the_suggested_json_literal_can_be_pasted_into_sql() {
    let db = support::open(&support::folder("json-advice"));
    support::run(&db, "CREATE TABLE k (id INTEGER PRIMARY KEY, d JSON)");
    support::run(&db, r#"INSERT INTO k VALUES (1, '{"k":"it''s"}')"#);
    let error = support::refusal(&db, "SELECT id FROM k WHERE d -> 'k' = 'it''s'");
    let literal = r#"'"it''s"'"#;
    assert!(
        error.help().iter().any(|line| line.contains(literal)),
        "{error}"
    );
    assert_eq!(
        support::int(&db, &format!("SELECT id FROM k WHERE d -> 'k' = {literal}")),
        1
    );
}

#[test]
fn a_mixed_text_and_json_column_can_be_read_as_suggested() {
    let db = support::open(&support::folder("mixed-advice"));
    support::run(
        &db,
        "CREATE TABLE k (id INTEGER PRIMARY KEY, t TEXT, d JSON)",
    );
    support::run(&db, "INSERT INTO k VALUES (1,NULL,'1'),(2,'a',NULL)");
    let error = support::refusal(
        &db,
        "SELECT id FROM k WHERE t IN (SELECT COALESCE(t, d) FROM k)",
    );
    assert!(
        error.help().iter().any(|line| line.contains("->>")),
        "{error}"
    );
    assert_eq!(
        support::int(
            &db,
            "SELECT id FROM k WHERE t IN (SELECT COALESCE(t, d ->> 'status') FROM k)"
        ),
        2
    );
}

#[test]
fn a_wrapped_limit_asks_once_what_the_reader_calls_it() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let error = Error::DefinitionRefused {
        definition: "base.sql".into(),
        error: Box::new(Error::ReadLimitExceeded {
            option: contextdb::OpenOption::ResultRows,
            value: 5,
        }),
    };
    let shown = error.diagnostic_with(|option| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        option.flag()
    });
    assert_eq!(CALLS.load(Ordering::Relaxed), 1);
    assert_eq!(
        shown.message,
        "base.sql: read limit --read-result-rows exceeded (5)"
    );
    assert_eq!(shown.help, ["raise --read-result-rows"]);
}

#[test]
fn a_long_outer_alias_still_identifies_a_correlated_subquery() {
    let db = support::open(&support::folder("long-outer-alias"));
    support::run(&db, "CREATE TABLE items (id INTEGER PRIMARY KEY)");
    support::run(&db, "CREATE TABLE tags (item_id INTEGER)");
    let alias = "a".repeat(70);
    let sql = format!(
        "SELECT id FROM items AS {alias} WHERE id IN (SELECT item_id FROM tags WHERE tags.item_id = {alias}.id)"
    );
    let error = support::refusal(&db, &sql);
    assert!(
        matches!(error, Error::CorrelatedSubqueryNotSupported),
        "{error}"
    );
    assert_eq!(
        error.help(),
        ["write it inside IN, or alone as one value, reading no row of the statement around it"]
    );
}
