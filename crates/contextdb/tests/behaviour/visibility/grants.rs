//! Which grants count. A row under an access id is shown to a principal only through a grant row
//! that the reader may itself see, in a grant table that is there and has the columns a grant is
//! read from; a grant row counts whatever its table's columns have become since it was written
//! and however long its principal's name is; and one statement sees one set of grants.

use crate::support;
use contextdb::{Database, Error, Principal, ScopedDatabase, Value, params};
use std::collections::HashMap;
use support::{Run, acl, context, context_set, label_set};

// ---- who is asking ----

/// A handle that names this agent and nothing else.
fn agent(db: &Database, name: &str) -> ScopedDatabase {
    db.scoped_with_constraints(None, None, Some(support::agent(name)))
}

// ---- what a statement answered ----

/// Runs a statement that must not be refused.
fn put(on: &impl Run, sql: &str, values: &HashMap<String, Value>) {
    if let Err(error) = on.run(sql, values) {
        panic!("{sql}\nwas refused: {error:?}");
    }
}

/// The ids `SELECT id FROM <table> ORDER BY id` returns, which must be INTEGERs.
fn seen(on: &impl Run, table: &str) -> Vec<i64> {
    let sql = format!("SELECT id FROM {table} ORDER BY id");
    let first = |row: &Vec<Value>| match row.first() {
        Some(Value::Int64(id)) => *id,
        other => panic!("{sql}\nreturned {other:?} where an INTEGER was wanted"),
    };
    support::rows(on, &sql).iter().map(first).collect()
}

// ---- tables of grants and the rows they guard ----

/// Declares a grant table with these columns after the four every grant table here has.
fn declare_grants(db: &Database, table: &str, more: &str) {
    support::run(
        db,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, issuer TEXT, \
             subject TEXT, acl_id UUID{more})"
        ),
    );
}

/// Declares a table whose rows are guarded by grants of `grants`, with a row under each of
/// these access ids, keyed by the id's number.
fn declare_guarded(db: &Database, table: &str, grants: &str, under: &[u128]) {
    support::run(
        db,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, \
             acl_id UUID ACL REFERENCES {grants}(acl_id), payload TEXT)"
        ),
    );
    for n in under {
        let id = i64::try_from(*n).expect("a small access id number");
        put(
            db,
            &format!("INSERT INTO {table} (id, acl_id, payload) VALUES ($id, $acl, 'kept')"),
            &params! { "id" => id, "acl" => acl(*n) },
        );
    }
}

/// Writes grant row `id` of `table`: this agent holds access id number `n`. `more` names
/// further columns, each filled from the parameter of its own name in `values`.
fn grant(db: &Database, table: &str, id: i64, name: &str, n: u128, more: &[(&str, Value)]) {
    let mut columns = String::from("id, issuer, subject, acl_id");
    let mut places = String::from("$id, 'agent', $name, $acl");
    let mut values = params! { "id" => id, "name" => name, "acl" => acl(n) };
    for (column, value) in more {
        columns.push_str(&format!(", {column}"));
        places.push_str(&format!(", ${column}"));
        values.insert((*column).to_owned(), value.clone());
    }
    put(
        db,
        &format!("INSERT INTO {table} ({columns}) VALUES ({places})"),
        &values,
    );
}

// ---- the five cases ----

#[test]
fn a_grant_row_the_reader_may_not_see_gives_no_access() {
    let folder = support::folder("grants-hidden-grant-row");
    let db = support::open(&folder);
    let a = Some(support::agent("a"));

    // Hidden by its Context: the grant of access id 2 is in a Context the reader is not in.
    declare_grants(&db, "placed_grants", ", context_id UUID CONTEXT_ID");
    declare_guarded(&db, "placed", "placed_grants", &[1, 2]);
    for (id, n) in [(1, 1), (2, 2)] {
        let place = [("context_id", Value::Uuid(context(n)))];
        grant(&db, "placed_grants", id, "a", n, &place);
    }
    let in_one = db.scoped_with_constraints(Some(context_set(&[1])), None, a.clone());
    let in_both = db.scoped_with_constraints(Some(context_set(&[1, 2])), None, a.clone());
    assert_eq!(seen(&in_one, "placed"), [1], "a grant in another Context");
    assert_eq!(seen(&in_both, "placed"), [1, 2], "both grants in view");

    // Hidden by its label: the grant of access id 2 is under a label the reader does not hold.
    declare_grants(
        &db,
        "labelled_grants",
        ", reach TEXT SCOPE_LABEL_READ ('public', 'internal') WRITE ('public', 'internal')",
    );
    declare_guarded(&db, "labelled", "labelled_grants", &[1, 2]);
    for (id, n, label) in [(1, 1, "public"), (2, 2, "internal")] {
        let reach = [("reach", Value::Text(label.to_owned()))];
        grant(&db, "labelled_grants", id, "a", n, &reach);
    }
    let public = db.scoped_with_constraints(None, Some(label_set(&["public"])), a.clone());
    let both = db.scoped_with_constraints(None, Some(label_set(&["public", "internal"])), a);
    assert_eq!(
        seen(&public, "labelled"),
        [1],
        "a grant under another label"
    );
    assert_eq!(seen(&both, "labelled"), [1, 2], "both grants in view");
}

#[test]
fn a_broken_grant_table_refuses_a_reader_who_needs_grants_by_its_first_flaw() {
    let folder = support::folder("grants-broken-table");
    let db = support::open(&folder);
    let reader = agent(&db, "a");
    let missing = |g: usize, _role: &str, column: &str, wanted: &str| {
        format!("ACL grant table 'g{g}' is missing column '{column}' (expected {wanted})")
    };
    let typed = |g: usize, _role: &str, column: &str, wanted: &str, found: &str| {
        format!("ACL grant table 'g{g}' column '{column}' must be {wanted}, found {found}")
    };
    let swap = |g, column: &str, kind: &str| {
        format!(
            "ALTER TABLE g{g} DROP COLUMN {column}; ALTER TABLE g{g} ADD COLUMN {column} {kind}"
        )
    };
    let gone = "ACL REFERENCES 'g0.acl_id' on 't0.acl_id': grant table 'g0' does not exist";
    for (g, (change, reason)) in [
        ("DROP TABLE g0".to_owned(), gone.to_owned()),
        (
            "ALTER TABLE g1 DROP COLUMN acl_id".into(),
            missing(1, "access ID", "acl_id", "UUID"),
        ),
        (
            "ALTER TABLE g2 DROP COLUMN issuer".into(),
            missing(2, "issuer", "issuer", "TEXT"),
        ),
        (
            "ALTER TABLE g3 DROP COLUMN subject".into(),
            missing(3, "subject", "subject", "TEXT"),
        ),
        (
            swap(4, "acl_id", "TEXT"),
            typed(4, "access ID", "acl_id", "UUID", "TEXT"),
        ),
        (
            swap(5, "issuer", "INTEGER"),
            typed(5, "issuer", "issuer", "TEXT", "INTEGER"),
        ),
        (
            swap(6, "subject", "UUID"),
            typed(6, "subject", "subject", "TEXT", "UUID"),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        // The protected table is empty: the grant table is checked before any row.
        declare_grants(&db, &format!("g{g}"), "");
        declare_guarded(&db, &format!("t{g}"), &format!("g{g}"), &[]);
        change
            .split("; ")
            .for_each(|sql| drop(support::run(&db, sql)));
        for sql in [
            format!("SELECT id FROM t{g}"),
            format!("INSERT INTO t{g} (id, acl_id) VALUES (1, $acl)"),
            format!("UPDATE t{g} SET payload = 'x'"),
            format!("DELETE FROM t{g}"),
        ] {
            match reader.run(&sql, &params! { "acl" => acl(1) }) {
                Err(
                    error @ (Error::GrantTableNotFound { .. }
                    | Error::GrantColumnNotFound { .. }
                    | Error::GrantColumnType { .. }),
                ) => assert_eq!(error.message(), reason, "{sql}"),
                other => panic!("{sql}\ngave {other:?}; a grant error was wanted"),
            }
        }
        assert_eq!(
            seen(&db, &format!("t{g}")),
            [0_i64; 0],
            "a reader not narrowed"
        );
    }
}

#[test]
fn a_grant_matches_the_access_id_issuer_and_subject_exactly() {
    let folder = support::folder("grants-exact");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE seats (id INTEGER PRIMARY KEY, issuer TEXT, subject TEXT, seat UUID)",
    );
    support::run(
        &db,
        "CREATE TABLE desks (id INTEGER PRIMARY KEY, acl_id UUID ACL REFERENCES seats(seat))",
    );
    for n in 1..=3 {
        put(
            &db,
            "INSERT INTO desks VALUES ($id, $acl)",
            &params! { "id" => n, "acl" => acl(n as u128) },
        );
    }
    let sql = "INSERT INTO seats VALUES ($id, $issuer, $subject, $acl)";
    for (id, issuer, subject, n) in [
        (1, "agent", "a", 1),
        (2, "Agent", "a", 2),
        (3, "agent", "A", 2),
        (4, "agent", "ä b:%", 3),
    ] {
        let values =
            params! { "id" => id, "issuer" => issuer, "subject" => subject, "acl" => acl(n) };
        put(&db, sql, &values);
    }
    assert_eq!(seen(&agent(&db, "a"), "desks"), [1], "case is kept");
    assert_eq!(seen(&agent(&db, "ä b:%"), "desks"), [3], "as written");
    let other = contextdb::Subject::id("iroh".to_owned(), "a".to_owned());
    let other = Principal::of(other.expect("an issued subject"));
    let iroh = db.scoped_with_constraints(None, None, Some(other));
    assert_eq!(
        seen(&iroh, "desks"),
        [0_i64; 0],
        "another issuer holds none"
    );
}

#[test]
fn a_grant_row_older_than_an_added_column_or_carrying_a_dropped_one_still_counts() {
    let folder = support::folder("grants-altered-grant-table");
    let db = support::open(&folder);
    let reader = agent(&db, "a");
    declare_grants(&db, "acl_grants", ", memo TEXT");
    declare_guarded(&db, "notes", "acl_grants", &[1, 2, 3, 4]);

    // Grant 1 carries a cell of `memo`, which is then dropped.
    let memo = [("memo", Value::Text("written before the drop".to_owned()))];
    grant(&db, "acl_grants", 1, "a", 1, &memo);
    support::run(&db, "ALTER TABLE acl_grants DROP COLUMN memo");
    assert_eq!(seen(&reader, "notes"), [1], "after the column was dropped");

    // Grants 1 and 2 are written before `reason` is added; grant 3 after, with a value in it.
    grant(&db, "acl_grants", 2, "a", 2, &[]);
    support::run(&db, "ALTER TABLE acl_grants ADD COLUMN reason TEXT");
    assert_eq!(seen(&reader, "notes"), [1, 2], "after the column was added");
    let reason = [("reason", Value::Text("written after the add".to_owned()))];
    grant(&db, "acl_grants", 3, "a", 3, &reason);
    assert_eq!(seen(&reader, "notes"), [1, 2, 3], "old and new grant rows");
}

#[test]
fn a_statement_that_writes_its_own_grant_table_sees_the_grants_it_first_looked_up() {
    let folder = support::folder("grants-self-written");
    let db = support::open(&folder);
    // A grant table whose own rows are guarded by its grants. Every row is under access id 1,
    // and only row 1, the first by key, grants that id to the reader.
    declare_grants(&db, "seats", ", guard UUID ACL REFERENCES seats(acl_id)");
    for (id, name) in [(1, "a"), (2, "b"), (3, "b")] {
        grant(&db, "seats", id, name, 1, &[("guard", Value::Uuid(acl(1)))]);
    }
    let reader = agent(&db, "a");
    assert_eq!(seen(&reader, "seats"), [1, 2, 3], "before the statement");

    // The statement takes the reader's only grant away in the first row it changes, and still
    // reaches every row that grant showed it.
    let changed = support::run(&reader, "UPDATE seats SET subject = 'nobody'");
    assert_eq!(changed.rows_affected(), 3, "rows the one statement changed");
    let names = support::rows(&db, "SELECT subject FROM seats ORDER BY id");
    let nobody = vec![Value::Text("nobody".to_owned())];
    assert_eq!(names, vec![nobody; 3], "every row was rewritten");

    // The next statement looks the grants up afresh and finds none.
    assert_eq!(seen(&reader, "seats"), [0_i64; 0], "after the statement");
}

#[test]
fn a_grant_to_a_principal_whose_name_is_2000_bytes_long_is_honoured() {
    let folder = support::folder("grants-long-principal-name");
    let db = support::open(&folder);
    declare_grants(&db, "acl_grants", "");
    declare_guarded(&db, "notes", "acl_grants", &[1, 2]);
    let name = "p".repeat(2_000);
    let near = format!("{}q", &name[1..]);
    grant(&db, "acl_grants", 1, &name, 1, &[]);

    assert_eq!(
        seen(&agent(&db, &name), "notes"),
        [1],
        "the principal granted"
    );
    assert_eq!(
        seen(&agent(&db, &near), "notes"),
        [0_i64; 0],
        "a principal whose name differs in its last byte"
    );
}

#[test]
fn a_closed_store_is_read_as_its_owner_with_no_row_narrowing() {
    let folder = support::folder("grants-closed-store-owner");
    let db = support::open(&folder);
    declare_grants(&db, "closed_grants", "");
    declare_guarded(&db, "closed_guarded", "closed_grants", &[1, 2, 3]);
    support::run(&db, "CREATE TABLE closed_plain (id INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO closed_plain VALUES (1), (2), (3)");
    support::close(db);

    // No live owner and no principal: file permissions, not rows, govern who reads a closed store.
    let reader = contextdb::ReadSession::open(&folder, contextdb::ReadLimits::default())
        .expect("a closed store opens for reading");
    for table in ["closed_guarded", "closed_plain"] {
        assert_eq!(
            seen(&reader, table),
            [1, 2, 3],
            "{table}: a closed store read with no principal returns every row, with or without an ACL column"
        );
    }
    // A read session that declares a principal, even the host, is held to its grants: the host
    // holds none, so the guarded table is refused and the plain one is read.
    let mut options = contextdb::ReadSessionOptions::default();
    options.principal = Some(Principal::HOST);
    let as_host = contextdb::ReadSession::open_with_options(&folder, options)
        .expect("a closed store opens for reading");
    let refused = support::refusal(&as_host, "SELECT id FROM closed_guarded");
    assert!(
        matches!(refused, Error::PrincipalRequired { .. }),
        "{refused:?}"
    );
    assert_eq!(seen(&as_host, "closed_plain"), [1, 2, 3]);
}
