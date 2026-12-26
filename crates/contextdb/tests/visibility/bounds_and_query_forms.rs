// ---- what the filter holds in memory ----

// Its size is fixed by the room: 24,000 ids are 23 times the 1,024 a statement remembers, and
// their 384,000 bytes are three times the 128 KiB the limit leaves.
#[test]
fn twenty_four_thousand_access_ids_are_read_under_a_limit_with_no_room_to_remember_them() {
    const ROWS: i64 = 24_000;
    const BATCH: i64 = 500;
    const KIB: usize = 1 << 10;
    let paper_acl = |n: i64| Uuid::from_u128(0x0A00_0000_0000 + n as u128);

    // Paper n of 24,000 is under an access id of its own, and the agent holds the id of
    // every even paper. Loaded under no limit, 500 rows a statement.
    let folder = support::folder("visibility-many-access-ids");
    let db = support::open(&folder);
    support::run(&db, GRANTS);
    // Whichever way a grant is looked up, an index that leads with the id serves it.
    support::run(&db, "CREATE INDEX acl_grants_acl ON acl_grants (acl_id)");
    support::run(
        &db,
        "CREATE TABLE papers (id INTEGER PRIMARY KEY, acl_id UUID ACL REFERENCES \
         acl_grants(acl_id), n INTEGER NOT NULL)",
    );
    for first in (1..=ROWS).step_by((BATCH * 8) as usize) {
        let tx = db.transaction().expect("begin");
        for start in (first..first + BATCH * 8).step_by(BATCH as usize) {
            let batch = start..start + BATCH;
            let papers: Vec<String> = batch
                .clone()
                .map(|n| format!("({n}, '{}', {n})", paper_acl(n)))
                .collect();
            let grants: Vec<String> = batch
                .filter(|n| n % 2 == 0)
                .map(|n| {
                    let id = Uuid::from_u128(0x0B00_0000_0000 + n as u128);
                    format!("('{id}', 'agent', 'reader', '{}')", paper_acl(n))
                })
                .collect();
            for sql in [
                format!(
                    "INSERT INTO papers (id, acl_id, n) VALUES {}",
                    papers.join(", ")
                ),
                format!(
                    "INSERT INTO acl_grants (id, issuer, subject, acl_id) VALUES {}",
                    grants.join(", ")
                ),
            ] {
                if let Err(error) = tx.execute(&sql, &params! {}) {
                    panic!("loading the rows from {start} was refused: {error:?}");
                }
            }
        }
        tx.commit().expect("commit a part of the load");
    }
    support::close(db);

    // What a store needs to open at all, and 128 KiB above it that hold the filter's
    // 64 KiB and a row eight times over, and do not hold an entry for each id: 24,000 ids of
    // 16 bytes alone are 384,000 bytes, and the 12,000 that are granted are 192,000.
    let limit = support::opening::open_floor() + 128 * KIB;
    let db = support::open_limited(&folder, limit);
    let reader = named(&db, agent("reader"));
    let in_use = support::used(&db);
    let granted = ROWS / 2;
    assert_eq!(
        support::int(&reader, "SELECT COUNT(*) FROM papers"),
        granted
    );
    // The even numbers up to 24,000: which rows were counted, not only how many.
    assert_eq!(
        support::int(&reader, "SELECT SUM(n) FROM papers"),
        granted * (granted + 1)
    );
    assert_eq!(
        support::used(&db),
        in_use
            + support::form_charge("SELECT COUNT(*) FROM papers")
            + support::form_charge("SELECT SUM(n) FROM papers"),
        "memory in use after the statements: the record's line for each of the two forms"
    );
    // A principal that holds none of the ids reads the table whole as well, and sees no row.
    let stranger = named(&db, agent("stranger"));
    assert_eq!(support::int(&stranger, "SELECT COUNT(*) FROM papers"), 0);
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM papers"), ROWS);
}

// ---- a narrowed handle declares nothing ----

#[test]
fn a_narrowed_handle_is_refused_every_declaration_and_setting_and_changes_nothing() {
    // The statements that declare a table or an index or set the store's limit apply to every
    // Context, label and principal at once, so only the handle that declared no narrowing may
    // run them. The refusal names the statement as a person writes it. The order lets each
    // statement run, unnarrowed, after the ones before it.
    let statements = [
        (
            "CREATE TABLE others (id INTEGER PRIMARY KEY)",
            "CREATE TABLE",
        ),
        ("CREATE INDEX notes_by_tag ON notes (tag)", "CREATE INDEX"),
        ("ALTER TABLE notes ADD COLUMN extra TEXT", "ALTER TABLE"),
        ("SET MEMORY_LIMIT 64M", "SET MEMORY_LIMIT"),
        ("SET DISK_LIMIT 16M", "SET DISK_LIMIT"),
        (
            "SET MAINTENANCE_POLL_INTERVAL 2 SECONDS",
            "SET MAINTENANCE_POLL_INTERVAL",
        ),
        (
            "SET STORAGE_COMPACTION START_RATIO 0.2",
            "SET STORAGE_COMPACTION START_RATIO",
        ),
        (
            "SET STORAGE_COMPACTION STOP_RATIO 0.01",
            "SET STORAGE_COMPACTION STOP_RATIO",
        ),
        (
            "SET UNINDEXED_VECTOR_LIMIT 400",
            "SET UNINDEXED_VECTOR_LIMIT",
        ),
        ("DROP INDEX notes_by_s ON notes", "DROP INDEX"),
        ("ALTER TABLE notes DROP COLUMN s CASCADE", "ALTER TABLE"),
        ("DROP TABLE notes", "DROP TABLE"),
    ];
    // The two readings of the vector part's state are the same: for every Context at once.
    let readings = [
        ("SHOW CONTENT_SIZE", "SHOW CONTENT_SIZE"),
        ("SHOW VECTOR_INDEXES", "SHOW VECTOR_INDEXES"),
        ("SHOW VECTOR_PARTITIONS", "SHOW VECTOR_PARTITIONS"),
    ];
    type Narrow = fn(&Database) -> ScopedDatabase;
    // A narrowed handle is no administrator even when it declares no Context, label or
    // principal: authority is the handle's kind, never read from what it narrows to.
    let handles: [(&str, Narrow); 4] = [
        ("a Context", |db| in_contexts(db, &[1])),
        ("a scope label", |db| with_labels(db, &["public"])),
        ("a principal", |db| named(db, agent("someone"))),
        ("nothing", |db| db.scoped_with_constraints(None, None, None)),
    ];
    let folder = support::folder("visibility-declare");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, s TEXT, tag TEXT)",
    );
    support::run(&db, "CREATE INDEX notes_by_s ON notes (s)");
    for (id, number) in [(1_i64, 1_u128), (2, 2)] {
        let values = params! { "id" => id, "context" => context(number) };
        db.execute(
            "INSERT INTO notes (id, context_id, s, tag) VALUES ($id, $context, 'a', 't')",
            &values,
        )
        .expect("insert a note");
    }
    let limit = |db: &Database| support::rows(db, "SHOW MEMORY_LIMIT")[0][0].clone();
    let (declared, limit_before) = (support::rows(&db, "SELECT * FROM notes"), limit(&db));
    for (sql, name) in statements.iter().chain(&readings) {
        for (narrowed_by, narrow) in &handles {
            let handle = narrow(&db);
            let in_transaction = handle.transaction().expect("begin");
            let refusals = [
                support::refusal(&handle, sql),
                support::refusal(&in_transaction, sql),
            ];
            drop(in_transaction);
            for refusal in refusals {
                match refusal {
                    Error::AdminRequired { statement } => assert_eq!(
                        statement, *name,
                        "{sql}\nrefused to a handle narrowed by {narrowed_by} under another name"
                    ),
                    other => panic!(
                        "{sql}\nto a handle narrowed by {narrowed_by}, which may not change what \
                     every Context's rows are kept in, was refused as {other:?}"
                    ),
                }
            }
        }
    }
    // A read session opened through a narrowed handle has its authority: it may not copy the
    // whole store or report every Context's events.
    let copy = support::folder("visibility-declare-copy").join("copy");
    for (narrowed_by, narrow) in &handles {
        let session = narrow(&db)
            .read_session(Default::default())
            .expect("a session");
        let copied = session.export_snapshot(&copy).map(|_| ());
        let reported = session.event_bus_status().map(|_| ());
        for (call, answer) in [("export_snapshot", copied), ("event_bus_status", reported)] {
            assert!(
                matches!(&answer, Err(Error::AdminRequired { statement }) if statement == call),
                "{call} through a session of a handle narrowed by {narrowed_by}: {answer:?}"
            );
        }
    }
    // A session opened by path that declares a Context is narrowed the same way: it reads its
    // Context's rows and is refused both; one that declares nothing administers its reads.
    let mut options = support::reader_options(None);
    options.contexts = Some(context_set(&[1]));
    let narrowed = contextdb::ReadSession::open_with_options(&folder, options).expect("open");
    assert_eq!(seen(&narrowed, "notes", "ORDER BY id"), [1]);
    let copied = narrowed.export_snapshot(&copy).map(|_| ());
    let reported = narrowed.event_bus_status().map(|_| ());
    for (call, answer) in [("export_snapshot", copied), ("event_bus_status", reported)] {
        assert!(
            matches!(&answer, Err(Error::AdminRequired { statement }) if statement == call),
            "{call} through a session opened by path for one Context: {answer:?}"
        );
    }
    assert!(!copy.exists(), "a refused export wrote nothing");
    let whole = support::open_reader(&folder, None);
    assert_eq!(seen(&whole, "notes", "ORDER BY id"), [1, 2]);
    whole
        .event_bus_status()
        .expect("an unnarrowed session opened by path reports events");
    // What a handle that declares nothing reads is every row.
    let undeclared = handles[3].1(&db);
    assert_eq!(seen(&undeclared, "notes", "ORDER BY id"), [1, 2]);
    // The unnarrowed handle still sees the table, its column, its index and the row of the
    // Context the narrowed handles could not see, and the limit is what it was.
    assert_eq!(
        support::rows(&db, "SELECT * FROM notes"),
        declared,
        "the table changed"
    );
    let text = db.declaration("notes").expect("the table is still there");
    assert!(
        text.contains("notes_by_s") && !text.contains("notes_by_tag") && !text.contains("extra"),
        "a refused statement changed the declaration:\n{}",
        text.as_str()
    );
    assert_eq!(limit(&db), limit_before, "the memory limit");
    assert_eq!(seen(&db, "notes", "ORDER BY id"), [1, 2]);
    // Each is a statement the unnarrowed handle may run.
    for (sql, _) in statements.iter().chain(&readings) {
        support::run(&db, sql);
    }
}

/// A count through an index on a narrowed handle counts the rows the handle may see and no
/// others: of three rows under one indexed value, one is hidden by the rule, and the count is
/// the two the handle sees, the same as the table without the index gives, with no more rows
/// examined than those two.
fn a_count_through_an_index_counts_only_what_the_handle_sees(gate: Gate) {
    let db = gate.store("visibility-count");
    for twin in ["tagged", "plain"] {
        support::run(
            &db,
            &format!(
                "CREATE TABLE {twin} (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL, {})",
                gate.column()
            ),
        );
        for (id, seen) in [(1_i64, true), (2, false), (3, true)] {
            db.execute(
                &format!("INSERT INTO {twin} (id, tag, reach) VALUES ($id, 7, $reach)"),
                &params! { "id" => id, "reach" => gate.reach(seen) },
            )
            .expect("a row of the table");
        }
    }
    support::run(&db, "CREATE INDEX tagged_tag ON tagged (tag)");
    let handle = gate.handle(&db);
    let (indexed, plain) = (
        support::run(&handle, "SELECT COUNT(*) FROM tagged WHERE tag = 7"),
        support::run(&handle, "SELECT COUNT(*) FROM plain WHERE tag = 7"),
    );
    assert_eq!(
        indexed.rows(),
        plain.rows(),
        "{gate:?}: the index changes no count"
    );
    assert_eq!(
        indexed.rows()[0][0],
        Value::Int64(2),
        "{gate:?}: the rows the handle sees"
    );
    assert!(
        indexed.rows_examined() <= 2,
        "{gate:?}: the hidden row is not examined, nor counted from its entry: {} examined",
        indexed.rows_examined()
    );
}

#[test]
fn a_count_through_an_index_counts_only_what_a_context_handle_sees() {
    a_count_through_an_index_counts_only_what_the_handle_sees(Gate::Context);
}

#[test]
fn a_count_through_an_index_counts_only_what_a_label_handle_sees() {
    a_count_through_an_index_counts_only_what_the_handle_sees(Gate::Label);
}

#[test]
fn a_count_through_an_index_counts_only_what_a_grant_handle_sees() {
    a_count_through_an_index_counts_only_what_the_handle_sees(Gate::Grant);
}

/// A key and thirteen two-way alternatives still name the one row: a whole handle reads that
/// row alone, and for a handle that may not see it no row is there, as for the key alone.
fn thirteen_alternatives_beside_a_key_still_name_one_row(gate: Gate) {
    let db = gate.store("visibility-thirteen");
    let ors = (0..13)
        .map(|_| "(a = 1 OR a = 9)")
        .collect::<Vec<_>>()
        .join(" AND ");
    let sql = format!("SELECT payload FROM ledger WHERE id = 2 AND {ors}");
    let whole = support::run(&db, &sql);
    assert_eq!(
        whole.rows().len(),
        1,
        "{gate:?}: the row passes every alternative"
    );
    assert_eq!(
        whole.rows_examined(),
        1,
        "{gate:?}: the key names one row, and one row is read"
    );
    let narrowed = support::run(&gate.handle(&db), &sql);
    assert_eq!(
        (narrowed.rows().len(), narrowed.rows_examined()),
        (0, 0),
        "{gate:?}: the one row the key names is not there, and none is counted as read"
    );
}

#[test]
fn thirteen_alternatives_beside_a_key_name_one_row_for_every_rule() {
    for gate in Gate::ALL {
        thirteen_alternatives_beside_a_key_still_name_one_row(gate);
    }
}

/// Two nodes and an edge between them, all under Context 1 but the far node's row, which is
/// under Context 2, and a vector row the same way. A reader of Context 1 may not see them.
fn hidden_far_node(name: &str) -> Database {
    let db = support::open(&support::folder(name));
    db.run_all(&[
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, \
         edge_type TEXT NOT NULL, context_id UUID CONTEXT_ID)",
        "CREATE TABLE things (id UUID PRIMARY KEY, label TEXT, context_id UUID CONTEXT_ID)",
        "CREATE TABLE vecs (id INTEGER PRIMARY KEY, v VECTOR(2), context_id UUID CONTEXT_ID)",
    ]);
    let (near, far) = (Uuid::from_u128(1), Uuid::from_u128(2));
    for (id, label, of) in [(near, "near", 1), (far, "far", 2)] {
        let values = params! { "id" => id, "label" => label, "context" => context(of) };
        db.execute(
            "INSERT INTO things (id, label, context_id) VALUES ($id, $label, $context)",
            &values,
        )
        .unwrap();
    }
    let values = params! { "from" => near, "to" => far, "context" => context(1) };
    db.execute(
        "INSERT INTO edges VALUES (1, $from, $to, 'E', $context)",
        &values,
    )
    .unwrap();
    for (id, of) in [(1, 1), (2, 2)] {
        let values = params! { "id" => id, "v" => Value::Vector(vec![1.0, id as f32]), "context" => context(of) };
        db.execute("INSERT INTO vecs VALUES ($id, $v, $context)", &values)
            .unwrap();
    }
    db
}

#[test]
fn a_node_whose_row_the_reader_may_not_see_gives_no_property_to_columns() {
    let db =
        hidden_far_node("a_node_whose_row_the_reader_may_not_see_gives_no_property_to_columns");
    let walk = "SELECT label FROM GRAPH_TABLE(edges MATCH (a)-[e]->(b) COLUMNS (b.label AS label))";
    let all = support::rows(&db, walk);
    assert_eq!(
        all,
        [[Value::Text("far".into())]],
        "a handle that sees the far node reads its property"
    );
    let one = in_contexts(&db, &[1]);
    assert!(
        support::rows(&one, walk).is_empty(),
        "a hidden node's property is never returned, not as NULL either"
    );
}

#[test]
fn a_row_vector_subquery_naming_a_hidden_row_finds_nothing() {
    let db = hidden_far_node(
        "a_row_vector_subquery_naming_a_hidden_row_finds_nothing",
    );
    let nearest = |id: i64| {
        format!("SELECT id FROM vecs ORDER BY v <=> (SELECT v FROM vecs WHERE id = {id}) LIMIT 5")
    };
    assert_eq!(
        ids(&db, &nearest(2)),
        [2, 1],
        "a handle that sees row 2 searches by its vector, nearest first: row 2 itself at 0"
    );
    let one = in_contexts(&db, &[1]);
    assert_nothing_there(&one, &nearest(2), &params! {});
    assert_nothing_there(&one, &nearest(99), &params! {});
    assert_eq!(
        ids(&one, &nearest(1)),
        [1],
        "the reader's own row still serves"
    );
}

#[test]
fn a_vector_search_with_a_guarded_raise_preserves_key_visibility() {
    let db = hidden_far_node("a_vector_search_with_a_guarded_raise_preserves_key_visibility");
    let one = in_contexts(&db, &[1]);
    let nearest = |id: i64| {
        format!(
            "SELECT id FROM vecs WHERE id = {id} AND COALESCE(TRUE, RAISE('unused')) \
             ORDER BY v <=> [1.0, 1.0] LIMIT 5"
        )
    };
    assert_eq!(ids(&db, &nearest(2)), [2], "row 2 passes the whole filter");
    assert_nothing_there(&one, &nearest(2), &params! {});
    assert_eq!(ids(&one, &nearest(1)), [1]);
}
