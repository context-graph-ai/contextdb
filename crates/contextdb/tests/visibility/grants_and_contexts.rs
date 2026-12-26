// ---- what a statement answered ----

/// The ids `SELECT id FROM <table> <tail>` returns.
fn seen(on: &impl Run, table: &str, tail: &str) -> Vec<i64> {
    ids(on, &format!("SELECT id FROM {table} {tail}"))
}

/// The first column of every row a statement returns, which must be TEXT.
fn texts(on: &impl Run, sql: &str) -> Vec<String> {
    let first = |row: &Vec<Value>| match row.first() {
        Some(Value::Text(text)) => text.clone(),
        other => panic!("{sql}\nreturned {other:?} where a TEXT was wanted"),
    };
    support::rows(on, sql).iter().map(first).collect()
}

/// How many rows a write changed. The write must not be refused.
fn changed(on: &impl Run, sql: &str) -> u64 {
    support::run(on, sql).rows_affected()
}

/// The rule a narrowed handle was refused by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rule {
    Context,
    Label,
    Grant,
    NoPrincipal,
}

/// Asserts that a statement is refused by this rule, naming this table, and returns the
/// refusal.
fn refused_with(
    on: &impl Run,
    sql: &str,
    values: &HashMap<String, Value>,
    rule: Rule,
    table: &str,
) -> Error {
    let refusal = match on.run(sql, values) {
        Err(refusal) => refusal,
        Ok(result) => panic!("{sql}\nwas not refused ({rule:?} was wanted): {result:?}"),
    };
    let found = match &refusal {
        Error::ContextScopeViolation { table } => (Rule::Context, table.as_str()),
        Error::ScopeLabelViolation { table } => (Rule::Label, table.as_str()),
        Error::AclDenied { table } => (Rule::Grant, table.as_str()),
        Error::PrincipalRequired { table } => (Rule::NoPrincipal, table.as_str()),
        other => panic!("{sql}\nwas refused with {other:?}; {rule:?} was wanted"),
    };
    assert_eq!(found, (rule, table), "{sql}");
    refusal
}

fn refused(on: &impl Run, sql: &str, rule: Rule, table: &str) -> Error {
    refused_with(on, sql, &params! {}, rule, table)
}

// ---- the documented tables: a grant table and notes under a Context and an access id ----

const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
                     acl_id UUID ACL REFERENCES acl_grants(acl_id), payload TEXT)";

/// Writes note `id`, with the payload `note-<id>`, under this Context and this access id, or
/// under none of either for `None`.
fn note(
    on: &impl Run,
    id: i64,
    context_number: Option<u128>,
    acl_number: Option<u128>,
) -> contextdb::Result<contextdb::QueryResult> {
    let uuid = |id: Option<Uuid>| id.map_or(Value::Null, Value::Uuid);
    on.run(
        "INSERT INTO notes (id, context_id, acl_id, payload) VALUES ($id, $context, $acl, $payload)",
        &params! {
            "id" => id, "context" => uuid(context_number.map(context)),
            "acl" => uuid(acl_number.map(acl)), "payload" => format!("note-{id}"),
        },
    )
}

/// A store with the documented tables. The agent `report-reader` holds access id 1 and the
/// human `ana` holds access id 2; nobody holds access id 3. The notes:
///
/// | id | Context | access id |
/// |---|---|---|
/// | 1 | 1 | 1 |
/// | 2 | 1 | 2 |
/// | 3 | 2 | 1 |
/// | 4 | 2 | 2 |
/// | 5 | 1 | 3 |
/// | 6 | 1 | none |
/// | 7 | none | 1 |
fn notes(name: &str) -> Database {
    let db = support::open(&support::folder(name));
    support::run(&db, GRANTS);
    support::run(&db, NOTES);
    grant(&db, 1, "agent", "report-reader", acl(1));
    grant(&db, 2, "human", "ana", acl(2));
    for (id, context_number, acl_number) in [
        (1, Some(1), Some(1)),
        (2, Some(1), Some(2)),
        (3, Some(2), Some(1)),
        (4, Some(2), Some(2)),
        (5, Some(1), Some(3)),
        (6, Some(1), None),
        (7, None, Some(1)),
    ] {
        if let Err(error) = note(&db, id, context_number, acl_number) {
            panic!("note {id} was refused: {error:?}");
        }
    }
    db
}

const ALL_NOTES: &str = "SELECT id FROM notes ORDER BY id";

#[test]
fn a_handle_that_declares_nothing_reads_every_row_of_an_access_controlled_table() {
    let db = notes("visibility-declares-nothing");
    assert_eq!(ids(&db, ALL_NOTES), [1, 2, 3, 4, 5, 6, 7]);
    // A handle made with no Context, no label and no principal declared nothing either.
    let unnarrowed = db.scoped_with_constraints(None, None, None);
    assert_eq!(ids(&unnarrowed, ALL_NOTES), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(
        texts(&unnarrowed, "SELECT payload FROM notes WHERE id = 5"),
        ["note-5"]
    );
    assert_eq!(support::int(&unnarrowed, "SELECT COUNT(*) FROM notes"), 7);
    let source = support::rows(&unnarrowed, "SELECT acl_id FROM notes WHERE id = 5");
    assert_eq!(source, [[Value::Uuid(acl(3))]], "the row's recorded source");
}

#[test]
fn a_principal_reads_the_rows_it_holds_a_grant_for_and_no_others() {
    let db = notes("visibility-grants");
    let reader = named(&db, agent("report-reader"));
    assert_eq!(ids(&reader, ALL_NOTES), [1, 3, 7]);
    let session = reader.read_session(Default::default()).unwrap();
    assert!(ids(&session, ALL_NOTES) == [1, 3, 7], "as the handle");
    assert_eq!(
        texts(&reader, "SELECT payload FROM notes ORDER BY id"),
        ["note-1", "note-3", "note-7"]
    );
    assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM notes"), 3);
    assert_eq!(ids(&named(&db, human("ana")), ALL_NOTES), [2, 4]);

    // The kind is part of who a principal is, and a principal nobody granted anything reads an
    // empty table, without a refusal.
    for nobody in [agent("ana"), human("report-reader"), agent("nobody")] {
        let handle = named(&db, nobody.clone());
        assert_eq!(ids(&handle, ALL_NOTES), [0_i64; 0], "{nobody:?}");
        assert_eq!(
            support::int(&handle, "SELECT COUNT(*) FROM notes"),
            0,
            "{nobody:?}"
        );
    }

    // A grant is read when a statement runs: one given later shows its rows to the handle that
    // was made before it, and one taken away hides them again.
    grant(&db, 3, "agent", "report-reader", acl(3));
    assert_eq!(ids(&reader, ALL_NOTES), [1, 3, 5, 7]);
    let first_grant = params! { "id" => Uuid::from_u128(0x0060_0001) };
    let taken = db
        .execute("DELETE FROM acl_grants WHERE id = $id", &first_grant)
        .expect("take the first grant away");
    assert_eq!(taken.rows_affected(), 1);
    assert_eq!(ids(&reader, ALL_NOTES), [5]);
    assert_eq!(ids(&db, ALL_NOTES), [1, 2, 3, 4, 5, 6, 7]);
}

#[test]
fn a_grant_matches_both_the_issuer_and_subject_of_a_service_principal() {
    let db = notes("visibility-service-grants");
    let by_key = "SELECT payload FROM notes WHERE id = 5";
    let billing = Principal::of(contextdb::Subject::id("service", "billing").unwrap());
    let reader = named(&db, billing);

    grant(&db, 3, "service", "shipping", acl(3));
    grant(&db, 4, "agent", "billing", acl(3));
    assert!(
        texts(&reader, by_key).is_empty(),
        "a grant to the same name of another kind, or to another name of the kind, shows no row"
    );

    grant(&db, 5, "service", "billing", acl(3));
    assert_eq!(texts(&reader, by_key), ["note-5"]);

    for handle in [
        named(&db, Principal::HOST),
        in_contexts(&db, &[1]),
        with_labels(&db, &["public"]),
    ] {
        refused(&handle, by_key, Rule::NoPrincipal, "notes");
    }
    let unnarrowed = db.scoped_with_constraints(None, None, None);
    assert_eq!(texts(&unnarrowed, by_key), ["note-5"]);
}

#[test]
fn a_handle_with_a_context_and_a_principal_sees_only_granted_rows_of_its_context() {
    let db = notes("visibility-context-and-principal");
    let both = |numbers: &[u128], principal: Principal| {
        db.scoped_with_constraints(Some(context_set(numbers)), None, Some(principal))
    };
    let reader = both(&[1], agent("report-reader"));
    assert_eq!(ids(&reader, ALL_NOTES), [1]);
    assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM notes"), 1);
    assert_eq!(ids(&both(&[2], agent("report-reader")), ALL_NOTES), [3]);
    assert_eq!(ids(&both(&[1, 2], human("ana")), ALL_NOTES), [2, 4]);
    assert_eq!(ids(&both(&[1, 2], agent("nobody")), ALL_NOTES), [0_i64; 0]);

    // Named by its key, a row that either rule hides is not there, as note 99 is not: note 3 is
    // granted and outside the Context, note 2 is inside it and not granted, note 4 is neither.
    // Note 7 is under no Context: it is outside every Context a handle can be narrowed to.
    let by_key = |id: i64| format!("SELECT payload FROM notes WHERE id = {id}");
    assert_eq!(texts(&reader, &by_key(1)), ["note-1"]);
    for id in [2, 3, 4, 7, 99] {
        assert!(texts(&reader, &by_key(id)).is_empty(), "note {id}");
    }

    // All three rules on one table: a row that fails any is not there to be read, and one the
    // handle writes is refused by the first it fails, the Context, then the label, then the
    // grant.
    support::run(
        &db,
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, label TEXT \
         SCOPE_LABEL_READ ('public') WRITE ('public'), acl_id UUID ACL REFERENCES \
         acl_grants(acl_id))",
    );
    let triple = db.scoped_with_constraints(
        Some(context_set(&[1])),
        Some(label_set(&["public"])),
        Some(agent("report-reader")),
    );
    for (id, context_number, label, acl_number, wanted) in [
        (1, 1, "public", 1, None),
        (2, 2, "internal", 1, Some(Rule::Context)),
        (3, 2, "public", 2, Some(Rule::Context)),
        (4, 1, "internal", 2, Some(Rule::Label)),
        (5, 1, "public", 2, Some(Rule::Grant)),
    ] {
        let row = |id| {
            let (context, acl) = (context(context_number), acl(acl_number));
            format!("INSERT INTO guarded VALUES ({id}, '{context}', '{label}', '{acl}')")
        };
        support::run(&db, &row(id));
        let by_key = format!("SELECT id FROM guarded WHERE id = {id}");
        match wanted {
            None => assert_eq!(ids(&triple, &by_key), [id], "row {id}"),
            Some(rule) => {
                assert!(ids(&triple, &by_key).is_empty(), "row {id}");
                refused(&triple, &row(id + 10), rule, "guarded");
            }
        }
    }
}

#[test]
fn a_narrowed_handle_with_no_principal_that_holds_grants_is_refused_an_access_controlled_table() {
    let db = notes("visibility-principal-required");
    // The same declaration with no row in it: the refusal is of the table, not of its rows.
    support::run(
        &db,
        "CREATE TABLE empty_notes (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
         acl_id UUID ACL REFERENCES acl_grants(acl_id), payload TEXT)",
    );
    let handles = [
        ("a Context", in_contexts(&db, &[1])),
        ("a label", with_labels(&db, &["public"])),
        (
            "a Context and a label",
            db.scoped_with_constraints(Some(context_set(&[1])), Some(label_set(&["public"])), None),
        ),
        ("the host, declared", named(&db, Principal::HOST)),
        (
            "a Context and the host, declared",
            db.scoped_with_constraints(Some(context_set(&[1])), None, Some(Principal::HOST)),
        ),
    ];
    let new_note = "INSERT INTO notes (id, context_id, acl_id, payload) \
                    VALUES (50, $context, $acl, 'new')";
    let new_values = params! { "context" => context(1), "acl" => acl(1) };
    for (what, handle) in &handles {
        for sql in [
            ALL_NOTES,
            "SELECT payload FROM notes WHERE id = 1",
            "SELECT payload FROM notes WHERE id = 99",
            "SELECT id FROM notes WHERE payload = 'note-1'",
            "SELECT COUNT(*) FROM notes",
            "UPDATE notes SET payload = 'changed' WHERE id = 1",
            "UPDATE notes SET payload = 'changed'",
            "DELETE FROM notes WHERE id = 1",
            "DELETE FROM notes",
        ] {
            let refusal = refused(handle, sql, Rule::NoPrincipal, "notes");
            let said = refusal.to_string();
            assert!(
                !said.chars().any(|c| c.is_ascii_digit()),
                "narrowed by {what}, {sql}\nwas refused with a number in its words: {said}"
            );
        }
        refused_with(handle, new_note, &new_values, Rule::NoPrincipal, "notes");
        refused(
            handle,
            "SELECT id FROM empty_notes ORDER BY id",
            Rule::NoPrincipal,
            "empty_notes",
        );
        refused(
            handle,
            "SELECT COUNT(*) FROM empty_notes",
            Rule::NoPrincipal,
            "empty_notes",
        );
    }
    // Nothing was changed by any of them.
    assert_eq!(
        texts(&db, "SELECT payload FROM notes ORDER BY id"),
        [
            "note-1", "note-2", "note-3", "note-4", "note-5", "note-6", "note-7"
        ]
    );
}

#[test]
fn a_table_is_narrowed_only_by_what_it_declares() {
    let db = support::open(&support::folder("visibility-undeclared"));
    support::run(
        &db,
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, payload TEXT)",
    );
    support::run(
        &db,
        "CREATE TABLE scoped (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, payload TEXT)",
    );
    support::run(
        &db,
        "INSERT INTO plain (id, payload) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    );
    for (id, number) in [(1_i64, 1), (2, 2), (3, 1), (4, 2)] {
        db.execute(
            "INSERT INTO scoped (id, context_id, payload) VALUES ($id, $context, 'p')",
            &params! { "id" => id, "context" => context(number) },
        )
        .expect("insert a scoped row");
    }
    let in_context_one = in_contexts(&db, &[1]);
    let others = [
        ("a label", with_labels(&db, &["public"])),
        ("a principal", named(&db, agent("report-reader"))),
        ("the host, declared", named(&db, Principal::HOST)),
    ];

    // A table that declares no Context column, no label and no access column is read whole by
    // every handle, and written by it.
    assert_eq!(
        ids(&in_context_one, "SELECT id FROM plain ORDER BY id"),
        [1, 2, 3]
    );
    for (what, handle) in &others {
        assert_eq!(
            ids(handle, "SELECT id FROM plain ORDER BY id"),
            [1, 2, 3],
            "{what}"
        );
        assert_eq!(
            support::int(handle, "SELECT COUNT(*) FROM plain"),
            3,
            "{what}"
        );
    }
    assert_eq!(
        changed(
            &in_context_one,
            "INSERT INTO plain (id, payload) VALUES (4, 'd')"
        ),
        1
    );
    assert_eq!(
        changed(&others[1].1, "UPDATE plain SET payload = 'e' WHERE id = 4"),
        1
    );
    assert_eq!(texts(&db, "SELECT payload FROM plain WHERE id = 4"), ["e"]);

    // A table that declares a Context column and no access column is narrowed by a handle's
    // Contexts and by nothing else it declares: no principal is asked for.
    assert_eq!(
        ids(&in_context_one, "SELECT id FROM scoped ORDER BY id"),
        [1, 3]
    );
    for (what, handle) in &others {
        assert_eq!(
            ids(handle, "SELECT id FROM scoped ORDER BY id"),
            [1, 2, 3, 4],
            "{what}"
        );
    }
    let principal_in_context =
        db.scoped_with_constraints(Some(context_set(&[2])), None, Some(Principal::HOST));
    assert_eq!(
        ids(&principal_in_context, "SELECT id FROM scoped ORDER BY id"),
        [2, 4]
    );
}

// ---- a table under a Context column ----

/// A store with `items`: item `n` of 1 to 12 is `(n, <Context 1 for odd n, 2 for even>,
/// "k<n % 3>", n * 10)`, and item 13 is under no Context. One index, over `(kind, n)`.
fn items(name: &str) -> Database {
    let db = support::open(&support::folder(name));
    support::run(
        &db,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
         kind TEXT NOT NULL, n INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX items_kind ON items (kind, n)");
    for id in 1..=13_i64 {
        let of = match id {
            13 => Value::Null,
            id if id % 2 == 1 => Value::Uuid(context(1)),
            _ => Value::Uuid(context(2)),
        };
        if let Err(error) = item(&db, id, of) {
            panic!("item {id} was refused: {error:?}");
        }
    }
    db
}

fn item(on: &impl Run, id: i64, context_id: Value) -> contextdb::Result<contextdb::QueryResult> {
    on.run(
        "INSERT INTO items (id, context_id, kind, n) VALUES ($id, $context, $kind, $n)",
        &params! {
            "id" => id, "context" => context_id, "kind" => format!("k{}", id % 3), "n" => id * 10,
        },
    )
}

const ALL_ITEMS: &str = "SELECT id FROM items ORDER BY id";

#[test]
fn a_handle_narrowed_to_contexts_lists_only_the_rows_of_its_contexts() {
    let db = items("visibility-context-lists");
    let one = in_contexts(&db, &[1]);
    let two = in_contexts(&db, &[2]);
    let lists: [(&ScopedDatabase, &str, &[i64]); 12] = [
        (&one, "ORDER BY id", &[1, 3, 5, 7, 9, 11]),
        (&two, "ORDER BY id", &[2, 4, 6, 8, 10, 12]),
        // A filter that is no key.
        (&one, "WHERE kind = 'k0' ORDER BY id", &[3, 9]),
        (&one, "WHERE n >= 100 ORDER BY id", &[11]),
        // A range of the key, and a list of keys, hidden ones among them.
        (&one, "WHERE id >= 2 AND id <= 9 ORDER BY id", &[3, 5, 7, 9]),
        (&one, "WHERE id IN (1, 2, 3, 4, 13) ORDER BY id", &[1, 3]),
        (&one, "WHERE id IN (2)", &[]),
        // The first rows in order are hidden: the limit is filled with rows the handle sees.
        (&two, "ORDER BY id LIMIT 1", &[2]),
        (&one, "ORDER BY id DESC LIMIT 2", &[11, 9]),
        // In the order an index gives: of kind k1 are items 1, 4, 7, 10 and 13.
        (&two, "WHERE kind = 'k1' ORDER BY n LIMIT 2", &[4, 10]),
        (&one, "WHERE kind = 'k1' ORDER BY n LIMIT 1", &[1]),
        (&one, "WHERE kind = 'k1' ORDER BY n DESC LIMIT 1", &[7]),
    ];
    for (handle, sql, wanted) in lists {
        assert_eq!(seen(handle, "items", sql), wanted, "{sql}");
    }

    // The two ways to narrow to Contexts make the same handle.
    let also_one = db.scoped_with_constraints(Some(context_set(&[1])), None, None);
    assert_eq!(ids(&also_one, ALL_ITEMS), [1, 3, 5, 7, 9, 11]);
    // Several Contexts are read together; item 13, under none, is in no handle's Contexts.
    let both = in_contexts(&db, &[1, 2]);
    assert_eq!(ids(&both, ALL_ITEMS), (1..=12).collect::<Vec<i64>>());
    // A handle given no Context at all is narrowed to none: it sees no row.
    let none = in_contexts(&db, &[]);
    assert_eq!(ids(&none, ALL_ITEMS), [0_i64; 0]);
    assert_eq!(support::int(&none, "SELECT COUNT(*) FROM items"), 0);
    // A Context no row is under.
    assert_eq!(ids(&in_contexts(&db, &[3]), ALL_ITEMS), [0_i64; 0]);
    assert_eq!(ids(&db, ALL_ITEMS), (1..=13).collect::<Vec<i64>>());
}

#[test]
fn a_new_or_changed_row_outside_the_handles_contexts_is_refused_and_nothing_is_written() {
    let db = items("visibility-context-writes");
    let one = in_contexts(&db, &[1]);
    let before = support::rows(&db, "SELECT id, context_id, kind, n FROM items ORDER BY id");
    let unchanged = |what: &str| {
        let now = support::rows(&db, "SELECT id, context_id, kind, n FROM items ORDER BY id");
        support::assert_same_rows(&now, &before, what);
    };

    // A new row under another Context, or under none.
    for (id, of) in [(20_i64, Value::Uuid(context(2))), (21, Value::Null)] {
        match item(&one, id, of.clone()) {
            Err(Error::ContextScopeViolation { table }) => assert_eq!(table, "items"),
            other => panic!("a new row under {of:?} gave {other:?}"),
        }
        unchanged("after a refused insert");
    }
    // One statement with a row inside and a row outside writes neither.
    refused_with(
        &one,
        "INSERT INTO items (id, context_id, kind, n) VALUES (22, $mine, 'k', 1), (23, $other, 'k', 2)",
        &params! { "mine" => context(1), "other" => context(2) },
        Rule::Context,
        "items",
    );
    unchanged("after a refused insert of two rows");
    // A row the handle sees may not be moved out of its Contexts.
    let to_two = params! { "other" => context(2) };
    for sql in [
        "UPDATE items SET context_id = $other WHERE id = 1",
        "UPDATE items SET context_id = $other WHERE kind = 'k0'",
        "UPDATE items SET context_id = NULL WHERE id = 3",
    ] {
        let values = if sql.contains("$other") {
            to_two.clone()
        } else {
            params! {}
        };
        refused_with(&one, sql, &values, Rule::Context, "items");
        unchanged(sql);
    }

    // Inside its Contexts it writes, and the row is there for every handle that may see it.
    item(&one, 24, Value::Uuid(context(1))).expect("a new row inside the handle's Context");
    assert_eq!(ids(&one, "SELECT id FROM items WHERE id = 24"), [24]);
    assert_eq!(ids(&db, "SELECT id FROM items WHERE id = 24"), [24]);
    assert_eq!(
        ids(
            &in_contexts(&db, &[2]),
            "SELECT id FROM items WHERE id IN (24)"
        ),
        [0_i64; 0]
    );
    let both = in_contexts(&db, &[1, 2]);
    assert_eq!(
        both.execute(
            "UPDATE items SET context_id = $other WHERE id = 24",
            &to_two
        )
        .expect("move a row between two Contexts of the handle")
        .rows_affected(),
        1
    );
    assert_eq!(
        ids(&one, "SELECT id FROM items WHERE id IN (24)"),
        [0_i64; 0]
    );

    // A transaction of the handle reads and writes within the same reach, and a refused
    // statement leaves it usable.
    let tx = one.transaction().expect("begin");
    item(&tx, 30, Value::Uuid(context(1))).expect("a new row inside the handle's Context");
    match item(&tx, 31, Value::Uuid(context(2))) {
        Err(Error::ContextScopeViolation { table }) => assert_eq!(table, "items"),
        other => panic!("a new row outside the Context, in a transaction, gave {other:?}"),
    }
    assert_eq!(ids(&tx, ALL_ITEMS), [1, 3, 5, 7, 9, 11, 30]);
    assert_eq!(changed(&tx, "UPDATE items SET n = 0 WHERE id = 2"), 0);
    assert_eq!(changed(&tx, "DELETE FROM items WHERE kind = 'k2'"), 2);
    tx.commit().expect("commit");
    assert_eq!(
        ids(&db, ALL_ITEMS),
        [1, 2, 3, 4, 6, 7, 8, 9, 10, 12, 13, 24, 30]
    );
    assert_eq!(ids(&db, "SELECT n FROM items WHERE id = 2"), [20]);
}
