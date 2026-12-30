// ---- a store with hidden rows beside one where they were never written ----

/// A row's id, which is a node of the graph too.
fn node(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// A store under this rule. With `hidden` it holds rows the rule's handle may not see: rows 2
/// and 5 of `t` and `parts`, the first version of row 6, the file 30, and every edge at one of
/// them. Without `hidden` those were never written: each of their commits writes to a table
/// nobody asks about, so that a commit has the same number in both stores.
///
/// ```text
/// own edges: 1 -> 3 -> 4     hidden: 1 -> 2 -> 3     2 -> 4     30 -> 3
/// ```
fn beside(gate: Gate, hidden: bool) -> Database {
    let db = support::open(&support::folder(&format!("never-written-{gate:?}-{hidden}")));
    support::run(&db, GRANTS);
    grant(&db, 1, "agent", "report-reader", acl(1));
    grant(&db, 2, "human", "someone-else", acl(2));
    let reach = gate.column();
    db.run_all(&[
        &format!(
            "CREATE TABLE t (id UUID PRIMARY KEY, slug TEXT UNIQUE, n INTEGER, {reach}, \
             v VECTOR(2))"
        ),
        "CREATE INDEX t_n ON t (n)",
        "ALTER TABLE t SET MAINTAIN COUNT (n)",
        &format!(
            "CREATE TABLE parts (id UUID PRIMARY KEY, {reach} NOT NULL, \
             v VECTOR(2) PARTITION_KEY (reach))"
        ),
        "CREATE TABLE files (id UUID PRIMARY KEY, acl_id UUID ACL REFERENCES acl_grants(acl_id))",
        &format!(
            "CREATE TABLE edges (id INTEGER PRIMARY KEY, {reach}, source_id UUID NOT NULL, \
             target_id UUID NOT NULL, edge_type TEXT NOT NULL)"
        ),
        "CREATE INDEX edges_source ON edges (source_id, edge_type)",
        "CREATE INDEX edges_target ON edges (target_id, edge_type)",
        "CREATE TABLE elsewhere (id INTEGER PRIMARY KEY)",
    ]);
    let commit = std::cell::Cell::new(0_i64);
    let write = |seen: bool, sql: &str, values: HashMap<String, Value>| {
        commit.set(commit.get() + 1);
        let done = if seen || hidden {
            db.execute(sql, &values)
        } else {
            db.execute(
                "INSERT INTO elsewhere VALUES ($id)",
                &params! { "id" => commit.get() },
            )
        };
        assert_eq!(done.unwrap().rows_affected(), 1, "{sql}");
    };
    // Row 5 is hidden and holds the `n` of row 1.
    for (id, n, seen) in [
        (1, 1, true),
        (2, 2, false),
        (3, 3, true),
        (4, 4, true),
        (5, 1, false),
    ] {
        let row = || {
            params! {
                "id" => node(id), "slug" => format!("s{id}"), "n" => n, "reach" => gate.reach(seen),
                "v" => Value::Vector(vec![1.0, id as f32 / 8.0]),
            }
        };
        let own = |names: &[&str]| {
            let mut row = row();
            row.retain(|name, _| names.contains(&name.as_str()));
            row
        };
        write(seen, "INSERT INTO t VALUES ($id, $slug, $n, $reach, $v)", row());
        write(
            seen,
            "INSERT INTO parts VALUES ($id, $reach, $v)",
            own(&["id", "reach", "v"]),
        );
        let again = "UPDATE t SET slug = $slug WHERE id = $id";
        write(seen, again, own(&["id", "slug"]));
    }
    // Row 6 was first written where the handle may not see it.
    let sixth = "INSERT INTO t (id, n, reach) VALUES ($id, $n, $reach)";
    let row = |n: i64, seen| params! { "id" => node(6), "n" => n, "reach" => gate.reach(seen) };
    write(false, sixth, row(60, false));
    if hidden {
        let moved = "UPDATE t SET n = $n, reach = $reach WHERE id = $id";
        write(true, moved, row(61, true));
    } else {
        write(true, sixth, row(61, true));
    }
    write(
        true,
        "UPDATE t SET n = 62 WHERE id = $id",
        params! { "id" => node(6) },
    );
    let file = params! { "id" => node(30), "acl" => acl(2) };
    write(false, "INSERT INTO files VALUES ($id, $acl)", file);
    for (id, from, to, seen) in [
        (1_i64, 1, 3, true),
        (2, 3, 4, true),
        (3, 1, 2, false),
        (4, 2, 3, false),
        (5, 2, 4, false),
        (6, 30, 3, false),
    ] {
        let edge = params! {
            "id" => id, "reach" => gate.reach(seen), "from" => node(from), "to" => node(to),
        };
        write(
            seen,
            "INSERT INTO edges VALUES ($id, $reach, $from, $to, 'E')",
            edge,
        );
    }
    db
}

/// Statements that a hidden row of [`beside`] would answer, alter or refuse.
fn statements_that_meet_hidden_rows() -> Vec<String> {
    let (own, hid, file) = (node(1), node(2), node(30));
    let mut asked: Vec<String> = [
        // By a key, by a UNIQUE value, in a list.
        "SELECT * FROM t WHERE id = '{hid}'",
        "SELECT * FROM t WHERE slug = 's2'",
        "SELECT * FROM t WHERE id IN ('{own}', '{hid}')",
        "SELECT id FROM t ORDER BY id",
        "SELECT id FROM t WHERE n = 1 ORDER BY id",
        // Beside a condition that only a hidden row would fail, raise or pass.
        "SELECT * FROM t WHERE id = '{hid}' AND 1 / (n - 2) = 1",
        "SELECT * FROM t WHERE id = '{hid}' AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT * FROM t WHERE id = '{hid}' AND RAISE('seen')",
        "SELECT id FROM t WHERE n <> 2 OR RAISE('seen')",
        // As a count, kept or counted.
        "SELECT COUNT(*) FROM t",
        "SELECT COUNT(*) FROM t WHERE id = '{hid}'",
        "SELECT COUNT(*) FROM t WHERE n = 1",
        "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n",
        // As a value, in a WITH, a UNION and a join.
        "SELECT (SELECT n FROM t WHERE id = '{hid}')",
        "SELECT id FROM t WHERE n > COALESCE((SELECT n FROM t WHERE id = '{hid}'), 0) ORDER BY id",
        "SELECT id FROM t WHERE n IN (SELECT n FROM t WHERE slug = 's2')",
        "WITH w AS (SELECT n FROM t WHERE id = '{hid}') SELECT n FROM w",
        "SELECT n FROM t WHERE id = '{own}' UNION ALL SELECT n FROM t WHERE slug = 's2'",
        "SELECT a.n, b.n FROM t a JOIN t b ON a.id = b.id WHERE a.id = '{hid}'",
        "SELECT a.id, b.id FROM t a JOIN t b ON a.n = b.n ORDER BY a.id, b.id",
        "SELECT a.id, b.n FROM t a LEFT JOIN t b ON b.id = '{hid}' ORDER BY a.id",
        // By a search, near to it, for it and by its vector.
        "SELECT id FROM t ORDER BY v <=> [1.0, 0.25] LIMIT 3",
        "SELECT id FROM t WHERE id = '{hid}' ORDER BY v <=> [1.0, 0.0] USE VECTOR AUTO LIMIT 3",
        "SELECT id FROM t WHERE id = '{hid}' ORDER BY v <=> [1.0, 0.0] USE VECTOR EXACT LIMIT 3",
        "SELECT id FROM t ORDER BY v <=> (SELECT v FROM t WHERE id = '{hid}') LIMIT 3",
        "SELECT id FROM parts ORDER BY v <=> [1.0, 0.25] USE VECTOR AUTO LIMIT 3",
        "SELECT id FROM parts WHERE id = '{hid}' ORDER BY v <=> [1.0, 0.0] USE VECTOR AUTO LIMIT 3",
        // In a graph: at the start, one hop and more, either way, at the end, in the middle.
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE a.id = '{hid}' COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->{1,3}(b) WHERE a.id = '{hid}' COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)<-[:E]-(b) WHERE a.id = '{hid}' COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]-(b) WHERE a.id = '{hid}' COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE a.id = '{hid}' COLUMNS (b.n AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE a.id IN ('{own}', '{hid}') COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE a.id = '{file}' COLUMNS (b.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE b.id = '{hid}' COLUMNS (a.id AS x))",
        "SELECT x, d FROM GRAPH_TABLE(edges MATCH (a)-[:E]->{1,3}(b) WHERE a.id = '{own}' COLUMNS (b.id AS x, depth AS d))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(m)-[:E]->(b) WHERE a.id = '{own}' COLUMNS (m.id AS x))",
        "SELECT x FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) COLUMNS (b.id AS x))",
        // By a write.
        "UPDATE t SET slug = 'new' WHERE id = '{hid}'",
        "UPDATE t SET n = 9 WHERE n = 1",
        "UPDATE t SET n = 9 WHERE n > COALESCE((SELECT n FROM t WHERE id = '{hid}'), 0)",
        "DELETE FROM t WHERE slug = 's2' AND id = '{hid}'",
        "DELETE FROM edges",
    ]
    .map(String::from)
    .to_vec();
    for sql in &mut asked {
        for (name, id) in [("{own}", own), ("{hid}", hid), ("{file}", file)] {
            *sql = sql.replace(name, &id.to_string());
        }
    }
    asked
}

/// Everything `on` is told of this statement: its answer with every count of its work, alone
/// and in a transaction that wrote before it; its plan; and, for a read, each page of a cursor.
fn everything_told(on: &ScopedDatabase, sql: &str) -> [String; 4] {
    let answer = |answer: contextdb::Result<contextdb::QueryResult>| match answer {
        Ok(answer) => format!("{answer:?}"),
        Err(refusal) => format!("{refusal:?}: {refusal}"),
    };
    let alone = on.transaction().unwrap();
    let plain = answer(alone.execute(sql, &params! {}));
    alone.rollback();
    let staged = on.transaction().unwrap();
    let mine = format!("UPDATE t SET slug = 'mine' WHERE id = '{}'", node(1));
    assert_eq!(changed(&staged, &mine), 1);
    let after_a_write = answer(staged.execute(sql, &params! {}));
    staged.rollback();
    let plan = match on.explain(sql) {
        Ok(plan) => plan.to_string(),
        Err(refusal) => format!("{refusal:?}: {refusal}"),
    };
    let mut pages = Vec::new();
    if !["UPDATE", "DELETE"].iter().any(|word| sql.starts_with(word)) {
        let session = on.read_session(Default::default()).unwrap();
        match session.open_cursor(sql, &params! {}) {
            Err(refusal) => pages.push(format!("{refusal:?}: {refusal}")),
            Ok(mut cursor) => loop {
                let page = cursor.fetch(std::num::NonZeroUsize::new(1));
                let refused = page.is_err();
                pages.push(format!("{}, more {}", answer(page), cursor.has_more()));
                if refused || !cursor.has_more() {
                    break;
                }
            },
        }
    }
    [plain, after_a_write, plan, pages.join("\n")]
}

/// An `INSERT` of a key that a hidden row holds is not asked here: it is refused as taken, as
/// uniqueness is in Postgres. Nor is an edge the handle may see to a node it may not: the edge
/// itself names the node.
#[test]
fn a_store_with_hidden_rows_tells_a_reader_what_one_without_them_tells() {
    for gate in Gate::ALL {
        let (with, without) = (beside(gate, true), beside(gate, false));
        let (hidden_there, never_there) = (gate.handle(&with), gate.handle(&without));
        let mut told_apart = Vec::new();
        for sql in statements_that_meet_hidden_rows() {
            let whole = |db: &Database| match db.transaction().unwrap().execute(&sql, &params! {}) {
                Ok(answer) => format!("{:?} {}", answer.rows(), answer.rows_affected()),
                Err(refusal) => refusal.to_string(),
            };
            assert_ne!(
                whole(&with),
                whole(&without),
                "{gate:?}: {sql}\nmeets no hidden row, so it shows nothing here"
            );
            let (now, wanted) = (
                everything_told(&hidden_there, &sql),
                everything_told(&never_there, &sql),
            );
            assert!(
                wanted[0].starts_with("QueryResult"),
                "{gate:?}: {sql}\nis answered where no row is hidden: {}",
                wanted[0]
            );
            let asked = ["alone", "in a transaction", "its plan", "by a cursor"];
            for ((how, now), wanted) in asked.iter().zip(now).zip(wanted) {
                if now != wanted {
                    told_apart.push(format!(
                        "{sql}\n  {how}, with hidden rows: {now}\n  {how}, without: {wanted}"
                    ));
                }
            }
        }
        // The older versions of a hidden row, and of a row whose first version is hidden.
        for (id, limit, count) in [(2, 5, 0), (6, 1, 1), (6, 5, 1)] {
            let versions = |on: &ScopedDatabase| {
                on.row_versions("t", &[Value::Uuid(node(id))], limit)
                    .map(|told| (told.rows.rows().len(), format!("{:?} {}", told.rows, told.more)))
                    .map_err(|refusal| refusal.to_string())
            };
            let (now, wanted) = (versions(&hidden_there), versions(&never_there));
            assert_eq!(wanted.as_ref().map(|told| told.0), Ok(count), "row {id}");
            if now != wanted {
                told_apart.push(format!(
                    "row_versions of row {id}, at most {limit}\n  with hidden rows: {now:?}\n  \
                     without: {wanted:?}"
                ));
            }
        }
        assert!(
            told_apart.is_empty(),
            "{gate:?}: a reader learns of a row he may not see by what differs:\n{}",
            told_apart.join("\n")
        );
    }
}

// ---- what stays refused ----

#[test]
fn a_row_written_outside_the_writers_reach_is_refused_and_not_passed_by_in_silence() {
    const NEW: &str = "INSERT INTO ledger VALUES (9, 'new-nine', 9, 9, $shut, 'x')";
    for gate in Gate::ALL {
        let db = gate.store("visibility-written-outside");
        let handle = gate.handle(&db);
        let all = || support::rows(&db, "SELECT * FROM ledger ORDER BY id");
        let before = all();
        for sql in [
            NEW.to_owned(),
            format!("{NEW} ON CONFLICT DO NOTHING"),
            format!("{NEW} ON CONFLICT (id) DO UPDATE SET payload = 'y'"),
            // His own row, met by its key and then moved out of his reach.
            "INSERT INTO ledger (id, reach) VALUES (1, $open) \
             ON CONFLICT (id) DO UPDATE SET reach = $shut"
                .to_owned(),
            "UPDATE ledger SET reach = $shut WHERE id = 1".to_owned(),
            "UPDATE ledger SET reach = $shut".to_owned(),
        ] {
            let mut values = params! { "shut" => gate.reach(false), "open" => gate.reach(true) };
            values.retain(|name, _| sql.contains(&format!("${name}")));
            refused_with(&handle, &sql, &values, gate.rule(), "ledger");
            let tx = handle.transaction().unwrap();
            refused_with(&tx, &sql, &values, gate.rule(), "ledger");
            tx.commit().unwrap();
            assert_eq!(all(), before, "{gate:?}: {sql}: nothing is written");
        }
    }
}

#[test]
fn a_table_that_wants_a_principal_refuses_a_handle_without_one_wherever_a_statement_names_it() {
    let db = support::open(&support::folder("visibility-wants-a-principal"));
    db.run_all(&[
        GRANTS,
        "CREATE TABLE plain (id INTEGER PRIMARY KEY, payload TEXT, v VECTOR(2))",
        "INSERT INTO plain VALUES (1, 'p', [1.0, 0.0])",
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, payload TEXT, v VECTOR(2), \
         acl_id UUID ACL REFERENCES acl_grants(acl_id))",
        "CREATE TABLE links (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
         target_id UUID NOT NULL, edge_type TEXT NOT NULL, \
         acl_id UUID ACL REFERENCES acl_grants(acl_id))",
    ]);
    let handles = [
        in_contexts(&db, &[1]),
        with_labels(&db, &["public"]),
        named(&db, Principal::HOST),
    ];
    let walk = format!(
        "SELECT x FROM GRAPH_TABLE(links MATCH (a)-[:E]->(b) WHERE a.id = '{}' \
         COLUMNS (b.id AS x))",
        node(1)
    );
    let reads = [
        ("SELECT payload FROM guarded WHERE id = 1", "guarded"),
        (
            "SELECT id FROM plain WHERE id = (SELECT id FROM guarded WHERE id = 1)",
            "guarded",
        ),
        (
            "SELECT id FROM plain WHERE id IN (SELECT id FROM guarded)",
            "guarded",
        ),
        ("SELECT (SELECT payload FROM guarded WHERE id = 1)", "guarded"),
        (
            "SELECT p.id FROM plain p JOIN guarded g ON g.id = p.id",
            "guarded",
        ),
        (
            "SELECT p.id FROM plain p LEFT JOIN guarded g ON g.id = p.id",
            "guarded",
        ),
        ("WITH g AS (SELECT id FROM guarded) SELECT id FROM g", "guarded"),
        (
            "SELECT id FROM plain UNION ALL SELECT id FROM guarded",
            "guarded",
        ),
        (
            "SELECT id FROM guarded ORDER BY v <=> [1.0, 0.0] LIMIT 1",
            "guarded",
        ),
        (
            "SELECT id FROM plain ORDER BY v <=> (SELECT v FROM guarded WHERE id = 1) LIMIT 1",
            "guarded",
        ),
        (&walk, "links"),
    ];
    let writes = [
        "UPDATE plain SET payload = (SELECT payload FROM guarded WHERE id = 1)",
        "INSERT INTO plain (id, payload) VALUES (2, (SELECT payload FROM guarded WHERE id = 1))",
        "DELETE FROM guarded WHERE id = 1",
    ];
    // The refusal is of the table: with no row in it, and with one.
    for rows in [0, 1] {
        if rows == 1 {
            let row = params! { "acl" => acl(1), "a" => node(1), "b" => node(2) };
            for (sql, names) in [
                (
                    "INSERT INTO guarded VALUES (1, 'g', [1.0, 0.0], $acl)",
                    &["acl"][..],
                ),
                (
                    "INSERT INTO links VALUES (1, $a, $b, 'E', $acl)",
                    &["acl", "a", "b"],
                ),
            ] {
                let mut row = row.clone();
                row.retain(|name, _| names.contains(&name.as_str()));
                db.execute(sql, &row).unwrap();
            }
        }
        for handle in &handles {
            let session = handle.read_session(Default::default()).unwrap();
            for (sql, table) in reads {
                refused(handle, sql, Rule::NoPrincipal, table);
                refused(&session, sql, Rule::NoPrincipal, table);
                let tx = handle.transaction().unwrap();
                refused(&tx, sql, Rule::NoPrincipal, table);
            }
            for sql in writes {
                refused(handle, sql, Rule::NoPrincipal, "guarded");
            }
            let key = [Value::Int64(1)];
            assert!(
                matches!(
                    handle.row_versions("guarded", &key, 1),
                    Err(Error::PrincipalRequired { table }) if table == "guarded"
                ),
                "{rows} rows: its older versions are the table's too"
            );
        }
    }
    let plain = support::rows(&db, "SELECT id, payload FROM plain");
    assert_eq!(plain, [[Value::Int64(1), support::text("p")]]);
}
