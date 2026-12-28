//! `Database::explain`: the path a statement would take, said in the documented words, without
//! running it.

mod support;

use std::path::{Path, PathBuf};

use contextdb::{Database, Uuid, params};
use support::Run;

/// A store with the usual table `t` and its index on `tag`, forty rows.
fn store(name: &str) -> (PathBuf, Database) {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=40);
    (folder, db)
}

/// What `explain` says of a statement. It must answer.
fn explained<A>(db: &Database<A>, sql: &str) -> String {
    db.explain(sql)
        .unwrap_or_else(|error| panic!("{sql}\nwas not explained: {error:?}"))
        .to_string()
}

/// Fails unless the explanation holds each of these, naming the statement and the whole text.
fn assert_says<A>(db: &Database<A>, sql: &str, words: &[&str]) {
    let text = explained(db, sql);
    for word in words {
        assert!(text.contains(word), "{sql}\ndoes not say `{word}`:\n{text}");
    }
}

/// Every file under a folder with its bytes, in name order.
fn bytes_of(folder: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for name in support::listing(folder) {
        let path = folder.join(name);
        if path.is_dir() {
            files.extend(bytes_of(&path));
        } else {
            let bytes = std::fs::read(&path).expect("read a file of the store");
            files.push((path, bytes));
        }
    }
    files
}

#[test]
fn a_search_is_explained_with_its_mode_and_partition_key() {
    let (_, db) = store("explain-search");
    support::declare_docs(&db, 3, "PARTITION_KEY (ctx) SEARCH_MODE EXACT");
    support::insert_docs(&db, 1..=8, 3, |n| format!("c{}", n % 2));
    assert_says(
        &db,
        "SELECT id FROM docs WHERE ctx = 'c1' ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 3",
        &["search: docs.v", "EXACT", "exact", "ctx"],
    );
    // A filter on a column no index leads with is said to take no path, and the statement that
    // would make it countable for each partition: an index with the partition's column first
    // An index on `tag` alone serves the filter but crosses the
    // partitions, so the find walks, prints no cost and the line still names that index (the
    // subquery case below asserts it).
    let by_tag = "SELECT id FROM docs WHERE tag = 3 ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 3";
    let recovery = "recovery: CREATE INDEX docs_ctx_tag_idx ON docs (ctx, tag)";
    assert_says(&db, by_tag, &["filter_path: none", recovery]);
    support::run(&db, "CREATE INDEX docs_tag_idx ON docs (tag)");
    assert_says(
        &db,
        "SELECT id FROM docs WHERE id <= 2 OR tag = 3 ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 3",
        &["OR arms reach the table by different paths"],
    );
    // A vector read from a subquery leaves the filter path the search's own; the inner one is told once.
    let q = "SELECT id FROM docs WHERE tag = 3 ORDER BY v <=> (SELECT v FROM docs WHERE id = 1) LIMIT 3";
    let text = explained(&db, q);
    let path = text.lines().find(|line| line.contains("filter_path:"));
    assert_eq!(
        path.map(str::trim),
        Some("filter_path: IndexScan { index: docs_tag_idx }"),
        "{text}"
    );
    assert_eq!(text.matches("__pk_id").count(), 1, "{text}");
    let walked = text.contains("filter_route: walk") && text.contains(recovery);
    assert!(walked && !text.contains("_cost:"), "{text}");
    // With the partition's column first the filter is countable for each partition: one row of
    // tag 3 lies in its partition, and comparing it directly costs that one row.
    support::run(&db, "CREATE INDEX docs_ctx_tag_idx ON docs (ctx, tag)");
    let costs = ["filter_route: direct", "direct_cost: 1", "walk_cost: "];
    assert_says(&db, by_tag, &costs);
    // Every row passing and one asked for, the walk costs less than reading every row.
    assert_says(
        &db,
        "SELECT id FROM docs WHERE tag >= 0 ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 1",
        &["filter_route: walk"],
    );
    // The rows asked for are the limit, the offset and a second sort key's lookahead: tags 5 to
    // 8 are two rows of each partition's four and LIMIT 2 OFFSET 2 asks for four, so the walk
    // would cost more.
    assert_says(
        &db,
        "SELECT id FROM docs WHERE tag >= 5 ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 2 OFFSET 2",
        &["filter_route: direct"],
    );
    // Refused as running is; an unbound $x is a ParameterNotBound error, open only as a search's vector or key.
    let mut told = Vec::new();
    for (head, kind) in [
        ("SELECT nope FROM docs @ LIMIT 3", "ColumnNotFound"),
        (
            "SELECT id FROM docs WHERE 1 = 'x' @ LIMIT 3",
            "NotComparable",
        ),
        (
            "SELECT id FROM docs @ USE RANK nothing LIMIT 3",
            "RankPolicy",
        ),
        (
            "SELECT id FROM docs WHERE tag = $x @ LIMIT 3",
            "ParameterNotBound",
        ),
        ("SELECT id, $x FROM docs @ LIMIT 3", "ParameterNotBound"),
        (
            "SELECT id FROM docs WHERE ctx LIKE $x @ LIMIT 3",
            "ParameterNotBound",
        ),
        ("SELECT id FROM docs WHERE id = $x", "ParameterNotBound"),
        ("DELETE FROM docs WHERE id = $x", "ParameterNotBound"),
    ] {
        let sql = head.replace('@', "ORDER BY v <=> $q");
        let error = format!("{:?}", db.explain(&sql).err());
        if !error.contains(kind) {
            told.push(format!("{sql}\ngave {error}"));
        }
    }
    let open = "SELECT id FROM docs WHERE ctx = $c ORDER BY v <=> $q LIMIT 3";
    explained(&db, open);
    // A bound value of the wrong type or width is refused as running refuses it.
    let sql = "SELECT id FROM docs WHERE tag = $x ORDER BY v <=> $q LIMIT 3";
    for bound in [
        params! { "x" => "text", "q" => support::vector(1, 3) },
        params! { "x" => 1, "q" => support::vector(1, 2) },
    ] {
        let ran = format!("{:?}", db.execute(sql, &bound).err());
        let said = format!("{:?}", db.execute(&format!("EXPLAIN {sql}"), &bound).err());
        if said != ran {
            told.push(format!("ran: {ran}\nexplained: {said}"));
        }
    }
    assert!(told.is_empty(), "{told:#?}");
}

#[test]
fn explaining_a_statement_changes_nothing_in_the_store() {
    let (folder, db) = store("explain-changes-nothing");
    let before = bytes_of(&folder);
    for sql in [
        "SELECT name FROM t WHERE id = 7",
        "DELETE FROM t WHERE id = 7",
        "UPDATE t SET name = 'gone' WHERE tag = 3",
        "INSERT INTO t (id, name, tag) VALUES (41, 'new', 1)",
    ] {
        explained(&db, sql);
        // No file is written, made or removed by the asking.
        assert!(
            bytes_of(&folder) == before,
            "{sql}\nchanged a file of the store"
        );
    }
    // Nothing the statements name was done.
    support::assert_rows_are(&db, 1..=40);
}

#[test]
fn explaining_a_write_also_says_the_path_of_the_select_inside_it() {
    let (_, db) = store("explain-write-select");
    support::run(
        &db,
        "CREATE TABLE owners (id INTEGER PRIMARY KEY, t_id INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX owners_t ON owners (t_id)");
    let inner = "(SELECT t_id FROM owners WHERE t_id = 3)";
    for write in [
        format!("DELETE FROM t WHERE id = 7 AND tag IN {inner}"),
        format!("UPDATE t SET name = 'x' WHERE id = 7 AND tag IN {inner}"),
    ] {
        // The write's own table by its key, and the inner table through its index.
        assert_says(&db, &write, &["index: __pk_id }", "index: owners_t }"]);
    }
    // Context Graph's receipt read: UUID equality, a residual flag, then the ordinal order.
    db.run_all(&[
        "CREATE TABLE event_search_generations (id UUID PRIMARY KEY)",
        "CREATE TABLE event_search_passages (id UUID PRIMARY KEY, generation_id UUID NOT NULL REFERENCES event_search_generations(id), passage_ordinal INTEGER NOT NULL, content_sha256 TEXT NOT NULL, is_current BOOLEAN NOT NULL)",
        "CREATE INDEX event_search_passages_generation_ordinal_idx ON event_search_passages (generation_id, passage_ordinal)",
        "INSERT INTO event_search_generations VALUES ('00000000-0000-0000-0000-000000000001'), ('00000000-0000-0000-0000-000000000002')",
        "INSERT INTO event_search_passages VALUES ('00000000-0000-0000-0000-000000000003', '00000000-0000-0000-0000-000000000001', 20, 'active-20', true), ('00000000-0000-0000-0000-000000000004', '00000000-0000-0000-0000-000000000001', 10, 'active-10', true), ('00000000-0000-0000-0000-000000000005', '00000000-0000-0000-0000-000000000001', 30, 'retired', false), ('00000000-0000-0000-0000-000000000006', '00000000-0000-0000-0000-000000000002', 5, 'other', true)",
    ]);
    let sql = "SELECT passage_ordinal, content_sha256 FROM event_search_passages WHERE generation_id = $generation_id AND is_current = $current ORDER BY generation_id ASC, passage_ordinal ASC";
    let bound = params! { "generation_id" => Uuid::from_u128(1), "current" => true };
    let rows = db.execute(sql, &bound).unwrap();
    assert_eq!(rows.rows().len(), 2);
    assert_eq!(rows.rows()[0], vec![10.into(), "active-10".into()]);
    assert_eq!(rows.rows()[1], vec![20.into(), "active-20".into()]);
    assert_eq!(rows.rows_examined(), 3);
    let plan = db.execute(&format!("EXPLAIN {sql}"), &bound).unwrap();
    assert_eq!(
        plan.rows()[0][0],
        "IndexScan { index: event_search_passages_generation_ordinal_idx }".into()
    );
    assert!(!format!("{:?}", plan.rows()).contains("Sort"));
    // A graph step is explained by the index its run reads: here the one its edge type leads.
    db.run_all(&[
        "CREATE TABLE links (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL)",
        "CREATE INDEX links_type ON links (edge_type, source_id)",
        "INSERT INTO links VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'A'), (2, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000003', 'A'), (3, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000004', 'B')",
    ]);
    let one = "WHERE a.id = '00000000-0000-0000-0000-000000000001' COLUMNS (b.id AS b_id)";
    let step = |arrow| format!("SELECT b_id FROM GRAPH_TABLE(links MATCH (a){arrow}(b) {one})");
    let out = step("-[:B]->");
    let examined = support::run(&db, &out).rows_examined();
    assert_eq!(examined, 1, "only the B edge");
    let typed = ["index: links_type }", "[edge_type, source_id]"];
    assert_says(&db, &out, &typed);
    // An undirected step reads the edges at each end in turn: two head lines, one for each
    // index, which no line of an index it rejected holds.
    let target = "index: __graph_edge_target_source_type }";
    assert_says(&db, &step("-[:B]-"), &["index: links_type }", target]);
    // A kept count this read cannot use still prints its line.
    let kept = "CREATE TABLE kept (id INTEGER PRIMARY KEY, ctx TEXT, UNIQUE (ctx, id)) MAINTAIN COUNT (ctx)";
    support::run(&db, kept);
    let count = "SELECT COUNT(*) FROM kept WHERE ctx = 'a'";
    assert_says(
        &db.scoped_with_contexts(Default::default()),
        count,
        &["maintained count"],
    );
}

#[test]
fn a_narrowed_reader_sees_only_the_refusal_its_permissions_decide() {
    let db = support::open(&support::folder("explain-narrowed-search"));
    let reader = support::in_contexts(&db, &[1]);
    for (table, key) in [("owned", "PARTITION_KEY (ctx)"), ("docs", "")] {
        support::run(
            &db,
            &format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, ctx UUID NOT NULL CONTEXT_ID, \
             v VECTOR(2) {key} INDEXING_THRESHOLD 1)"
            ),
        );
        let ctx = support::context(1);
        support::run(
            &db,
            &format!("INSERT INTO {table} VALUES (1, '{ctx}', [1,0]), (2, '{ctx}', [0,1])"),
        );
        let sql = format!(
            "SELECT id FROM {table} WHERE id = 1 ORDER BY v <=> [1,0] USE VECTOR INDEXED LIMIT 1"
        );
        let error = support::refusal(&reader, &sql);
        let text = explained(&reader, &sql);
        let first = format!("search: {table}.v\nrequested_mode: INDEXED\n");
        assert!(text.starts_with(&first), "{text}");
        let refusals: Vec<_> = text
            .lines()
            .map(str::trim)
            .filter(|s| s.starts_with("refusal:") || s.starts_with("help:"))
            .collect();
        if table == "docs" {
            assert!(
                matches!(error, contextdb::Error::VectorIndexedNarrowed { .. }),
                "{error:?}"
            );
            assert_eq!(
                refusals,
                [
                    format!("refusal: {}", error.message()),
                    "help: use EXACT or AUTO".to_string()
                ],
                "{text}"
            );
        } else {
            assert!(
                matches!(
                    error,
                    contextdb::Error::VectorIndexedRouteUnavailable { .. }
                ),
                "{error:?}"
            );
            assert!(refusals.is_empty(), "{text}");
        }
    }
}

#[test]
fn each_sort_of_groups_numbered_rows_or_a_union_has_one_line() {
    let (_, db) = store("explained-sorts");
    for (select, order, initial) in [
        ("SELECT tag, COUNT(*) FROM t GROUP BY tag", "COUNT(*)", 0),
        (
            "SELECT id, ROW_NUMBER() OVER (ORDER BY name) AS n FROM t",
            "tag",
            1,
        ),
        ("SELECT id FROM t UNION SELECT id FROM t", "id", 0),
        ("SELECT id FROM t UNION ALL SELECT id FROM t", "id", 0),
    ] {
        for (sql, count) in [
            (select.to_owned(), initial),
            (format!("{select} ORDER BY {order}"), initial + 1),
        ] {
            let text = explained(&db, &sql);
            assert_eq!(
                text.lines().filter(|s| s.trim() == "Sort").count(),
                count,
                "{sql}\n{text}"
            );
        }
    }
}

#[test]
fn a_search_reads_even_a_long_list_of_named_keys_directly() {
    let db = support::open(&support::folder("explain-named-keys"));
    support::declare_docs(&db, 2, "PARTITION_KEY (ctx)");
    support::insert_docs(&db, 1..=8, 2, |_| "a".into());
    let keys = (1..=1024)
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for mode in ["AUTO", "EXACT"] {
        for (from, prefix) in [("docs", ""), ("docs d", "d.")] {
            let sql = format!(
                "SELECT id FROM {from} WHERE {prefix}id IN ({keys}) \
                               ORDER BY {prefix}v <=> [1,0] USE VECTOR {mode} LIMIT 1"
            );
            let text = explained(&db, &sql);
            assert!(
                text.contains("filter_route: direct"),
                "{from} {mode}\n{text}"
            );
        }
    }
}

#[test]
fn the_suggested_index_serves_the_quoted_table() {
    fn advice(plan: &str) -> Option<&str> {
        plan.lines()
            .find_map(|line| line.strip_prefix("recovery: "))
    }

    let db = support::open(&support::folder("quoted-index-advice"));
    support::declare_docs(&db, 2, "");
    support::run(
        &db,
        r#"CREATE TABLE "Docs" (id INTEGER PRIMARY KEY, "Tag" INTEGER, v VECTOR(2))"#,
    );
    let query = r#"SELECT id FROM "Docs" WHERE "Tag" = 3 ORDER BY v <=> [1,0] LIMIT 1"#;
    let before = explained(&db, query);
    support::run(&db, advice(&before).expect("suggest an index"));
    assert!(advice(&explained(&db, query)).is_none());
}

#[test]
fn an_alias_keeps_the_filter_path_costs_and_recovery_advice() {
    let db = support::open(&support::folder("explain-aliased-filter"));
    support::declare_docs(&db, 2, "PARTITION_KEY (ctx)");
    support::insert_docs(&db, 1..=8, 2, |_| "a".into());
    let report = |from: &str, prefix: &str| {
        let sql = format!(
            "SELECT id FROM {from} WHERE {prefix}tag = 3 ORDER BY {prefix}v <=> [1,0] LIMIT 1"
        );
        let text = explained(&db, &sql);
        text.lines()
            .map(str::trim)
            .filter(|line| {
                ["filter_path:", "direct_cost:", "walk_cost:", "recovery:"]
                    .iter()
                    .any(|field| line.starts_with(field))
            })
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let recovery = "recovery: CREATE INDEX docs_ctx_tag_idx ON docs (ctx, tag)";
    let scan = "filter_path: IndexScan { index: docs_tag_idx }";
    for columns in ["", "tag", "ctx, tag"] {
        if !columns.is_empty() {
            let name = columns.replace(", ", "_");
            support::run(
                &db,
                &format!("CREATE INDEX docs_{name}_idx ON docs ({columns})"),
            );
        }
        let expected = match columns {
            "" => vec!["filter_path: none", recovery],
            "tag" => vec![scan, recovery],
            _ => vec!["direct_cost: 1", "walk_cost: 24", scan],
        };
        assert_eq!(report("docs", ""), expected);
        assert_eq!(report("docs d", "d."), expected);
    }
}

#[test]
fn an_unused_index_that_gives_the_order_has_the_same_reason_in_both_reports() {
    let (_, db) = store("explain-unused-order");
    let reports = |filter: &str, reason: &str| {
        support::run(&db, "RESET STATEMENT_STATISTICS");
        let sql = format!("SELECT id FROM t WHERE {filter} ORDER BY name");
        support::run(&db, &sql);
        let stats = support::run(&db, "SHOW STATEMENT_STATISTICS");
        let at = stats
            .columns()
            .iter()
            .position(|s| s == "unused_index")
            .unwrap();
        assert_eq!(stats.rows().len(), 1);
        assert_eq!(
            stats.rows()[0][at],
            contextdb::Value::from(reason),
            "{stats:?}"
        );
        assert_says(&db, &sql, &[reason]);
    };
    support::run(&db, "CREATE INDEX t_name ON t (name)");
    reports("tag = 1", "t_name: gives the order asked");
    reports("tag = 1 AND name >= 'a'", "t_name: gives the order asked");
    // The same reason when the first column is fixed and the next gives the order.
    support::run(&db, "DROP INDEX t_name ON t");
    support::run(&db, "CREATE INDEX t_tag_name ON t (tag, name)");
    reports(
        "tag = 1 AND id IN (1, 11)",
        "t_tag_name: gives the order asked",
    );
}

#[test]
fn a_grouped_count_explains_an_unused_kept_count_as_a_plain_count_does() {
    let (_, db) = store("explain-unused-count");
    support::run(&db, "CREATE INDEX t_tag_name ON t (tag, name)");
    support::run(&db, "ALTER TABLE t SET MAINTAIN COUNT (tag), (tag, name)");
    let reader = support::in_contexts(&db, &[1]);
    fn reason<A>(db: &Database<A>, filter: &str, why: &str) {
        let line = format!("maintained count: not used — {why}");
        for (head, tail) in [("", ""), ("name, ", " GROUP BY name")] {
            let sql = format!("SELECT {head}COUNT(*) FROM t WHERE {filter}{tail}");
            let text = explained(db, &sql);
            let counts: Vec<_> = text
                .lines()
                .map(str::trim)
                .filter(|s| s.starts_with("maintained count:"))
                .collect();
            assert_eq!(counts, [line.as_str()], "{sql}\n{text}");
        }
    }
    reason(
        &db,
        "tag > 1",
        "the filter does not give one value to each column",
    );
    reason(&reader, "tag = 1", "this reader is narrowed");
}

#[test]
fn a_vector_search_reports_the_sort_of_groups_in_its_filter() {
    let db = support::open(&support::folder("explain-sorted-filter"));
    db.run_all(&[
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, tag INTEGER, v VECTOR(2))",
        "INSERT INTO docs VALUES (1,3,[1,0]), (2,4,[0,1]), (3,4,[1,0])",
    ]);
    let sql = "SELECT id FROM docs WHERE tag IN \
               (SELECT tag FROM docs GROUP BY tag ORDER BY COUNT(*) DESC LIMIT 1) \
               ORDER BY v <=> [1,0] LIMIT 1";
    assert_eq!(support::ids(&db, sql), [3]);
    let text = explained(&db, sql);
    assert_eq!(
        text.lines().filter(|s| s.trim() == "Sort").count(),
        1,
        "{text}"
    );
}

/// Each search names its column and gives its mode, partition route and refusal.
fn search_lines(db: &Database, sql: &str) -> Vec<String> {
    explained(db, sql)
        .lines()
        .map(str::trim)
        .filter(|s| {
            [
                "search: ",
                "requested_mode: ",
                "route: ",
                "refusal: ",
                "help: ",
            ]
            .iter()
            .any(|prefix| s.starts_with(prefix))
        })
        .map(str::to_owned)
        .collect()
}

#[test]
fn every_inner_vector_search_has_its_own_mode_route_and_refusal() {
    let db = support::open(&support::folder("explain-inner-search"));
    support::declare_docs(&db, 2, "");
    support::insert_docs(&db, 1..=2, 2, |_| "a".into());
    let inner = "SELECT id FROM docs ORDER BY v <=> [1,0] USE VECTOR EXACT LIMIT 1";
    let exact = [
        "search: docs.v",
        "requested_mode: EXACT",
        "route: exact",
        "refusal: none",
    ];
    for sql in [
        format!("SELECT id FROM docs WHERE id IN ({inner})"),
        format!("SELECT ({inner}) AS id"),
        format!("WITH near AS ({inner}) SELECT id FROM near"),
        format!("SELECT id FROM ({inner}) d"),
    ] {
        assert_eq!(search_lines(&db, &sql), exact, "{sql}");
    }
    let other = "SELECT id FROM docs ORDER BY v <=> [0,1] USE VECTOR AUTO LIMIT 1";
    for sql in [
        format!("SELECT id FROM ({inner}) d UNION ALL SELECT id FROM ({other}) e"),
        "SELECT id FROM docs ORDER BY v <=> (SELECT v FROM docs ORDER BY v <=> [1,0] \
            USE VECTOR EXACT LIMIT 1) USE VECTOR AUTO LIMIT 1"
            .to_owned(),
    ] {
        let mut lines = search_lines(&db, &sql);
        let mut both = [
            exact,
            [
                "search: docs.v",
                "requested_mode: AUTO",
                "route: exact",
                "refusal: none",
            ],
        ]
        .concat();
        lines.sort();
        both.sort();
        assert_eq!(lines, both, "{sql}");
    }
}

#[test]
fn an_indexed_search_in_a_filter_reports_its_runtime_refusal() {
    let db = support::open(&support::folder("explain-refused-inner-search"));
    support::declare_docs(&db, 2, "INDEXING_THRESHOLD 1");
    support::insert_docs(&db, 1..=2, 2, |_| "a".into());
    let sql = "SELECT id FROM docs WHERE id IN \
               (SELECT id FROM docs ORDER BY v <=> [1,0] USE VECTOR INDEXED LIMIT 1)";
    let error = support::refusal(&db, sql);
    assert!(
        matches!(
            error,
            contextdb::Error::VectorIndexedRouteUnavailable { .. }
        ),
        "{error:?}"
    );
    assert_eq!(
        search_lines(&db, sql),
        [
            "search: docs.v",
            "requested_mode: INDEXED",
            // The partition has no index, so a search of it compares every vector.
            "route: exact",
            &format!("refusal: {}", error.message()),
            "help: try again when it is built, or use EXACT or AUTO"
        ]
    );
}

/// A table of three rows with the word, of which row 2 is in the state that searches leave out.
fn one_of_three_replaced(name: &str) -> Database {
    let db = support::open(&support::folder(name));
    db.run_all(&[
        "CREATE TABLE d (id INTEGER PRIMARY KEY, topic TEXT, status TEXT NOT NULL, v VECTOR(2)) \
         STATE MACHINE (status: active -> [replaced]) \
         PROPAGATE ON STATE replaced EXCLUDE VECTOR",
        "CREATE INDEX d_topic ON d (topic)",
        "ALTER TABLE d SET MAINTAIN COUNT (topic)",
        "INSERT INTO d VALUES (1, 'login', 'active', [1, 0]), (2, 'login', 'replaced', [1, 0]), \
         (3, 'login', 'active', [1, 0])",
    ]);
    db
}

#[test]
fn explain_refuses_what_the_run_refuses_for_what_is_asked_around_a_select() {
    let db = one_of_three_replaced("explain-refused-from-outside");
    let mut wrong = Vec::new();
    for (sql, refusal) in [
        (
            "WITH q AS (SELECT id, topic FROM d) SELECT id FROM q \
             WHERE topic @@ 'login' AND id NOT IN (SELECT id FROM q WHERE id > 99)",
            "StatesExcludedFromSearch",
        ),
        (
            "SELECT id FROM (SELECT id, status FROM d ORDER BY v <=> [1, 0] \
             USE VECTOR INDEXED LIMIT 5) near WHERE status = 'replaced'",
            "NotAVectorSearch",
        ),
    ] {
        assert_eq!(support::refusal(&db, sql).name(), refusal, "{sql}");
        match db.explain(sql) {
            Err(error) if error.name() == refusal => {}
            told => wrong.push(format!("{sql}\nis refused as {refusal}: {told:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[test]
fn explain_names_a_kept_count_for_a_search_around_a_with_only_when_the_run_uses_it() {
    let db = one_of_three_replaced("explain-count-from-outside");
    let used = "maintained count: used (topic)";
    let sql = "WITH q AS (SELECT topic, COUNT(*) AS c FROM d GROUP BY topic) SELECT c FROM q";
    assert_eq!(support::ids(&db, sql), [3]);
    assert_says(&db, sql, &[used]);
    let searched = format!("{sql} WHERE topic @@ 'login'");
    assert_eq!(
        support::ids(&db, &searched),
        [2],
        "the kept count knows of no state, so the rows are counted"
    );
    let text = explained(&db, &searched);
    assert!(!text.contains(used), "{searched}\ncounts the rows:\n{text}");
}

#[test]
fn each_search_names_its_table_and_column_before_its_mode() {
    let db = support::open(&support::folder("explain-search-names"));
    db.run_all(&[
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, v VECTOR(2))",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, embedding VECTOR(2) INDEXING_THRESHOLD 1)",
        "INSERT INTO docs VALUES (1,[1,0])",
        "INSERT INTO notes VALUES (1,[1,0]), (2,[0,1])",
    ]);
    let sql = "SELECT d.id FROM docs d WHERE d.id IN \
               (SELECT n.id FROM notes n ORDER BY n.embedding <=> [1,0] USE VECTOR INDEXED LIMIT 1) \
               ORDER BY d.v <=> [0,1] USE VECTOR EXACT LIMIT 1";
    let text = explained(&db, sql);
    let lines: Vec<_> = text.lines().collect();
    let mut blocks: Vec<_> = lines
        .chunk_by(|_, next| !next.starts_with("search: "))
        .collect();
    assert_eq!(blocks.len(), 2, "{text}");
    blocks.sort();
    assert!(
        blocks[0].starts_with(&["search: docs.v", "requested_mode: EXACT"]),
        "{text}"
    );
    assert_eq!(blocks[0].last(), Some(&"refusal: none"), "{text}");
    assert!(
        blocks[1].starts_with(&["search: notes.embedding", "requested_mode: INDEXED"]),
        "{text}"
    );
    // Two vectors and no cycle: the index of `notes.embedding` is not built yet.
    let [message, advice] = support::indexed_refused("notes.embedding", support::NOT_BUILT);
    let refusal = format!("refusal: {message}");
    let help = format!("help: {advice}");
    assert!(blocks[1].ends_with(&[&refusal, &help]), "{text}");
}

/// EXPLAIN names the statement that would let the table keep a count, so a user can run it as it
/// stands: it is accepted, serves the count he asked for, and goes on serving the earlier ones.
#[test]
fn the_kept_count_that_explain_advises_is_declared_by_its_own_words() {
    let mut wrong = Vec::new();
    // The columns of two indexes; the table keeps the first list, and a user counts by the second.
    for (first, second) in [
        ("a DESC", "b"),
        ("a DESC, c", "b, c"),
        ("a, c DESC", "b"),
        ("a", "b DESC"),
        ("a DESC, c", "b DESC, c"),
    ] {
        let plain = |list: &str| list.replace(" DESC", "");
        let grouped = |list: &str| {
            let columns = plain(list);
            format!(r#"SELECT {columns}, COUNT(*) FROM "Days" GROUP BY {columns}"#)
        };
        let filtered = |list: &str| {
            let filter = plain(list).replace(", ", " = 1 AND ");
            format!(r#"SELECT COUNT(*) FROM "Days" WHERE {filter} = 1"#)
        };
        for asked in [grouped(second), filtered(second)] {
            let db = support::open(&support::folder("explain-kept-count-advice"));
            for sql in [
                r#"CREATE TABLE "Days" (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER)"#,
                &format!(r#"CREATE INDEX first ON "Days" ({first})"#),
                &format!(r#"CREATE INDEX second ON "Days" ({second})"#),
                &format!(r#"ALTER TABLE "Days" SET MAINTAIN COUNT ({first})"#),
            ] {
                support::run(&db, sql);
            }
            let case = format!("keeps ({first}), index ({second}): {asked}");
            let before = explained(&db, &asked);
            let advice = before.lines().find_map(|line| {
                let line = line.strip_prefix("maintained count: not declared — ")?;
                line.strip_suffix(" makes this O(1)")
            });
            let Some(advice) = advice else {
                // Over a descending index it may name none: a grouped count is not read from one.
                if second.contains("DESC") {
                    continue;
                }
                wrong.push(format!("{case}\nno statement is named:\n{before}"));
                continue;
            };
            if let Err(error) = db.execute(advice, &params! {}) {
                wrong.push(format!("{case}\n{advice}\nis refused: {error}"));
                continue;
            }
            for sql in [asked, filtered(first)] {
                let after = explained(&db, &sql);
                if !after.contains("maintained count: used (") {
                    wrong.push(format!("{case}\nafter {advice}\n{sql}\n{after}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[test]
fn a_word_index_serves_no_order_and_no_comparison_of_its_column() {
    // The same rows in a store with and in one without word indexes: alone on its column, and
    // before an index by value.
    for by_value in [false, true] {
        let [without, with] = ["without", "with"].map(|word_indexes| {
            let name = format!("explain-word-index-{by_value}-{word_indexes}");
            let db = support::open(&support::folder(&name));
            let word_index = |sql| {
                if word_indexes == "with" {
                    support::run(&db, sql);
                }
            };
            support::run(
                &db,
                "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT) \
                 MAINTAIN COUNT ALL PREFIXES",
            );
            word_index("CREATE INDEX a_words ON notes USING words (body)");
            if by_value {
                support::run(&db, "CREATE INDEX by_body ON notes (body)");
            }
            support::run(
                &db,
                "INSERT INTO notes VALUES (1, 'z', 'pear'), (2, 'y', 'apple pie'), (3, 'x', NULL), \
                 (4, 'z', 'pear'), (5, 'w', 'Zoo'), (6, NULL, '')",
            );
            // Over rows that are there.
            word_index(
                "CREATE INDEX b_words ON notes USING words (title) WITH (language = 'english')",
            );
            db
        });
        for sql in [
            "SELECT id, body FROM notes ORDER BY body",
            "SELECT id FROM notes ORDER BY body DESC LIMIT 2",
            "SELECT id FROM notes WHERE body = 'pear'",
            "SELECT id FROM notes WHERE title = 'z' ORDER BY id",
            "SELECT id FROM notes WHERE body LIKE 'pe%' ORDER BY id",
            "SELECT id FROM notes WHERE body IS NULL",
            "SELECT body, COUNT(*) FROM notes GROUP BY body ORDER BY body",
            "SELECT COUNT(*) FROM notes WHERE body = 'pear'",
            "SELECT MIN(body), MAX(body) FROM notes",
            "SELECT a.id, b.id FROM notes a JOIN notes b ON a.body = b.body ORDER BY a.id, b.id",
        ] {
            let [wanted, found] = [&without, &with].map(|db| {
                let answer = support::run(db, sql);
                // `indexes_considered` is compared too: a word index is not one of them.
                (
                    answer.rows().to_vec(),
                    answer.rows_examined(),
                    explained(db, sql),
                )
            });
            assert_eq!(
                found, wanted,
                "{sql}\nis answered, read and explained as without the word index, which holds \
                 words and no order of texts (index by value: {by_value})"
            );
        }
    }
}

#[test]
fn explaining_a_word_search_reads_no_text() {
    const LENGTH: usize = 256 << 10;
    let folder = support::folder("explain-word-search");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let values = params! { "body" => support::letters(1, LENGTH) };
    db.execute("INSERT INTO notes VALUES (1, 'refund', $body)", &values)
        .unwrap();
    support::close(db);
    let (storage, bytes) = support::counting_bytes_read();
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.storage = Some(storage);
    let db = support::open_with(&folder, options).unwrap();
    for sql in [
        "SELECT id FROM notes WHERE body @@ 'refund'",
        "SELECT id, body <@> 'refund' AS fit FROM notes ORDER BY body <@> 'refund' LIMIT 5",
        "WITH told AS (SELECT id, body FROM notes) SELECT id FROM told WHERE body <@> 'refund' < 0",
    ] {
        bytes.store(0, std::sync::atomic::Ordering::SeqCst);
        assert!(!explained(&db, sql).is_empty(), "{sql}\nis explained");
        let read = bytes.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            read < LENGTH as u64,
            "{sql}\nis explained without the one text of {LENGTH} bytes, and read {read}"
        );
    }
    let refused = db.explain("SELECT body <@> title FROM notes").map(drop);
    assert_eq!(
        refused.map_err(|error| error.name()),
        Err("FitWordsNotFixed"),
        "what the statement is refused as, its EXPLAIN says"
    );
}

/// Under its path a statement with `@@` says whether a word index may stand in for that path.
#[test]
fn a_word_search_says_under_its_path_whether_a_word_index_may_serve_it() {
    let db = support::open(&support::folder("explain-by-words"));
    let columns = "id INTEGER PRIMARY KEY, topic TEXT, body TEXT, v VECTOR(2)";
    db.run_all(&[
        &format!("CREATE TABLE plain ({columns})"),
        &format!("CREATE TABLE notes ({columns}, at UUID CONTEXT_ID)"),
        &format!("CREATE TABLE labelled ({columns}, at TEXT SCOPE_LABEL_READ ('a') WRITE ('a'))"),
        "CREATE INDEX notes_topic ON notes (topic)",
        "CREATE INDEX notes_words ON notes USING words (body)",
        "CREATE INDEX labelled_words ON labelled USING words (body)",
    ]);
    let indexed = "by_words: index notes_words, in place of this path when that costs less";
    let none = "by_words: none (no word index on plain.body)";
    let narrowed = "by_words: none (this reader is narrowed)";
    let in_context = &support::in_contexts(&db, &[1]);
    let labelled = &support::with_labels(&db, &["a"]);
    let beside = "notes WHERE topic = 'b' AND body @@ 'a'";
    let nearest = "notes WHERE body @@ 'a' ORDER BY v <=> [1.0, 0.0] LIMIT 5";
    for (reader, asked, path, line) in [
        (&db as &dyn Run, "notes WHERE body @@ 'a'", "Scan", indexed),
        (in_context, "notes WHERE body @@ 'a'", "Scan", indexed),
        (&db, beside, "IndexScan", indexed),
        (&db, nearest, "filter_path: ", indexed),
        (&db, "plain WHERE body @@ 'a'", "Scan", none),
        (labelled, "labelled WHERE body @@ 'a'", "Scan", narrowed),
    ] {
        let rows = support::rows(&reader, &format!("EXPLAIN SELECT id FROM {asked}"));
        let line_of = |row: &Vec<contextdb::Value>| match &row[0] {
            contextdb::Value::Text(text) => format!("{text}\n"),
            other => panic!("{asked} is told in text, not {other:?}"),
        };
        let text: String = rows.iter().map(line_of).collect();
        let mut lines = text.lines().map(str::trim_start);
        assert!(lines.any(|said| said.starts_with(path)), "{path}:\n{text}");
        let said: Vec<_> = lines.filter(|said| said.contains("by_words")).collect();
        assert_eq!(said, [line], "{asked}\nsays it once under {path}:\n{text}");
    }
}

#[test]
fn an_order_of_clues_says_how_many_they_are_and_why_every_row_is_read() {
    const REASONS: &str = "\
has a UNION|SELECT id, $both AS lacks FROM notes UNION ALL SELECT id, $both FROM notes ORDER BY lacks LIMIT 5
has GROUP BY|SELECT body, COUNT(*) FROM notes GROUP BY body ORDER BY $fit LIMIT 5
has ROW_NUMBER()|SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS place FROM notes ORDER BY $fit LIMIT 5
has DISTINCT|SELECT DISTINCT id, $fit AS fit FROM notes ORDER BY fit LIMIT 5
has no LIMIT|SELECT id FROM notes ORDER BY $both
names no table of the store in FROM|WITH told AS (SELECT v FROM notes) SELECT v FROM told ORDER BY best_match($near) LIMIT 5
does not begin its ORDER BY with best_match or <@>|SELECT id, $both AS lacks FROM notes ORDER BY id LIMIT 5
a sort key or a condition can fail|SELECT id FROM notes ORDER BY $both, id + 0 LIMIT 5
a sort key or a condition can fail|SELECT id FROM notes WHERE id + 1 > 1 ORDER BY $both LIMIT 5";
    let db = support::open(&support::folder("explain-best-match"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2))",
        "CREATE INDEX notes_words ON notes USING words (body)",
        "CREATE TABLE sounds (id INTEGER PRIMARY KEY, sound VECTOR(2))",
        "CREATE TABLE filed (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, state TEXT NOT NULL, \
         v VECTOR(2) INDEXING_THRESHOLD 1) STATE MACHINE (state: active -> [replaced]) \
         PROPAGATE ON STATE replaced EXCLUDE VECTOR",
    ]);
    let says = |sql: &str, words: &[&str]| {
        let sql = sql.replace("$both", "best_match($fit, $near)");
        let sql = sql.replace("$fit", "body <@> 'refund'");
        assert_says(&db, &sql.replace("$near", "v <=> [1.0, 0.0]"), words);
    };
    let clues = "best_match: 2 clues
rows: only those that can still come onto the page
search: notes.v\n";
    let page = "SELECT id FROM notes ORDER BY $both";
    for rest in ["", ", $near", " USE VECTOR EXACT"] {
        let sql = format!("{page}{rest} LIMIT 5");
        says(&sql, &[clues, "\nmay_miss: nothing"]);
    }
    // Only a search that goes by a vector index can miss a row. A narrowed reader is not told
    // whether it does, and may miss one whenever it does not ask for EXACT.
    let nothing = "\nmay_miss: nothing";
    let missed = "\nmay_miss: a row that the vector index of filed.v passed over; \
                  USE VECTOR EXACT compares every vector";
    let near = "ORDER BY best_match(v <=> [1.0, 0.0])";
    let page = format!("SELECT id FROM filed {near} LIMIT 5");
    let exact = format!("SELECT id FROM filed {near} USE VECTOR EXACT LIMIT 5");
    // The vectors of rows in this state are in no index.
    let replaced = format!("SELECT id FROM filed WHERE state = 'replaced' {near} LIMIT 5");
    let narrowed = support::in_contexts(&db, &[1]);
    for (route, told) in [("exact", nothing), ("indexed", missed)] {
        if route == "indexed" {
            let ctx = support::context(1);
            let row = |n| format!("({n}, '{ctx}', 'active', [1.0, {n}.0])");
            let rows = Vec::from_iter((0..1000).map(row)).join(", ");
            support::run(&db, &format!("INSERT INTO filed VALUES {rows}"));
            support::index_all(&db);
            assert_says(&db, &page, &["\n  route: indexed"]);
        }
        assert_says(&db, &page, &[told]);
        assert_says(&narrowed, &page, &[missed]);
        for sql in [&exact, &replaced] {
            assert_says(&db, sql, &[nothing]);
            assert_says(&narrowed, sql, &[nothing]);
        }
    }
    let joined = "SELECT n.id FROM notes n LEFT JOIN sounds s ON n.id = s.id \
                  ORDER BY best_match(n.v <=> [1.0, 0.0], s.sound <=> [1.0, 0.0]) LIMIT 5";
    let every = "best_match: 2 clues
rows: every row that passes WHERE (has a JOIN)
may_miss: nothing";
    says(joined, &[every]);
    for (because, sql) in REASONS.lines().filter_map(|line| line.split_once('|')) {
        says(
            sql,
            &[&format!("rows: every row that passes WHERE ({because})")],
        );
    }
}

#[test]
fn an_order_by_how_well_a_text_fits_says_nothing_of_a_best_match_that_is_not_written() {
    let db = support::open(&support::folder("explain-no-best-match"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let sql = "SELECT id FROM notes ORDER BY body <@> 'refund' LIMIT 5";
    let told = db.explain(sql).unwrap();
    assert!(!told.contains("best_match"), "{sql} writes none:\n{told}");
}
