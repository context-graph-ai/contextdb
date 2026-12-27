#[test]
fn a_similarity_search_runs_through_the_program() {
    let (dir, store) = folder_with_store("a-similarity-search-runs");
    // From [1, 0, 0] row 1 is at distance 0, row 5 between 0 and 1, row 2 at 1 and row 3 at 2.
    // Row 4 has no vector.
    let declare = "\
CREATE TABLE t (
  id INTEGER PRIMARY KEY,
  kind TEXT NOT NULL,
  v VECTOR(3) PARTITION_KEY (kind) SEARCH_MODE EXACT
);
INSERT INTO t (id, kind, v)
VALUES (1, 'a', [1.0, 0.0, 0.0]), (2, 'a', [0.0, 1.0, 0.0]), (3, 'b', [-1.0, 0.0, 0.0]),
       (4, 'b', NULL), (5, 'b', [0.1, 0.2, 0.3]);
";
    let search =
        "SELECT id, v <=> [1.0, 0.0, 0.0] AS distance FROM t ORDER BY distance LIMIT 10;\n";
    let rows = "SELECT id, v FROM t ORDER BY id;\n";

    // Declared, written and searched in one piped write session.
    let run = run_write(&dir, &store, format!("{declare}{search}{rows}")).ok();
    assert_eq!(run.errors(), Vec::<&str>::new());
    let printed = tables(&run.stdout);
    assert_eq!(printed.len(), 2, "{}", run.stdout);

    // The rows that have a vector, nearest first, each with its distance under the name the
    // statement gave it.
    let found = nearest(&printed[0]);
    let ids: Vec<i64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, [1, 5, 2, 3], "{}", run.stdout);
    assert_eq!(
        (found[0].1, found[2].1, found[3].1),
        (0.0, 1.0, 2.0),
        "{}",
        run.stdout
    );
    assert!(0.0 < found[1].1 && found[1].1 < 1.0, "{}", run.stdout);

    // A vector prints as its numbers in brackets, and no vector as NULL.
    assert_eq!(printed[1][0], ["id", "v"], "{}", run.stdout);
    assert_eq!(printed[1][1], ["1", "[1.0, 0.0, 0.0]"], "{}", run.stdout);
    assert_eq!(printed[1][4], ["4", "NULL"], "{}", run.stdout);
    assert_eq!(printed[1][5], ["5", "[0.1, 0.2, 0.3]"], "{}", run.stdout);

    // For a program the distance is a number, a vector an array of numbers and no vector null.
    let run = run_json(&dir, &store, format!("{search}{rows}")).ok();
    let results = documents(&run.stdout);
    assert_eq!(results.len(), 2, "{}", run.stdout);
    assert_eq!(results[0]["result"]["columns"], json!(["id", "distance"]));
    let found = results[0]["result"]["rows"].as_array().unwrap();
    let ids: Vec<i64> = found
        .iter()
        .map(|row| row["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 5, 2, 3], "{}", run.stdout);
    for row in found {
        assert!(row["distance"].is_number(), "{row}");
    }
    let distance = |row: usize| found[row]["distance"].as_f64().unwrap();
    assert_eq!(
        (distance(0), distance(2), distance(3)),
        (0.0, 1.0, 2.0),
        "{}",
        run.stdout
    );
    assert!(0.0 < distance(1) && distance(1) < 1.0, "{}", run.stdout);
    assert_eq!(results[1]["result"]["columns"], json!(["id", "v"]));
    let stored = results[1]["result"]["rows"].as_array().unwrap();
    assert_eq!(stored.len(), 5, "{}", run.stdout);
    assert_eq!(numbers(&stored[0]["v"]), [1.0, 0.0, 0.0]);
    assert!(stored[3]["v"].is_null(), "{}", stored[3]);
    assert_eq!(numbers(&stored[4]["v"]), [0.1, 0.2, 0.3]);

    // `.schema` prints the VECTOR column with its clauses in the order they are declared in,
    // and with the limit of 256 partitions that a key declared without one has.
    let schema = run_read(&dir, &store, ".schema t\n").ok();
    let words = schema
        .stdout
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        words.contains("v VECTOR(3) PARTITION_KEY (kind) MAX_PARTITIONS 256 SEARCH_MODE EXACT"),
        "{}",
        schema.stdout
    );

    // What it printed declares the same table again in another store.
    let copy = dir.join("copy");
    run_write(&dir, &copy, &schema.stdout).ok();
    assert_eq!(run_read(&dir, &copy, ".schema t\n").stdout, schema.stdout);
}

#[test]
fn an_indexed_search_runs_through_the_program() {
    let (dir, store) = folder_with_store("an-indexed-search-runs");
    run_write(
        &dir,
        &store,
        "CREATE TABLE passages (id INTEGER PRIMARY KEY, embedding VECTOR(3));\n\
         INSERT INTO passages (id, embedding) VALUES (1, [0.0, 1.0, 0.0]), (2, [1.0, 0.0, 0.0]);\n",
    )
    .ok();

    // The same search asked for INDEXED and then for EXACT: no maintenance cycle has grouped
    // these rows, so INDEXED searches every one of them and both give the same table.
    let search = |mode: &str| {
        format!(
            "SELECT id FROM passages ORDER BY embedding <=> [1.0, 0.0, 0.0] USE VECTOR {mode} \
             LIMIT 2;\n"
        )
    };
    let input = format!("{}{}", search("INDEXED"), search("EXACT"));
    let table = "+----+\n| id |\n+----+\n| 2  |\n| 1  |\n+----+\n(2 rows)\n";
    let document = json!({"result": {"columns": ["id"], "rows": [{"id": 2}, {"id": 1}]}});

    // Reading or writing, for a person and for a program.
    for mode in [&[][..], &["--write"][..]] {
        let mut args = vec![arg(&store)];
        args.extend_from_slice(mode);
        let run = shell(&dir, &args, &input);
        assert_eq!(run.code, Some(0), "{mode:?}: {}", run.stderr);
        assert_eq!(run.errors(), Vec::<&str>::new(), "{mode:?}");
        assert_eq!(run.stdout, format!("{table}{table}"), "{mode:?}");

        args.push("--json");
        let run = shell(&dir, &args, &input);
        assert_eq!(run.code, Some(0), "{mode:?}: {}", run.stderr);
        assert_eq!(
            documents(&run.stdout),
            [document.clone(), document.clone()],
            "{mode:?}"
        );
    }

    // Two vectors outside any IVF under INDEXING_THRESHOLD 1: the index is behind its writes,
    // and INDEXED is refused by name rather than answered as an exact scan. The program that
    // writes them does no work in the background, so that nothing brings the index up to date.
    let behind = dir.join("behind");
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.hold_background_work();
    let writer = Database::open_with_options(&behind, options).unwrap();
    for sql in [
        "CREATE TABLE behind (id INTEGER PRIMARY KEY, v VECTOR(3) INDEXING_THRESHOLD 1)",
        "INSERT INTO behind (id, v) VALUES (1, [1.0, 0.0, 0.0]), (2, [0.0, 1.0, 0.0])",
    ] {
        run_sql(&writer, sql);
    }
    writer.close().unwrap();
    let run = run_json(
        &dir,
        &behind,
        search("INDEXED")
            .replace("passages", "behind")
            .replace("embedding", "v"),
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let refusals = documents(&run.stderr);
    assert_eq!(refusals.len(), 1, "{}", run.stderr);
    assert_eq!(
        refusals[0]["error"]["detail"]["kind"], "vector_indexed_route_unavailable",
        "{}",
        run.stderr
    );
}

/// What the two tests below search and inspect: a column with a partition for each `kind`, two
/// vectors in each, and no maintenance cycle run.
const KINDS: &str = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, v VECTOR(3) PARTITION_KEY (kind));
INSERT INTO notes (id, kind, v)
VALUES (1, 'a', [1.0, 0.0, 0.0]), (2, 'a', [0.0, 1.0, 0.0]), (3, 'b', [-1.0, 0.0, 0.0]),
       (4, 'b', NULL), (5, 'b', [0.1, 0.2, 0.3]);
";

/// The fields of `SHOW VECTOR_INDEXES`, in the order they are printed.
const INDEX_FIELDS: &str = "\
table column dimension quantization vector_count bytes partition_key_columns \
max_partitions live_partitions search_mode declared_indexing_threshold \
effective_indexing_threshold declared_probes declared_compaction_mode \
declared_compaction_change_percent declared_compaction_tombstone_percent \
effective_compaction_mode effective_compaction_change_percent \
effective_compaction_tombstone_percent unindexed_vectors tombstones \
durable_vector_bytes durable_index_bytes indexed_available maintenance_state \
maintenance_vectors_total maintenance_vectors_done maintenance_vectors_remaining \
unavailable_partitions stalled_partitions broad_route recovery_action";

/// The fields of `SHOW VECTOR_PARTITIONS`, in the order they are printed.
const PARTITION_FIELDS: &str = "\
table column partition_key live_rows unindexed_vectors tombstones durable_vector_bytes \
durable_index_bytes indexed_available availability_reason maintenance_state \
maintenance_reason maintenance_vectors_total maintenance_vectors_done \
maintenance_vectors_remaining lists probes recovery_action";

#[test]
fn vector_inspection_prints_one_field_to_a_line() {
    let (dir, store) = folder_with_store("vector-inspection-prints");
    let more = "CREATE TABLE other (id INTEGER PRIMARY KEY, w VECTOR(2));\n";
    run_write(&dir, &store, format!("{KINDS}{more}")).ok();

    // Each statement with the fields it prints and, for each row, the values of three of them.
    let indexes = [["notes", "v", "3"], ["other", "w", "2"]];
    let partitions = [
        ["notes", "v", r#"{"kind":"a"}"#],
        ["notes", "v", r#"{"kind":"b"}"#],
        ["other", "w", "{}"],
    ];
    let cases = [
        ("SHOW VECTOR_INDEXES;\n", INDEX_FIELDS, &indexes[..]),
        (
            "SHOW VECTOR_PARTITIONS;\n",
            PARTITION_FIELDS,
            &partitions[..],
        ),
    ];
    for (statement, fields, rows) in cases {
        let fields: Vec<&str> = fields.split(' ').collect();
        // For a person: rows with an empty line between them, each `name: value` lines in the
        // statement's order, and no line too long for a terminal.
        let run = run_read(&dir, &store, statement).ok();
        assert!(
            run.stdout.lines().all(|line| line.chars().count() <= 120),
            "{}",
            run.stdout
        );
        let printed: Vec<Vec<(&str, &str)>> = run
            .stdout
            .split("\n\n")
            .map(|row| {
                row.lines()
                    .filter(|line| !line.starts_with('('))
                    .map(|line| {
                        line.split_once(": ")
                            .unwrap_or_else(|| panic!("not `name: value`: {line:?}"))
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|row| !row.is_empty())
            .collect();
        assert_eq!(printed.len(), rows.len(), "{}", run.stdout);
        for (row, first) in printed.iter().zip(rows) {
            let names: Vec<&str> = row.iter().map(|(name, _)| *name).collect();
            assert_eq!(names, fields, "{}", run.stdout);
            let values: Vec<&str> = row[..3].iter().map(|(_, value)| *value).collect();
            assert_eq!(values, first, "{}", run.stdout);
        }

        // For a program: the usual result document, its columns the same names.
        let run = run_json(&dir, &store, statement).ok();
        let results = documents(&run.stdout);
        assert_eq!(results.len(), 1, "{}", run.stdout);
        assert_eq!(results[0]["result"]["columns"], json!(fields));
        let found = results[0]["result"]["rows"].as_array().unwrap();
        assert_eq!(found.len(), rows.len(), "{}", run.stdout);
        assert_eq!(found[0]["table"], "notes", "{}", run.stdout);
    }
}

#[test]
fn explain_prints_how_each_partition_is_searched() {
    let (dir, store) = folder_with_store("explain-prints");
    run_write(&dir, &store, KINDS).ok();

    // Four vectors in two partitions, far below the 100,000 from which AUTO uses an IVF,
    // so the search asked for under AUTO is the exact one, and none grouped. A line ending in
    // `*` is checked by its name alone: with no IVF the partition has no count of groups
    // to print.
    let lines = [
        "search: notes.v",
        "requested_mode: AUTO",
        "resolved_mode: EXACT",
        "effective_indexing_threshold: 100000",
        "aggregate_allowed_vectors: 4",
        r#"partition_key_columns: ["kind"]"#,
        "partitions: 2",
        r#"partition: {"kind":"a"}"#,
        "  route: exact",
        "  lists: *",
        "  probes: *",
        "  live_rows: 2",
        "  vectors_since_build: 2",
        r#"partition: {"kind":"b"}"#,
        "  route: exact",
        "  lists: *",
        "  probes: *",
        "  live_rows: 2",
        "  vectors_since_build: 2",
        "refusal: none",
    ];
    let same = |printed: &[&str]| {
        printed.len() == lines.len()
            && lines.iter().zip(printed).all(|(expected, line)| {
                expected
                    .strip_suffix('*')
                    .map_or(expected == line, |name| line.starts_with(name))
            })
    };
    let search = ".explain SELECT id FROM notes ORDER BY v <=> '[1,0,0]' LIMIT 3\n";

    // The lines and nothing else: the search is not run, so no table of rows is printed.
    let run = run_read(&dir, &store, search).ok();
    assert!(
        same(&run.stdout.lines().collect::<Vec<_>>()),
        "{}",
        run.stdout
    );

    // A statement that reads no stored table is refused with its usage; the session goes on.
    let other = ".explain SELECT 1\n";
    let next = "SELECT id FROM notes WHERE id = 5;\n";
    let run = run_read(&dir, &store, format!("{other}{next}"));
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let refusals: Vec<&str> = run.stderr.lines().collect();
    assert_eq!(refusals.len(), 2, "{}", run.stderr);
    assert_eq!(
        refusals[1],
        "usage: EXPLAIN select | insert | update | delete"
    );
    assert!(
        refusals[0].starts_with("Error: ")
            && refusals[0].contains(
                "EXPLAIN of this statement is not supported in this version of the library"
            ),
        "{}",
        run.stderr
    );
    assert_eq!(tables(&run.stdout), [[["id"], ["5"]]], "{}", run.stdout);

    // For a program: one document that holds the same lines.
    let run = run_json(&dir, &store, search).ok();
    let results = documents(&run.stdout);
    assert_eq!(results.len(), 1, "{}", run.stdout);
    let printed: Vec<&str> = results[0]["explain"]["lines"]
        .as_array()
        .unwrap_or_else(|| panic!("no explain.lines: {}", results[0]))
        .iter()
        .map(|line| line.as_str().unwrap())
        .collect();
    assert!(same(&printed), "{}", run.stdout);
}

#[test]
fn explain_prints_the_path_of_a_statement_and_runs_nothing() {
    let (dir, store) = folder_with_store("explain-prints-the-path");
    let declare = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, tag TEXT);
CREATE INDEX notes_tag ON notes (tag);
INSERT INTO notes (id, tag) VALUES (1, 'a'), (2, 'b');
";
    run_write(&dir, &store, declare).ok();

    // The path of a read, in the words the library documents.
    let read = run_read(
        &dir,
        &store,
        ".explain SELECT id FROM notes WHERE tag = 'a'\n",
    )
    .ok();
    assert_eq!(read.errors(), Vec::<&str>::new());
    for words in ["IndexScan { index: notes_tag }", "predicates_pushed: [tag]"] {
        assert!(
            read.stdout.contains(words),
            "no `{words}` in:\n{}",
            read.stdout
        );
    }

    // The path of a write is printed and the write is not made, in a session that may write.
    let asked = run_write(
        &dir,
        &store,
        ".explain DELETE FROM notes WHERE id = 1\nSELECT COUNT(*) AS n FROM notes;\n",
    )
    .ok();
    assert_eq!(asked.errors(), Vec::<&str>::new());
    assert!(
        asked.stdout.contains("IndexScan { index: __pk_id }"),
        "{}",
        asked.stdout
    );
    let counted = tables(&asked.stdout);
    let count = counted.last().expect("the count is printed");
    assert_eq!(count.last().unwrap(), &["2"], "{}", asked.stdout);

    let help = run_read(&dir, &store, ".help\n");
    let trigger = run_read(&dir, &store, ".help create trigger\n").ok().stdout;
    assert!(
        trigger.contains("CREATE TRIGGER name AFTER INSERT | UPDATE | DELETE ON table"),
        "{trigger}"
    );
    assert!(
        trigger.contains("FOR EACH ROW EXECUTE FUNCTION function()"),
        "{trigger}"
    );
    assert!(
        trigger.contains("CREATE TRIGGER name ON table WHEN INSERT | UPDATE | DELETE"),
        "{trigger}"
    );
    assert!(!trigger.contains("[OR ...]"), "{trigger}");
    assert!(
        help.stdout.lines().any(|line| line.starts_with(".explain")),
        "{}",
        help.stdout
    );
}
