//! What a narrowed handle is told by a search: the nearest rows it may see, under every rule
//! that hides a row, and no hidden row, by its key, its distance or a ranked join.

use crate::support;
use contextdb::{Database, Error, ScopedDatabase, Value, params};
use support::{
    GRANTS, Run, acl, agent, context, context_set, grant, ids, in_contexts, named, with_labels,
};

#[test]
fn a_search_returns_the_nearest_rows_the_handle_may_see_and_no_hidden_row() {
    const DIMENSION: usize = 8;
    let db = support::open(&support::folder("visibility-search"));
    support::run(&db, GRANTS);
    grant(&db, 1, "agent", "report-reader", acl(1));
    grant(&db, 2, "human", "someone-else", acl(2));
    support::run(
        &db,
        &format!(
            "CREATE TABLE passages (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
             acl_id UUID ACL REFERENCES acl_grants(acl_id), v VECTOR({DIMENSION}))"
        ),
    );
    let query = support::vector(1_000, DIMENSION);
    let passage = |id: i64, context_number: u128, acl_number: u128, v: Vec<f32>| {
        db.execute(
            "INSERT INTO passages (id, context_id, acl_id, v) VALUES ($id, $context, $acl, $v)",
            &params! {
                "id" => id, "context" => context(context_number), "acl" => acl(acl_number),
                "v" => v,
            },
        )
        .unwrap_or_else(|error| panic!("passage {id} was refused: {error:?}"));
    };
    // Passage n of 1 to 40: Context 1 for odd n and 2 for even; access id 2 when n is a
    // multiple of 3 and 1 otherwise. Three more hold the very vector searched with, so that
    // each would be the first answer: 101 is hidden by its Context, 102 by its access id,
    // 103 by both.
    for n in 1..=40_i64 {
        let context_number = if n % 2 == 1 { 1 } else { 2 };
        let acl_number = if n % 3 == 0 { 2 } else { 1 };
        passage(n, context_number, acl_number, support::vector(n, DIMENSION));
    }
    passage(101, 2, 1, query.clone());
    passage(102, 1, 2, query.clone());
    passage(103, 2, 2, query.clone());

    let reader = named(&db, agent("report-reader"));
    let reader_in_one =
        db.scoped_with_constraints(Some(context_set(&[1])), None, Some(agent("report-reader")));
    let in_context_one = |row: &[Value]| row[1] == Value::Uuid(context(1));
    let granted = |row: &[Value]| row[2] == Value::Uuid(acl(1));

    // Twice: with every vector unindexed on its list, and with every vector in a block.
    for sealed in [false, true] {
        if sealed {
            assert_eq!(support::seal_all(&db), 43, "vectors sealed");
        }
        let stored = support::stored(&db, "SELECT id, context_id, acl_id, v FROM passages");
        for k in [1, 5, 43] {
            for filter in [None, Some("id > 10")] {
                let sql = support::nearest_sql("passages", "v", filter, k);
                let passes = |row: &[Value]| {
                    filter.is_none() || matches!(row[0], Value::Int64(id) if id > 10)
                };
                let what = |who: &str| format!("{who}, sealed: {sealed}");

                // The handle that declares nothing finds the planted rows first.
                let wanted = stored.nearest(passes, &query, k);
                support::assert_nearest(&db, &sql, &query, &wanted, &what("declaring nothing"));
                assert!(
                    matches!(wanted[0].key, Value::Int64(101)),
                    "the planted rows are not the nearest: {wanted:?}"
                );

                // A narrowed handle is answered with the nearest rows it may see, each at its
                // true distance; a hidden row takes no place among them.
                let wanted = stored.nearest(|row| passes(row) && granted(row), &query, k);
                support::assert_nearest(&reader, &sql, &query, &wanted, &what("the principal"));
                let wanted = stored.nearest(
                    |row| passes(row) && granted(row) && in_context_one(row),
                    &query,
                    k,
                );
                let what = what("the principal in Context 1");
                support::assert_nearest(&reader_in_one, &sql, &query, &wanted, &what);
            }
        }
    }

    let tags = "CREATE TABLE tags (id INTEGER PRIMARY KEY, c UUID NOT NULL CONTEXT_ID, label TEXT \
                SCOPE_LABEL_READ ('a', 'b') WRITE ('a', 'b'), v VECTOR(1) PARTITION_KEY (c))";
    support::run(&db, tags);
    let c = context(1);
    let row = format!("INSERT INTO tags VALUES (1, '{c}', 'b', [1.0])");
    support::run(&db, &row);
    let by_label = with_labels(&in_contexts(&db, &[1]), &["a"]);
    let sql = support::nearest_sql("tags", "v", None, 2);
    let found = support::search(&by_label, &sql, &[1.0]).expect("a search");
    assert_eq!(found.rows().len(), 0, "the nearest row is under label b");
    let said = by_label.explain(&sql).expect("explained");
    assert!(!said.contains(&c.to_string()), "no partition told");
    let keys = "CREATE TABLE keys (id INTEGER PRIMARY KEY, c UUID NOT NULL CONTEXT_ID, acl_id UUID \
                ACL REFERENCES acl_grants(acl_id), v VECTOR(1) PARTITION_KEY (c))";
    support::run(&db, keys);
    let row = format!("INSERT INTO keys VALUES (1, '{c}', '{}', [1.0])", acl(1));
    support::run(&db, &row);
    let said = reader_in_one
        .explain(&sql.replace("tags", "keys"))
        .expect("explained");
    assert!(
        !said.contains(&c.to_string()),
        "an access list may hide rows"
    );
    // With no principal that holds grants the search is refused like any read of the table.
    let sql = support::nearest_sql("passages", "v", None, 5);
    for asked in [support::nearest_sql("passages", "v", None, 0), sql.clone()] {
        match support::search(&in_contexts(&db, &[1]), &asked, &query) {
            Err(Error::PrincipalRequired { table }) => assert_eq!(table, "passages"),
            other => panic!("{asked}\nthrough a handle with no principal gave {other:?}"),
        }
    }
    // Explaining it is refused alike, and a principal that holds grants is told the filter path.
    for said in [&sql, "INSERT INTO passages (id) VALUES (1)"] {
        let r = in_contexts(&db, &[1]).explain(said);
        assert!(matches!(r, Err(Error::PrincipalRequired { .. })), "{r:?}");
    }
    let filtered = support::nearest_sql("passages", "v", Some("id > 10"), 5);
    let text = reader_in_one
        .explain(&filtered)
        .expect("a principal explains");
    assert!(text.contains("filter_path:"), "{text}", text = &*text);
}

#[test]
fn a_ranked_search_treats_a_hidden_row_joined_by_a_unique_column_as_unmatched() {
    let db = support::open(&support::folder("visibility-rank-unique"));
    db.run_all(&[
        "CREATE TABLE results (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
         task_id INTEGER UNIQUE, weight REAL)",
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY (JOIN results ON \
         task_id, FORMULA '{vector_score} * coalesce({weight}, 1.0)', SORT_KEY s))",
        "INSERT INTO tasks (id, v) VALUES (1, [1.0, 0.0]), (2, [1.0, 1.0])",
    ]);
    for (id, task, context_number, weight) in [(10_i64, 1_i64, 2, 0.1_f64), (11, 2, 1, 1.0)] {
        let values =
            params! {"id" => id, "task" => task, "c" => context(context_number), "w" => weight};
        let sql =
            "INSERT INTO results (id, context_id, task_id, weight) VALUES ($id, $c, $task, $w)";
        db.execute(sql, &values).expect("insert result");
    }
    let sql = "SELECT id FROM tasks ORDER BY v <=> [1.0, 0.0] USE RANK s LIMIT 2";
    assert_eq!(
        ids(&in_contexts(&db, &[1]), sql),
        vec![1, 2],
        "a result hidden from the reader is no answer and no refusal: its task ranks as unmatched"
    );
}

#[test]
fn partitioning_never_changes_the_contexts_a_caller_may_read() {
    let db = support::open(&support::folder("visibility-partitioned"));
    let keyed = " PARTITION_KEY (context_id)";
    let behind = " PARTITION_KEY (context_id) INDEXING_THRESHOLD 1";
    for (table, key) in [("flat", ""), ("keyed", keyed), ("behind", behind)] {
        let declared = "(id INTEGER PRIMARY KEY, context_id UUID NOT NULL CONTEXT_ID, \
                        s INTEGER UNIQUE, v VECTOR(3)";
        support::run(&db, &format!("CREATE TABLE {table} {declared}{key})"));
        for n in 1..=30_i64 {
            let c = context(1 + n as u128 % 3);
            let row = params! { "id" => n, "c" => c, "v" => support::vector(n, 3) };
            let sql = format!("INSERT INTO {table} VALUES ($id, $c, $id, $v)");
            db.execute(&sql, &row).unwrap();
        }
    }
    for (contexts, rows) in [(&[1_u128][..], 10), (&[1, 2][..], 20)] {
        let handle = in_contexts(&db, contexts);
        for tail in ["ORDER BY id", "ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 30"] {
            let [flat, keyed] = ["flat", "keyed"]
                .map(|table| ids(&handle, &format!("SELECT id FROM {table} {tail}")));
            assert!(flat == keyed && flat.len() == rows, "{contexts:?} {tail}");
        }
    }
    // A search whose filter names a hidden row whole finds nothing, its distance bound held or
    // not, where a handle that sees the row finds it. INDEXED keeps its own refusals, which
    // tell of the declaration and not of the row.
    let (handle, none) = (in_contexts(&db, &[1]), in_contexts(&db, &[]));
    let whole = db.scoped_with_constraints(None, None, None);
    let d = support::run(&db, "SELECT v <=> [1.0, 0.0, 0.0] FROM keyed WHERE id = 2");
    let values = params! { "c" => context(3), "d" => d.rows()[0][0].clone() };
    let every = "AUTO EXACT INDEXED";
    let within = |op| format!("id = 2 AND v <=> [1.0, 0.0, 0.0] {op} $d");
    let (at_most, under) = (within("<="), within("<"));
    let other = "id = 2 AND k.context_id = $c";
    for (reader, table, modes, filter, wanted) in [
        (&whole, "keyed", every, at_most.as_str(), "found"),
        (&whole, "keyed", every, &under, "empty"),
        (&handle, "keyed", every, "id = 2", "empty"),
        (&handle, "keyed", every, "s = 2", "empty"),
        (&handle, "keyed", every, &at_most, "empty"),
        (&handle, "keyed", every, &under, "empty"),
        (&handle, "keyed", every, other, "empty"),
        (&handle, "flat", "AUTO EXACT", other, "empty"),
        (&handle, "flat", "INDEXED", "id = 2", "narrowed"),
        (&handle, "behind", "INDEXED", "id = 2", "behind"),
        (&none, "keyed", every, "id = 2", "empty"),
        (&none, "flat", "AUTO EXACT", "id = 2", "empty"),
        (&none, "flat", "INDEXED", "id = 2", "narrowed"),
    ] {
        for mode in modes.split(' ') {
            let near = format!("ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR {mode} LIMIT 3");
            let sql = format!("SELECT id FROM {table} AS k WHERE {filter} {near}");
            let found = reader.execute(&sql, &values);
            let got = match &found {
                Ok(answer) if answer.rows().is_empty() => "empty",
                Ok(answer) if answer.rows() == [[Value::Int64(2)]] => "found",
                Err(Error::VectorIndexedNarrowed { .. }) => "narrowed",
                Err(Error::VectorIndexedRouteUnavailable { .. }) => "behind",
                _ => "other",
            };
            assert_eq!(got, wanted, "{sql}: {found:?}");
        }
    }
}

/// `<@>` counts a word by how rare it is among the texts of the table, so its numbers could tell
/// of a text that the reader may not see.
#[test]
fn how_well_a_text_fits_never_moves_with_a_row_the_reader_may_not_see() {
    let db = support::open(&support::folder("visibility-word-fit"));
    support::run(&db, GRANTS);
    grant(&db, 1, "agent", "reader", context(1));
    let by_context = in_contexts(&db, &[1]);
    // In both Contexts, so that only the missing grant hides a row of the second.
    let by_both =
        db.scoped_with_constraints(Some(context_set(&[1, 2])), None, Some(agent("reader")));
    let ids = [1, 2].map(|n| context(n).to_string());
    let labels = ["a", "b"].map(str::to_owned);
    for (table, rule, reader, [seen, hidden]) in [
        ("in_context", "UUID CONTEXT_ID", &by_context, &ids),
        (
            "labelled",
            "TEXT SCOPE_LABEL_READ ('a', 'b') WRITE ('a', 'b')",
            &with_labels(&db, &["a"]),
            &labels,
        ),
        (
            "granted",
            "UUID ACL REFERENCES acl_grants(acl_id)",
            &named(&db, agent("reader")),
            &ids,
        ),
        (
            "both",
            "UUID CONTEXT_ID ACL REFERENCES acl_grants(acl_id)",
            &by_both,
            &ids,
        ),
        // Without a rule nothing is hidden, and a reader with Contexts counts every row.
        ("free", "TEXT", &by_context, &labels),
    ] {
        db.run_all(&[
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, body TEXT, at {rule})"),
            &format!("CREATE INDEX {table}_words ON {table} USING words (body)"),
        ]);
        let save = |id: i64, body: &str, at: &str| {
            support::run(
                &db,
                &format!("INSERT INTO {table} VALUES ({id}, '{body}', '{at}')"),
            );
        };
        let fits = |on: &dyn Run| {
            support::rows(
                &on,
                &format!("SELECT id, body <@> 'printer' FROM {table} ORDER BY id"),
            )
        };
        save(1, "printer jams", seen);
        save(2, "invoice paid", seen);
        let before = fits(reader);
        assert!(
            matches!(before[0][1], Value::Float64(fit) if fit < 0.0) && before[1][1] == Value::Null,
            "{table}: only the first note holds the word: {before:?}"
        );
        save(3, "printer jams", hidden);
        if table == "free" {
            assert_eq!(fits(reader), fits(&db), "{table}: every row is counted");
            continue;
        }
        assert_eq!(
            fits(reader),
            before,
            "{table}: a note this reader may not see is no row and moves no number"
        );
        save(4, "printer jams", seen);
        assert!(
            fits(reader)[0] != before[0],
            "{table}: with one more note that it may see, the word is less rare"
        );
    }
}

/// A table with a word index, long enough for the index to hold the words of most notes at once. A
/// reader of `seen` sees 50 texts with the word, 150 without it and 40 rows that have no text; 100
/// more texts have the word and are hidden from it. `back` falls as the key rises.
fn printers(db: &Database, table: &str, rule: &str, [seen, hidden]: &[String; 2]) {
    db.run_all(&[
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, body TEXT, back INTEGER, at {rule})"
        ),
        &format!("CREATE INDEX {table}_words ON {table} USING words (body)"),
        &format!("CREATE INDEX {table}_back ON {table} (back)"),
    ]);
    let row = |id: i64| match id {
        1..=50 => format!("({id}, 'printer', {}, '{seen}')", 341 - id),
        51..=200 => format!("({id}, 'invoice', {}, '{seen}')", 341 - id),
        201..=240 => format!("({id}, NULL, {}, '{seen}')", 341 - id),
        _ => format!("({id}, 'printer', {}, '{hidden}')", 341 - id),
    };
    let rows = (1..=340).map(row).collect::<Vec<_>>().join(", ");
    support::run(db, &format!("INSERT INTO {table} VALUES {rows}"));
}

/// Such a table for each rule that hides rows, and the reader of what is seen in it.
fn printers_and_readers(db: &Database) -> [(&'static str, ScopedDatabase); 3] {
    support::run(db, GRANTS);
    grant(db, 1, "agent", "reader", context(1));
    let ids = [1, 2].map(|n| context(n).to_string());
    let labels = ["a", "b"].map(str::to_owned);
    let granted = "UUID ACL REFERENCES acl_grants(acl_id)";
    [
        ("in_context", "UUID CONTEXT_ID", &ids, in_contexts(db, &[1])),
        ("labelled", LABEL, &labels, with_labels(db, &["a"])),
        ("granted", granted, &ids, named(db, agent("reader"))),
    ]
    .map(|(table, rule, values, reader)| {
        printers(db, table, rule, values);
        (table, reader)
    })
}

const LABEL: &str = "TEXT SCOPE_LABEL_READ ('a', 'b') WRITE ('a', 'b')";

#[test]
fn a_reader_counts_a_word_in_the_texts_it_may_see_and_in_no_other() {
    let db = support::open(&support::folder("visibility-word-counts"));
    for (table, reader) in printers_and_readers(&db) {
        let sql = format!("SELECT id, body <@> 'printer' FROM {table} WHERE id = 1");
        support::assert_numbers(
            &support::rows(&&reader, &sql),
            &[(1, Some(support::word_fit(50.0, 200.0)))],
            &format!("{table}: 50 of the 200 texts it may see have the word"),
        );
        let count = format!("SELECT COUNT(*) FROM {table} WHERE body @@ 'printer'");
        assert_eq!(
            support::int(&&reader, &count),
            50,
            "{table}: a count tells of no row that the reader may not see"
        );
    }
}

#[test]
fn a_page_by_words_has_every_row_that_the_reader_may_see_and_equal_ones_by_their_keys() {
    let db = support::open(&support::folder("visibility-word-pages"));
    for (table, reader) in printers_and_readers(&db) {
        let fit = support::word_fit(50.0, 200.0);
        // By the words alone all fifty are alike; the fact lifts the last of them.
        let by_words: Vec<_> = (1..=50).map(|id| (id, Some(fit))).collect();
        let others = (1..50).map(|id| (id, Some(1.0)));
        let by_clues: Vec<_> = [(50, Some(0.0))].into_iter().chain(others).collect();
        for (first, wanted) in [
            ("body <@> 'printer'", by_words),
            ("best_match(body <@> 'printer', id = 50)", by_clues),
        ] {
            // By the index on `back` the last note arrives first.
            for from in [table, &format!("{table} WHERE back > 0")] {
                let sql = format!("SELECT id, {first} FROM {from} ORDER BY {first}");
                let ask = |page: &str| support::rows(&&reader, &format!("{sql}{page}"));
                let pages = (0..3).flat_map(|at| ask(&format!(" LIMIT 20 OFFSET {}", at * 20)));
                for (rows, how) in [
                    (ask(""), "in one"),
                    (ask(" LIMIT 60"), "by a LIMIT above them"),
                    (pages.collect(), "in three pages, none twice and none lost"),
                ] {
                    let what = format!("the notes with the word and no other, {how}: {sql}");
                    support::assert_numbers(&rows, &wanted, &what);
                }
            }
        }
    }
}

#[test]
fn a_change_by_a_word_takes_every_row_that_the_reader_may_see_and_no_other() {
    let db = support::open(&support::folder("visibility-word-writes"));
    for (table, reader) in printers_and_readers(&db) {
        let left = |filter: &str| {
            let sql = format!("SELECT id FROM {table} {filter} ORDER BY id");
            support::ids(&db, &sql)
        };
        let change = format!("UPDATE {table} SET back = 0 WHERE body @@ 'printer'");
        assert_eq!(
            support::run(&&reader, &change).rows_affected(),
            50,
            "{change}"
        );
        assert_eq!(
            left("WHERE back = 0"),
            (1..=50).collect::<Vec<_>>(),
            "{table}: changed are the fifty it may see and no hidden one"
        );
        let delete = format!("DELETE FROM {table} WHERE body @@ 'printer'");
        assert_eq!(
            support::run(&&reader, &delete).rows_affected(),
            50,
            "{delete}"
        );
        assert_eq!(
            left(""),
            (51..=340).collect::<Vec<_>>(),
            "{table}: deleted are the fifty it may see and no hidden one"
        );
    }
}

#[test]
fn the_explanation_of_an_order_of_clues_tells_nothing_of_a_row_the_reader_may_not_see() {
    let db = support::open(&support::folder("explain-best-match-hidden"));
    let ids = [1, 2].map(|n| context(n).to_string());
    let labels = ["a", "b"].map(str::to_owned);
    let likely = "rows: only those that can still come onto the page";
    let every = "rows: every row that passes WHERE (this reader is narrowed)";
    for (rule, reader, [seen, hidden], line) in [
        ("UUID CONTEXT_ID", in_contexts(&db, &[1]), ids, likely),
        (LABEL, with_labels(&db, &["a"]), labels, every),
    ] {
        let table = format!("CREATE TABLE notes (body TEXT, v VECTOR(2), at {rule})");
        let save = |at| format!("INSERT INTO notes VALUES ('refund', [1.0, 0.0], '{at}')");
        let index = "CREATE INDEX words ON notes USING words (body)";
        db.run_all(&[&table, index, &save(seen)]);
        let sql = "SELECT body FROM notes ORDER BY best_match(body <@> 'refund', v <=> [1.0, 0.0]) LIMIT 5";
        let told = || reader.explain(sql).unwrap().to_string();
        let before = told();
        assert!(
            before.contains(line),
            "{rule}: is to say `{line}`:\n{before}"
        );
        support::run(&db, &save(hidden));
        assert_eq!(told(), before, "{rule}: a hidden row changes no line");
        support::run(&db, "DROP TABLE notes");
    }
}
