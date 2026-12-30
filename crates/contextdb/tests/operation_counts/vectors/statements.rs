//! The operations counted for the subject of `behaviour/vectors/statements.rs`.

use crate::support;
use crate::support::vectors_statements::*;
use contextdb::{Value, params};

#[test]
fn a_filtered_search_reads_its_index_range_and_a_ranked_one_asks_every_vector() {
    let db = support::open(&support::folder("counted-small-set-and-rank"));
    declare(&db, "docs", "");
    declare(&db, "bare", "");
    support::run(&db, "CREATE INDEX docs_tag ON docs (tag)");
    fill(&db, "docs", 1..=200);
    fill(&db, "bare", 1..=200);
    let query = support::vector(5, DIMENSION);
    let ask = |sql: String| {
        db.execute(&sql, &params! { "q" => query.clone() })
            .expect(&sql)
    };
    // Four rows of each tag: with an index over the filtered column only those four are
    // compared, without one every row is read.
    let by_tag = |table: &str| {
        ask(format!(
            "SELECT id FROM {table} WHERE tag = 7 ORDER BY v <=> $q LIMIT 3"
        ))
    };
    let (indexed, bare) = (by_tag("docs"), by_tag("bare"));
    assert_eq!(indexed.rows(), bare.rows(), "the index changes no answer");
    assert_eq!(indexed.distance_evaluations(), 4, "the rows of the range");
    assert!(
        indexed.rows_examined() < bare.rows_examined(),
        "the table was read"
    );
    let range =
        ask("SELECT id FROM docs WHERE tag >= 7 AND tag < 8 ORDER BY v <=> $q LIMIT 3".into());
    assert_eq!(range.distance_evaluations(), 4, "the rows of a range");
    let most = "SELECT id FROM docs WHERE tag = 7 ORDER BY v <=> $q LIMIT 9223372036854775807";
    assert_eq!(ask(most.into()).rows().len(), 4, "the largest LIMIT");
    let past = ask(format!("{most} OFFSET 1"));
    assert_eq!(past.rows().len(), 3, "the largest LIMIT, past one row");
    // Comparing directly is AUTO's alone: INDEXED gives the same rows through the walk.
    let walked = "SELECT id FROM docs WHERE tag = 7 ORDER BY v <=> $q USE VECTOR INDEXED LIMIT 3";
    assert_eq!(
        ask(walked.into()).rows(),
        indexed.rows(),
        "the rows of the tag"
    );
    let plan = db.explain(walked).expect("explained").to_string();
    assert!(
        plan.contains("filter_route: walk"),
        "INDEXED keeps to the walk:\n{plan}"
    );
    // Ten tags are 40 of 200 rows, compared directly: the count reads no row, the 40 are read
    // and compared, and the three returned are read once more.
    let many = |table: &str| {
        ask(format!(
            "SELECT id FROM {table} WHERE tag IN (10, 11, 12, 13, 14, 15, 16, 17, 18, 19) \
             ORDER BY v <=> $q LIMIT 3"
        ))
    };
    let (indexed, bare) = (many("docs"), many("bare"));
    assert_eq!(indexed.rows(), bare.rows(), "the index changes no answer");
    assert!(
        indexed.distance_evaluations() <= bare.distance_evaluations(),
        "the index never compares more"
    );
    assert_eq!(indexed.rows_examined(), 40 + indexed.rows().len() as u64);
    // A rank policy: EXACT asks every allowed vector, and any may win, so each of the 40 is
    // kept: its row read, its joined row looked up, and the three returned read once more.
    support::run(
        &db,
        "CREATE TABLE results (id INTEGER PRIMARY KEY, task_id INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX results_task ON results (task_id)");
    let policy = "JOIN results ON task_id, FORMULA '{vector_score}', SORT_KEY worth";
    support::run(
        &db,
        &format!(
            "CREATE TABLE tasks (id INTEGER PRIMARY KEY, v VECTOR({DIMENSION}) RANK_POLICY ({policy}))"
        ),
    );
    for n in 1..=40_i64 {
        let values = params! { "v" => support::vector(n, DIMENSION) };
        db.execute(
            &format!("INSERT INTO tasks (id, v) VALUES ({n}, $v)"),
            &values,
        )
        .expect("task");
        support::run(
            &db,
            &format!("INSERT INTO results (id, task_id) VALUES ({n}, {n})"),
        );
    }
    let ranked = ask(
        "SELECT id FROM tasks ORDER BY v <=> $q USE VECTOR EXACT USE RANK worth LIMIT 3".into(),
    );
    assert_eq!(
        ranked.distance_evaluations(),
        40,
        "EXACT asks every allowed vector"
    );
    let read = 2 * 40 + ranked.rows().len() as u64;
    assert_eq!(ranked.rows_examined(), read, "one lookup per candidate");
    // With a key range, and a formula under which the farthest row wins, EXACT with USE RANK
    // answers the farthest of the ten rows the range reaches first, reading those rows and their
    // joined rows and no other.
    let range = "FROM tasks WHERE id <= 10 ORDER BY v <=> $q USE VECTOR EXACT";
    let farthest = ask(format!("SELECT id {range} LIMIT 10")).rows()[9][0].clone();
    let far = "JOIN results ON task_id, FORMULA '{w} + {vector_score}', SORT_KEY far";
    let table = "far (id INTEGER PRIMARY KEY, w REAL NOT NULL, v VECTOR";
    support::run(
        &db,
        &format!("CREATE TABLE {table}({DIMENSION}) RANK_POLICY ({far}))"),
    );
    for n in 1..=40_i64 {
        let w = 3 * u8::from(Value::Int64(n) == farthest);
        let values = params! { "v" => support::vector(n, DIMENSION) };
        let sql = format!("INSERT INTO far (id, w, v) VALUES ({n}, {w}.0, $v)");
        db.execute(&sql, &values).expect("far");
    }
    let range = range.replace("tasks", "far");
    let ranked = ask(format!("SELECT id {range} USE RANK far LIMIT 3"));
    assert_eq!(
        ranked.rows()[0][0],
        farthest,
        "the farthest row's formula wins"
    );
    let counted = (ranked.rows_examined(), ranked.distance_evaluations());
    let read = 20 + ranked.rows().len() as u64;
    assert_eq!(
        counted,
        (read, 10),
        "the range's rows, joined rows and the three returned"
    );
}
