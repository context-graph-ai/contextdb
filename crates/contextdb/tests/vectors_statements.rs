//! What a statement may say about a VECTOR column, through every door: the search mode a
//! request runs in, the refusal of a search that asks for an index, every other refusal of a
//! similarity search by its kind, and the three clauses of a VECTOR column's declaration.

mod support;

use std::sync::{Arc, Mutex};

use contextdb::{Database, Error, ReadSession, Value, VectorIndexRef, params};

use support::{Call, Near, Run};

const DIMENSION: usize = 8;

fn column(table: &str, column: &str) -> VectorIndexRef {
    VectorIndexRef {
        table: table.to_owned(),
        column: column.to_owned(),
    }
}

/// Declares a table like `docs` under another name, with these clauses after `VECTOR(8)`.
fn declare(db: &Database, table: &str, clauses: &str) {
    support::run(
        db,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, \
             tag INTEGER NOT NULL, v VECTOR({DIMENSION}) {clauses})"
        ),
    );
}

/// Inserts rows with these numbers in one transaction, as [`fill`] does.
fn fill_committed(db: &Database, table: &str, numbers: std::ops::RangeInclusive<i64>) {
    let tx = db.transaction().expect("begin");
    fill(&tx, table, numbers);
    tx.commit().expect("commit");
}

/// Inserts rows with these numbers: row `n` under the context `c<n % 3>`.
fn fill(on: &impl Run, table: &str, numbers: std::ops::RangeInclusive<i64>) {
    for n in numbers {
        let inserted = on.run(
            &format!("INSERT INTO {table} (id, ctx, tag, v) VALUES ($id, $ctx, $tag, $v)"),
            &params! {
                "id" => n, "ctx" => format!("c{}", n % 3), "tag" => n % 50,
                "v" => support::vector(n, DIMENSION),
            },
        );
        if let Err(error) = inserted {
            panic!("row {n} of {table} was refused: {error:?}");
        }
    }
}

/// A search of `table` with this filter and this clause between ORDER BY and LIMIT.
fn search_sql(table: &str, filter: Option<&str>, clause: &str, k: usize) -> String {
    let filter = filter.map_or_else(String::new, |filter| format!(" WHERE {filter}"));
    format!(
        "SELECT id, v <=> $q AS distance FROM {table}{filter} ORDER BY distance {clause} LIMIT {k}"
    )
}

/// Asserts that a search was refused because it asked for an index, naming this column.
fn refused_as_indexed(outcome: contextdb::Result<contextdb::QueryResult>, table: &str, sql: &str) {
    match outcome {
        Err(Error::VectorIndexedRouteUnavailable { index, .. }) => {
            assert_eq!(index, column(table, "v"), "the column named for {sql}");
        }
        other => panic!("{sql}\nasked for an index and got {other:?}"),
    }
}

/// True for a sentence that names the function `ROW_VECTOR`, in any letter case, the `<=>` it was
/// written beside, and the scalar subquery to write instead. Every test of that refusal holds it
/// to all three.
fn names_row_vector_beside_a_distance(sentence: &str) -> bool {
    sentence.to_uppercase().contains("ROW_VECTOR")
        && sentence.contains("<=>")
        && sentence.contains("scalar subquery")
}

#[test]
fn added_vector_defaults_are_searchable_and_counted_through_row_changes() {
    let query = [1.0, 2.0];
    let replacement = [2.0, -1.0];
    for (declaration, default) in [
        ("DEFAULT '[1.0, 2.0]'", Some(query)),
        ("DEFAULT NULL", None),
        ("NOT NULL DEFAULT '[1.0, 2.0]'", Some(query)),
    ] {
        let db = support::open(&support::folder("added-vector-default"));
        support::run(&db, "CREATE TABLE jobs (id INTEGER PRIMARY KEY)");
        support::run(&db, "INSERT INTO jobs VALUES (1), (2), (3)");
        support::run(
            &db,
            &format!("ALTER TABLE jobs ADD COLUMN v VECTOR(2) {declaration}"),
        );
        let nearest = |id, vector: [f32; 2]| Near {
            key: Value::Int64(id),
            distance: support::distance(&vector, &query),
        };
        let check = |ids: &[i64], updated: bool| {
            let wanted: Vec<_> = ids
                .iter()
                .filter_map(|&id| {
                    let vector = if updated && id == 2 {
                        Some(replacement)
                    } else {
                        default
                    };
                    vector.map(|vector| nearest(id, vector))
                })
                .collect();
            support::assert_nearest(
                &db,
                "SELECT id, v <=> $q AS distance FROM jobs ORDER BY v <=> $q, id LIMIT 10",
                &query,
                &wanted,
                declaration,
            );
            let partition = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR jobs.v");
            assert_eq!(partition.len(), 1, "{declaration}");
            let live = support::whole(&partition[0], "live_rows");
            assert_eq!(live, wanted.len() as i64, "{declaration}");
            db.verify()
                .expect("verify the store after a row or column change");
        };
        check(&[1, 2, 3], false);
        assert_eq!(
            support::run(&db, "DELETE FROM jobs WHERE id = 1").rows_affected(),
            1
        );
        check(&[2, 3], false);
        assert_eq!(
            support::seal_all(&db),
            if default.is_some() { 2 } else { 0 }
        );
        check(&[2, 3], false);
        assert_eq!(
            support::run(&db, "UPDATE jobs SET v = [2.0, -1.0] WHERE id = 2").rows_affected(),
            1
        );
        check(&[3, 2], true);
        assert_eq!(
            support::run(&db, "PURGE FROM jobs WHERE id = 3").rows_affected(),
            1
        );
        check(&[2], true);
    }

    let folder = support::folder("partitioned-vector-default");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, shard INTEGER NOT NULL)",
    );
    let tx = db.transaction().expect("begin");
    for id in 1..=513 {
        support::run(&tx, &format!("INSERT INTO jobs VALUES ({id}, {})", id % 2));
    }
    tx.commit().expect("commit");
    support::run(
        &db,
        "ALTER TABLE jobs ADD COLUMN v VECTOR(2) PARTITION_KEY(shard) DEFAULT '[1.0, 2.0]'",
    );
    let db = support::reopen(db, &folder);
    let counts = || {
        support::shown(&db, "SHOW VECTOR_PARTITIONS FOR jobs.v")
            .iter()
            .map(|row| support::whole(row, "live_rows"))
            .collect::<Vec<_>>()
    };
    assert_eq!(counts(), [256, 257]);
    db.verify().expect("verify after reopen");
    let deleted = support::run(&db, "DELETE FROM jobs WHERE id <= 512");
    assert_eq!(deleted.rows_affected(), 512);
    assert_eq!(counts(), [1]);
    db.verify().expect("verify after deletion");
}

#[test]
fn vector_search_mode_routes_each_request() {
    let folder = support::folder("search-mode-routes");
    let db = support::open(&folder);
    // Four tables with the same rows: no SEARCH_MODE, and each of the three.
    let tables = [
        ("plain", "PARTITION_KEY (ctx)"),
        ("auto", "PARTITION_KEY (ctx) SEARCH_MODE AUTO"),
        ("exact", "PARTITION_KEY (ctx) SEARCH_MODE EXACT"),
        ("indexed", "PARTITION_KEY (ctx) SEARCH_MODE INDEXED"),
    ];
    for (table, clauses) in tables {
        declare(&db, table, clauses);
    }
    // Rows 1 to 80 in blocks, rows 81 to 120 on pending lists.
    for (table, _) in tables {
        fill_committed(&db, table, 1..=80);
    }
    support::seal_all(&db);
    for (table, _) in tables {
        fill_committed(&db, table, 81..=120);
    }
    let query = support::vector(90_000, DIMENSION);
    type Scope = (Option<&'static str>, fn(&[Value]) -> bool);
    let scopes: [Scope; 3] = [
        (None, |_| true),
        (Some("ctx = 'c1'"), |row| row[1] == support::text("c1")),
        (Some("ctx IN ('c0', 'c2')"), |row| {
            row[1] != support::text("c1")
        }),
    ];

    // Through one door: for every table and scope, what each way of writing the mode gives.
    let through = |on: &dyn Run, door: &str| {
        for (table, _) in tables {
            let stored = support::stored(&on, &format!("SELECT id, ctx, tag, v FROM {table}"));
            for (filter, passes) in scopes {
                let wanted = stored.nearest(passes, &query, 10);
                let answer = |clause: &str| -> u64 {
                    let sql = search_sql(table, filter, clause, 10);
                    let what = format!("through {door}");
                    let result = support::assert_nearest(&on, &sql, &query, &wanted, &what);
                    result.rows_examined()
                };
                // USE VECTOR overrides the column's mode: each of the three answers on every
                // table. No column here holds the 100,000 vectors from which AUTO uses a
                // IVF, so AUTO and EXACT are one search: the same rows for the same
                // counted work. And no partition has an IVF, so INDEXED searches it whole
                // and returns the same rows.
                let exact = answer("USE VECTOR EXACT");
                assert_eq!(
                    answer("USE VECTOR AUTO"),
                    exact,
                    "AUTO and EXACT on {table}"
                );
                assert_eq!(answer("use vector exact"), exact, "{table}");
                answer("USE VECTOR INDEXED");
                // With no clause the column's mode is in force, and no mode is AUTO.
                let own = answer("");
                if table != "indexed" {
                    assert_eq!(own, exact, "no clause on {table}");
                }
            }
        }
    };
    through(&db, "the writer");
    let tx = db.transaction().expect("begin");
    through(&tx, "a transaction");
    tx.rollback();
    let reader = support::open_reader(&folder, None);
    through(&reader, "a read session");

    // A table of one row and a column declared SEARCH_MODE EXACT, with nothing else set.
    support::run(
        &db,
        "CREATE TABLE two (id INTEGER PRIMARY KEY, v VECTOR(2) SEARCH_MODE EXACT)",
    );
    support::run(&db, "INSERT INTO two (id, v) VALUES (1, [1.0, 0.0])");
    let found = db
        .execute(
            "SELECT id, v <=> $q AS distance FROM two ORDER BY distance LIMIT 5",
            &params! { "q" => vec![1.0_f32, 0.0] },
        )
        .expect("search the table of one row");
    let wanted = Near {
        key: Value::Int64(1),
        distance: support::distance(&[1.0, 0.0], &[1.0, 0.0]),
    };
    assert_eq!(support::found(&found, "the table of one row"), [wanted]);
}

/// The most pages holding rows that a refused INDEXED search may read. It reads small records
/// only, and a small record can lie in a page that also holds rows where the two kinds meet:
/// one page a level in a tree of at most four levels.
const SMALL_RECORD_READS: usize = 4;

#[test]
fn indexed_search_is_refused_at_every_door() {
    let folder = support::folder("indexed-refused");
    let db = support::open(&folder);
    declare(&db, "plain", "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000");
    declare(
        &db,
        "indexed",
        "PARTITION_KEY (ctx) SEARCH_MODE INDEXED INDEXING_THRESHOLD 1000",
    );
    declare(&db, "empty", "SEARCH_MODE INDEXED");
    declare(&db, "small", "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000");
    fill_committed(&db, "small", 1..=300);
    // Two thousand pending rows in each of three partitions: twice the vectors a column of
    // these clauses may have outside an IVF, so the index is behind its writes.
    for table in ["plain", "indexed"] {
        fill_committed(&db, table, 1..=6000);
    }
    let query = support::vector(91_000, DIMENSION);
    // Every way a search asks for an index that is behind: in the statement, by the column's
    // declaration, and both.
    let asking: Vec<(&str, String)> = vec![
        ("plain", search_sql("plain", None, "USE VECTOR INDEXED", 5)),
        (
            "plain",
            search_sql("plain", Some("ctx = 'c1'"), "USE VECTOR INDEXED", 5),
        ),
        (
            "plain",
            search_sql("plain", Some("id = 1"), "USE VECTOR INDEXED", 5),
        ),
        ("indexed", search_sql("indexed", None, "", 5)),
        (
            "indexed",
            search_sql("indexed", None, "USE VECTOR INDEXED", 5),
        ),
        (
            "indexed",
            "SELECT * FROM indexed ORDER BY v <=> $q LIMIT 1".to_owned(),
        ),
    ];
    // A partition no row is in, and a table with no row, select nothing and refuse nothing.
    let nothing = [
        search_sql("plain", Some("ctx = 'zz'"), "USE VECTOR INDEXED", 5),
        search_sql("indexed", Some("ctx = 'zz'"), "", 5),
        search_sql("empty", None, "", 5),
        search_sql("empty", None, "USE VECTOR INDEXED", 5),
    ];
    let before = (
        support::watermark(&db),
        support::int(&db, "SELECT COUNT(*) FROM indexed"),
    );
    let reader = support::open_reader(&folder, None);
    let tx = db.transaction().expect("begin");
    for (table, sql) in &asking {
        // Never an answer, through the writer, a transaction and a reader alike.
        refused_as_indexed(support::search(&db, sql, &query), table, sql);
        refused_as_indexed(support::search(&tx, sql, &query), table, sql);
        refused_as_indexed(support::search(&reader, sql, &query), table, sql);
    }
    // A partition with no IVF and fewer vectors outside one than twice INDEXING_THRESHOLD is
    // the index's one-group case: INDEXED answers it, and its answer and its work are EXACT's.
    let small = support::stored(&db, "SELECT id, ctx, tag, v FROM small");
    type Scope = (Option<&'static str>, fn(&[Value]) -> bool);
    let scopes: [Scope; 2] = [
        (None, |_| true),
        (Some("ctx = 'c1'"), |row| row[1] == support::text("c1")),
    ];
    for (filter, passes) in scopes {
        let wanted = small.nearest(passes, &query, 5);
        assert_eq!(wanted.len(), 5);
        let exact = search_sql("small", filter, "USE VECTOR EXACT", 5);
        let exact = support::assert_nearest(&db, &exact, &query, &wanted, "EXACT");
        let sql = search_sql("small", filter, "USE VECTOR INDEXED", 5);
        let by_writer = support::assert_nearest(&db, &sql, &query, &wanted, "the writer");
        assert_eq!(
            by_writer.distance_evaluations(),
            exact.distance_evaluations(),
            "{sql}\nthe one-group case does EXACT's distance evaluations"
        );
        support::assert_nearest(&tx, &sql, &query, &wanted, "a transaction");
        support::assert_nearest(&reader, &sql, &query, &wanted, "a reader");
    }
    for sql in &nothing {
        for outcome in [
            support::search(&db, sql, &query),
            support::search(&tx, sql, &query),
            support::search(&reader, sql, &query),
        ] {
            match outcome {
                Ok(result) => assert!(result.rows().is_empty(), "{sql}"),
                Err(error) => panic!("{sql}\nselects nothing and was refused: {error:?}"),
            }
        }
    }
    // The refused transaction is as usable as before, and nothing changed.
    fill(&tx, "indexed", 6001..=6001);
    tx.rollback();
    assert_eq!(
        (
            support::watermark(&db),
            support::int(&db, "SELECT COUNT(*) FROM indexed")
        ),
        before
    );
    // The same column answers when the statement asks for the exact search.
    let stored = support::stored(&db, "SELECT id, ctx, tag, v FROM indexed");
    let wanted = stored.nearest(|_| true, &query, 5);
    let sql = search_sql("indexed", None, "USE VECTOR EXACT", 5);
    support::assert_nearest(&reader, &sql, &query, &wanted, "EXACT on an INDEXED column");
    support::close(db);

    // At once, with no row read. Each statement runs first in a session of its own, whose
    // storage door notes where every read of the data file falls. The pages that hold the
    // table's rows are those a read of every row makes and a count of the table, which reads
    // no row, does not. A refusal reads the small records of the partitions it selects (the
    // record of each, and one for each of its pending rows, which is how far it is behind)
    // and no row: of the pages of rows, at most `SMALL_RECORD_READS`. A search that answers
    // reads the rows, so the comparison can tell.
    type Reads = Vec<(u64, u64)>;
    let reads_of = |sql: &str| -> (Reads, contextdb::Result<contextdb::QueryResult>) {
        let reads = Arc::new(Mutex::new(Reads::new()));
        let mut options = support::reader_options(None);
        options.storage = Some(support::storage({
            let reads = reads.clone();
            move |call| {
                if let Call::Read(at, bytes) = call {
                    let read = (at, at + bytes.len() as u64);
                    reads.lock().expect("the reads").push(read);
                }
            }
        }));
        let session = ReadSession::open_with_options(&folder, options).expect("open for reading");
        let opened = reads.lock().expect("the reads").len();
        let outcome = support::search(&session, sql, &query);
        let made = reads.lock().expect("the reads")[opened..].to_vec();
        (made, outcome)
    };
    let touching = |reads: &Reads, pages: &Reads| -> usize {
        let touches =
            |read: &&(u64, u64)| pages.iter().any(|page| read.0 < page.1 && page.0 < read.1);
        reads.iter().filter(touches).count()
    };
    let (count_reads, count) = reads_of("SELECT COUNT(*) FROM indexed");
    let count = count.expect("count the table");
    assert_eq!(count.rows(), [[Value::Int64(6000)]]);
    assert_eq!(count.rows_examined(), 0);
    let (every_read, every_row) = reads_of("SELECT id, ctx, tag, v FROM indexed");
    assert_eq!(every_row.expect("read every row").rows().len(), 6000);
    let of_rows: Reads = every_read
        .into_iter()
        .filter(|read| touching(&vec![*read], &count_reads) == 0)
        .collect();
    for (table, sql) in asking.iter().filter(|(table, _)| *table == "indexed") {
        let (reads, outcome) = reads_of(sql);
        refused_as_indexed(outcome, table, sql);
        let rows_read = touching(&reads, &of_rows);
        assert!(
            rows_read <= SMALL_RECORD_READS,
            "{sql}\nwas refused after {} storage reads, {rows_read} of them of the {} pages \
             that hold the table's rows",
            reads.len(),
            of_rows.len()
        );
    }
    let (exact_reads, exact) = reads_of(&sql);
    assert_eq!(exact.expect("the exact search").rows().len(), 5);
    let rows_read = touching(&exact_reads, &of_rows);
    assert!(
        rows_read > SMALL_RECORD_READS,
        "an exact search of 6,000 pending rows made {} storage reads, {rows_read} of them of \
         the {} pages that hold the table's rows",
        exact_reads.len(),
        of_rows.len()
    );
    // Back to the default route, AUTO answers where INDEXED refused.
    let db = support::open(&folder);
    support::run(
        &db,
        "ALTER TABLE indexed ALTER COLUMN v SET SEARCH_MODE AUTO",
    );
    let sql = search_sql("indexed", None, "", 5);
    let restored = support::search(&db, &sql, &query).expect("AUTO answers");
    assert_eq!(restored.rows().len(), 5, "the column INDEXED refused");
}

#[test]
fn the_largest_indexing_threshold_is_declared_and_served() {
    let folder = support::folder("largest-auto-index-at");
    let db = support::open(&folder);
    declare(&db, "largest", "INDEXING_THRESHOLD 18446744073709551615");
    fill(&db, "largest", 1..=20);
    let query = support::vector(91_500, DIMENSION);
    // The column is below its size: every mode answers exactly, before a cycle and after.
    let served = |state: &str| {
        let stored = support::stored(&db, "SELECT id, ctx, tag, v FROM largest");
        let wanted = stored.nearest(|_| true, &query, 5);
        assert_eq!(wanted.len(), 5);
        for clause in [
            "USE VECTOR EXACT",
            "",
            "USE VECTOR AUTO",
            "USE VECTOR INDEXED",
        ] {
            let sql = search_sql("largest", None, clause, 5);
            support::assert_nearest(&db, &sql, &query, &wanted, state);
        }
        let partitions = support::shown(&db, "SHOW VECTOR_PARTITIONS FOR largest.v");
        assert_eq!(partitions.len(), 1, "{state}: partitions shown");
    };
    served("twenty pending rows");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let report = db.step_background_work().expect("a maintenance cycle");
    assert_eq!(support::count(report.vector.maintenance_vectors_done), 20);
    served("twenty sealed rows");
}

#[test]
fn vector_query_errors_are_typed() {
    let folder = support::folder("vector-query-errors");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, r REAL, v VECTOR(4), \
         w VECTOR(4))",
    );
    let insert = |numbers: std::ops::RangeInclusive<i64>, r: &str| {
        for n in numbers {
            db.execute(
                &format!("INSERT INTO docs (id, ctx, r, v, w) VALUES ($id, 'a', {r}, $v, $w)"),
                &params! {
                    "id" => n, "v" => support::vector(n, 4), "w" => support::vector(100 + n, 4),
                },
            )
            .expect("insert a row");
        }
    };
    insert(1..=20, "0.5");
    // Half of them sealed.
    support::seal_all(&db);
    support::run(&db, "UPDATE docs SET r = 1.5 WHERE id > 10");
    insert(21..=30, "NULL");
    let reader = support::open_reader(&folder, None);
    let state = |db: &Database| {
        let rows = support::rows(db, "SELECT id, ctx, r, v, w FROM docs ORDER BY id");
        (rows, support::watermark(db))
    };
    let before = state(&db);

    let good = support::vector(92_000, 4);
    let with = |index: usize, number: f32| -> Vec<f32> {
        let mut vector = good.clone();
        vector[index] = number;
        vector
    };
    // The refusal of a statement run with `$q` and `$v` bound to these vectors. A SELECT is
    // run through the writer, a transaction and a reader, and must be refused alike.
    let refusal = |sql: &str, q: &[f32], v: &[f32]| -> Error {
        let bound = params! { "q" => q.to_vec(), "v" => v.to_vec(), "p" => vec![0.5_f32; 4] };
        let kind = |error: &Error| format!("{error:?}");
        let from_writer = match db.execute(sql, &bound) {
            Err(error) => error,
            Ok(result) => panic!("{sql}\nwas not refused: {result:?}"),
        };
        if sql.starts_with("SELECT") {
            let tx = db.transaction().expect("begin");
            for from in [tx.execute(sql, &bound), reader.execute(sql, &bound)] {
                match from {
                    Err(error) => assert_eq!(kind(&error), kind(&from_writer), "{sql}"),
                    Ok(result) => panic!("{sql}\nwas not refused at every door: {result:?}"),
                }
            }
        }
        from_writer
    };
    let plan_error = |sql: &str, names: &[&str]| match refusal(sql, &good, &good) {
        error @ Error::DistanceInWriteNotSupported => {
            let text = error.message();
            for name in names {
                assert!(
                    text.contains(name),
                    "{sql}\nwas refused without naming {name}: {text}"
                );
            }
        }
        other => panic!("{sql}\nwas refused as {other:?}, not as a plan error"),
    };

    // USE VECTOR in a SELECT that does not order by a distance.
    for sql in [
        "SELECT id FROM docs ORDER BY id USE VECTOR EXACT LIMIT 3",
        "SELECT id FROM docs USE VECTOR AUTO LIMIT 3",
    ] {
        let refused = refusal(sql, &good, &good);
        assert!(
            matches!(refused, Error::UseVectorRequiresVectorOrder),
            "{sql}\ngot {refused:?}"
        );
    }
    let indexed = "SELECT id FROM docs WHERE ctx = 'a' ORDER BY r, id USE VECTOR INDEXED LIMIT 3";
    assert!(matches!(
        refusal(indexed, &good, &good),
        Error::NotAVectorSearch {
            clause: "USE VECTOR INDEXED",
            because: contextdb::NotASearch::OrderBy
        }
    ));
    // A distance from a column that is not a VECTOR column.
    for (sql, not_a_vector) in [
        ("SELECT id FROM docs ORDER BY ctx <=> $q LIMIT 3", "ctx"),
        (
            "SELECT id, r <=> $q AS distance FROM docs ORDER BY distance LIMIT 3",
            "r",
        ),
    ] {
        match refusal(sql, &good, &good) {
            Error::UnknownVectorIndex { index } => assert_eq!(index, column("docs", not_a_vector)),
            other => panic!("{sql}\ngot {other:?}"),
        }
    }
    // A vector of another length than the column's.
    let search = "SELECT id, v <=> $q AS distance FROM docs ORDER BY distance LIMIT 3";
    for length in [1_usize, 3, 5, 768] {
        match refusal(search, &vec![0.5; length], &good) {
            Error::VectorIndexDimensionMismatch {
                index,
                expected,
                actual,
            } => {
                assert_eq!(index, column("docs", "v"));
                assert_eq!((expected, actual), (4, length));
            }
            other => panic!("a search with a vector of {length} numbers got {other:?}"),
        }
    }
    // A number that is not finite, in the vector of a search and in a vector that is written.
    let not_finite = [
        (0, f32::NAN),
        (2, f32::NAN),
        (3, f32::INFINITY),
        (1, f32::NEG_INFINITY),
    ];
    for (position, number) in not_finite {
        let bad = with(position, number);
        let cases = [
            (search, &bad, &good, "v"),
            (
                "SELECT id FROM docs ORDER BY w <=> $q LIMIT 3",
                &bad,
                &good,
                "w",
            ),
            (
                "INSERT INTO docs (id, ctx, v) VALUES (99, 'a', $v)",
                &good,
                &bad,
                "v",
            ),
            (
                "INSERT INTO docs (id, ctx, v, w) VALUES (99, 'a', $q, $v)",
                &good,
                &bad,
                "w",
            ),
            ("UPDATE docs SET v = $v WHERE id = 1", &good, &bad, "v"),
            ("UPDATE docs SET w = $v WHERE id >= 1", &good, &bad, "w"),
        ];
        for (sql, q, v, named) in cases {
            match refusal(sql, q, v) {
                Error::InvalidVectorValue {
                    index,
                    position: at,
                } => {
                    assert_eq!(index, column("docs", named), "{sql}");
                    assert_eq!(at, position, "{sql}: where {number} stands");
                }
                other => panic!("{sql}\nwith {number} at {position} got {other:?}"),
            }
        }
    }

    // ROW_VECTOR is a function this version does not have: the refusal names the function and
    // the `<=>` it stands beside.
    let sql = "SELECT id FROM docs ORDER BY v <=> ROW_VECTOR('docs', 'v', 1) LIMIT 3";
    match refusal(sql, &good, &good) {
        error @ Error::RowVectorNotSupported => assert!(
            names_row_vector_beside_a_distance(&error.to_string()),
            "{sql}\nwas refused without naming both ROW_VECTOR and <=>: {error}"
        ),
        other => panic!("{sql}\ngot {other:?}"),
    }
    // A distance is not carried into a write; every other use is an answer (`vector_search.sql`).
    for sql in [
        "DELETE FROM docs WHERE v <=> $q < 0.5",
        "UPDATE docs SET r = v <=> $q WHERE id = 1",
    ] {
        plan_error(sql, &["<=>"]);
    }

    // There is no score column: on a table with no such column it is a name like any other.
    for sql in [
        "SELECT id, score FROM docs ORDER BY v <=> $q LIMIT 3",
        "SELECT id, v <=> $q AS distance, score FROM docs ORDER BY distance LIMIT 3",
    ] {
        match refusal(sql, &good, &good) {
            Error::ColumnNotFound { table, column } => {
                assert_eq!(
                    (table.as_str(), column.as_str()),
                    ("docs", "score"),
                    "{sql}"
                );
            }
            other => panic!("{sql}\ngot {other:?}"),
        }
    }

    // Each of them left the store as it was, and the column still answers.
    assert!(state(&db) == before);
    let stored = support::stored(&db, "SELECT id, ctx, r, v FROM docs");
    let wanted = stored.nearest(|_| true, &good, 3);
    support::assert_nearest(&db, search, &good, &wanted, "after every refusal");
}

#[test]
fn what_the_parser_reads_and_this_version_does_not_run_is_refused_when_planned() {
    // The scripts prove the kind of each refusal; this proves its sentence, which names the form
    // so that a person knows what to write instead, and that it is the same sentence through
    // the writer, a transaction and a reader.
    let folder = support::folder("refused-when-planned");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE pairs (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, v VECTOR(3))",
    );
    let reader = support::open_reader(&folder, None);
    let refused_when_planned = |sql: &str| match refused_at_every_door(&db, &reader, sql, &[]) {
        error @ (Error::NotSupported { .. }
        | Error::RowValueMisplaced
        | Error::RowVectorNotSupported) => error.to_string(),
        other => panic!("{sql}\nwas refused as {other:?}, not as a plan error"),
    };
    for (sql, form) in [
        ("SELECT (a, b) FROM pairs", "row value"),
        (
            "SELECT a FROM pairs INTERSECT SELECT a FROM pairs",
            "INTERSECT",
        ),
        ("SELECT a FROM pairs EXCEPT SELECT a FROM pairs", "EXCEPT"),
        (
            "SELECT p.a FROM pairs p RIGHT JOIN pairs q ON p.a = q.a",
            "RIGHT JOIN",
        ),
        (
            "SELECT p.a FROM pairs p FULL JOIN pairs q ON p.a = q.a",
            "FULL JOIN",
        ),
    ] {
        let sentence = refused_when_planned(sql);
        assert!(
            sentence.to_lowercase().contains(&form.to_lowercase()),
            "{sql}\nwas refused without naming {form}: {sentence}"
        );
    }
    for (sql, form) in [
        ("SELECT RANK() OVER (ORDER BY a) FROM pairs", "RANK"),
        ("SELECT SUM(a) OVER (ORDER BY a) FROM pairs", "SUM"),
        (
            "SELECT ROW_NUMBER() OVER (PARTITION BY a) FROM pairs",
            "ORDER BY",
        ),
    ] {
        match support::refusal(&db, sql) {
            found @ Error::WindowFunctionNotSupported { .. } => assert!(
                found.to_string().contains(form),
                "{sql}\nwas refused without naming {form}: {found}"
            ),
            other => panic!("{sql}\nwas refused as {other:?}"),
        }
    }
    let sql = "SELECT id FROM pairs ORDER BY v <=> ROW_VECTOR('pairs', 'v', 1) LIMIT 3";
    let sentence = refused_when_planned(sql);
    assert!(
        names_row_vector_beside_a_distance(&sentence),
        "{sql}\nwas refused without naming both ROW_VECTOR and <=>: {sentence}"
    );
}

/// Asserts that a declaration's line for the column declared as `declared`, whose first word is
/// its name, is these words: what stands between spaces, commas and parentheses.
fn assert_printed(declaration: &str, declared: &str, wanted: &str, state: &str) {
    let column = declared.split(' ').next().expect("a column's name");
    let line = declaration
        .lines()
        .find(|line| line.trim_start().starts_with(&format!("{column} ")))
        .unwrap_or_else(|| panic!("no line for the column {column} in\n{declaration}"));
    let words: Vec<&str> = line
        .split(|c: char| c.is_whitespace() || "(),".contains(c))
        .filter(|word| !word.is_empty())
        .collect();
    let wanted: Vec<&str> = wanted.split(' ').collect();
    assert_eq!(words, wanted, "{state}: the line of {column}");
}

/// Closes the store and opens it again: the declaration of `t` is the same text, through the
/// writer and through a reader. Gives the store opened again.
fn reopened_as_printed(db: Database, folder: &std::path::Path, printed: &str) -> Database {
    support::close(db);
    let db = support::open(folder);
    let again = db.declaration("t").expect("the declaration");
    assert_eq!(again.as_str(), printed, "after reopen");
    let reader = support::open_reader(folder, None);
    let read = reader.declaration("t").expect("a reader's declaration");
    assert_eq!(read.as_str(), printed, "through a reader");
    db
}

#[test]
fn vector_column_declarations_are_checked_stored_and_printed_back() {
    let folder = support::folder("vector-declarations");
    let db = support::open(&folder);
    let fresh = support::watermark(&db);

    // Each clause that cannot stand after `v VECTOR(4)`, by its kind, naming the column; and no
    // table declared.
    let refused: [(&str, &str); 14] = [
        ("PARTITION_KEY (nowhere)", "PartitionColumnNotFound"),
        ("PARTITION_KEY (ctx, nowhere)", "PartitionColumnNotFound"),
        ("PARTITION_KEY (loose)", "PartitionColumnNullable"),
        ("PARTITION_KEY (ctx, loose)", "PartitionColumnNullable"),
        ("PARTITION_KEY (r)", "PartitionColumnType"),
        ("PARTITION_KEY (doc)", "PartitionColumnType"),
        ("PARTITION_KEY (other)", "PartitionColumnType"),
        ("PARTITION_KEY (ctx, ctx)", "PartitionColumnTwice"),
        ("PARTITION_KEY (v) NOT NULL", "PartitionByItself"),
        ("MAX_PARTITIONS 4", "MaxPartitionsWithoutKey"),
        (
            "PARTITION_KEY (ctx) MAX_PARTITIONS 0",
            "InvalidVectorOption",
        ),
        (
            "PARTITION_KEY (ctx) MAX_PARTITIONS -1",
            "InvalidVectorOption",
        ),
        (
            "PARTITION_KEY (ctx) MAX_PARTITIONS 4294967296",
            "InvalidVectorOption",
        ),
        (
            "PARTITION_KEY (ctx) MAX_PARTITIONS 99999999999999999999999999999999",
            "InvalidVectorOption",
        ),
    ];
    let table = |vector_column: &str| {
        format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, kind INTEGER NOT NULL, \
             loose TEXT, r REAL NOT NULL, doc JSON NOT NULL, other VECTOR(4) NOT NULL, \
             {vector_column})"
        )
    };
    for (clauses, wanted) in refused {
        let sql = table(&format!("v VECTOR(4) {clauses}"));
        let error = support::refusal(&db, &sql);
        assert_eq!(error.name(), wanted, "{sql}");
        match error {
            Error::InvalidVectorOption {
                index,
                option,
                value,
                ..
            } => {
                assert_eq!(*index, column("t", "v"));
                assert_eq!(option, "MAX_PARTITIONS");
                assert_eq!(value, clauses.split_whitespace().last().unwrap());
            }
            Error::PartitionColumnNotFound { index }
            | Error::PartitionColumnNullable { index }
            | Error::PartitionColumnType { index }
            | Error::PartitionColumnTwice { index }
            | Error::PartitionByItself { index }
            | Error::MaxPartitionsWithoutKey { index } => assert_eq!(index, column("t", "v")),
            other => panic!("{sql}: {other:?}"),
        }
        assert!(support::names(&db).is_empty(), "{sql}\ndeclared a table");
    }
    for vector_column in [
        "v VECTOR(0)",
        "v VECTOR(0) PARTITION_KEY (ctx) MAX_PARTITIONS 2",
    ] {
        let sql = table(vector_column);
        match support::refusal(&db, &sql) {
            Error::InvalidVectorOption {
                index,
                option,
                value,
                ..
            } => {
                assert_eq!(*index, column("t", "v"));
                assert_eq!(option, "VECTOR dimensions");
                assert_eq!(value, "0");
            }
            other => panic!("{sql}\nwas refused as {other:?}"),
        }
        assert!(support::names(&db).is_empty(), "{sql}\ndeclared a table");
    }
    assert_eq!(
        support::watermark(&db),
        fresh,
        "a refused declaration committed"
    );

    // What stands: each column with the words its declaration prints back for it. The three
    // clauses come in one order; MAX_PARTITIONS is printed for every column with a
    // PARTITION_KEY, as 256 when none was written; SEARCH_MODE only when it was written.
    let stands: [(&str, &str); 7] = [
        ("bare VECTOR(4)", "bare VECTOR 4"),
        (
            "keyed VECTOR(4) PARTITION_KEY (ctx)",
            "keyed VECTOR 4 PARTITION_KEY ctx MAX_PARTITIONS 256",
        ),
        (
            "two_keys VECTOR(4) PARTITION_KEY (kind, ctx) MAX_PARTITIONS 4294967295",
            "two_keys VECTOR 4 PARTITION_KEY kind ctx MAX_PARTITIONS 4294967295",
        ),
        (
            "capped VECTOR(4) PARTITION_KEY (ctx) MAX_PARTITIONS 2 SEARCH_MODE AUTO",
            "capped VECTOR 4 PARTITION_KEY ctx MAX_PARTITIONS 2 SEARCH_MODE AUTO",
        ),
        (
            "strict VECTOR(768) partition_key (ctx) search_mode exact NOT NULL",
            "strict VECTOR 768 PARTITION_KEY ctx MAX_PARTITIONS 256 SEARCH_MODE EXACT NOT NULL",
        ),
        (
            "by_index VECTOR(3) SEARCH_MODE INDEXED",
            "by_index VECTOR 3 SEARCH_MODE INDEXED",
        ),
        ("one VECTOR(1) MAX_PARTITIONS 1 PARTITION_KEY (ctx)", ""),
    ];
    // The last of them writes two clauses the wrong way round, which is not read.
    let (out_of_order, standing) = stands.split_last().expect("seven columns");
    let wrong = format!(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, {})",
        out_of_order.0
    );
    assert!(
        matches!(support::refusal(&db, &wrong), Error::UnexpectedWord { .. }),
        "{wrong}"
    );
    assert!(support::names(&db).is_empty());

    let columns: Vec<&str> = standing.iter().map(|(declared, _)| *declared).collect();
    support::run(
        &db,
        &format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, kind INTEGER NOT NULL, {})",
            columns.join(", ")
        ),
    );
    let printed = db.declaration("t").expect("the declaration of t");
    let check = |declaration: &str, state: &str| {
        for (declared, wanted) in standing {
            assert_printed(declaration, declared, wanted, state);
        }
    };
    check(&printed, "as declared");

    // The limit that was printed is the limit that holds: `capped` takes two partitions.
    let insert = |db: &Database, id: i64, ctx: &str| {
        db.execute(
            "INSERT INTO t (id, ctx, kind, capped, strict) VALUES ($id, $ctx, 0, $v, $e)",
            &params! {
                "id" => id, "ctx" => ctx, "v" => support::vector(id, 4),
                "e" => support::vector(id, 768),
            },
        )
    };
    let holds = |db: &Database, state: &str| {
        for (id, ctx) in [(1, "a"), (2, "b")] {
            if let Err(error) = insert(db, id, ctx) {
                panic!("{state}: partition {ctx} of two was refused: {error:?}");
            }
        }
        match insert(db, 3, "c") {
            Err(Error::VectorPartitionLimitExceeded {
                index,
                max_partitions,
            }) => {
                assert_eq!(index, column("t", "capped"), "{state}");
                assert_eq!(max_partitions, 2, "{state}");
            }
            other => panic!("{state}: a third partition of `capped` got {other:?}"),
        }
        // A column declared SEARCH_MODE INDEXED that no row has a vector in selects nothing
        // and refuses nothing: its answer is complete and empty.
        let sql = "SELECT id FROM t ORDER BY by_index <=> $q LIMIT 1";
        match db.execute(sql, &params! { "q" => vec![0.5_f32; 3] }) {
            Ok(result) => assert!(result.rows().is_empty(), "{state}: {sql}"),
            Err(error) => panic!("{state}: {sql}\nselects nothing and was refused: {error:?}"),
        }
    };
    holds(&db, "as declared");

    reopened_as_printed(db, &folder, &printed);

    // The printed text declares the same table in a new store.
    let folder = support::folder("vector-declarations-again");
    let again = support::open(&folder);
    for statement in printed.split_inclusive(";\n") {
        support::run(&again, statement);
    }
    assert_eq!(
        again.declaration("t").expect("the declaration").as_str(),
        printed.as_str(),
        "declared again"
    );
    check(
        &again.declaration("t").expect("the declaration"),
        "declared again",
    );
    holds(&again, "declared again");
}

/// How a statement was refused through the writer, a transaction and a reader, with `$q` bound
/// to this vector: it must be refused at all three, and alike. The transaction is rolled back.
fn refused_at_every_door(db: &Database, reader: &ReadSession, sql: &str, query: &[f32]) -> Error {
    let bound = params! { "q" => query.to_vec() };
    let tx = db.transaction().expect("begin");
    let doors = [
        ("the writer", db.execute(sql, &bound)),
        ("a transaction", tx.execute(sql, &bound)),
        ("a reader", reader.execute(sql, &bound)),
    ];
    let refusals = doors.map(|(door, outcome)| match outcome {
        Err(error) => error,
        Ok(result) => panic!("{sql}\nwas not refused through {door}: {result:?}"),
    });
    let kinds: Vec<String> = refusals.iter().map(|error| format!("{error:?}")).collect();
    assert!(
        kinds[0] == kinds[1] && kinds[0] == kinds[2],
        "{sql}\nwas refused in three ways: {kinds:?}"
    );
    let [from_writer, ..] = refusals;
    from_writer
}

#[test]
fn a_distance_on_a_column_of_another_table_is_a_column_that_is_not_found() {
    let folder = support::folder("distance-wrongly-qualified");
    let db = support::open(&folder);
    declare(&db, "docs", "");
    declare(&db, "other", "");
    fill(&db, "docs", 1..=5);
    fill(&db, "other", 1..=5);
    let reader = support::open_reader(&folder, None);
    let query = support::vector(94_000, DIMENSION);

    // Under the name of a table that is declared and is not the statement's, and under a name
    // no table has.
    let mut wrong = Vec::new();
    for qualifier in ["other", "nowhere"] {
        // What any column written under that name is refused as: not found, naming the
        // qualifier as written and the column.
        let plain = format!("SELECT {qualifier}.v FROM docs LIMIT 3");
        let not_found = refused_at_every_door(&db, &reader, &plain, &query);
        match &not_found {
            Error::ColumnNotFound { table, column } => {
                assert_eq!(
                    (table.as_str(), column.as_str()),
                    (qualifier, "v"),
                    "{plain}"
                );
            }
            other => panic!("{plain}\nwas refused as {other:?}"),
        }
        // The same column on the left of `<=>` is refused the same way: as the distance the
        // search is ordered by, under its select-list name or written in the ORDER BY, and as
        // a second distance beside it.
        for sql in [
            format!(
                "SELECT id, {qualifier}.v <=> $q AS distance FROM docs ORDER BY distance LIMIT 3"
            ),
            format!("SELECT id FROM docs ORDER BY {qualifier}.v <=> $q LIMIT 3"),
            format!("SELECT id, {qualifier}.v <=> $q AS far FROM docs ORDER BY v <=> $q LIMIT 3"),
        ] {
            let refused = refused_at_every_door(&db, &reader, &sql, &query);
            if format!("{refused:?}") != format!("{not_found:?}") {
                wrong.push(format!(
                    "{sql}\nwas refused as {refused:?}, not as {not_found:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));

    // Under its own table's name the column is the column, and the search answers.
    let stored = support::stored(&db, "SELECT id, ctx, tag, v FROM docs");
    let wanted = stored.nearest(|_| true, &query, 3);
    for sql in [
        "SELECT id, docs.v <=> $q AS distance FROM docs ORDER BY distance LIMIT 3",
        "SELECT id, docs.v <=> $q AS distance FROM docs ORDER BY docs.v <=> $q LIMIT 3",
    ] {
        support::assert_nearest(
            &db,
            sql,
            &query,
            &wanted,
            "the column under its table's name",
        );
        support::assert_nearest(&reader, sql, &query, &wanted, "through a reader");
    }
}

#[test]
fn a_distance_on_a_table_that_does_not_exist_is_a_table_that_is_not_found() {
    let folder = support::folder("distance-no-such-table");
    let db = support::open(&folder);
    declare(&db, "other", "");
    fill(&db, "other", 1..=5);
    let reader = support::open_reader(&folder, None);
    let query = support::vector(94_100, DIMENSION);

    // What any statement on a table that is not there is told.
    let plain = "SELECT other.v FROM missing LIMIT 3";
    match refused_at_every_door(&db, &reader, plain, &query) {
        Error::TableNotFound { name: table } => assert_eq!(table, "missing", "{plain}"),
        other => panic!("{plain}\nwas refused as {other:?}"),
    }
    // A distance on a column of a table that is there changes nothing about that: the table
    // of the statement is still the first thing that is wrong with it.
    let mut wrong = Vec::new();
    for sql in [
        "SELECT id FROM missing ORDER BY other.v <=> $q LIMIT 3",
        "SELECT other.v <=> $q AS d FROM missing ORDER BY d LIMIT 3",
    ] {
        match refused_at_every_door(&db, &reader, sql, &query) {
            Error::TableNotFound { name: table } if table == "missing" => {}
            other => wrong.push(format!(
                "{sql}\nwas refused as {other:?}, not as the table missing not found"
            )),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[test]
fn a_distance_in_the_where_of_a_write_is_refused_on_a_table_with_no_row() {
    let folder = support::folder("distance-in-a-write-no-row");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, r REAL, v VECTOR(4))",
    );
    let bound = params! { "q" => vec![0.5_f32; 4] };
    let writes = [
        "UPDATE docs SET r = 1.5 WHERE v <=> $q < 0.5",
        "DELETE FROM docs WHERE v <=> $q < 0.5",
    ];

    // With no row in the table and with one: the refusal of a statement does not depend on
    // what its table holds. Through the writer and inside a transaction, which stays usable.
    let mut wrong = Vec::new();
    for rows in [0_i64, 1] {
        if rows == 1 {
            support::run(
                &db,
                "INSERT INTO docs (id, r, v) VALUES (1, 0.25, [1.0, 0.0, 0.0, 0.0])",
            );
        }
        let position = support::watermark(&db);
        let tx = db.transaction().expect("begin");
        for sql in writes {
            let doors = [
                ("the writer", db.execute(sql, &bound)),
                ("a transaction", tx.execute(sql, &bound)),
            ];
            for (door, outcome) in doors {
                match outcome {
                    Err(error @ Error::DistanceInWriteNotSupported)
                        if error.message().contains("<=>") => {}
                    Err(other) => wrong.push(format!(
                        "{sql}\nwith {rows} rows, through {door}, was refused as {other:?}, not \
                         as a plan error that names <=>"
                    )),
                    Ok(result) => wrong.push(format!(
                        "{sql}\nwith {rows} rows, through {door}, was answered with {} rows \
                         affected, not refused",
                        result.rows_affected()
                    )),
                }
            }
        }
        // The transaction is as usable as before, and nothing was written.
        assert_eq!(support::int(&tx, "SELECT COUNT(*) FROM docs"), rows);
        tx.rollback();
        assert_eq!(support::watermark(&db), position, "with {rows} rows");
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM docs"), rows);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    assert_eq!(
        support::rows(&db, "SELECT id, r FROM docs"),
        [[Value::Int64(1), Value::Float64(0.25)]]
    );
}

/// Runs a statement with `$q` and `$p` bound, on the writer.
fn rows_of(db: &Database, sql: &str, q: &[f32], p: &[f32]) -> Vec<Vec<Value>> {
    let bound = params! { "q" => q.to_vec(), "p" => p.to_vec() };
    match db.execute(sql, &bound) {
        Ok(result) => result.rows().to_vec(),
        Err(error) => panic!("{sql}\nwas refused: {error:?}"),
    }
}

#[test]
fn a_distance_is_a_value_of_the_row_on_every_route() {
    let db = support::open(&support::folder("distance-on-every-route"));
    declare(&db, "docs", "");
    fill(&db, "docs", 1..=60);
    let (q, p) = (
        support::vector(1, DIMENSION),
        support::vector(37, DIMENSION),
    );
    // Each statement runs with the distance as its first sort key (a search) and written so that
    // no search can take it: the same rows in the same order, the same distances.
    for template in [
        "SELECT id, v <=> $q AS distance FROM docs ORDER BY {o} LIMIT 7",
        "SELECT id FROM docs WHERE tag < 20 ORDER BY {o} LIMIT 5 OFFSET 2",
        "SELECT id, v <=> $p AS other FROM docs WHERE v <=> $p < 0.9 ORDER BY {o}, id DESC LIMIT 5",
    ] {
        let by_search = rows_of(&db, &template.replace("{o}", "v <=> $q"), &q, &p);
        let by_scan = rows_of(&db, &template.replace("{o}", "(v <=> $q) + 0"), &q, &p);
        assert!(!by_search.is_empty(), "{template}\nfound nothing");
        assert!(
            by_search == by_scan,
            "{template}\nthe search gave {by_search:?} and the ordinary route {by_scan:?}"
        );
    }
}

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

/// A table `t` whose one VECTOR column `v` is declared `VECTOR(4)` and this text, as a statement.
fn with_vector(declared: &str) -> String {
    format!("CREATE TABLE t (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, v VECTOR(4) {declared})")
}

#[test]
fn the_index_clauses_are_read_checked_and_printed_back() {
    let folder = support::folder("index-clauses");
    let db = support::open(&folder);
    // Each column as it is declared, and the words its declaration prints back: a clause
    // that was not written is not printed, F32 is the silent quantization, and
    // MAX_PARTITIONS is printed for every column with a PARTITION_KEY.
    let columns: [(&str, &str); 5] = [
        (
            "a VECTOR(4) WITH (quantization = 'sq8')",
            "a VECTOR 4 WITH quantization = 'SQ8'",
        ),
        (
            "b VECTOR(4) WITH (quantization = 'F32') INDEXING_THRESHOLD 5000",
            "b VECTOR 4 INDEXING_THRESHOLD 5000",
        ),
        (
            "c VECTOR(4) PARTITION_KEY (ctx) SEARCH_MODE INDEXED \
             INDEXING_THRESHOLD 18446744073709551615 COMPACTION NONE",
            "c VECTOR 4 PARTITION_KEY ctx MAX_PARTITIONS 256 SEARCH_MODE INDEXED \
             INDEXING_THRESHOLD 18446744073709551615 COMPACTION NONE",
        ),
        (
            "d VECTOR(4) compaction (tombstone_percent = 100)",
            "d VECTOR 4 COMPACTION TOMBSTONE_PERCENT = 100",
        ),
        (
            "e VECTOR(4) COMPACTION (CHANGE_PERCENT = 1, TOMBSTONE_PERCENT = 100)",
            "e VECTOR 4 COMPACTION CHANGE_PERCENT = 1 TOMBSTONE_PERCENT = 100",
        ),
    ];
    let declared: Vec<&str> = columns.iter().map(|(declared, _)| *declared).collect();
    support::run(
        &db,
        &format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, {})",
            declared.join(", ")
        ),
    );
    let check = |printed: &str, state: &str| {
        for (declared, wanted) in columns {
            assert_printed(printed, declared, wanted, state);
        }
    };
    let printed = db.declaration("t").expect("the declaration");
    check(&printed, "as declared");

    // The printed text declares the same table in a new store.
    let db = reopened_as_printed(db, &folder, &printed);
    support::assert_roundtrips("index-clauses", &db, &["t"]);
}

#[test]
fn the_index_clauses_are_refused_by_kind() {
    let folder = support::folder("index-clauses-refused");
    let db = support::open(&folder);
    let fresh = support::watermark(&db);
    for (declared, key, bad, advice) in [
        (
            "WITH (quantization = 'SQ16')",
            "quantization",
            "SQ16",
            "'F32' or 'SQ8'",
        ),
        (
            "WITH (quantization = '')",
            "quantization",
            "",
            "'F32' or 'SQ8'",
        ),
        (
            "INDEXING_THRESHOLD 0",
            "INDEXING_THRESHOLD",
            "0",
            "1 to 18446744073709551615",
        ),
        (
            "INDEXING_THRESHOLD -1",
            "INDEXING_THRESHOLD",
            "-1",
            "1 to 18446744073709551615",
        ),
        (
            "INDEXING_THRESHOLD 18446744073709551616",
            "INDEXING_THRESHOLD",
            "18446744073709551616",
            "1 to 18446744073709551615",
        ),
        (
            "COMPACTION (CHANGE_PERCENT = 0)",
            "CHANGE_PERCENT",
            "0",
            "1 to 100",
        ),
        (
            "COMPACTION (CHANGE_PERCENT = 101)",
            "CHANGE_PERCENT",
            "101",
            "1 to 100",
        ),
        (
            "COMPACTION (TOMBSTONE_PERCENT = -5)",
            "TOMBSTONE_PERCENT",
            "-5",
            "1 to 100",
        ),
        (
            "COMPACTION (CHANGE_PERCENT = 20, TOMBSTONE_PERCENT = 0)",
            "TOMBSTONE_PERCENT",
            "0",
            "1 to 100",
        ),
    ] {
        let sql = with_vector(declared);
        let error = support::refusal(&db, &sql);
        assert!(error.help()[0].contains(advice), "{sql}: {error}");
        match error {
            Error::InvalidVectorOption {
                index,
                option,
                value,
                ..
            } => {
                assert_eq!(*index, column("t", "v"), "{sql}");
                assert_eq!((option, value.as_str()), (key, bad), "{sql}");
            }
            other => panic!("{sql}: {other:?}"),
        }
    }
    // What no version reads is refused by its name, and the sentence says what to write instead.
    let tuning = |name: &str| {
        format!(
            "{name} (...) is not part of this library: the index sizes its own groups and measures \
             how far a search scans; leave it out; for the true nearest rows write USE VECTOR EXACT or \
             SEARCH_MODE EXACT; to move the size from which AUTO uses the index write \
             INDEXING_THRESHOLD; to bound how far a search scans write PROBES n"
        )
    };
    for (declared, sentence) in [
        (
            "WITH (quantization = 'SQ4')",
            "WITH (quantization = 'SQ4') is not part of this library; write 'SQ8' to store one \
             byte a component, or leave the clause out to store each vector as given"
                .to_owned(),
        ),
        (
            "IVF (LISTS = 16, PROBES = 4, REFINE_FACTOR = 2)",
            tuning("IVF"),
        ),
        (
            "SEARCH (TARGET_ACCURACY = 0.95, EXPECTED_VECTORS = 1000000)",
            tuning("SEARCH"),
        ),
    ] {
        let sql = with_vector(declared);
        match support::refusal(&db, &sql) {
            error @ Error::Sq4NotSupported => assert_eq!(error.to_string(), sentence, "{sql}"),
            error @ Error::IndexOptionsNotSupported { .. } => {
                assert_eq!(error.to_string(), sentence, "{sql}")
            }
            other => panic!("{sql}\nwas not refused by name: {other:?}"),
        }
    }
    assert!(
        support::names(&db).is_empty(),
        "a refused statement declared"
    );
    assert_eq!(support::watermark(&db), fresh);
}

#[test]
fn a_numbered_select_checks_the_distance_before_reading_even_an_empty_table() {
    let folder = support::folder("check-numbered-distance");
    let db = support::open(&folder);
    support::declare_docs(&db, 2, "");
    let reader = support::open_reader(&folder, None);
    let sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS n FROM docs ORDER BY v <=> $q LIMIT 1";
    let check = |sql, q: &[f32]| refused_at_every_door(&db, &reader, sql, q);
    assert!(matches!(
        check(sql, &[1.0]),
        Error::VectorIndexDimensionMismatch { index, expected: 2, actual: 1 }
            if index == column("docs", "v")
    ));
    assert!(matches!(
        check(sql, &[1.0, f32::NAN]),
        Error::InvalidVectorValue { index, position: 1, .. } if index == column("docs", "v")
    ));
    assert!(matches!(
        check(&sql.replace("v <=>", "tag <=>"), &[1.0, 0.0]),
        Error::UnknownVectorIndex { index } if index == column("docs", "tag")
    ));
}

#[test]
fn an_indexed_search_names_the_first_clause_that_stops_it() {
    use contextdb::NotASearch::{Distinct, From, GroupBy, Join, Limit, OrderBy, RowNumber, Union};
    let db = support::open(&support::folder("first-search-refusal"));
    support::declare_docs(&db, 2, "");
    for (select, expected, words) in [
        (
            "SELECT a.id FROM docs a JOIN docs b ON a.id = b.id UNION SELECT id FROM docs",
            Join,
            "has a JOIN",
        ),
        (
            "SELECT id FROM docs GROUP BY id UNION SELECT id FROM docs",
            Union,
            "has a UNION",
        ),
        (
            "SELECT DISTINCT id FROM docs GROUP BY id",
            GroupBy,
            "has GROUP BY",
        ),
        (
            "SELECT DISTINCT ROW_NUMBER() OVER (ORDER BY id) AS n FROM docs",
            Distinct,
            "has DISTINCT",
        ),
        (
            "SELECT ROW_NUMBER() OVER (ORDER BY id) AS n FROM docs",
            RowNumber,
            "has ROW_NUMBER()",
        ),
        (
            "SELECT id FROM docs ORDER BY v <=> [1,0] DESC",
            OrderBy,
            "does not begin its ORDER BY with column <=> vector, nearest first",
        ),
        (
            "SELECT id FROM (SELECT id,v FROM docs) d ORDER BY v <=> [1,0]",
            Limit,
            "has no LIMIT",
        ),
        (
            "WITH d AS (SELECT id,v FROM docs) SELECT id FROM d ORDER BY v <=> [1,0]",
            From,
            "names no table of the store in FROM",
        ),
    ] {
        let limit = if expected == From { " LIMIT 1" } else { "" };
        let sql = format!("{select} USE VECTOR INDEXED{limit}");
        let error = support::refusal(&db, &sql);
        assert!(
            matches!(error, Error::NotAVectorSearch { clause: "USE VECTOR INDEXED", because }
            if because == expected),
            "{sql}: {error:?}"
        );
        let message = format!(
            "USE VECTOR INDEXED needs a search for the nearest rows of one table, and this SELECT {words}"
        );
        assert!(error.to_string().starts_with(&message), "{sql}: {error}");
    }
}

#[test]
fn declaring_a_function_needs_no_room_to_explain_its_inner_search() {
    let db = support::open(&support::folder("function-inner-search"));
    support::declare_docs(&db, 2, "PARTITION_KEY(ctx)");
    let tx = db.transaction().unwrap();
    support::insert_docs(&tx, 1..=256, 2, |n| format!("{n:02000}"));
    tx.commit().unwrap();
    db.set_memory_limit(db.memory_used().unwrap() + (4 << 20))
        .unwrap();

    let query = "SELECT (SELECT id FROM docs ORDER BY v <=> [1,0] LIMIT 1)";
    assert!(matches!(
        db.explain(query),
        Err(Error::MemoryLimitExceeded {
            operation: "explanation",
            ..
        })
    ));
    support::run(&db, &format!("CREATE FUNCTION nearest AS '{query}'"));
}

#[test]
fn a_search_inside_another_statement_gets_the_same_refusal() {
    let db = support::open(&support::folder("nested-search-refusal"));
    support::declare_docs(&db, 2, "");
    let select = "SELECT id FROM docs ORDER BY v <=> [1,0] USE VECTOR INDEXED";
    for sql in [
        format!("EXPLAIN {select}"),
        format!("CREATE FUNCTION nearest AS '{select}'"),
        format!("SELECT id FROM docs WHERE id IN ({select})"),
        format!("DELETE FROM docs WHERE id IN ({select})"),
        format!("WITH d AS ({select}) SELECT id FROM d"),
    ] {
        let error = support::refusal(&db, &sql);
        assert!(
            matches!(
                error,
                Error::NotAVectorSearch {
                    clause: "USE VECTOR INDEXED",
                    because: contextdb::NotASearch::Limit
                }
            ),
            "{sql}: {error:?}"
        );
    }
}

#[test]
fn a_ranked_join_is_refused_for_the_join() {
    let db = support::open(&support::folder("ranked-join"));
    support::declare_docs(&db, 2, "");
    let sql = "SELECT d.id FROM docs d JOIN docs a ON a.id = d.id \
               ORDER BY d.v <=> [1,0] USE RANK score LIMIT 1";
    let error = support::refusal(&db, sql);
    assert!(
        matches!(
            error,
            Error::NotAVectorSearch {
                clause: "USE RANK",
                because: contextdb::NotASearch::Join
            }
        ),
        "{error:?}"
    );
}

#[test]
fn a_search_in_a_graph_filter_or_column_reports_its_missing_limit() {
    let db = support::open(&support::folder("graph-search-limit"));
    support::declare_docs(&db, 2, "");
    support::run(
        &db,
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
                       target_id UUID NOT NULL, edge_type TEXT NOT NULL)",
    );
    for clause in ["USE VECTOR INDEXED", "USE RANK score"] {
        let select = format!("SELECT id FROM docs ORDER BY v <=> [1,0] {clause}");
        let graph = "edges MATCH (a)-[:LINKS]->(b)";
        for sql in [
            format!(
                "SELECT b_id FROM GRAPH_TABLE({graph} WHERE 1 IN ({select}) COLUMNS (b.id AS b_id))"
            ),
            format!("SELECT n FROM GRAPH_TABLE({graph} COLUMNS (({select}) AS n))"),
        ] {
            let error = support::refusal(&db, &sql);
            let right = match error {
                Error::NotAVectorSearch {
                    clause: "USE VECTOR INDEXED",
                    because: contextdb::NotASearch::Limit,
                } => clause == "USE VECTOR INDEXED",
                Error::UseRankRequiresLimit => clause == "USE RANK score",
                _ => false,
            };
            assert!(right, "{sql}: {error:?}");
        }
    }
}
