// ---- vectors ----

/// The numbers in a vector of the two tests below.
const DIMENSION: usize = 16;

/// Each row of `docs` has an edge from one node to its own, committed with the row.
fn edge(on: &impl Run, n: i64) {
    let sql = "INSERT INTO edges VALUES ($n, $a, $b, 'E')";
    let (a, b) = (support::context(0), support::context(n as u128));
    on.run(sql, &params! { "n" => n, "a" => a, "b" => b })
        .unwrap();
}

/// A closed store with sealed and pending rows, half of each under `c0` and half under `c1`.
fn store_with_vectors(name: &str, sealed: i64, pending: std::ops::RangeInclusive<i64>) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, "PARTITION_KEY (ctx)");
    support::run(
        &db,
        "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT)",
    );
    for numbers in [1..=sealed, pending] {
        let tx = db.transaction().expect("begin");
        numbers.clone().for_each(|n| edge(&tx, n));
        support::insert_docs(&tx, numbers, DIMENSION, |n| format!("c{}", n % 2));
        tx.commit().expect("commit");
        // The first batch is sealed before the rest arrive.
        if support::int(&db, "SELECT COUNT(*) FROM docs") == sealed {
            assert_eq!(support::seal_all(&db), sealed as u64);
        }
    }
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    support::close(db);
    folder
}

/// Asserts that every search of `docs` returns exactly what its rows call for: everything and
/// each context, ten rows and more rows than there are, for three vectors. Returns the rows.
fn searches_agree(db: &Database, state: &str) -> Vec<Vec<Value>> {
    let stored = support::stored(db, "SELECT id, ctx, tag, v FROM docs ORDER BY id");
    let queries = [
        support::vector(98_001, DIMENSION),
        support::vector(98_002, DIMENSION),
        support::vector(150, DIMENSION),
    ];
    for query in &queries {
        for ctx in [None, Some("c0"), Some("c1"), Some("new"), Some("newer")] {
            let filter = ctx.map(|ctx| format!("ctx = '{ctx}'"));
            for k in [10, 1000] {
                let passes = |row: &[Value]| ctx.is_none_or(|ctx| row[1] == support::text(ctx));
                let wanted = stored.nearest(passes, query, k);
                let sql = support::nearest_sql("docs", "v", filter.as_deref(), k);
                support::assert_nearest(db, &sql, query, &wanted, state);
            }
        }
    }
    stored.rows().to_vec()
}

#[test]
fn a_kill_at_any_storage_call_of_a_seal_leaves_every_vector_found() {
    if let Some(role) = support::role() {
        return one_seal(role);
    }
    let test = "a_kill_at_any_storage_call_of_a_seal_leaves_every_vector_found";
    // Learn and replay every cut from identical closed bytes: even a verification open can
    // change the physical metadata that the next sealing cycle has to maintain.
    let store = store_with_vectors("kill-seal-source", 40, 101..=160);
    let rows = searches_agree(&support::open(&store), "before the cycle");
    assert_eq!(rows.len(), 100);
    let folder = support::folder("kill-seal-count");
    fs::copy(store.join("data"), folder.join("data"))
        .expect("copy the closed store to count calls");
    let (begins, calls, lines) = learned(test, "sealer", &folder, Some("sealing"));
    assert!(
        lines.iter().any(|line| line == "sealed 60 0"),
        "one cycle was to seal the 60 pending vectors: {lines:?}"
    );
    assert!(
        calls > begins,
        "a cycle that sealed 60 vectors made no write and no sync"
    );

    for_each_stop(
        test,
        "sealer",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let returned = before.iter().any(|line| line.starts_with("sealed "));

            // The store opens with nothing to mend, every row is there, and every search finds
            // exactly the vectors of those rows, whether the seal's commit is there or not.
            let db = support::open(folder);
            let state = format!("killed at storage call {k} of a seal");
            db.verify().expect("every vector record has its row");
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows of docs"
            );
            // Each partition seals in its own save. A completed run saved both.
            let sealed = support::seal_all(&db);
            db.verify().expect("every vector record has its row");
            assert!(
                sealed == 0 || matches!(sealed, 30 | 60) && !returned,
                "{state}: the next cycles sealed {sealed} vectors; the killed cycle had {}returned",
                if returned { "" } else { "not " }
            );
            let report = db.step_background_work().expect("one more cycle").vector;
            assert_eq!(
                (
                    count(report.maintenance_vectors_done),
                    count(report.maintenance_vectors_remaining)
                ),
                (0, 0),
                "{state}: a cycle after the sealing was finished"
            );
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows after sealing"
            );
        },
    );
}

/// Runs one maintenance cycle. Announces `sealing <n>` with the storage calls made so far when
/// the cycle is about to begin, `sealed <done> <remaining>` when it has returned, and
/// `calls <total>` once the store is closed.
fn one_seal(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("sealing {}", calls.load(Ordering::SeqCst)));
    let report = db
        .finish_background_work()
        .expect("seal both partitions")
        .vector;
    support::say(format!(
        "sealed {} {}",
        count(report.maintenance_vectors_done),
        count(report.maintenance_vectors_remaining)
    ));
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together() {
    if let Some(role) = support::role() {
        if role.name == "expiry" {
            let (db, calls) = open_stopping(&role);
            support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
            assert_eq!(db.step_background_work().unwrap().expired_rows, Some(20));
            support::say("committed");
            support::close(db);
            return support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
        }
        return one_commit_of_vectors(role);
    }
    let test = "a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together";
    // The rows before the commit, from a store nothing was done to, and the rows after it,
    // from a run of the commit to its end, which also tells which storage calls are its own.
    let untouched = store_with_vectors("kill-vectors-before", 40, 101..=160);
    let before = searches_agree(&support::open(&untouched), "before the commit");
    let folder = store_with_vectors("kill-vectors-count", 40, 101..=160);
    let (begins, calls, _) = learned(test, "writer", &folder, Some("committing"));
    assert!(
        calls > begins,
        "a commit of thirty vectors made no write and no sync"
    );
    let after = searches_agree(&support::open(&folder), "after the commit");
    assert_eq!((before.len(), after.len()), (100, 128));

    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        untouched,
        |k, folder, told| {
            let returned = told.iter().any(|line| line == "committed");

            // The rows are those of before the commit or those of after it, and the searches
            // answer from the vectors of exactly those rows: never rows of one and vectors of the
            // other. A commit that had returned is there.
            let db = support::open(folder);
            let state = format!("killed at storage call {k} of a commit of vectors");
            let rows = searches_agree(&db, &state);
            let walk = "SELECT COUNT(*) FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) COLUMNS (b.id AS b_id))";
            let orphans = "SELECT COUNT(*) FROM edges WHERE id NOT IN (SELECT id FROM docs)";
            let reach = (support::int(&db, walk), support::int(&db, orphans));
            assert_eq!(reach, (rows.len() as i64, 0), "{state}: edges");
            assert!(
                rows == after || rows == before && !returned,
                "{state}: {} rows are there, of neither state or of the wrong one; the commit had \
             {}returned",
                rows.len(),
                if returned { "" } else { "not " }
            );
            // The store goes on from there: what waits is sealed, and the answers stay.
            support::seal_all(&db);
            db.verify().expect("every vector record has its row");
            assert!(
                searches_agree(&db, &state) == rows,
                "{state}: the rows after sealing"
            );
        },
    );
    let store = |name: &str| {
        let folder = store_with_vectors(name, 10, 150..=159);
        let db = support::open(&folder);
        support::insert_docs(&db, 300..=300, DIMENSION, |_| "c0".to_owned());
        support::run(&db, "ALTER TABLE docs SET RETAIN 10 SECONDS");
        support::run(&db, "ALTER TABLE docs ADD COLUMN expires TIMESTAMP EXPIRES");
        support::run(&db, "ALTER TABLE docs ADD COLUMN body TEXT");
        db.execute(
            "UPDATE docs SET expires = $due, body = $body WHERE id < 300",
            &params! { "due" => Value::Timestamp(-1), "body" => support::letters(7, 4000) },
        )
        .unwrap();
        db.execute(
            "UPDATE docs SET expires = $pin WHERE id = 300",
            &params! { "pin" => Value::Timestamp(i64::MAX) },
        )
        .unwrap();
        support::run(&db, "CREATE INDEX by_body ON docs (body)");
        support::run(&db, "CREATE INDEX by_context ON docs (ctx)");
        support::run(&db, "ALTER TABLE docs SET MAINTAIN COUNT (ctx)");
        support::close(db);
        folder
    };
    let folder = store("kill-expiry-count");
    let (begins, calls, _) = learned(test, "expiry", &folder, Some("committing"));
    assert!(calls > begins, "expiry made no durable commit");
    let body = vec![Value::Text(support::letters(7, 4000))];
    for_each_stop(
        test,
        "expiry",
        begins + 1..=calls,
        store("kill-expiry-source"),
        |k, folder, told| {
            let db = support::open(folder);
            let rows = searches_agree(&db, &format!("expiry kill {k}"));
            let returned = told.iter().any(|line| line == "committed");
            assert!(rows.len() == 1 || rows.len() == 21 && !returned);
            assert_eq!(rows.last().unwrap()[0], Value::Int64(300));
            db.verify()
                .expect("expiry keeps rows, counts, indexes, large values and vectors together");
            let bodies = support::rows(&db, "SELECT body FROM docs WHERE body IS NOT NULL");
            assert_eq!(bodies.len(), rows.len() - 1);
            assert!(bodies.iter().all(|row| row == &body));
        },
    );
}

/// In one transaction adds rows 301 to 330, a third of them under a context that has rows and
/// the rest under two that have none; changes the vector of a sealed row and of a pending row;
/// deletes one of each; and moves a sealed row to one of the new contexts. Announces
/// `committing <n>` with the storage calls made so far when the commit is about to begin,
/// `committed` when it has returned, and `calls <total>` once the store is closed.
fn one_commit_of_vectors(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    let tx = db.transaction().expect("begin");
    (301..=330).for_each(|n| edge(&tx, n));
    support::insert_docs(&tx, 301..=330, DIMENSION, |n| {
        ["c0", "new", "newer"][(n % 3) as usize].to_owned()
    });
    for id in [5_i64, 150] {
        tx.execute(
            "UPDATE docs SET v = $v WHERE id = $id",
            &params! { "id" => id, "v" => support::vector(98_100 + id, DIMENSION) },
        )
        .expect("change a vector");
    }
    support::run(&tx, "DELETE FROM docs WHERE id = 6");
    support::run(&tx, "DELETE FROM docs WHERE id = 151");
    support::run(&tx, "DELETE FROM edges WHERE id IN (6, 151)");
    support::run(&tx, "UPDATE docs SET ctx = 'new' WHERE id = 7");
    support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
    tx.commit().expect("commit");
    support::say("committed");
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}
