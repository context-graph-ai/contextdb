const DIMENSION: usize = 16;

/// The clause under which a partition of 2,000 rows is cut into groups.
const GROUPED: &str = "INDEXING_THRESHOLD 1000";

/// Question `j`: a vector near one of the eight directions the rows are scattered around.
fn question(j: i64) -> Vec<f32> {
    support::gathered(50_000 + j, DIMENSION)
}

fn all(_: &[Value]) -> bool {
    true
}

fn gathered(n: i64) -> Vec<f32> {
    support::gathered(n, DIMENSION)
}

fn lists(partition: &support::Shown) -> Value {
    support::field(partition, "lists").clone()
}

/// The bytes the first vector index holds on disk.
fn index_bytes(db: &contextdb::Database) -> i64 {
    let index = support::shown(db, "SHOW VECTOR_INDEXES").remove(0);
    support::whole(&index, "durable_index_bytes")
}

/// The test of a stored row that `tag = 7 AND id <= upto` makes.
fn tagged(upto: i64) -> impl Fn(&[Value]) -> bool + Copy {
    move |row: &[Value]| matches!((&row[0], &row[2]), (Value::Int64(id), Value::Int64(7)) if *id <= upto)
}

/// The groups of each partition, in the order SHOW VECTOR_PARTITIONS lists them.
fn grouped(db: &contextdb::Database) -> Vec<Value> {
    support::shown(db, "SHOW VECTOR_PARTITIONS")
        .iter()
        .map(lists)
        .collect()
}

#[test]
fn an_indexed_search_does_fewer_distance_evaluations_than_exact() {
    let (_, db) = support::built("indexed-fewer-evaluations", DIMENSION, GROUPED, 2000);
    assert_eq!(lists(&support::the_partition(&db)), Value::Int64(45));
    let stored = support::stored(&db, support::DOCS);
    let (mut work, mut found) = (0, 0);
    for j in 0..20 {
        let query = question(j);
        let wanted = stored.nearest(all, &query, 10);
        let sql = support::by_mode(None, "EXACT", 10);
        let exact = support::assert_nearest(&db, &sql, &query, &wanted, "EXACT");
        let indexed = support::answer(&db, &support::by_mode(None, "INDEXED", 10), &query);
        let what = format!("INDEXED, question {j}");
        let answer = support::assert_sound(&indexed, &stored, all, &query, 10, &what);
        work += indexed.distance_evaluations();
        found += answer.iter().filter(|near| wanted.contains(near)).count();
        assert!(
            indexed.distance_evaluations() < exact.distance_evaluations(),
            "{what}: {} distance evaluations, EXACT {}",
            indexed.distance_evaluations(),
            exact.distance_evaluations()
        );
    }
    // A key range that lets half the rows through: every question still finds EXACT's ten rows.
    let half = |row: &[Value]| matches!(row[0], Value::Int64(id) if id <= 1000);
    for j in 0..20 {
        let query = question(j);
        let wanted = stored.nearest(half, &query, 10);
        let exact = support::answer(
            &db,
            &support::by_mode(Some("id <= 1000"), "EXACT", 10),
            &query,
        );
        for mode in ["INDEXED", "AUTO"] {
            let sql = support::by_mode(Some("id <= 1000"), mode, 10);
            let found = support::assert_nearest(&db, &sql, &query, &wanted, mode);
            let less = found.distance_evaluations() < exact.distance_evaluations();
            assert!(mode == "AUTO" || less, "INDEXED does less work than EXACT");
        }
    }
    // A plain search follows the column's mode; a cursor opened before the ALTER keeps its own,
    // and a session's next statement takes the new one.
    let (plain, query) = (support::by_mode(None, "", 10), question(0));
    let session = db.read_session(Default::default()).unwrap();
    let evals =
        |on: &dyn support::Run, sql: &str| support::answer(&on, sql, &query).distance_evaluations();
    let exact = evals(&db, &support::by_mode(None, "EXACT", 10));
    let before = evals(&session, &plain);
    let mut cursor = session
        .open_cursor(&plain, &params! { "q" => query.clone() })
        .unwrap();
    support::run(&db, "ALTER TABLE docs ALTER COLUMN v SET SEARCH_MODE EXACT");
    assert_eq!(evals(&db, &plain), exact, "a plain search is EXACT's work");
    assert_eq!(
        evals(&session, &plain),
        exact,
        "the session's next statement"
    );
    let opened = cursor.fetch(None).unwrap().distance_evaluations();
    assert_eq!(
        opened, before,
        "the cursor opened before keeps the older mode"
    );
    assert!(before < exact, "the older mode does less");
    // The root's recall: at least 95 in 100 of EXACT's 200 rows, in less than EXACT's work.
    assert!(
        found * 100 >= 200 * 95,
        "INDEXED found {found} of EXACT's 200 rows in {work} evaluations"
    );
}

#[test]
fn a_column_below_its_size_pays_nothing_and_is_searched_whole() {
    let (_, db) = support::built("below-its-size", DIMENSION, "", 2000);
    // The three modes return the reference answer, and INDEXED does EXACT's work.
    let agree = |k: usize, rows: usize, state: &str| {
        let stored = support::stored(&db, support::DOCS);
        for j in 0..3 {
            let query = question(j);
            let wanted = stored.nearest(all, &query, k);
            assert_eq!(wanted.len(), rows, "{state}");
            let work = ["EXACT", "AUTO", "INDEXED"].map(|mode| {
                let sql = support::by_mode(None, mode, k);
                support::assert_nearest(&db, &sql, &query, &wanted, state).distance_evaluations()
            });
            assert_eq!(
                work[2], work[0],
                "{state}: INDEXED's evaluations and EXACT's"
            );
        }
    };
    assert_eq!(lists(&support::the_partition(&db)), Value::Null);
    assert_eq!(index_bytes(&db), 0);
    agree(10, 10, "2,000 rows sealed");

    // A fifth of the rows leave their slots: the one build such a column gets drops them.
    assert_eq!(
        support::run(&db, "DELETE FROM docs WHERE tag < 10").rows_affected(),
        400
    );
    support::index_all(&db);
    let partition = support::the_partition(&db);
    assert_eq!(support::whole(&partition, "tombstones"), 0);
    assert_eq!(lists(&partition), Value::Int64(1));
    assert_eq!(
        index_bytes(&db),
        28 + 4 * 16,
        "the record of an IVF of one group, with its reach"
    );
    agree(10, 10, "a fifth deleted");
    agree(5000, 1600, "a LIMIT above the rows that are left");
}

#[test]
fn indexed_is_served_at_every_size() {
    let (_, db) = vecsearch::docs("indexed-every-size", DIMENSION, GROUPED);
    let query = question(0);
    let sql = support::by_mode(None, "INDEXED", 10);
    let mut next = 1;
    for upto in [1, 10, 1999] {
        support::load_docs(&db, next..=upto, "a", gathered);
        next = upto + 1;
        // With no IVF the answer is the exact one.
        let wanted = support::stored(&db, support::DOCS).nearest(all, &query, 10);
        let state = format!("{upto} rows and no cycle");
        support::assert_nearest(&db, &sql, &query, &wanted, &state);
    }
    support::index_all(&db);
    assert_eq!(lists(&support::the_partition(&db)), Value::Int64(45));
    let stored = support::stored(&db, support::DOCS);
    let result = support::answer(&db, &sql, &query);
    support::assert_sound(&result, &stored, all, &query, 10, "1,999 rows grouped");
}

/// One partition built and one given 200 rows since the last cycle, which is twice the
/// 100 a column of these clauses may have outside an IVF. `indexed` is how the search
/// asks for the index: `INDEXED`, or nothing on a column declared so.
fn refused_whole_while_one_partition_is_behind(name: &str, clauses: &str, indexed: &str) {
    let (_, db) = support::built(name, DIMENSION, clauses, 200);
    support::load_docs(&db, 201..=400, "b", gathered);
    let query = question(1);
    let both = support::by_mode(None, indexed, 10);
    let before = support::watermark(&db);
    let refused = support::search(&db, &both, &query);
    support::assert_indexed_refused(refused, support::NOT_BUILT, name);
    assert_eq!(support::watermark(&db), before, "{name}: a refused search");

    let stored = support::stored(&db, support::DOCS);
    let in_a = |row: &[Value]| row[1] == support::text("a");
    let alone = support::by_mode(Some("ctx = 'a'"), indexed, 10);
    let result = support::answer(&db, &alone, &query);
    support::assert_sound(
        &result,
        &stored,
        in_a,
        &query,
        10,
        "the built partition alone",
    );
    let wanted = stored.nearest(all, &query, 10);
    let sql = support::by_mode(None, "EXACT", 10);
    support::assert_nearest(&db, &sql, &query, &wanted, "EXACT");
    // AUTO searches the built partition as INDEXED does and the other exactly: ten rows with
    // their true distances, nearest first, and of the partition with no IVF every row
    // nearer than the last of them.
    let result = support::answer(&db, &support::by_mode(None, "AUTO", 10), &query);
    let answer = support::assert_sound(&result, &stored, all, &query, 10, "AUTO over both");
    for near in stored.nearest(in_b, &query, 10) {
        assert!(
            near.distance >= answer[9].distance || answer.contains(&near),
            "{name}: AUTO left out {near:?} of the partition it searches exactly; it answered \
             {answer:?}"
        );
    }

    support::index_all(&db);
    let result = support::answer(&db, &both, &query);
    support::assert_sound(&result, &stored, all, &query, 10, "after the cycles");
}

#[test]
fn indexed_is_refused_whole_when_one_partition_is_behind() {
    refused_whole_while_one_partition_is_behind(
        "behind-use-vector",
        "PARTITION_KEY (ctx) INDEXING_THRESHOLD 100",
        "INDEXED",
    );
    refused_whole_while_one_partition_is_behind(
        "behind-declared",
        "PARTITION_KEY (ctx) SEARCH_MODE INDEXED INDEXING_THRESHOLD 100",
        "",
    );
}

/// The answers and the counted work of one statement under AUTO and under EXACT.
fn auto_and_exact(
    db: &contextdb::Database,
    filter: Option<&str>,
    query: &[f32],
) -> [QueryResult; 2] {
    ["AUTO", "EXACT"].map(|mode| support::answer(db, &support::by_mode(filter, mode, 10), query))
}

/// AUTO finds what EXACT finds, by the same distance evaluations.
fn auto_is_exact(db: &contextdb::Database, filter: Option<&str>, query: &[f32]) {
    let [auto, exact] = auto_and_exact(db, filter, query);
    assert_eq!(
        support::found(&auto, "AUTO"),
        support::found(&exact, "EXACT")
    );
    assert_eq!(auto.distance_evaluations(), exact.distance_evaluations());
}

#[test]
fn auto_uses_ivfs_from_indexing_threshold_on() {
    // Two built partitions of 1,200 under INDEXING_THRESHOLD 2000: the count is over the selected
    // partitions together.
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 2000";
    let (_, db) = support::built("auto-threshold", DIMENSION, clauses, 1200);
    support::load_docs(&db, 1201..=2400, "b", gathered);
    support::index_all(&db);
    assert_eq!(grouped(&db), [Value::Int64(35), Value::Int64(35)]);
    let stored = support::stored(&db, support::DOCS);
    let query = question(2);
    auto_is_exact(&db, Some("ctx = 'a'"), &query);
    let [auto, exact] = auto_and_exact(&db, None, &query);
    support::assert_sound(&auto, &stored, all, &query, 10, "AUTO over 2,400");
    assert!(
        auto.distance_evaluations() < exact.distance_evaluations(),
        "AUTO over 2,400 vectors did {} distance evaluations, EXACT {}",
        auto.distance_evaluations(),
        exact.distance_evaluations()
    );
    let show = "SHOW VECTOR_PARTITIONS";
    let before = support::shown(&db, show);
    let sql = "ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD 3000";
    support::run(&db, sql);
    assert_eq!(support::shown(&db, show), before, "no cycle: rebuilt");

    // A column below its declared size stays ungrouped however many cycles run: 1,000 rows
    // under INDEXING_THRESHOLD 50000 are not 50,000, though one partition holds a hundredth of it.
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 50000";
    let (_, db) = support::built("auto-below-declared", DIMENSION, clauses, 400);
    support::load_docs(&db, 401..=1000, "b", gathered);
    for _ in 0..3 {
        support::index_all(&db);
    }
    assert_eq!(grouped(&db), [Value::Null, Value::Null]);
    assert_eq!(index_bytes(&db), 0);

    // With no INDEXING_THRESHOLD the number in force is 100,000: a partition of 1,200 stays
    // ungrouped, and AUTO over it is EXACT.
    let (_, db) = support::built("auto-undeclared", DIMENSION, "", 1200);
    let index = support::shown(&db, "SHOW VECTOR_INDEXES").remove(0);
    assert_eq!(
        support::field(&index, "declared_indexing_threshold"),
        &Value::Null
    );
    assert_eq!(
        support::whole(&index, "effective_indexing_threshold"),
        100_000
    );
    assert_eq!(lists(&support::the_partition(&db)), Value::Null);
    assert_eq!(index_bytes(&db), 0);
    auto_is_exact(&db, None, &query);
}

/// The mandatory cell of 10,000 vectors in one partition: AUTO takes its IVF and compares
/// fewer vectors than EXACT, and answers ten rows with their true distances.
/// Left to the release run by `.config/nextest.toml`.
#[test]
fn auto_over_ten_thousand_vectors_in_one_partition_does_fewer_evaluations_than_exact() {
    let (_, db) = support::built("auto-ten-thousand", DIMENSION, GROUPED, 10_000);
    let plan = db.explain(&support::by_mode(None, "AUTO", 10)).unwrap();
    let plan = plan.to_string();
    assert!(plan.lines().any(|l| l.trim() == "route: indexed"), "{plan}");
    let (stored, query) = (support::stored(&db, support::DOCS), question(3));
    let [auto, exact] = auto_and_exact(&db, None, &query);
    support::assert_sound(&auto, &stored, all, &query, 10, "AUTO over 10,000");
    let (auto, exact) = (auto.distance_evaluations(), exact.distance_evaluations());
    assert!(
        auto < exact,
        "AUTO did {auto} distance evaluations, EXACT {exact}"
    );
}

#[test]
fn auto_follows_the_threshold_in_force_and_indexed_does_not() {
    let (_, db) = support::built("auto-threshold-set", DIMENSION, GROUPED, 2000);
    let query = question(2);
    let ask = |mode: &str| {
        let sql = support::by_mode(None, mode, 10);
        let result = support::answer(&db, &sql, &query);
        (support::found(&result, mode), result.distance_evaluations())
    };
    let set = |to: &str| {
        let sql = format!("ALTER TABLE docs ALTER COLUMN v SET INDEXING_THRESHOLD {to}");
        support::run(&db, &sql);
    };
    let (indexed, exact) = (ask("INDEXED"), ask("EXACT"));
    assert!(indexed.1 < exact.1 && ask("AUTO").1 < exact.1);
    set("50000");
    assert_eq!(ask("AUTO"), exact, "AUTO is EXACT above the size");
    assert_eq!(ask("INDEXED"), indexed, "INDEXED ignores it");
    set("1000");
    assert!(ask("AUTO").1 < exact.1, "AUTO is indexed again");
    set("DEFAULT");
    assert_eq!(ask("AUTO"), exact, "the default puts it back");
}

#[test]
fn auto_searches_each_partition_by_what_its_ivf_saves() {
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000";
    let (_, db) = support::built("auto-each-partition", DIMENSION, clauses, 2000);
    // Five pending rows under another context, nearer the question than any row of the first.
    let query = question(3);
    support::load_docs(&db, 9001..=9005, "b", |n| nearer(&query, n));
    let stored = support::stored(&db, support::DOCS);
    let [auto, _] = auto_and_exact(&db, None, &query);
    let answer = support::assert_sound(&auto, &stored, all, &query, 10, "AUTO over both");
    let pending = |near: &&support::Near| matches!(near.key, Value::Int64(id) if id > 9000);
    assert_eq!(answer.iter().filter(pending).count(), 5, "{answer:?}");
    let wanted = stored.nearest(all, &query, 10);
    let found = answer.iter().filter(|near| wanted.contains(near)).count();
    assert_eq!(found, 10, "every one of the ten nearest");
    support::run(&db, "DROP TABLE docs");
    support::declare_docs(&db, 4, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 4");
    support::load_docs(&db, 1..=20, "a", |n| support::vector(n, 4));
    support::index_all(&db);
    support::load_docs(&db, 21..=25, "b", |n| support::vector(n, 4));
    support::run(&db, "UPDATE docs SET tag = 99 WHERE id >= 24");
    support::cycle(&db);
    let [auto, exact] = auto_and_exact(&db, Some("tag = 99"), &support::vector(3, 4));
    let same = support::found(&auto, "AUTO") == support::found(&exact, "EXACT");
    assert!(same, "AUTO answers as EXACT");
    let b = &support::shown(&db, "SHOW VECTOR_PARTITIONS")[1];
    assert_eq!(support::word(b, "availability_reason"), "none");
    let column = &support::shown(&db, "SHOW VECTOR_INDEXES")[0];
    assert_eq!(support::whole(column, "unavailable_partitions"), 0);
}

/// A vector a thousandth of the way from the question `q` to row `n`'s: nearer it than any row.
fn nearer(q: &[f32], n: i64) -> Vec<f32> {
    let moved = support::vector(n, DIMENSION);
    q.iter().zip(moved).map(|(q, m)| q + 0.001 * m).collect()
}

/// The answer rows and both work counters.
fn answer_with_work(result: &QueryResult) -> (&[Vec<Value>], u64, u64) {
    (
        result.rows(),
        result.rows_examined(),
        result.distance_evaluations(),
    )
}

/// A find's units: rows read and distances evaluated.
fn work(found: &QueryResult) -> u64 {
    found.rows_examined() + found.distance_evaluations()
}

/// Five rows nearer the question than any of 2,000 under a second partition: named in either
/// order the two give the same rows for the same work, and a find of the first counts the same
/// whatever the second holds.
#[test]
fn two_partitions_give_the_same_rows_and_work_in_either_order() {
    let db = support::open(&support::folder("either-order"));
    support::run(&db, "CREATE TABLE bonus (id INTEGER PRIMARY KEY, w REAL)");
    let rank = "JOIN bonus ON id, FORMULA 'coalesce({w}, 0.0) + {vector_score}', SORT_KEY s";
    let clauses = format!("PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000 RANK_POLICY ({rank})");
    support::declare_docs(&db, DIMENSION, &clauses);
    support::run(&db, "CREATE INDEX docs_tag ON docs (tag)");
    support::load_docs(&db, 1..=2000, "a", gathered);
    support::index_all(&db);
    let query = question(3);
    let ask =
        |mode: &str, f: &str| support::answer(&db, &support::by_mode(Some(f), mode, 10), &query);
    let before = MODES.map(|mode| work(&ask(mode, "ctx = 'a'")));
    support::load_docs(&db, 9001..=9005, "b", |n| nearer(&query, n));
    let stored = support::stored(&db, support::DOCS);
    for (mode, before) in MODES.into_iter().zip(before) {
        assert_eq!(
            work(&ask(mode, "ctx = 'a'")),
            before,
            "{mode}: 'a' whatever 'b' holds"
        );
        let [ab, ba] =
            ["'a', 'b'", "'b', 'a'"].map(|named| ask(mode, &format!("ctx IN ({named})")));
        support::assert_sound(&ab, &stored, all, &query, 10, mode);
        let told = |r: &QueryResult| (r.rows().to_vec(), work(r));
        assert_eq!(
            told(&ab),
            told(&ba),
            "{mode}: the order named changes no row and no count"
        );
    }
    // Under EXACT the find over both is the merge of each partition's own answer by rank, equal
    // ranks by key (R8): 9006 ties a's fifth at the limit, 9007, the farthest, ranks first. a's
    // keys are below b's, so a stable sort of a's answer then b's keeps equal ranks in key order.
    let tie = ask("EXACT", "ctx IN ('a', 'b')").rows()[9][0].clone();
    let tie = (1..=2000).find(|n| tie == Value::Int64(*n)).unwrap();
    let far: Vec<f32> = query.iter().map(|q| -q).collect();
    support::load_docs(&db, 9006..=9006, "b", |_| gathered(tie));
    support::load_docs(&db, 9007..=9007, "b", |_| far.clone());
    support::run(&db, "INSERT INTO bonus (id, w) VALUES (9007, 3.0)");
    for (rows, rank) in [("", ""), (" AND tag < 25", ""), ("", "USE RANK s ")] {
        let find = |mode: &str, named: &str| {
            let sql = support::by_mode(Some(&format!("ctx IN ({named}){rows}")), mode, 10);
            let sql = sql.replace("LIMIT", &format!("{rank}LIMIT"));
            support::found(&support::answer(&db, &sql, &query), &sql)
        };
        let w = |n: &support::Near| 3.0 * f64::from(u8::from(n.key == Value::Int64(9007)));
        let score = |n: &support::Near| [n.distance, -(w(n) + (1.0 - n.distance))];
        let mut merged = [find("EXACT", "'a'"), find("EXACT", "'b'")].concat();
        let by = usize::from(!rank.is_empty());
        merged.sort_by(|x, y| score(x)[by].total_cmp(&score(y)[by]));
        // INDEXED by rank is held to b's six rows, unindexed and so always compared, above a's.
        for (mode, upto) in [("EXACT", 10), ("INDEXED", 10 - 4 * by)] {
            for named in ["'a', 'b'", "'b', 'a'"] {
                let found = find(mode, named);
                let same = found[..upto] == merged[..upto];
                assert!(same, "{mode} ({named}){rows} {rank}: {found:?}");
            }
        }
    }
}

#[test]
fn auto_answers_exactly_where_a_ivf_is_behind_or_damaged() {
    let (_, db) = support::built("auto-behind", DIMENSION, GROUPED, 2000);
    // 800 vectors outside the IVF: twice the 400 at which it is grouped again.
    support::load_docs(&db, 2001..=2800, "a", gathered);
    let query = question(4);
    let wanted = support::stored(&db, support::DOCS).nearest(all, &query, 10);
    let sql = support::by_mode(None, "INDEXED", 10);
    let refused = support::search(&db, &sql, &query);
    support::assert_indexed_refused(refused, support::BEHIND_WRITES, "a ivf behind");
    let partition = support::the_partition(&db);
    assert_eq!(
        support::word(&partition, "availability_reason"),
        "behind_writes"
    );
    let work = ["EXACT", "AUTO"].map(|mode| {
        let sql = support::by_mode(None, mode, 10);
        support::assert_nearest(&db, &sql, &query, &wanted, mode).distance_evaluations()
    });
    assert_eq!(work[1], work[0], "AUTO's evaluations and EXACT's");
}

#[test]
fn auto_over_a_partition_behind_its_writes_is_held_to_the_exact_work_and_refused_below_it() {
    let (_, db) = support::built("auto-work-limit", DIMENSION, GROUPED, 2000);
    support::load_docs(&db, 2001..=2800, "a", gathered);
    let query = question(4);
    for filter in [None, Some("tag < 3")] {
        let exact = support::answer(&db, &support::by_mode(filter, "EXACT", 10), &query);
        let cost = exact.rows_examined() + exact.distance_evaluations();
        let auto = support::by_mode(filter, "AUTO", 10);
        let within = |work| {
            db.read_session(contextdb::ReadLimits {
                work: Some(work),
                ..Default::default()
            })
        };
        let answered = support::answer(&within(cost).unwrap(), &auto, &query);
        assert_eq!(
            support::found(&answered, "AUTO"),
            support::found(&exact, "EXACT")
        );
        let refused = support::search(&within(cost - 1).unwrap(), &auto, &query);
        assert!(
            matches!(refused, Err(Error::ReadLimitExceeded { .. })),
            "{filter:?}: {refused:?}"
        );
    }
}

#[test]
fn a_column_with_no_mode_declared_searches_as_auto() {
    // 2,000 rows over INDEXING_THRESHOLD 1000: the partition is grouped, so AUTO uses its IVF.
    let (_, db) = support::built("auto-undeclared-mode", DIMENSION, GROUPED, 2000);
    let stored = support::stored(&db, support::DOCS);
    for j in 0..20 {
        let (query, wanted) = (question(j), stored.nearest(all, &question(j), 10));
        let [plain, auto, exact] = ["", "AUTO", "EXACT"].map(|mode| {
            let sql = support::by_mode(None, mode, 10);
            support::assert_nearest(&db, &sql, &query, &wanted, mode).distance_evaluations()
        });
        assert_eq!(plain, auto, "no clause is AUTO");
        assert!(auto < exact, "AUTO does less work than EXACT");
    }
}

#[test]
fn writes_after_a_ivf_are_found_at_once() {
    let (folder, db) = support::built("writes-after-ivf", DIMENSION, GROUPED, 2000);
    let gone = gathered(7);
    let inserted = support::vector(70_001, DIMENSION);
    let changed = support::vector(70_002, DIMENSION);
    support::insert_doc(&db, 3001, "a", Some(inserted.clone())).expect("insert a row");
    db.execute(
        "UPDATE docs SET v = $v WHERE id = 5",
        &params! { "v" => changed.clone() },
    )
    .expect("change a vector");
    support::run(&db, "DELETE FROM docs WHERE id = 7");
    let check = |db: &contextdb::Database, state: &str| {
        let stored = support::stored(db, support::DOCS);
        for (query, id) in [(&inserted, 3001), (&changed, 5)] {
            let result = support::answer(db, &support::by_mode(None, "INDEXED", 1), query);
            let answer = support::assert_sound(&result, &stored, all, query, 1, state);
            assert_eq!(answer[0].key, Value::Int64(id), "{state}");
        }
        let result = support::answer(db, &support::by_mode(None, "INDEXED", 10), &gone);
        let answer = support::assert_sound(&result, &stored, all, &gone, 10, state);
        assert!(
            answer.iter().all(|near| near.key != Value::Int64(7)),
            "{state}: the deleted row is in {answer:?}"
        );
    };
    check(&db, "before any cycle");
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    assert_eq!(count(support::cycle(&db).maintenance_vectors_done), 2);
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT DEFAULT");
    check(&db, "after sealing");
    let later = support::vector(70_003, DIMENSION);
    support::insert_doc(&db, 3002, "a", Some(later.clone())).unwrap();
    let db = support::reopen(db, &folder);
    assert!(support::whole(&support::the_partition(&db), "unindexed_vectors") == 1);
    check(&db, "after the restart");
    let result = support::answer(&db, &support::by_mode(None, "INDEXED", 1), &later);
    assert!(support::found(&result, "INDEXED")[0].key == Value::Int64(3002));
}

/// An index damaged after a find has begun costs that find only the work already spent: AUTO
/// then answers what EXACT answers within EXACT's work plus what was spent, a read session
/// limited to that recovers, INDEXED over a damaged partition is refused by name while the sound
/// one answers, and maintenance rebuilds it.
#[test]
fn a_damaged_ivf_costs_a_find_only_the_work_already_spent() {
    {
        // 128 rows spread evenly round a circle, in vectors wide enough for four blocks of 42
        // slots. The size is fixed by the blocks: INDEXED reads every centroid and the binary codes
        // first, so it reads less than EXACT only when the blocks it then leaves unread outweigh
        // them, which takes several blocks; few rows in wide vectors make those with a short build.
        const WIDE: usize = 6144;
        const ROWS: i64 = 128;
        let folder = support::folder("indexed-reads-codes");
        let db = support::open(&folder);
        support::declare_docs(&db, WIDE, "INDEXING_THRESHOLD 128");
        support::load_docs(&db, 1..=ROWS, "a", |n| support::ringed(n, ROWS, WIDE));
        support::index_all(&db);
        assert_eq!(lists(&support::the_partition(&db)), Value::Int64(11));
        support::close(db);

        let query = support::ringed(157, 2 * ROWS, WIDE);
        let read_by = |mode: &str| -> u64 {
            let (bytes, result) = read_alone(&folder, &support::by_mode(None, mode, 10), &query);
            assert_eq!(result.expect(mode).rows().len(), 10, "rows under {mode}");
            bytes
        };
        // EXACT reads every block. INDEXED reads what EXACT does not, the centroids and the
        // binary codes, and still reads less: it left blocks unread.
        let (exact, indexed) = (read_by("EXACT"), read_by("INDEXED"));
        assert!(
            indexed < exact,
            "INDEXED read {indexed} bytes of the data file and EXACT {exact}"
        );
        let db = support::open(&folder);
        support::run(&db, "CREATE INDEX docs_tag ON docs(tag)");
        support::run(&db, "UPDATE docs SET tag = 0");
        support::run(&db, "UPDATE docs SET tag = 1 WHERE id <= 20");
        support::close(db);
        support::raw::damage_binary_block(&folder, 1);
        let db = support::open(&folder);
        let filter = Some("tag = 1");
        support::load_docs(&db, ROWS + 1..=ROWS + 5, "a", |_| {
            support::ringed(64, ROWS, WIDE)
        });
        support::run(&db, "UPDATE docs SET tag = 1 WHERE id > 128");
        // The rows read before the second binary block fails: the five pending at distance 0,
        // then at most k = 5 of the first group's kept slots, best first, the walk asking for no
        // more after a group.
        let (query, read_before_damage, work_before_damage) = (32..=96)
            .find_map(|n| {
                let q = support::ringed(n, ROWS, WIDE);
                db.execute(
                    "UPDATE docs SET v = $q WHERE id > 128",
                    &params! {"q"=>q.clone()},
                )
                .unwrap();
                let before = db.work_done().unwrap();
                let result = support::search(&db, &support::by_mode(filter, "INDEXED", 5), &q);
                let after = db.work_done().unwrap();
                let (reads, compared) = (
                    after.rows_read - before.rows_read,
                    after.vectors_compared - before.vectors_compared,
                );
                let asked = (5..=5 + 5).contains(&reads);
                (matches!(result, Err(Error::StoreCorrupted { .. })) && asked).then_some((
                    q,
                    reads,
                    reads + compared,
                ))
            })
            .expect(
                "five pending rows and at most five of the first group's are read before the second binary block fails",
            );
        let repair_due = support::watermark(&db);
        let [auto, exact] = ["AUTO", "EXACT"]
            .map(|mode| support::answer(&db, &support::by_mode(filter, mode, 5), &query));
        assert_eq!(support::watermark(&db), repair_due);
        assert_eq!(
            support::found(&auto, "AUTO after corruption"),
            support::found(&exact, "EXACT")
        );
        assert!(
            auto.rows_examined() <= exact.rows_examined() + read_before_damage,
            "the rows read before the damage plus EXACT's: AUTO {auto:?}, EXACT {exact:?}"
        );
        let limits = contextdb::ReadLimits {
            work: Some(work_before_damage + exact.rows_examined() + exact.distance_evaluations()),
            ..Default::default()
        };
        let bounded = db.read_session(limits).unwrap();
        let result = support::answer(&bounded, &support::by_mode(filter, "AUTO", 5), &query);
        assert_eq!(
            support::found(&result, "bounded AUTO recovery"),
            support::found(&exact, "EXACT")
        );
        support::index_all(&db);
        assert!(support::word(&support::the_partition(&db), "maintenance_state") == "idle");
        support::answer(&db, &support::by_mode(filter, "INDEXED", 5), &query);
        support::close(db);
        // Two partitions need not carry 6,144-wide vectors: 64 dimensions test the same
        // per-partition isolation and repair in milliseconds instead of tens of seconds.
        const SMALL: usize = 64;
        let c = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 128";
        let (f, db) = support::built("beside", SMALL, c, ROWS);
        support::load_docs(&db, 201..=200 + ROWS, "b", |n| support::gathered(n, SMALL));
        support::index_all(&db);
        support::close(db);
        support::raw::damage_binary_block(&f, 0);
        let q = support::ringed(64, ROWS, SMALL);
        let (db, q) = (support::open(&f), &q);
        assert!(matches!(db.verify(), Err(Error::StoreCorrupted { .. })));
        let up = |p: &support::Shown| support::field(p, "indexed_available") == &Value::Bool(true);
        let parts = support::shown(&db, "SHOW VECTOR_PARTITIONS");
        let down: Vec<_> = parts.iter().filter(|p| !up(p)).collect();
        assert_eq!(down.len(), 1);
        assert!(support::word(down[0], "recovery_action") == "none");
        let ask = |c| support::search(&db, &support::by_mode(Some(c), "INDEXED", 5), q).is_ok();
        assert!(ask("ctx = 'a'") ^ ask("ctx = 'b'"));
        support::index_all(&db);
        assert!(support::shown(&db, "SHOW VECTOR_PARTITIONS").iter().all(up));
        assert!(ask("ctx = 'a'") && ask("ctx = 'b'"));
    }
}
