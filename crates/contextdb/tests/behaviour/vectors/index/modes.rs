/// The groups of each partition, in the order SHOW VECTOR_PARTITIONS lists them.
fn grouped(db: &contextdb::Database) -> Vec<Value> {
    support::shown(db, "SHOW VECTOR_PARTITIONS")
        .iter()
        .map(lists)
        .collect()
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
