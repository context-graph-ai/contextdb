/// The filter cases of a search narrowed by a row filter, as one table. `tag` has an index, so each
/// filter of the table is countable: AUTO and EXACT take the direct route or the walk by counted
/// cost, and INDEXED the walk at every size. Each is answered, and whole where few rows pass; under
/// AUTO and EXACT the rows read to test a filter whose path reaches `m` entries are fewer than 3m;
/// and one find ranks each centre once and estimates each code and screens each slot at most once.
/// INDEXED with a filter no index or key gives is refused when planned, having read nothing; a
/// declared SEARCH_MODE INDEXED is the written one.
#[test]
fn a_filtered_find_is_answered_by_its_cheaper_route_in_every_mode() {
    let (_, db) = support::built("filter-routes", DIMENSION, GROUPED, 2000);
    support::run(&db, "CREATE INDEX docs_tag ON docs (tag)");
    let (stored, query) = (support::stored(&db, support::DOCS), question(5));
    let Value::Int64(groups) = lists(&support::the_partition(&db)) else {
        panic!("grouped")
    };
    // Even tags lie round directions 0, 2, 4 and 6, all far from the question's 5: 400 entries.
    let far = "tag IN (0, 2, 4, 6, 8, 10, 12, 14, 16, 18)";
    let one = format!("{far} AND id + 0 = 102");
    type Case<'a> = (&'a str, fn(i64, i64) -> bool, usize, bool, u64);
    // The filter, the rows it passes by id and tag, the rows asked for, whether every mode
    // answers it whole, and the entries its path reaches where the rows read are bounded by them.
    let cases: [Case; 10] = [
        ("tag < 45", |_, tag| tag < 45, 10, false, 0),
        (
            "tag = 7 AND id <= 600",
            |id, tag| tag == 7 && id <= 600,
            10,
            false,
            0,
        ),
        (
            "tag = 7 AND id <= 300",
            |id, tag| tag == 7 && id <= 300,
            10,
            true,
            0,
        ),
        (
            "tag = 7 AND id <= 150",
            |id, tag| tag == 7 && id <= 150,
            10,
            true,
            0,
        ),
        ("", |_, _| true, 5000, true, 0),
        ("tag = 99", |_, _| false, 10, true, 0),
        ("tag = 7", |_, tag| tag == 7, isize::MAX as usize, true, 0),
        ("id = 102", |id, _| id == 102, 10, true, 0),
        (far, |_, tag| tag < 20 && tag % 2 == 0, 10, false, 400),
        (&one, |id, _| id == 102, 10, true, 400),
    ];
    for (filter, passes, k, whole, entries) in cases {
        let passes = |row: &[Value]| matches!((&row[0], &row[2]), (Value::Int64(id), Value::Int64(tag)) if passes(*id, *tag));
        let (wanted, filter) = (
            stored.nearest(passes, &query, k),
            Some(filter).filter(|f| !f.is_empty()),
        );
        for mode in ["AUTO", "EXACT", "INDEXED"] {
            let (sql, what) = (
                support::by_mode(filter, mode, k),
                format!("{mode}, {filter:?}"),
            );
            let found = if whole || mode == "EXACT" {
                support::assert_nearest(&db, &sql, &query, &wanted, &what)
            } else {
                let found = support::answer(&db, &sql, &query);
                support::assert_sound(&found, &stored, passes, &query, wanted.len(), &what);
                found
            };
            let (evaluations, read) = (found.distance_evaluations(), found.rows_examined());
            // Nothing done twice: each centre, code and slot once, the mean once, and an
            // exact distance only for a row read.
            let most = groups as u64 + 1 + 2 * 2000 + read;
            assert!(
                evaluations <= most,
                "{what}: {evaluations} evaluations, most {most}"
            );
            // Tag 7 below id 301 is six rows (7, 57, ..., 257), short of ten, so INDEXED takes
            // every group: each centre, every code and slot, the mean, and six exact distances.
            let six = mode == "INDEXED" && filter == Some("tag = 7 AND id <= 300");
            let pinned = groups as u64 + 1 + 2 * 2000 + 6;
            assert!(
                !six || evaluations == pinned,
                "{what}: {evaluations} of {pinned}"
            );
            let bounded = entries > 0 && mode != "INDEXED";
            assert!(
                !bounded || read < 3 * entries,
                "{what}: {read} rows read for {entries} entries"
            );
            if mode == "INDEXED" && filter.is_some() {
                let plan = db.explain(&sql).expect(&what).to_string();
                assert!(
                    plan.contains("filter_route: walk"),
                    "{what}: INDEXED keeps to the walk:\n{plan}"
                );
                assert!(
                    filter != Some("id = 102") || evaluations > groups as u64,
                    "{what}: one passing row is found through the ranked centres"
                );
            }
        }
    }
    // Under the distance bound, AUTO and EXACT return the first answer's rows within it.
    // Both read fewer than three times the 400 index entries reached by the tag filter.
    let first = stored.nearest(
        |row| matches!(row[2], Value::Int64(t) if t < 20 && t % 2 == 0),
        &query,
        10,
    );
    let bound = (first[4].distance + first[5].distance) / 2.0;
    let inside: Vec<_> = first
        .into_iter()
        .filter(|near| near.distance < bound)
        .collect();
    for mode in ["AUTO", "EXACT"] {
        let sql = support::by_mode(Some(&format!("v <=> $q < {bound:?} AND {far}")), mode, 10);
        let read = support::assert_nearest(&db, &sql, &query, &inside, mode).rows_examined();
        assert!(
            read < 3 * 400,
            "{mode}: {read} rows read under the bound for 400 entries"
        );
    }
    // Rows written since the last cycle, passing the filter beside grouped ones: AUTO and EXACT
    // give one answer. Below its INDEXING_THRESHOLD AUTO is EXACT (README:1019-1021), and AUTO
    // never does more work than EXACT.
    support::run(&db, "UPDATE docs SET tag = 8 WHERE tag = 7 AND id > 1000");
    support::load_docs(&db, 2001..=2002, "a", gathered);
    support::run(&db, "UPDATE docs SET tag = 7 WHERE id > 2000");
    let pending = ["AUTO", "EXACT"]
        .map(|mode| support::answer(&db, &support::by_mode(Some("tag = 7"), mode, 21), &query));
    assert_eq!(
        support::found(&pending[0], "AUTO"),
        support::found(&pending[1], "EXACT")
    );
    let [auto, exact] = pending.each_ref().map(|r| r.rows_examined());
    assert!(auto <= exact, "AUTO read {auto} rows, EXACT {exact}");
    // Rows tied on distance all reach the statement's own ORDER BY, whatever route is taken.
    support::load_docs(&db, 3001..=3003, "a", |_| gathered(1));
    support::run(&db, "UPDATE docs SET tag = 99 WHERE id > 3000");
    let tie = "SELECT id FROM docs WHERE tag = 99 ORDER BY v <=> $q, id DESC LIMIT 1";
    let found = support::answer(&db, tie, &query);
    assert_eq!(found.rows(), [[Value::Int64(3003)]]);
    // A filter the index on `tag` serves in part, beside a condition no index gives, is served:
    // every mode answers its three rows whole, INDEXED through the walk.
    let partly = "tag = 7 AND id + 0 <= 150";
    let three = tagged(150);
    for mode in MODES {
        let sql = support::by_mode(Some(partly), mode, 10);
        support::assert_nearest(&db, &sql, &query, &stored.nearest(three, &query, 10), mode);
    }
    let refused = |filter: &str, mode: &str| {
        let before = db.work_done().unwrap();
        let outcome = support::search(&db, &support::by_mode(Some(filter), mode, 10), &query);
        assert_eq!(
            db.work_done().unwrap(),
            before,
            "{filter} {mode:?}: nothing read"
        );
        assert_filter_refused(outcome, &format!("{filter} under {mode:?}"));
    };
    support::run(
        &db,
        "ALTER TABLE docs ALTER COLUMN v SET SEARCH_MODE INDEXED",
    );
    let [written, declared] = ["INDEXED", ""]
        .map(|mode| support::answer(&db, &support::by_mode(Some("tag = 7"), mode, 10), &query));
    assert_eq!(
        answer_with_work(&declared),
        answer_with_work(&written),
        "a declared INDEXED is the written one"
    );
    // Once the index is dropped no index or key gives the rows: INDEXED, written or declared, is
    // refused when the statement is planned, with no row read and no vector compared.
    support::run(&db, "DROP INDEX docs_tag ON docs");
    refused("tag = 7", "INDEXED");
    refused("tag = 7", "");
    refused(partly, "");
    // Rows tied on distance reach the ORDER BY too when AUTO's walk turns to direct reads at a
    // doubling: 700 asked of 1,100 rows of one vector, far from the question.
    let tied = params! { "v" => gathered(1) };
    db.execute("UPDATE docs SET v = $v WHERE id <= 1100", &tied)
        .expect("tie");
    support::maintenance(&db);
    let tie = |mode| {
        let order = "v <=> $q, tag DESC, id DESC";
        let sql = format!(
            "SELECT id FROM docs WHERE id <= 700 ORDER BY {order} USE VECTOR {mode} LIMIT 8"
        );
        support::answer(&db, &sql, &query).rows().to_vec()
    };
    assert_eq!(tie("AUTO"), tie("EXACT"));
}

/// Growing only one Context leaves another's find unchanged (section 6): A's find of its rows of
/// tag 7 under `(tag, ctx)`, countable, and `(tag)`, not, as rows of tag 7 go to B, and by keys.
#[test]
fn growing_one_context_leaves_anothers_filtered_find_unchanged() {
    // `c` gives a row of B a Context the narrowed caller below does not hold.
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000, c UUID CONTEXT_ID";
    let (query, filter) = (question(5), "ctx = 'a' AND tag = 7");
    let recovery = "recovery: CREATE INDEX docs_ctx_tag_idx ON docs (ctx, tag)";
    for (index, route) in [("tag, ctx", "direct"), ("tag", "walk")] {
        let (_, db) = support::built(&format!("growth-{route}"), DIMENSION, clauses, 2000);
        support::run(&db, &format!("CREATE INDEX docs_by ON docs ({index})"));
        let passes = |row: &[Value]| row[1] == support::text("a") && row[2] == Value::Int64(7);
        let wanted = support::stored(&db, support::DOCS).nearest(passes, &query, 50);
        let route_is = format!("filter_route: {route}");
        let words = [route_is.as_str(), recovery, "_cost:"];
        let asked = || {
            let plan = db.explain(&support::by_mode(Some(filter), "", 50)).unwrap();
            let told = words.each_ref().map(|word| plan.to_string().contains(word));
            let found = MODES.map(|mode| {
                let sql = support::by_mode(Some(filter), mode, 50);
                let found = support::assert_nearest(&db, &sql, &query, &wanted, mode);
                (found.rows().to_vec(), work(&found))
            });
            (found, told)
        };
        let (before, walked) = (asked(), route == "walk");
        assert!(before.1 == [true, walked, !walked], "{index}: {words:?}");
        support::load_docs(&db, 3001..=3200, "b", gathered);
        support::run(&db, "UPDATE docs SET tag = 7 WHERE ctx = 'b'");
        let same = asked() == before;
        assert!(same, "{index}: A's rows, work and route whatever B holds");
        // Keys named are read directly: B's row one more, no row or a row hidden from us nothing.
        let keys = |on: &dyn support::Run, more: &str| {
            let sql = support::by_mode(Some(&format!("{filter} AND id IN (7{more})")), "", 50);
            let found = support::answer(&on, &sql, &query);
            (found.rows().to_vec(), work(&found))
        };
        let alone = keys(&db, "");
        assert!(keys(&db, ", 3500") == alone, "{index}: a key naming no row");
        support::load_docs(&db, 3500..=3500, "b", gathered);
        let one_more = keys(&db, ", 3500") == (alone.0, alone.1 + 1);
        assert!(one_more, "{index}: B's row named is read and counted");
        let unseen = contextdb::ContextId::new(Uuid::from_u128(1));
        let narrowed = db.scoped_with_contexts(std::collections::BTreeSet::from([unseen]));
        let hidden = keys(&narrowed, ", 3501");
        let sql = "INSERT INTO docs (id, ctx, tag, c, v) VALUES (3501, 'b', 7, $c, $v)";
        let row = params! { "c" => Uuid::from_u128(2), "v" => gathered(3501) };
        db.execute(sql, &row).unwrap();
        let same = keys(&narrowed, ", 3501") == hidden;
        assert!(same, "{index}: a row the caller may not see adds nothing");
    }
    let (_, db) = support::built("growth-refused", DIMENSION, clauses, 2000);
    support::run(&db, "CREATE INDEX docs_ctx ON docs (ctx)");
    let sql = support::by_mode(Some(filter), "INDEXED", 50);
    let before = db.work_done().unwrap();
    let refusal = support::search(&db, &sql, &query);
    assert_filter_refused(refusal, "the partition's column serves no filter");
    let plan = db.explain(&sql).unwrap().to_string();
    let told = ["refusal: none", recovery, "filter_route", "_cost:"].map(|w| plan.contains(w));
    let ok = db.work_done().unwrap() == before && told == [false, true, false, false];
    assert!(ok, "refused when planned, nothing read:\n{plan}");
}

/// Asserts the refusal of an INDEXED search whose filter no index or key gives:
/// its own kind, which no maintenance cycle cures, naming the schema's cure and the other modes.
fn assert_filter_refused(outcome: contextdb::Result<QueryResult>, what: &str) {
    match outcome {
        Err(error @ Error::VectorIndexedFilterUnindexed { .. }) => {
            let words = error.to_string();
            let cures = words.contains("declare an index") && words.contains("EXACT or AUTO");
            assert!(cures, "{what}: {words}");
        }
        other => panic!("{what}: INDEXED with a filter no index gives, and got {other:?}"),
    }
}

/// A pending vector carries its one-byte form: a find over 5,000 vectors written
/// and not yet sealed reads no more rows than the same find after sealing, plus the rows asked
/// for; and a committed row is the first answer for its own vector as soon as its commit
/// returns, through the writer and through a read session beside it.
#[test]
fn a_find_over_unsealed_vectors_reads_no_more_rows_than_after_sealing() {
    let db = support::open(&support::folder("unsealed-reads"));
    support::declare_docs(&db, DIMENSION, "");
    support::load_docs(&db, 1..=5000, "a", gathered);
    let (sql, query) = (support::by_mode(None, "", 10), question(6));
    let unsealed = support::answer(&db, &sql, &query);
    support::maintenance(&db);
    let sealed = support::answer(&db, &sql, &query);
    assert_eq!(unsealed.rows(), sealed.rows(), "sealing changes no answer");
    let (before, after) = (unsealed.rows_examined(), sealed.rows_examined());
    assert!(
        before <= after + 10,
        "{before} rows read unsealed, {after} sealed"
    );
    for n in 5001..=5003 {
        let vector = support::vector(n, DIMENSION);
        support::insert_doc(&db, n, "a", Some(vector.clone())).expect("a row");
        let session = db.read_session(Default::default()).unwrap();
        for on in [&db as &dyn Run, &session] {
            let found = support::answer(&on, &support::by_mode(None, "", 1), &vector);
            let first = &found.rows()[0][0];
            assert_eq!(
                first,
                &Value::Int64(n),
                "row {n} is the first answer for its vector"
            );
        }
    }
}

#[test]
fn an_indexed_search_that_takes_every_group_does_the_exact_evaluations() {
    let (_, db) = support::built("every-group-evaluations", DIMENSION, GROUPED, 2000);
    let stored = support::stored(&db, support::DOCS);
    let query = question(6);
    let evaluations = |mode: &str, k: usize, rows: usize| {
        let result = support::answer(&db, &support::by_mode(None, mode, k), &query);
        let what = format!("{mode} LIMIT {k}");
        support::assert_sound(&result, &stored, all, &query, rows, &what);
        result.distance_evaluations()
    };
    // Ten rows: the nearest groups, and fewer evaluations than the whole partition takes.
    let (indexed, exact) = (evaluations("INDEXED", 10, 10), evaluations("EXACT", 10, 10));
    let off = "INDEXING_THRESHOLD 18446744073709551615";
    let (_, flat) = support::built("every-group-flat", DIMENSION, off, 2000);
    // EXACT uses no centre and no code, grouped or flat: it screens the 2,000 slots and asks
    // the distance of each row it reads, less the ten returned, which are read once more.
    for on in [&db, &flat] {
        let found = support::answer(on, &support::by_mode(None, "EXACT", 10), &query);
        let (counted, read) = (found.distance_evaluations(), found.rows_examined());
        assert_eq!(counted + 10, 2000 + read, "no centres used");
    }
    assert!(
        indexed < exact,
        "INDEXED did {indexed} distance evaluations for ten rows, EXACT {exact}"
    );
    // Every row: every group is taken. An evaluation is a centroid compared, a binary code
    // estimated, a slot screened or a row asked for its distance.
    let (indexed, exact) = (
        evaluations("INDEXED", 5000, 2000),
        evaluations("EXACT", 5000, 2000),
    );
    assert_eq!(
        exact,
        2 * 2000,
        "EXACT's distance evaluations for every row: each of the 2,000 slots is screened, \
         which is one, and each of the 2,000 rows is asked for its distance, which is one more"
    );
    assert!(
        indexed >= exact + 2000 + 45,
        "INDEXED did {indexed} distance evaluations for every row: it screens every slot and \
         asks every row as EXACT does ({exact}), after comparing its 45 centroids and estimating \
         the code of each of the 2,000 slots at least once"
    );
}

/// Runs a search in a read session of its own, so every page it needs is read once, and gives
/// the bytes of the data file it read and its answer.
fn read_alone(folder: &Path, sql: &str, query: &[f32]) -> (u64, contextdb::Result<QueryResult>) {
    let (door, bytes) = support::counting_bytes_read();
    let mut options = support::reader_options(None);
    options.storage = Some(door);
    let reader = ReadSession::open_with_options(folder, options).expect("open for reading");
    let opened = bytes.load(Ordering::SeqCst);
    let outcome = support::search(&reader, sql, query);
    (bytes.load(Ordering::SeqCst) - opened, outcome)
}

fn grouped_docs(
    name: &str,
    vector: impl Fn(i64) -> Vec<f32>,
) -> (contextdb::Database, support::Stored) {
    let (_, db) = vecsearch::docs(name, DIMENSION, GROUPED);
    support::load_docs(&db, 1..=2000, "a", vector);
    support::maintenance(&db);
    let groups = lists(&support::the_partition(&db));
    assert!(
        matches!(groups, Value::Int64(groups) if groups > 1),
        "the partition has {groups:?} groups"
    );
    let stored = support::stored(&db, support::DOCS);
    (db, stored)
}

/// One store of [`a_nearer_allowed_row_in_a_group_taken_later_is_in_the_answer`], with row
/// 507 at these two numbers.
fn the_nearer_allowed_row_is_first(name: &str, nearer: (f32, f32)) {
    // The question is the first direction. Rows 7, 57, .. 457 (ten rows with tag 7) lie
    // half way from it, each towards a direction of its own, and row 507 (tag 7 too) lies
    // nearer the question but nearer still to the second direction, among whose 500 rows
    // it is grouped. Every other row is gathered round one of four directions; those round
    // the first are the nearest rows of all, and none of them passes the filter.
    let fixed = |n: i64| -> Vec<f32> {
        let mut at = [0.0_f32; DIMENSION];
        match n {
            507 => (at[0], at[1]) = nearer,
            n if n % 50 == 7 && n < 507 => {
                at[0] = 0.5;
                at[2 + (n / 50) as usize] = 0.866;
            }
            n => at[[0, 1, 12, 13][n.rem_euclid(4) as usize]] = 1.0,
        }
        let moved = support::vector(n, DIMENSION);
        (0..DIMENSION).map(|i| at[i] + 0.02 * moved[i]).collect()
    };
    let (db, stored) = grouped_docs(name, fixed);
    let mut query = vec![0.0_f32; DIMENSION];
    query[0] = 1.0;

    let filter = Some("tag = 7 AND id <= 550");
    let passes = tagged(550);
    let wanted = stored.nearest(passes, &query, 10);
    assert_eq!(stored.nearest(passes, &query, 100).len(), 11);
    assert_eq!(wanted[0].key, Value::Int64(507), "the nearest allowed row");
    // AUTO answers ten of the eleven allowed rows with their true distances, and the
    // nearest of them first: it is nearer than every row the answer could hold in its place.
    let result = support::answer(&db, &support::by_mode(filter, "AUTO", 10), &query);
    let what = format!("{name}: AUTO, eleven rows pass");
    let answer = support::assert_sound(&result, &stored, passes, &query, 10, &what);
    assert_eq!(answer, wanted, "{what}");
}

#[test]
fn a_nearer_allowed_row_in_a_group_taken_later_is_in_the_answer() {
    the_nearer_allowed_row_is_first("nearer-row-in-a-later-group", (0.7, 0.714));
    // Nearer the second direction still, on the line half way between the two: the group it
    // is in lies four times as far behind the first as the row itself does.
    the_nearer_allowed_row_is_first("nearer-row-half-way-to-a-later-group", (0.55, 0.835));
}

#[test]
fn a_ivf_whose_codes_cannot_tell_its_vectors_apart_answers_as_exact() {
    // Every row has one of eight vectors, so each vector of a group is the group's centroid:
    // the binary code of every one is the same and the width measured for it is nothing.
    let same = |n: i64| -> Vec<f32> {
        let direction = n.rem_euclid(8) as usize;
        (0..DIMENSION)
            .map(|at| f32::from(u8::from(at / 2 == direction)) + 0.25)
            .collect()
    };
    let (db, stored) = grouped_docs("codes-all-the-same", same);
    let half = |row: &[Value]| matches!(row[0], Value::Int64(id) if id <= 1000);
    for direction in [0, 3, 7] {
        let query = same(direction);
        // Rows at one distance come in key order, so the ten are the same under every mode.
        let wanted = stored.nearest(all, &query, 10);
        let allowed = stored.nearest(half, &query, 10);
        for mode in ["EXACT", "AUTO", "INDEXED"] {
            let what = format!("{mode}, direction {direction}");
            let sql = support::by_mode(None, mode, 10);
            support::assert_nearest(&db, &sql, &query, &wanted, &what);
            let sql = support::by_mode(Some("id <= 1000"), mode, 10);
            support::assert_nearest(&db, &sql, &query, &allowed, &format!("{what}, filtered"));
        }
    }
}

/// Every row the walk reads at the distance where it stops reaches the statement's ORDER BY,
/// as pgvector's ivfflat gives every row it reads to the outer sort: of 600 rows of one vector
/// in a grouped partition, the later sort keys pick the eight under AUTO and INDEXED as under
/// EXACT, with no filter and with one on rows.
#[test]
fn rows_tied_at_the_walks_last_distance_all_reach_the_order_by() {
    let (_, db) = vecsearch::docs("tied-at-the-cutoff", DIMENSION, "INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=600, "a", |_| gathered(1));
    support::run(&db, "CREATE INDEX docs_tag ON docs (tag)");
    support::maintenance(&db);
    let query = question(0);
    let sql = |filter: &str, mode: &str| {
        let order = "ORDER BY v <=> $q, tag DESC, id DESC";
        format!("SELECT id FROM docs {filter} {order} USE VECTOR {mode} LIMIT 8")
    };
    let plan = db.explain(&sql("", "AUTO")).unwrap().to_string();
    assert!(plan.lines().any(|l| l.trim() == "route: indexed"), "{plan}");
    let ids = |filter, mode| {
        support::answer(&db, &sql(filter, mode), &query)
            .rows()
            .concat()
    };
    let top: Vec<_> = (0..8).map(|n| Value::Int64(599 - 50 * n)).collect();
    assert_eq!(ids("", "EXACT"), top, "EXACT: tag 49, highest key first");
    for filter in ["", "WHERE tag < 25", "WHERE id > 300"] {
        let exact = ids(filter, "EXACT");
        for mode in ["AUTO", "INDEXED"] {
            assert_eq!(ids(filter, mode), exact, "{mode} {filter:?}");
        }
    }
}

/// A tie past the LIMIT costs an exact search nothing: with one row at the query and 999 tied
/// behind it, a later ORDER BY key reads each row and then only the one answered; and the
/// rows tied at the cutoff are read again streamed, not held, so its memory does not grow with
/// the number tied. AUTO reading a narrow filter's rows directly holds no ties either.
#[test]
fn an_exact_search_with_ties_at_its_cutoff_stays_within_its_bounds() {
    let (_, db) = vecsearch::docs("tied-exact-bounds", DIMENSION, "INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=1, "a", |_| question(0));
    support::load_docs(&db, 2..=1000, "a", |_| gathered(1));
    support::maintenance(&db);
    let sql =
        |order| format!("SELECT id FROM docs ORDER BY v <=> $q{order} USE VECTOR EXACT LIMIT 1");
    let near = support::answer(&db, &sql(""), &question(0));
    let ordered = support::answer(&db, &sql(", id DESC"), &question(0));
    assert_eq!(ordered.rows(), [vec![Value::Int64(1)]]);
    assert_eq!(
        ordered.rows_examined(),
        1001,
        "each row, then the one answered: {near:?}"
    );
    let peak = |top| {
        let tied = support::answer(&db, &sql(", id DESC"), &gathered(1));
        assert_eq!(tied.rows().concat(), [Value::Int64(top)]);
        tied.peak_bytes().unwrap()
    };
    let at_999 = peak(1000);
    let narrowed = |most| {
        let order = "ORDER BY v <=> $q, id DESC USE VECTOR AUTO LIMIT 1";
        let sql = format!("SELECT id FROM docs WHERE id <= {most} {order}");
        let plan = db.explain(&sql).unwrap().to_string();
        assert!(plan.contains("filter_route: direct"), "{plan}");
        let tied = support::answer(&db, &sql, &gathered(1));
        assert_eq!(tied.rows().concat(), [Value::Int64(most)]);
        tied.peak_bytes().unwrap()
    };
    assert_eq!(
        narrowed(99),
        narrowed(60),
        "AUTO read directly: 98 tied rows against 59"
    );
    support::load_docs(&db, 1001..=3000, "a", |_| gathered(1));
    assert_eq!(peak(3000), at_999, "2,999 tied rows against 999");
}

/// A search that walks the index holding rows tied at its cutoff and then reads its filter's
/// rows directly gives back the room it held them in before it reads a row again: with every
/// row tied and a 1 MiB answer its filter reads, it peaks within a kibibyte of one that read
/// directly at once.
#[test]
fn a_walk_that_turns_direct_gives_back_the_room_its_ties_took() {
    let (_, db) = support::built("tied-walk-turns-direct", DIMENSION, GROUPED, 2000);
    let big = "b".repeat(1 << 20);
    support::run(&db, &format!("UPDATE docs SET ctx = '{big}' WHERE id = 1"));
    let peak = |most, route| {
        let order = "ORDER BY v <=> $q, ctx DESC, id DESC USE VECTOR AUTO LIMIT 1";
        let sql = format!("SELECT id FROM docs WHERE id <= {most} AND ctx >= 'a' {order}");
        let plan = db.explain(&sql).unwrap().to_string();
        assert!(plan.contains(route), "{plan}");
        let tied = support::answer(&db, &sql, &[0.0; DIMENSION]);
        assert_eq!(tied.rows().concat(), [Value::Int64(1)]);
        tied.peak_bytes().unwrap()
    };
    let (walked, direct) = (
        peak(800, "filter_route: walk"),
        peak(500, "filter_route: direct"),
    );
    assert!(walked <= direct + 1024, "{walked} bytes against {direct}");
}

#[test]
fn a_search_with_no_room_for_its_codes_is_refused_by_the_memory_limit() {
    const MIB: usize = 1 << 20;
    let (folder, db) = support::built("no-room-for-codes", DIMENSION, GROUPED, 2000);
    assert_eq!(lists(&support::the_partition(&db)), Value::Int64(45));
    let stored = support::stored(&db, support::DOCS);
    support::close(db);

    // The smallest limit a store opens under leaves a search nothing to keep
    // the binary codes of its groups in.
    let query = question(7);
    let sql = support::by_mode(None, "INDEXED", 10);
    // Pay for SQL/planning first; the code-range workspace still cannot fit.
    let codes = 32 * DIMENSION.div_ceil(64) + 8 * (262_080 / (8 + DIMENSION));
    let limit = support::opening::opening_charge(&folder, None)
        + support::statement_text_bytes(&sql)
        + codes / 2;
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit as u64);
    let db = support::open_with(&folder, options).expect("open under the smallest limit");
    let before = (support::used(&db), support::watermark(&db));
    match support::search(&db, &sql, &query) {
        Err(Error::MemoryLimitExceeded {
            limit_bytes,
            requested_bytes,
            ..
        }) => {
            assert_eq!(limit_bytes, limit as u64);
            assert_eq!(
                requested_bytes, codes as u64,
                "the binary-code range workspace"
            );
        }
        other => panic!("{sql}\nunder the smallest limit got {other:?}"),
    }
    assert_eq!(
        (support::used(&db), support::watermark(&db)),
        (
            before.0 + support::form_charge(&sql.replace("LIMIT 10", "LIMIT ?")),
            before.1
        ),
        "after the refused search: the record's line for its form, and no more"
    );

    support::close(db);
    let db = support::open_limited(&folder, 64 * MIB);
    let result = support::answer(&db, &sql, &query);
    support::assert_sound(&result, &stored, all, &query, 10, "under 64 MiB");
}

/// A store of 2,000 built rows under `a` grouped by INDEXING_THRESHOLD 1000, and five more under
/// `b` that its partition has after a maintenance pass; and what the store holds.
fn with_five_under_b(name: &str) -> (contextdb::Database, support::Stored) {
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000";
    let (_, db) = support::built(name, DIMENSION, clauses, 2000);
    support::load_docs(&db, 2001..=2005, "b", gathered);
    support::maintenance(&db);
    let stored = support::stored(&db, support::DOCS);
    (db, stored)
}

/// Whether a stored row is under the context `b`.
fn in_b(row: &[Value]) -> bool {
    row[1] == support::text("b")
}

#[test]
fn a_filter_of_partition_keys_only_is_no_filter_on_rows() {
    let (db, stored) = with_five_under_b("keys-only-filter");
    let query = question(8);

    // Five rows are selected and ten asked for: every one of them, and no refusal.
    let wanted = stored.nearest(in_b, &query, 10);
    assert_eq!(wanted.len(), 5);
    let sql = support::by_mode(Some("ctx IN ('b')"), "INDEXED", 10);
    support::assert_nearest(&db, &sql, &query, &wanted, "one small partition selected");
    // A tuple no row is under adds nothing and refuses nothing.
    let sql = support::by_mode(Some("ctx IN ('b', 'zz')"), "INDEXED", 10);
    support::assert_nearest(&db, &sql, &query, &wanted, "a tuple with no row beside it");
    // Both partitions and a LIMIT above their 2,005 rows: every row.
    let sql = support::by_mode(Some("ctx IN ('a', 'b')"), "INDEXED", 5000);
    let result = support::answer(&db, &sql, &query);
    support::assert_sound(
        &result,
        &stored,
        all,
        &query,
        2005,
        "both partitions selected",
    );
}

#[test]
fn a_read_that_fails_under_auto_is_returned_as_that_failure() {
    let (folder, db) = support::built("auto-read-fails", DIMENSION, GROUPED, 2000);
    support::close(db);
    let query = question(9);
    let sql = support::by_mode(None, "AUTO", 10);
    // A search in a session of its own, whose storage door fails read number `fail` of the
    // data file; 0 fails none. Returns the reads made before the search and by its end.
    let searched = |fail: u64| -> (u64, u64, contextdb::Result<QueryResult>) {
        let reads = Arc::new(AtomicU64::new(0));
        let mut options = support::reader_options(None);
        options.storage = Some(support::failing_storage({
            let reads = reads.clone();
            move |call| match call {
                support::Call::Read(..) if reads.fetch_add(1, Ordering::SeqCst) + 1 == fail => {
                    Err(io::Error::other("a read this test makes fail"))
                }
                _ => Ok(()),
            }
        }));
        let reader = ReadSession::open_with_options(&folder, options).expect("open for reading");
        let opened = reads.load(Ordering::SeqCst);
        let outcome = support::search(&reader, &sql, &query);
        (opened, reads.load(Ordering::SeqCst), outcome)
    };
    let (opened, ended, whole) = searched(0);
    assert_eq!(whole.expect("AUTO, no read failing").rows().len(), 10);
    assert!(ended > opened, "the search read the data file");
    // Whichever read of the search fails, of an IVF's record as of any other, the search
    // returns the failure: it never answers as though the record were only unreadable.
    for fail in opened + 1..=ended {
        match searched(fail).2 {
            Err(Error::StoreIo { .. }) => {}
            other => panic!(
                "read {} of the {} of an AUTO search failed, and the search gave {other:?}",
                fail - opened,
                ended - opened
            ),
        }
    }
}

/// A filter no row can pass is answered with no rows and no work, by every mode and by a search,
/// a table read, a count and a write alike; a partition that is behind its writes is never
/// asked, so INDEXED is not refused on its account.
#[test]
fn a_filter_no_row_can_pass_is_no_work_and_never_refused() {
    let (_, db) = support::built(
        "no-row-search",
        DIMENSION,
        "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000",
        2000,
    );
    support::load_docs(&db, 2001..=2800, "b", gathered);
    let query = question(4);
    for filter in [
        "ctx = 'a' AND ctx = 'b'",
        "tag = 1 AND tag > 5",
        "ctx = 'a' AND ctx IN ('b', 'c')",
    ] {
        for mode in ["INDEXED", "AUTO", "EXACT", ""] {
            let answer = support::search(&db, &support::by_mode(Some(filter), mode, 10), &query)
                .unwrap_or_else(|e| {
                    panic!("{filter} under {mode}: no row can pass, so no refusal: {e:?}")
                });
            assert!(
                answer.rows().is_empty(),
                "{filter} under {mode}: no row can pass"
            );
            assert_eq!(
                (answer.rows_examined(), answer.distance_evaluations()),
                (0, 0),
                "{filter} under {mode}: nothing is read or compared"
            );
        }
        let table = support::run(&db, &format!("SELECT id FROM docs WHERE {filter}"));
        assert_eq!(
            (table.rows().len(), table.rows_examined()),
            (0, 0),
            "{filter}: a table read"
        );
        let count = support::run(&db, &format!("SELECT COUNT(*) FROM docs WHERE {filter}"));
        assert_eq!(
            count.rows_examined(),
            0,
            "{filter}: a count examines no row"
        );
        assert_eq!(
            count.rows()[0][0],
            Value::Int64(0),
            "{filter}: a count of none"
        );
        let write = support::run(&db, &format!("UPDATE docs SET tag = tag WHERE {filter}"));
        assert_eq!(
            write.rows_examined(),
            0,
            "{filter}: a write examines no row"
        );
    }
    // Selected partitions that are missing or hold no row answer empty in every mode.
    support::run(&db, "DELETE FROM docs WHERE ctx = 'b'");
    for (filter, mode) in ["ctx = 'b'", "ctx = 'c'"]
        .iter()
        .flat_map(|f| MODES.map(|m| (*f, m)))
    {
        let answer = support::search(&db, &support::by_mode(Some(filter), mode, 10), &query);
        let empty = answer.as_ref().is_ok_and(|answer| answer.rows().is_empty());
        assert!(
            empty,
            "{filter} under {mode}: nothing to search is empty: {answer:?}"
        );
    }
}
