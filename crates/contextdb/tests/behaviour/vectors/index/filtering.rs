fn grouped_docs(
    name: &str,
    vector: impl Fn(i64) -> Vec<f32>,
) -> (contextdb::Database, support::Stored) {
    let (_, db) = vecsearch::docs(name, DIMENSION, GROUPED);
    support::load_docs(&db, 1..=2000, "a", vector);
    support::index_all(&db);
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
    support::index_all(&db);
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

/// A store of 2,000 built rows under `a` grouped by INDEXING_THRESHOLD 1000, and five more under
/// `b` that its partition has after a maintenance pass; and what the store holds.
fn with_five_under_b(name: &str) -> (contextdb::Database, support::Stored) {
    let clauses = "PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000";
    let (_, db) = support::built(name, DIMENSION, clauses, 2000);
    support::load_docs(&db, 2001..=2005, "b", gathered);
    support::index_all(&db);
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
