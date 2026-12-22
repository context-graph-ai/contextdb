const MODES: [&str; 3] = ["INDEXED", "AUTO", "EXACT"];

/// A NaN bound sorts above every number, as in Postgres, so `distance < NaN` is true of every
/// row: the bound excludes nothing and the search answers as it does without the bound, in every
/// mode.
#[test]
fn a_nan_distance_bound_changes_no_row() {
    let (_, db) = support::built("nan-bound", DIMENSION, GROUPED, 2000);
    let query = question(4);
    for mode in ["INDEXED", "AUTO", "EXACT"] {
        let with = format!(
            "SELECT id, v <=> $q AS distance FROM docs WHERE v <=> $q < $nan ORDER BY distance USE VECTOR {mode} LIMIT 10"
        );
        let without = support::by_mode(None, mode, 10);
        let bounded = db
            .execute(&with, &params! { "q" => query.clone(), "nan" => f64::NAN })
            .unwrap_or_else(|e| panic!("{mode}: a NaN bound is not an error: {e:?}"));
        let plain = support::answer(&db, &without, &query);
        assert_eq!(
            bounded.rows(),
            plain.rows(),
            "{mode}: a NaN bound excludes nothing"
        );
        assert_eq!(
            plain.rows().len(),
            10,
            "{mode}: the search has ten rows to give"
        );
    }
}

/// A search INDEXED over three rows of a key range, ten asked for, is answered whole however few,
/// and under a bound that cuts nothing in the same order for the same work (a bound that has
/// dropped nothing changes nothing); a bound that cuts a row from those three answers the rows
/// within it, which are the exact scan's.
#[test]
fn a_bound_that_cuts_nothing_answers_as_without_it_and_one_that_cuts_answers_within_it() {
    let (_, db) = support::built("bound-refusal", DIMENSION, GROUPED, 2000);
    let stored = support::stored(&db, support::DOCS);
    let query = question(5);
    let few = "id <= 3";
    let passes = |row: &[Value]| matches!(row[0], Value::Int64(id) if id <= 3);
    let wanted = stored.nearest(passes, &query, 10);
    assert_eq!(wanted.len(), 3, "three rows pass the row conditions");
    let bounded = |bound: f64| {
        let filter = format!("v <=> $q < {bound:?} AND {few}");
        support::search(&db, &support::by_mode(Some(&filter), "INDEXED", 10), &query)
    };
    let sql = support::by_mode(Some(few), "INDEXED", 10);
    let plain = support::assert_nearest(&db, &sql, &query, &wanted, "three rows, however few");
    let none_cut = bounded(3.0).expect("a bound above every distance cuts nothing");
    assert_eq!(
        answer_with_work(&none_cut),
        answer_with_work(&plain),
        "a bound that drops nothing changes nothing"
    );
    let (near, far) = (wanted[1].distance, wanted[2].distance);
    assert!(
        near < far,
        "the third row is farther than the second, so a bound can lie between"
    );
    let cut = bounded((near + far) / 2.0).expect("a bound that cuts a row answers");
    support::assert_same_rows(
        &support::found(&cut, "cut"),
        &wanted[..2],
        "the rows within the bound, as the exact scan gives them",
    );
}

/// Past 4,096 partition tuples the filter still names its partitions: INDEXED, the default mode
/// and EXACT answer ids 1 and 2 in distance order; EXPLAIN plans the two partitions with no
/// refusal; and INDEXED counts the same work as the short form `a IN (1, 2)`, so it searched those
/// two and not all 200. The filter names 3,000 values of `a` in one case and 3,000 values of `b`
/// under another `a` in the other: more tuples than the cap.
#[test]
fn past_the_most_partition_tuples_every_mode_answers_from_the_partitions_named() {
    let folder = support::folder("tuples-cap");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE d2 (id INTEGER PRIMARY KEY, a INTEGER NOT NULL, b INTEGER NOT NULL, v VECTOR(2) PARTITION_KEY (a, b))",
    );
    let tx = db.transaction().expect("begin");
    for n in 1..=200_i64 {
        let v = vec![1.0_f32, n as f32 / 100.0];
        tx.run(
            "INSERT INTO d2 (id, a, b, v) VALUES ($id, $a, 1, $v)",
            &params! { "id" => n, "a" => n, "v" => v },
        )
        .expect("a row");
    }
    tx.commit().expect("commit");
    support::maintenance(&db);
    let list = |from: i64| {
        (from..from + 3000)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let filter = format!(
        "(a IN (1, 2, {}) OR (a = 9999 AND b IN (1, {})))",
        list(10_001),
        list(2)
    );
    let sql = |filter: &str, mode: &str| {
        format!("SELECT id FROM d2 WHERE {filter} ORDER BY v <=> [1.0, 0.0] {mode}LIMIT 10")
    };
    for mode in ["USE VECTOR INDEXED ", "", "USE VECTOR EXACT "] {
        let found = support::run(&db, &sql(&filter, mode)).rows().concat();
        let wanted = [Value::Int64(1), Value::Int64(2)];
        assert_eq!(found, wanted, "{mode:?}: ids 1 and 2 in distance order");
    }
    let indexed = sql(&filter, "USE VECTOR INDEXED ");
    let plan = db.explain(&indexed).unwrap().to_string();
    let said = |line: &str| plan.lines().any(|l| l.trim() == line);
    assert!(said("partitions: 2") && said("refusal: none"), "{plan}");
    let short = sql("a IN (1, 2)", "USE VECTOR INDEXED ");
    let work = |r: QueryResult| (r.rows_examined(), r.distance_evaluations());
    let same = work(support::run(&db, &indexed)) == work(support::run(&db, &short));
    assert!(
        same,
        "the long form searches the partitions the short one does"
    );
}

/// A partition that holds fewer than `k` live rows, searched under INDEXED with a key range and
/// a bound: a bound that cuts a row answers the rows within it, which are the exact scan's, and
/// one that cuts nothing answers the five whole, as the same search without it.
#[test]
fn a_short_partition_under_a_bound_answers_within_it_and_whole_when_it_did_not_cut() {
    let (db, stored) = with_five_under_b("short-partition");
    let query = question(5);
    let wanted = stored.nearest(in_b, &query, 8);
    assert_eq!(
        wanted.len(),
        5,
        "five rows lie in the partition, and eight are asked for"
    );
    let run = |bound: f64| {
        let filter = format!("v <=> $q < {bound:?} AND ctx = 'b' AND id > 2000");
        support::search(&db, &support::by_mode(Some(&filter), "INDEXED", 8), &query)
    };
    let plain = support::by_mode(Some("ctx = 'b' AND id > 2000"), "INDEXED", 8);
    support::assert_nearest(
        &db,
        &plain,
        &query,
        &wanted,
        "the five, however few, are answered",
    );
    let none_cut = run(3.0).expect("a bound above every distance cuts nothing");
    support::assert_same_rows(
        &support::found(&none_cut, "uncut"),
        &wanted,
        "as without it",
    );
    let (near, far) = (wanted[3].distance, wanted[4].distance);
    assert!(near < far, "the fifth row is farther than the fourth");
    let cut = run((near + far) / 2.0).expect("a bound that cuts a row answers");
    support::assert_same_rows(
        &support::found(&cut, "cut"),
        &wanted[..4],
        "the rows within the bound, as the exact scan gives them",
    );
}

/// The bound written the other way round is the same bound: `0.5 > v <=> $q` answers as
/// `v <=> $q < 0.5` and `0.5 >= v <=> $q` as `<= 0.5`.
#[test]
fn a_bound_written_with_the_distance_on_the_right_is_the_same_bound() {
    let (_, db) = support::built("bound-reversed", DIMENSION, GROUPED, 2000);
    let query = gathered(7);
    for (reversed, plain) in [
        ("0.5 > v <=> $q", "v <=> $q < 0.5"),
        ("0.5 >= v <=> $q", "v <=> $q <= 0.5"),
    ] {
        let search = |filter: &str| {
            support::search(&db, &support::by_mode(Some(filter), "INDEXED", 8), &query)
                .expect(filter)
        };
        let (a, b) = (search(reversed), search(plain));
        assert_eq!(a.rows(), b.rows(), "{reversed} and {plain}");
        assert_eq!(
            a.distance_evaluations(),
            b.distance_evaluations(),
            "{reversed}: the same cut-off"
        );
        assert!(
            !a.rows().is_empty(),
            "{reversed}: rows lie within the bound"
        );
    }
}

/// A search short of `k` under a bound, in either mode, answers as the exact scan does and
/// compares each vector at most twice; once the bound has cut, it stands for the last row while
/// the answer is short, so INDEXED ends short of the last group, in fewer units than without the
/// bound. The default mode's route may change during the find, so only its answer is asserted.
#[test]
fn a_search_short_under_a_bound_compares_less_than_without_it() {
    let (_, db) = support::built("bound-short", DIMENSION, GROUPED, 2000);
    let query = gathered(7);
    let exact = |filter: &str| {
        let sql = format!(
            "SELECT id, v <=> $q AS distance FROM docs WHERE {filter} ORDER BY (v <=> $q) + 0 LIMIT 8"
        );
        support::search(&db, &sql, &query).expect("the exact scan")
    };
    let filter = "v <=> $q < 0.3 AND tag = 7 AND id < 700";
    let wanted = exact(filter);
    assert!(
        !wanted.rows().is_empty() && wanted.rows().len() < 8,
        "a short answer"
    );
    for mode in ["", "INDEXED"] {
        let sql = support::by_mode(Some(filter), mode, 8);
        let got = support::search(&db, &sql, &query)
            .unwrap_or_else(|e| panic!("{mode:?}: a bound that cut rows answers short: {e:?}"));
        assert_eq!(got.rows(), wanted.rows(), "{mode:?}: the exact scan's rows");
        // Sealed vectors are screened by their one-byte copies first: at most two evaluations a row.
        assert!(
            got.distance_evaluations() <= 2 * 2000,
            "{mode:?}: {} compared of at most two for each of the 2,000 vectors",
            got.distance_evaluations()
        );
        if mode == "INDEXED" {
            let without = support::by_mode(Some("tag = 7 AND id < 700"), mode, 8);
            let without = support::answer(&db, &without, &query);
            let (under, over) = (work(&got), work(&without));
            assert!(
                under < over,
                "{under} units under the bound, {over} without it"
            );
        }
    }
}

/// A row whose bucketed distance passes the bound but whose exact distance does not is a cut
/// like any other: the search answers the rows within the bound, short of `k`, as the exact scan
/// does, and does not refuse. The bound lies a hair below the fifth row's exact distance.
#[test]
fn a_row_cut_by_its_exact_distance_is_a_cut_and_the_short_answer_stands() {
    let (db, stored) = with_five_under_b("exact-offer-cut");
    let query = question(5);
    let wanted = stored.nearest(in_b, &query, 8);
    assert_eq!(wanted.len(), 5, "five rows lie in the partition");
    let (fourth, fifth) = (wanted[3].distance, wanted[4].distance);
    let bound = fifth - (fifth - fourth).min(1e-6) / 2.0;
    assert!(
        bound > fourth && bound < fifth,
        "the bound lies between the fourth and the fifth"
    );
    let filter = format!("v <=> $q < {bound:?} AND ctx = 'b' AND id > 2000");
    let cut = support::search(&db, &support::by_mode(Some(&filter), "INDEXED", 8), &query)
        .expect("a row cut by its exact distance is a cut, so the short answer stands");
    support::assert_same_rows(
        &support::found(&cut, "cut"),
        &wanted[..4],
        "the rows within the bound",
    );
}
