//! One order out of several clues: the scores of real questions, and what counts when more rows come
//! than a clue lifts.

use crate::support;
use contextdb::{Database, Value, params};
use support::Run;

/// Runs statements, in which `@0.3` stands for a vector at the distance 0.3 from [1, 0].
fn save(db: &Database, sql: &str) {
    let mut parts = sql.split('@');
    let mut whole = parts.next().unwrap().to_owned();
    for part in parts {
        let end = part.find([',', ')']).unwrap();
        let x = 1.0 - part[..end].parse::<f64>().unwrap();
        whole += &format!("[{x:?}, {:?}]{}", (1.0 - x * x).sqrt(), &part[end..]);
    }
    whole
        .split(";\n")
        .for_each(|one| drop(support::run(db, one)));
}

/// Asserts the rows in the order of `best_match`, and what each lacks of a full score: read whole, and
/// as a page that has room for more.
fn lacks(db: &Database, clues: &str, from: &str, wanted: impl Iterator<Item = (i64, f64)>) {
    let wanted: Vec<_> = wanted.collect();
    for page in ["", " LIMIT 5000"] {
        let clues = format!("best_match({clues})");
        let sql = format!("SELECT id, {clues} FROM {from} ORDER BY {clues}{page}");
        let rows = support::rows(db, &sql);
        let same = |(row, (id, lacks)): (&Vec<Value>, &(i64, f64))| {
            row[0] == Value::Int64(*id)
                && matches!(row[1], Value::Float64(given) if (given - lacks).abs() < 1e-4)
        };
        assert!(
            rows.len() == wanted.len() && rows.iter().zip(&wanted).all(same),
            "a row lacks 1 for each clue less its scores, and none is taken out: {wanted:?}, not \
             {rows:?}\n{sql}"
        );
    }
}

#[test]
fn the_row_with_the_most_and_the_best_clues_comes_first() {
    let db = support::open(&support::folder("best-match-tables"));
    // `some` is NULL for a row without that clue. `level` is equally near for all.
    let tables = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2), some VECTOR(2), level VECTOR(2), ok BOOLEAN);
CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english');
INSERT INTO notes VALUES (3, 'Kowalski says the printer jams again', @0.19, NULL, @0.3, FALSE),
  (2, 'Kowalski paid his invoice', @0.36, @0.36, @0.3, TRUE),
  (1, 'The man from Kraków is angry about streaks on every page', @0.72, @0.72, @0.3, FALSE);
CREATE TABLE vans (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2), some TEXT);
CREATE INDEX vans_words ON vans USING words (body) WITH (language = 'english');
CREATE INDEX vans_some ON vans USING words (some) WITH (language = 'english');
INSERT INTO vans VALUES
  (4, 'A red van stopped at the gate', @0.21, 'A red van stopped at the gate'),
  (3, 'Red car parked by the fence', @0.24, NULL),
  (2, 'A white van stopped at the gate', @0.38, 'A white van stopped at the gate'),
  (1, 'Two people walked past', @0.55, 'Two people walked past');
CREATE TABLE moments (id INTEGER PRIMARY KEY, v VECTOR(2), some VECTOR(2), sound VECTOR(2), beam BOOLEAN);
INSERT INTO moments VALUES (4, @0.24, @0.24, @0.28, TRUE), (3, @0.22, @0.22, @0.83, FALSE),
  (2, @0.71, NULL, @0.25, TRUE), (1, @0.26, @0.26, @0.90, FALSE)";
    save(&db, tables);
    // A fit scores its share of the best fit, a distance (last - distance) / (last - nearest), TRUE 1.
    let wanted = "\
notes: body <@> $q, v <=> $v: 3 0, 2 1.0735, 1 1.2646
notes: body <@> $q, some <=> $v: 2 .7527, 3 1, 1 1.2646
notes: body <@> $q, v <=> $v, ok: 3 1, 2 1.0735, 1 2.2646
notes: body <@> $q, level <=> $v: 3 0, 1 .2646, 2 .7527
vans: body <@> 'red van', v <=> $v: 4 0, 3 .5856, 2 1, 1 2
vans: some <@> 'red van', v <=> $v: 4 0, 3 1.0882, 2 1.1760, 1 2
moments: v <=> $v, sound <=> $v: 4 .0870, 3 .8923, 2 1, 1 1.0816
moments: some <=> $v, sound <=> $v: 4 .5462, 3 .8923, 2 1, 1 2
moments: v <=> $v, sound <=> $v, beam: 4 .0870, 2 1, 3 1.8923, 1 2.0816";
    let question = "'Did Kowalski complain about the printer?'";
    for line in wanted.lines() {
        let [table, clues, rows] = line.split(": ").collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let row = |row: &str| {
            let (id, lacks) = row.split_once(' ').unwrap();
            (id.parse().unwrap(), lacks.parse().unwrap())
        };
        let clues = clues.replace("$q", question).replace("$v", "[1.0, 0.0]");
        lacks(&db, &clues, table, rows.split(", ").map(row));
    }
}

#[test]
fn a_vector_scores_up_to_the_hundredth_row_and_orders_all_of_them() {
    let db = support::open(&support::folder("best-match-hundredth"));
    // Row 150 is the nearest, row 51 the hundredth, row 1 the farthest.
    let far = |id: i64| 1.0 - ((150 - id) as f64 / 100.0).cos();
    let rows = (1..=150).map(|id| format!("({id}, @{:?})", far(id)));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    let meant = |id: i64| ((far(51) - far(id)) / far(51)).max(0.0);
    let alone = (1..=150).rev().map(|id| (id, 1.0 - meant(id)));
    lacks(&db, "v <=> [1.0, 0.0]", "t", alone);
}

#[test]
fn a_nearness_scores_from_the_nearest_to_the_farthest_of_the_rows_it_lifts() {
    let db = support::open(&support::folder("best-match-nearness"));
    // The hundred with the lowest keys are the nearest by the vector and are lifted. Of those 50 is
    // the nearest to 50 and 100 the farthest. The others have nothing of either clue.
    let rows = (1..=150).map(|id| format!("({id}, @{:?})", id as f64 / 1000.0));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    let score = |id: i64| match id {
        ..=100 => (100 - id) as f64 / 99.0 + (50 - (id - 50).abs()) as f64 / 50.0,
        _ => 0.0,
    };
    let mut wanted: Vec<_> = (1..=150).map(|id| (id, 2.0 - score(id))).collect();
    wanted.sort_by(|a, b| a.1.total_cmp(&b.1));
    lacks(&db, "v <=> [1.0, 0.0], id <-> 50", "t", wanted.into_iter());
}

#[test]
fn a_nearness_too_far_for_a_number_is_a_missing_clue() {
    let db = support::open(&support::folder("best-match-too-far"));
    let far = format!("1{}.0", "0".repeat(308));
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, n REAL, v VECTOR(2))";
    let rows = format!("(1, -{far}, @0.0), (2, 0.0, @0.0), (3, {far}, @0.0)");
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    // Row 1 is at 0, row 2 the farthest that a number tells, row 3 at twice that.
    let wanted = [(1, 0.0), (2, 1.0), (3, 1.0)].into_iter();
    lacks(&db, &format!("v <=> [1.0, 0.0], n <-> -{far}"), "t", wanted);
}

#[test]
fn past_the_hundredth_of_two_vectors_the_row_that_is_nearer_on_one_comes_first() {
    let db = support::open(&support::folder("best-match-two-vectors"));
    // The rows to 100 are the hundred nearest on both: from 0.001 to 0.1 on the first and from 0.005
    // to 0.5, five times as wide, on the second. Behind them each row gives nothing. Row 103 is 0.02
    // past the hundredth on the second, 4 in 100 of its scale; row 102 is 0.01 past it on the first,
    // 10 in 100 of that; row 104 is 30 in 100 past it, and row 101 61 in 100.
    let rows =
        (1..=100).map(|id| format!("({id}, @{:?}, @{:?})", id as f64 / 1e3, id as f64 / 2e2));
    let past = [
        "(101, @0.9, @0.8)",
        "(102, @0.11, @0.9)",
        "(103, @0.9, @0.52)",
        "(104, @0.13, @0.9)",
    ];
    let rows = rows.chain(past.map(str::to_owned));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2), w VECTOR(2))";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    let hundred = (1..=100).map(|id| (id, 2.0 * (id - 1) as f64 / 99.0));
    let past = [103, 102, 104, 101].map(|id| (id, 2.0));
    let clues = "v <=> [1.0, 0.0], w <=> [1.0, 0.0]";
    lacks(&db, clues, "t", hundred.chain(past));
}

#[test]
fn rows_in_a_replaced_state_set_no_scale_and_take_no_place_of_the_hundred() {
    let db = support::open(&support::folder("best-match-replaced"));
    let table = "\
CREATE TABLE t (id INTEGER PRIMARY KEY, status TEXT NOT NULL, v VECTOR(2))
  STATE MACHINE (status: active -> [replaced]) PROPAGATE ON STATE replaced EXCLUDE VECTOR";
    let old = (1..=120).map(|id| format!("({id}, 'replaced', @0.0)"));
    let new = [
        "(201, 'active', @0.2)",
        "(202, 'active', @0.3)",
        "(203, 'active', @0.6)",
    ];
    let rows = old.chain(new.map(str::to_owned));
    let rows = rows.collect::<Vec<_>>().join(", ");
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    let clues = "v <=> [1.0, 0.0], id = 203";
    lacks(
        &db,
        clues,
        "t",
        [(201, 1.0), (203, 1.0), (202, 1.25)].into_iter(),
    );
    let page = format!("SELECT id FROM t ORDER BY best_match({clues}) LIMIT 3");
    assert_eq!(
        support::ids(&db, &page),
        [201, 203, 202],
        "the replaced rows are nearer and are left out"
    );
}

#[test]
fn of_rows_alike_a_fact_lifts_the_first_100_by_a_vector_and_the_first_2000_by_a_word() {
    let db = support::open(&support::folder("best-match-lifted"));
    let rows = (1..=2_001).map(|id| format!("({id}, 'refund', @0.0)"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2));
CREATE INDEX t_words ON t USING words (body)";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    // 101 rows pass WHERE, and only the one with the last key is TRUE.
    let wanted = (1_900..=2_000).map(|id| (id, if id < 2_000 { 1.0 } else { 2.0 }));
    let clues = "v <=> [1.0, 0.0], id = 2000";
    lacks(&db, clues, "t WHERE id BETWEEN 1900 AND 2000", wanted);
    let fits = "SELECT id FROM t ORDER BY best_match(body <@> 'refund', id > 1997) LIMIT 5";
    assert_eq!(
        support::ids(&db, fits),
        [1_998, 1_999, 2_000, 1, 2],
        "what is TRUE comes first among 2,000 equal fits, and the one after them is not lifted"
    );
}

#[test]
fn rows_alike_out_of_a_with_are_lifted_one_by_one() {
    let db = support::open(&support::folder("best-match-alike"));
    let rows = (1..=300).map(|id| format!("({id}, @0.0)"));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2))";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    // Rows of a WITH have no key, and 300 alike are still 300 rows.
    let alike = "WITH alike AS (SELECT v, id > 0 AS yes FROM t), \
                 found AS (SELECT best_match(v <=> [1.0, 0.0], yes) AS lacks FROM alike) \
                 SELECT COUNT(*) FROM found GROUP BY lacks ORDER BY lacks";
    assert_eq!(
        support::ids(&db, alike),
        [100, 200],
        "a hundred are lifted, the others are not"
    );
    // The hundred that arrive first are lifted: 50 is one of them, and 257 is not.
    let rest = (1..=300).filter(|id| *id != 50);
    let rest = rest.map(|id| (id, if id <= 100 { 1.0 } else { 2.0 }));
    let wanted = [(50, 0.0)].into_iter().chain(rest);
    let from = "(SELECT id, v FROM t ORDER BY id) alike";
    lacks(&db, "v <=> [1.0, 0.0], id = 50 OR id = 257", from, wanted);
}

/// Texts of one word each, so that a fit follows from how many texts have the word.
fn colours(name: &str) -> Database {
    let db = support::open(&support::folder(name));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT)",
        "INSERT INTO t VALUES (1, 'red'), (2, 'blue'), (3, 'green')",
        "CREATE INDEX t_words ON t USING words (b)",
    ]);
    db
}

#[test]
fn how_well_a_row_fits_goes_by_the_rows_as_the_transaction_has_them() {
    let db = colours("best-match-transaction");
    // The rows with the word, of so many texts, whichever way they are asked for.
    let fits = |on: &dyn Run, when: &str, word: &str, ids: &[i64], texts: f64| {
        let fit = support::word_fit(ids.len() as f64, texts);
        for (first, number) in [
            (format!("b <@> '{word}'"), fit),
            (format!("best_match(b <@> '{word}')"), 0.0),
        ] {
            let wanted: Vec<_> = ids.iter().map(|id| (*id, Some(number))).collect();
            for page in ["", " LIMIT 3"] {
                let sql = format!("SELECT id, {first} FROM t ORDER BY {first}{page}");
                support::assert_numbers(
                    &support::rows(&on, &sql),
                    &wanted,
                    &format!("{when}: {sql}"),
                );
            }
        }
    };
    fits(&db, "at first", "red", &[1], 3.0);
    let tx = db.transaction().unwrap();
    support::run(&tx, "UPDATE t SET b = 'pink' WHERE id = 1");
    fits(&tx, "changed in the transaction", "pink", &[1], 3.0);
    fits(&tx, "changed in the transaction", "red", &[], 3.0);
    tx.rollback();
    fits(&db, "rolled back", "red", &[1], 3.0);
    fits(&db, "rolled back", "pink", &[], 3.0);
    let tx = db.transaction().unwrap();
    support::run(&tx, "INSERT INTO t VALUES (4, 'red')");
    fits(&tx, "added in the transaction", "red", &[1, 4], 4.0);
    tx.commit().unwrap();
    fits(&db, "committed", "red", &[1, 4], 4.0);
}

#[test]
fn a_question_bound_to_a_name_is_answered_as_in_quotes_and_null_finds_nothing() {
    let db = colours("best-match-bound");
    for first in ["b <@> $q", "best_match(b <@> $q)"] {
        for page in ["", " LIMIT 1"] {
            let sql = format!("SELECT id FROM t ORDER BY {first}{page}");
            for (question, wanted) in [
                (support::text("red"), &[[Value::Int64(1)]][..]),
                (Value::Null, &[]),
            ] {
                let given = db.execute(&sql, &params! { "q" => question.clone() });
                let given = given.unwrap_or_else(|error| panic!("{sql}, {question:?}: {error}"));
                assert_eq!(given.rows(), wanted, "{sql}, asked for {question:?}");
                if question == Value::Null && !page.is_empty() {
                    let read = given.rows_examined();
                    assert_eq!(
                        read, 0,
                        "{sql}: no row fits NULL, so none can come onto the page"
                    );
                }
            }
        }
    }
}

#[test]
fn a_score_stands_beside_an_id_that_is_made_for_the_row() {
    let db = colours("best-match-made-id");
    let score = "best_match(b <@> 'red')";
    let sql = format!("SELECT uuidv7(), {score} FROM t ORDER BY {score}");
    let rows = support::rows(&db, &sql);
    assert!(
        matches!(&rows[..], [row] if matches!(row[..], [Value::Uuid(_), Value::Float64(0.0)])),
        "the one row with the word, an id of its own and its score, which lacks nothing: {rows:?}"
    );
}

#[test]
fn rows_ordered_by_the_second_id_that_is_made_for_them_come_in_that_order() {
    let db = support::open(&support::folder("order-by-second-made-id"));
    // `one` rises from row to row as they are saved, and `other` is the id that a row was given.
    support::run(&db, "CREATE TABLE t (given UUID, id INTEGER PRIMARY KEY)");
    let given = support::context;
    for (id, at) in [(1, 2), (2, 4), (3, 1), (4, 3)] {
        let row = params! { "id" => id, "given" => given(at) };
        db.execute("INSERT INTO t VALUES ($given, $id)", &row)
            .unwrap();
    }
    let sql = "SELECT uuidv7() AS one, COALESCE(given, uuidv7()) AS other FROM t ORDER BY other";
    let rows = support::rows(&db, sql);
    let other: Vec<_> = rows.iter().map(|row| row[1].clone()).collect();
    let rising = [1, 2, 3, 4].map(|at| Value::Uuid(given(at)));
    assert_eq!(other, rising, "the rows come in the order of `other`");
}

#[test]
fn a_row_has_the_same_number_in_whatever_order_the_rows_are_asked_for() {
    let db = support::open(&support::folder("best-match-orders"));
    // All are at one distance, and by topic and price the row with the last key comes first.
    let rows = (1..=101).map(|id| format!("({id}, {}, {}, @0.0)", (101 - id) / 2, 101 - id));
    let rows = rows.collect::<Vec<_>>().join(", ");
    let table =
        "CREATE TABLE t (id INTEGER PRIMARY KEY, topic INTEGER, price INTEGER, v VECTOR(2))";
    save(&db, &format!("{table};\nINSERT INTO t VALUES {rows}"));
    // Only the last row is TRUE, and it is not among the hundred of the lowest keys that are lifted.
    let wanted = (1..=101).map(|id| (id, if id < 101 { 1.0 } else { 2.0 }));
    let clues = "v <=> [1.0, 0.0], id = 101";
    let sql = format!("SELECT id, best_match({clues}) AS lacks FROM t ORDER BY topic, price");
    for indexed in [false, true] {
        if indexed {
            support::run(&db, "CREATE INDEX t_topic ON t (topic)");
        }
        lacks(&db, clues, "t", wanted.clone());
        let given = support::rows(&db, &sql);
        let wanted = wanted.clone().rev();
        let wanted: Vec<_> = wanted
            .map(|(id, lacks)| [Value::Int64(id), Value::Float64(lacks)])
            .collect();
        assert_eq!(
            given, wanted,
            "an index on topic there: {indexed}. The numbers are those of ORDER BY best_match"
        );
    }
    let equal = "SELECT id, best_match(v <=> [1.0, 0.0]) FROM t \
         ORDER BY v <=> [1.0, 0.0], id DESC USE VECTOR EXACT LIMIT 1";
    assert_eq!(
        support::rows(&db, equal),
        [[Value::Int64(101), Value::Float64(1.0)]],
        "101 rows are equally near: the next sort key says which comes first, and the hundred of \
         the lowest keys are lifted"
    );
}

#[test]
fn a_function_that_is_true_or_false_counts_as_a_condition() {
    let db = notes("best-match-functions", "(2)");
    insert(
        &db,
        [(1, "FALSE"), (2, "NULL")]
            .map(|(id, ok)| format!("{id}, 'refund', 'a', NULL, NULL, 7, {ok}"))
            .into_iter(),
    );
    let clues = "body <@> 'refund', COALESCE(ok, FALSE)";
    lacks(&db, clues, "notes", [(1, 1.0), (2, 1.0)].into_iter());
}

fn notes(name: &str, w: &str) -> Database {
    let db = support::open(&support::folder(name));
    db.run_all(&[
        &format!(
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, title TEXT, v VECTOR(2), \
             w VECTOR{w}, n INTEGER, ok BOOLEAN)"
        ),
        "CREATE INDEX notes_body ON notes USING words (body)",
        "CREATE INDEX notes_title ON notes USING words (title)",
        "CREATE INDEX notes_n ON notes (n)",
    ]);
    db
}

/// Saves these rows in one commit; fewer than 250 stay out of the word index's blocks.
fn insert(db: &Database, rows: impl Iterator<Item = String>) {
    let rows = rows.collect::<Vec<_>>().join("), (");
    support::run(db, &format!("INSERT INTO notes VALUES ({rows})"));
}

/// Asserts that a page is the part that `LIMIT` and `OFFSET` name of the answer without a LIMIT,
/// for which every row is read. Returns that answer. `rest` has FIRST for the first sort key.
fn same_pages(db: &Database, first: &str, numbers: &str, rest: &str) -> Vec<Vec<Value>> {
    let rest = rest.replace("FIRST", first);
    let whole = format!("SELECT id, {first} AS first, {numbers} FROM notes {rest}");
    let likely = "rows: only those that can still come onto the page";
    let all = "rows: every row that passes WHERE (has no LIMIT)";
    for (sql, rows) in [(format!("{whole} LIMIT 10"), likely), (whole.clone(), all)] {
        let text = db.explain(&sql).unwrap().to_string();
        assert!(text.contains(rows), "{sql}\nis not `{rows}`:\n{text}");
    }
    let every = support::rows(db, &whole);
    let end = every.len();
    let past = [(7, end.max(3) - 3), (5, end + 5)];
    let pages = [(10, 0), (10, 10), (100, 0), (200, 0), (100, 250)];
    for (limit, offset) in pages.into_iter().chain(past) {
        let sql = format!("{whole} LIMIT {limit} OFFSET {offset}");
        let wanted = &every[offset.min(end)..(offset + limit).min(end)];
        support::assert_same_rows(&support::rows(db, &sql), wanted, &sql);
    }
    every
}

#[test]
fn a_page_has_the_rows_and_numbers_that_reading_every_row_gives_it() {
    const CLUES: [&str; 4] = [
        "body <@> 'refund sync'",
        "title <@> 'printer'",
        "v <=> [1.0, 0.0]",
        "w <=> [0.2, 0.9, 0.4]",
    ];
    let db = notes("best-match-pages", "(3)");
    // A later word is in more notes. Few different `v`: many rows are equally near.
    let words: Vec<_> = "rare angry sync refund printer invoice the"
        .split(' ')
        .collect();
    let row = |id: i64| {
        let mut fixed = support::Fixed::seeded(id);
        let mut text = |most| {
            let count = fixed.below(most);
            let text = (0..count).map(|_| words[fixed.below(49).isqrt() as usize]);
            format!("'{}'", text.collect::<Vec<_>>().join(" "))
        };
        let mut values = vec![id.to_string(), text(12), text(4)];
        values.push(format!("[{}.0, {}.0]", fixed.below(5), fixed.below(5)));
        values.push(format!("{:?}", [(); 3].map(|()| fixed.unit())));
        values.push(fixed.below(10).to_string());
        values.push((fixed.below(2) == 0).to_string());
        let nulls = values[1..].iter_mut().filter(|_| fixed.below(8) == 0);
        nulls.for_each(|value| *value = "NULL".into());
        values.join(", ")
    };
    insert(&db, (1..=560).map(row));
    insert(&db, (561..=600).map(row));
    let change = "UPDATE notes SET body = 'refund it', v = [3.0, 1.0] WHERE id > 200 AND id < 230";
    db.run_all(&[change, "DELETE FROM notes WHERE id > 500 AND id < 540"]);
    let forms = "best_match(0, 2)|best_match(0, 3, ok)|best_match(0, 2, n <-> 4)|best_match(0, 1, 3)|\
                 best_match(2, 3)|best_match(0, 2, 3)|best_match(0)|best_match(3)|0";
    let filters = [
        "",
        "WHERE n = 3",
        "WHERE body @@ 'printer'",
        "WHERE ok AND n < 6",
    ];
    for (at, form) in forms.split('|').enumerate() {
        // A digit below 4 is the clue at that place.
        let clue = |c: char| {
            CLUES
                .get(c.to_digit(10)? as usize)
                .map(|clue| clue.to_string())
        };
        let form: String = form.chars().map(|c| clue(c).unwrap_or(c.into())).collect();
        for (round, then) in ["", ", n", ", n DESC", ", v <=> [1.0, 0.0] DESC"]
            .iter()
            .enumerate()
        {
            let rest = format!("{} ORDER BY FIRST{then}", filters[(at + round) % 4]);
            same_pages(&db, &form, &CLUES.join(", "), &rest);
        }
    }
}

#[test]
fn a_page_is_right_where_the_first_lists_do_not_hold_its_rows() {
    // The order, a place in it and the row there, then the rows up to an id: body, title and v.
    // By $near alone the hundredth row is [100, 70]. Behind it 98 rows and 20 a little farther have
    // one score. A fact lifts the first 2,000 by the words, and row 2,600 is past them unless WHERE
    // picks it out.
    // Rows of one fit come by their keys, also where every 25th waits outside the blocks.
    // Nine rows are better than any that no list holds, and row 250 is the tenth.
    // Of the first 2,000 by 'refund' WHERE takes out one, and row 2,001 comes in before row 2,002.
    const CASES: &str = "\
$both|WHERE id > 150 ORDER BY FIRST|0|151|150>'refund', NULL, [1.0, 0.0]|400>'refund for a van', NULL, [1.0, $slope]
$both|ORDER BY FIRST|0|400|399>'refund for a van', NULL, [1.0, $slope]|400>'refund', NULL, [1.0, 0.0]
best_match($fit, title <@> 'printer')|ORDER BY FIRST|0|241|120>'refund', NULL, NULL|240>NULL, 'printer', NULL|241>'refund van', 'printer van', NULL
best_match($fit, title <@> 'printer')|ORDER BY FIRST|9|250|9>'refund refund', 'printer printer', NULL|129>'refund', NULL, NULL|249>NULL, 'printer', NULL|250>'refund van', 'printer van', NULL
best_match($near)|ORDER BY FIRST|119|20|20>NULL, NULL, [27.0, 297.0]|119>NULL, NULL, [1.0, 0.0]|120>NULL, NULL, [100.0, 70.0]|218>NULL, NULL, [1.0, 11.0]
best_match($fit)|ORDER BY FIRST, n|0|2600|2600>'refund', NULL, NULL
best_match($fit)|ORDER BY FIRST, n DESC|2599|2600|2600>'refund', NULL, NULL
$fit|ORDER BY FIRST, n|0|2600|2600>'refund', NULL, NULL
$fit|ORDER BY FIRST|0|1|2600>'refund', NULL, NULL
best_match($fit, n = -2600)|ORDER BY FIRST|2599|2600|2600>'refund', NULL, NULL
best_match($fit, n = -2600)|WHERE id > 2500 ORDER BY FIRST|0|2600|2600>'refund', NULL, NULL
best_match($fit, title <@> 'printer', n = -2001)|WHERE id > 1 ORDER BY FIRST|0|2001|20>'refund refund', NULL, NULL|2001>'refund', NULL, NULL|2002>'refund', 'printer', NULL|2003>NULL, 'printer printer', NULL";
    let far = |v: [f32; 2]| support::distance(&v, &[1.0, 0.0]);
    let [last, nearer, farther] = [[100.0, 70.0], [1.0, 11.0], [27.0, 297.0]].map(far);
    assert!(nearer < farther && (last - nearer) / last == (last - farther) / last);
    let mut kept: Option<(String, Database)> = None;
    for (at, case) in CASES.lines().enumerate() {
        // Cases that follow each other with the same rows are asked of one store.
        let rows = case.splitn(5, '|').last().unwrap();
        let case = case.replace("$both", "best_match($fit, $near)");
        let case = case
            .replace("$fit", "body <@> 'refund'")
            .replace("$near", "v <=> [1.0, 0.0]");
        let [first, rest, place, id, spans @ ..] = &case.split('|').collect::<Vec<_>>()[..] else {
            panic!("{case}");
        };
        let spans = spans.iter().map(|span| span.split_once('>').unwrap());
        let spans: Vec<(i64, _)> = spans.map(|(to, row)| (to.parse().unwrap(), row)).collect();
        let row = |id: i64| {
            let (_, row) = spans.iter().find(|(to, _)| id <= *to).unwrap();
            let row = row.replace("$slope", &format!("{:?}", id as f64 / 146.0));
            format!("{id}, {row}, NULL, {}, NULL", -id)
        };
        if kept.as_ref().is_none_or(|(of, _)| of != rows) {
            let db = notes(&format!("best-match-lists-{at}"), "(3)");
            for late in [false, true] {
                let ids = (1..=spans.last().unwrap().0).filter(|id| (id % 25 == 0) == late);
                insert(&db, ids.map(row));
            }
            kept = Some((rows.into(), db));
        }
        let (_, db) = kept.as_ref().unwrap();
        let every = same_pages(db, first, "n", rest);
        let at_place = every[place.parse::<usize>().unwrap()][0].clone();
        assert_eq!(at_place, Value::Int64(id.parse().unwrap()), "{case}");
    }
}

#[test]
fn a_row_the_vector_index_passed_over_is_found_by_its_words_and_counts_as_past_the_hundredth() {
    let db = notes(
        "best-match-passed-over",
        "(16) INDEXING_THRESHOLD 1000 PROBES 1",
    );
    let row = |id| {
        format!(
            "{id}, 'w{id}', NULL, NULL, {:?}, NULL, NULL",
            support::vector(id, 16)
        )
    };
    insert(&db, (1..=2_000).map(row));
    support::index_all(&db);
    let question = support::vector(3_000, 16);
    let near = format!("w <=> {question:?}");
    let nearest =
        |mode| format!("SELECT id FROM notes ORDER BY {near} USE VECTOR {mode} LIMIT 100");
    let [found, every] = ["AUTO", "EXACT"].map(|mode| support::ids(&db, &nearest(mode)));
    // Without a row passed over, the hundredth: it too gives nothing by its vector.
    let id = every.iter().find(|id| !found.contains(id));
    let id = *id.unwrap_or(&every[99]);
    let clues = format!("best_match(body <@> 'w{id}', {near})");
    let page = |rest: &str| {
        let sql = format!("SELECT id, {clues}, {near} FROM notes ORDER BY {clues} {rest}");
        support::rows(&db, &sql)
    };
    let hundred = page("LIMIT 100");
    let distance = support::distance(&support::vector(id, 16), &question);
    let wanted = [
        Value::Int64(id),
        Value::Float64(1.0),
        Value::Float64(distance),
    ];
    let why = "behind the nearest: its word gives 1, its true distance is shown and gives nothing";
    assert_eq!(hundred[1], wanted, "{why}");
    let tens = (0..10).flat_map(|at| page(&format!("LIMIT 10 OFFSET {at}0")));
    let tens: Vec<_> = tens.collect();
    support::assert_same_rows(&tens, &hundred, "ten pages follow on without a gap");
    let long = page("LIMIT 50001");
    let what = "a page with room for every row begins with the same hundred";
    support::assert_same_rows(&long[..100], &hundred, what);
    let [exact, every] = ["USE VECTOR EXACT LIMIT 100", ""].map(page);
    support::assert_same_rows(&exact, &every[..100], "EXACT passes over no row");
}
