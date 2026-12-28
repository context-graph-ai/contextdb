//! One order out of several clues: the scores of real questions, and what counts when more rows come
//! than a clue lifts.

mod support;

use contextdb::{Database, Value};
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

/// Asserts the rows in the order of `best_match`, and what each lacks of a full score.
fn lacks(db: &Database, clues: &str, from: &str, wanted: impl Iterator<Item = (i64, f64)>) {
    let wanted: Vec<_> = wanted.collect();
    let sql = format!("SELECT id, best_match({clues}) AS lacks FROM {from} ORDER BY lacks");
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
    lacks(&db, "v <=> [1.0, 0.0]", "t", alone.clone());
    // A nearness lifts the hundred, and its scale ends at the farthest of them.
    let near = |id: i64| (id - 51).max(0) as f64 / 99.0;
    let lifted = alone.map(|(id, lacks)| (id, 1.0 + lacks - near(id)));
    lacks(&db, "v <=> [1.0, 0.0], id <-> 150", "t", lifted);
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
    // Rows of a WITH have no key, and 101 alike are still 101 rows.
    let alike = "WITH alike AS (SELECT v, id > 0 AS yes FROM t WHERE id <= 101), \
                 found AS (SELECT best_match(v <=> [1.0, 0.0], yes) AS lacks FROM alike) \
                 SELECT COUNT(*) FROM found GROUP BY lacks ORDER BY lacks";
    assert_eq!(
        support::ids(&db, alike),
        [100, 1],
        "a hundred are lifted, one is not"
    );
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

/// Which a nearness is not: the nearest row has all of its clue, however far it is.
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
    // Of the first 2,000 by 'refund' WHERE takes out one, and row 2,001 comes in before row 2,002.
    const CASES: &str = "\
$both|WHERE id > 150 ORDER BY FIRST|0|151|150>'refund', NULL, [1.0, 0.0]|400>'refund for a van', NULL, [1.0, $slope]
$both|ORDER BY FIRST|0|400|399>'refund for a van', NULL, [1.0, $slope]|400>'refund', NULL, [1.0, 0.0]
best_match($fit, title <@> 'printer')|ORDER BY FIRST|0|241|120>'refund', NULL, NULL|240>NULL, 'printer', NULL|241>'refund van', 'printer van', NULL
best_match($near)|ORDER BY FIRST|119|20|20>NULL, NULL, [27.0, 297.0]|119>NULL, NULL, [1.0, 0.0]|120>NULL, NULL, [100.0, 70.0]|218>NULL, NULL, [1.0, 11.0]
best_match($fit)|ORDER BY FIRST, n|0|2600|2600>'refund', NULL, NULL
best_match($fit)|ORDER BY FIRST, n DESC|2599|2600|2600>'refund', NULL, NULL
$fit|ORDER BY FIRST, n|0|2600|2600>'refund', NULL, NULL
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
    let id = every.into_iter().find(|id| !found.contains(id));
    let id = id.expect("one list of the index does not hold the hundred nearest");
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
    let [exact, every] = ["USE VECTOR EXACT LIMIT 100", ""].map(page);
    support::assert_same_rows(&exact, &every[..100], "EXACT passes over no row");
}
