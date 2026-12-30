//! Measures similarity search on generated vectors under each mode, EXACT, INDEXED and AUTO: its
//! time, its recall against EXACT, and the size of the store. Prints one number per line as
//! `name value unit`.
//!
//! - `vector_search small <folder>` loads 20,000 rows with a vector of 384 numbers made from the
//!   row number, 500 to a commit, seals them, searches for the 10 nearest of 100 further
//!   vectors after 5 searches that are not timed, and prints the search time and the store's
//!   size beside the bytes held.
//! - `vector_search index <folder>` measures similarity search under each mode on a million generated
//!   vectors of 768 numbers in one partition, a row being an INTEGER key and the vector, and
//!   then on a million generated sightings: lines `synthetic_1000000_...` and
//!   `sightings_1000000_...`. `vector_search synthetic <rows> <folder>` and `vector_search sightings <rows>
//!   <folder>` do one of the two at another size. The first are the index pilot's vectors, to
//!   the number: a xorshift from `0x9E37_79B9_7F4A_7C15`, 300 hidden centroids, each vector a
//!   centroid plus 0.06 of noise a number, and 100 questions with four thirds of that noise. The
//!   second stand in for a camera store: three classes, a subject for every 2,500 rows with
//!   eight directions of its own for its appearance, tracks of ten sightings whose appearance
//!   drifts, a little noise on every number; 100 questions, eighty new sightings of stored
//!   subjects and twenty of subjects never stored. Each case loads two stores, 500 rows to a
//!   commit: one whose column declares `INDEXING_THRESHOLD 1000000000`, so that nothing is grouped,
//!   sealed and searched under EXACT; and one that declares nothing, with every maintenance
//!   cycle run, opened and searched once in a new process (`vector_search first ...`, which the
//!   program starts itself as) and then searched, in one read session under 1 GiB, under
//!   EXACT, INDEXED and AUTO in turn: every question once after 5 searches of each mode that
//!   are not timed. On sightings a hundred stored vectors are then each searched for by itself.
//! - `vector_search rebuild <rows> <folder>` builds the index pilot's vectors, writes the same
//!   vectors negated (every centre moved) and builds again, then asks 100 questions of both
//!   kinds under each mode (`rebuild_<rows>_find_...`, each mode's `_recall` against EXACT).
//! - `vector_search sightings <rows> --contexts <n> <folder>`: a find over one and over all of
//!   `n` Contexts, and searches while the index is built.
//! - `vector_search bound <rows> <store>`: a find with a bound on the distance, on a store
//!   `vector_search sightings <rows>` built, beside the same find without it (see [`bound`]). It
//!   is the only one that passes or fails.

use std::ffi::OsStr;
use std::path::Path;

use crate::sightings::{DIMENSIONS, Random, Sightings};
use crate::support::{
    self, EXACT, Fallible, READER_LIMIT, Values, bytes_on_disk, line, mebibytes, milliseconds,
    percentile, ratio, seconds, timed, vector_of,
};
use contextdb::{CloseError, Database, DatabaseOpenOptions, Value, params};

/// 20,000 vectors of 384 numbers, sealed, and the 10 nearest of 100 others.
pub fn small(folder: &Path) -> Fallible<()> {
    const ROWS: i64 = 20_000;
    const PER_COMMIT: i64 = 500;
    const DIMENSIONS: usize = 384;
    let db = Database::open(folder)?;
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(384))",
        &params! {},
    )?;
    for first in (1..=ROWS).step_by(PER_COMMIT as usize) {
        let tx = db.transaction()?;
        for id in first..first + PER_COMMIT {
            tx.execute(
                "INSERT INTO items (id, embedding) VALUES ($id, $embedding)",
                &params! { "id" => id, "embedding" => vector_of(id as u64, DIMENSIONS) },
            )?;
        }
        tx.commit()?;
    }
    support::maintenance(&db)?;
    let mut times = Vec::new();
    for n in -5..100 {
        let q = vector_of((ROWS + 6 + n) as u64, DIMENSIONS);
        let (found, time) = timed(|| {
            db.execute(
                "SELECT id, embedding <=> $q AS distance FROM items ORDER BY distance LIMIT 10",
                &params! { "q" => q },
            )
        });
        found?;
        if n >= 0 {
            times.push(time);
        }
    }
    db.close().map_err(CloseError::into_error)?;
    line(
        "vectors_20000_find_p95",
        milliseconds(percentile(&times, 0.95)),
        "ms",
    );
    let on_disk = bytes_on_disk(folder).expect("the store's folder can be listed");
    line("vectors_20000_store_size", mebibytes(on_disk), "MiB");
    let held = ROWS as u64 * (8 + 4 * DIMENSIONS as u64);
    line("vectors_20000_size_over_held", ratio(on_disk, held), "x");
    Ok(())
}

/// What a case's rows are handed to, one vector after another.
type Each<'a> = &'a mut dyn FnMut(Vec<f32>) -> Fallible<()>;

/// The index pilot's vectors, to the number: hands `each` every row in order and answers the
/// 100 questions, which the generator makes after the rows.
fn synthetic(rows: usize, each: Each<'_>) -> Fallible<Vec<Vec<f32>>> {
    fn norm(v: &mut [f32]) {
        let n = v.iter().map(|x| x * x).sum::<f32>().sqrt();
        v.iter_mut().for_each(|x| *x /= n);
    }
    let mut rng = Random(0x9E37_79B9_7F4A_7C15);
    let (nc, noise) = (300_u64, 0.06_f32);
    let mut centers = Vec::new();
    for _ in 0..nc {
        let mut c: Vec<f32> = (0..DIMENSIONS).map(|_| rng.g()).collect();
        norm(&mut c);
        centers.push(c);
    }
    for _ in 0..rows {
        let c = &centers[(rng.next() % nc) as usize];
        let mut v: Vec<f32> = c.iter().map(|x| x + noise * rng.g()).collect();
        norm(&mut v);
        each(v)?;
    }
    let mut questions = Vec::new();
    for _ in 0..100 {
        let c = &centers[(rng.next() % nc) as usize];
        let mut q: Vec<f32> = c.iter().map(|x| x + noise * 4.0 / 3.0 * rng.g()).collect();
        norm(&mut q);
        questions.push(q);
    }
    Ok(questions)
}

/// The search of a generated case: what follows `ORDER BY distance`, and the vector.
fn nearest(tail: &str, question: &[f32]) -> (String, Values) {
    let sql =
        format!("SELECT id, embedding <=> $query AS distance FROM items ORDER BY distance{tail}");
    (sql, params! { "query" => question.to_vec() })
}

/// A new store of the generated cases' table, its vector column declared with `clauses`, and
/// every row that `rows` hands over inserted, 500 to a commit, under the keys 0, 1, 2 and so
/// on. Answers the store and what `rows` answers.
fn filled<T>(
    store: &Path,
    clauses: &str,
    rows: &dyn Fn(Each<'_>) -> Fallible<T>,
) -> Fallible<(Database, T)> {
    let db = Database::open(store)?;
    db.execute(
        &format!("CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(768){clauses})"),
        &params! {},
    )?;
    let mut tx = db.transaction()?;
    let mut id = 0_i64;
    let answered = rows(&mut |vector| {
        tx.execute(
            "INSERT INTO items (id, embedding) VALUES ($id, $embedding)",
            &params! { "id" => id, "embedding" => vector },
        )?;
        id += 1;
        if id % 500 == 0 {
            std::mem::replace(&mut tx, db.transaction()?).commit()?;
        }
        Ok(())
    })?;
    tx.commit()?;
    Ok((db, answered))
}

/// One generated case: the two stores and every line taken on them. `rows` hands over the
/// case's rows and answers its questions; `stored` are rows to search for by themselves, each
/// with its key.
fn index(
    prefix: &str,
    folder: &Path,
    count: usize,
    rows: &dyn Fn(Each<'_>) -> Fallible<Vec<Vec<f32>>>,
    stored: &[(u128, Vec<f32>)],
) -> Fallible<()> {
    support::must_be_empty(folder);
    std::fs::create_dir_all(folder)?;
    let store = folder.join("sealed");
    let ((db, questions), load) = {
        let (filled, load) = timed(|| filled(&store, " INDEXING_THRESHOLD 1000000000", rows));
        (filled?, load)
    };
    line(&format!("{prefix}load"), seconds(load), "s");
    support::sealed(prefix, db, &store)?;
    let reader = support::session(&store, READER_LIMIT)?;
    let before = support::ask(&reader, &nearest, &[EXACT], &questions, 1)?;
    let name = format!("{prefix}find_exact_before");
    support::setting(&name, READER_LIMIT);
    support::times(&name, &before[0]);
    support::counted(&name, &before[0]);
    drop(reader);

    let store = folder.join("built");
    let (db, _) = filled(&store, "", rows)?;
    let held = count as u64 * (8 + 4 * DIMENSIONS as u64);
    support::built(prefix, db, &store, held)?;
    let question = folder.join("question.f32");
    let bytes = questions[0].iter().flat_map(|number| number.to_le_bytes());
    std::fs::write(&question, bytes.collect::<Vec<u8>>())?;
    let first = [OsStr::new("first"), store.as_os_str(), OsStr::new(prefix)];
    support::in_new_process(&[first[0], first[1], first[2], question.as_os_str()])?;
    let reader = support::session(&store, READER_LIMIT)?;
    let find = format!("{prefix}find");
    support::modes(&find, &reader, &nearest, &questions, 1)?;
    if !stored.is_empty() {
        let name = format!("{find}_own_grouped_found");
        support::own(&name, &reader, &nearest, stored)?;
    }
    Ok(())
}

/// `vector_search rebuild <rows> <folder>`: the index pilot's `rows` vectors, built; then the same
/// vectors with every number negated, which moves every cluster's centre to the opposite side,
/// written after the build and the index built again; then 100 questions (half of the first
/// kind, half of the second) under EXACT, INDEXED and AUTO, the last two against EXACT as in
/// every case. Lines `rebuild_<rows>_find_...`.
pub fn rebuild_case(rows: usize, folder: &Path) -> Fallible<()> {
    let store = folder.join("store");
    // Grouped from 10,000 vectors, so that the first load builds an index the append rebuilds.
    let clauses = " INDEXING_THRESHOLD 10000";
    let (db, mut questions) = filled(&store, clauses, &|each| synthetic(rows, each))?;
    support::maintenance(&db)?;
    grouped(&db, &format!("rebuild_{rows}_lists_before"))?;
    let mut tx = db.transaction()?;
    let mut id = rows as i64;
    synthetic(rows, &mut |vector| {
        let moved: Vec<f32> = vector.iter().map(|x| -x).collect();
        tx.execute(
            "INSERT INTO items (id, embedding) VALUES ($id, $embedding)",
            &params! { "id" => id, "embedding" => moved },
        )?;
        id += 1;
        if id % 500 == 0 {
            std::mem::replace(&mut tx, db.transaction()?).commit()?;
        }
        Ok(())
    })?;
    tx.commit()?;
    support::maintenance(&db)?;
    grouped(&db, &format!("rebuild_{rows}_lists_after"))?;
    db.close().map_err(CloseError::into_error)?;
    for question in &mut questions[50..] {
        question.iter_mut().for_each(|x| *x = -*x);
    }
    let reader = support::session(&store, READER_LIMIT)?;
    let find = format!("rebuild_{rows}_find");
    support::modes(&find, &reader, &nearest, &questions, 1)?;
    Ok(())
}

/// Prints the groups the one partition of `items` is searched through; refused when it has none,
/// since a find over it then compares every vector and measures no index.
fn grouped(db: &Database, name: &str) -> Fallible<()> {
    let shown = db.execute("SHOW VECTOR_PARTITIONS FOR items.embedding", &params! {})?;
    let at = shown.columns().iter().position(|c| c == "lists");
    let lists = at.and_then(|at| shown.rows().first().map(|row| row[at].clone()));
    match lists {
        Some(Value::Int64(lists)) => {
            line(name, lists, "lists");
            Ok(())
        }
        other => Err(format!("{name}: the partition is not grouped ({other:?})").into()),
    }
}

/// The index pilot's vectors in one partition.
pub fn synthetic_case(rows: usize, folder: &Path) -> Fallible<()> {
    let prefix = format!("synthetic_{rows}_");
    index(&prefix, folder, rows, &|each| synthetic(rows, each), &[])
}

/// Generated sightings in one partition, and a hundred of them, evenly spread, each searched
/// for by itself.
pub fn sightings_case(rows: usize, folder: &Path) -> Fallible<()> {
    let sightings = Sightings::new(rows);
    let mut stored = Vec::new();
    for row in (0..100).map(|i| i * rows / 100) {
        let (track, place) = (row / Sightings::TRACK, row % Sightings::TRACK);
        if let Some(vector) = sightings.track(track, place + 1).pop() {
            stored.push((row as u128, vector));
        }
    }
    let load = |each: Each<'_>| {
        sightings.rows(rows).try_for_each(each)?;
        Ok(sightings.questions())
    };
    index(&format!("sightings_{rows}_"), folder, rows, &load, &stored)
}

/// Generated sightings over `contexts` partitions keyed by Context, loaded with no maintenance,
/// grouped by a backfill while another thread searches all of them under AUTO, then each
/// question under each mode over the first Context and over all.
pub fn contexts_case(rows: usize, contexts: usize, folder: &Path) -> Fallible<()> {
    let store = folder.join("store");
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    let db = Database::open_with_options(&store, options)?;
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, context INTEGER NOT NULL, embedding VECTOR(768) PARTITION_KEY (context) MAX_PARTITIONS 4096)", &params! {})?;
    let sightings = Sightings::new(rows);
    let (loaded, load) = timed(|| -> Fallible<()> {
        let mut tx = db.transaction()?;
        for (row, vector) in sightings.rows(rows).enumerate() {
            let values = params! { "id" => row as i64, "c" => (row / Sightings::TRACK % contexts) as i64, "v" => vector };
            tx.execute("INSERT INTO items VALUES ($id, $c, $v)", &values)?;
            if (row + 1) % 500 == 0 {
                std::mem::replace(&mut tx, db.transaction()?).commit()?;
            }
        }
        Ok(tx.commit()?)
    });
    loaded?;
    let name = |what: &str| format!("sightings_{rows}_contexts_{contexts}_{what}");
    line(&name("load"), seconds(load), "s");
    let find = |among: usize, tail: &str, question: &[f32]| {
        let list: Vec<_> = (0..among).map(|c| c.to_string()).collect();
        let sql = format!(
            "SELECT id, embedding <=> $query AS distance FROM items WHERE context IN ({}) ORDER BY distance{tail}",
            list.join(", ")
        );
        (sql, params! { "query" => question.to_vec() })
    };
    let questions = sightings.questions();
    let auto = support::AUTO;
    let searches: Vec<_> = questions.iter().map(|q| find(contexts, auto, q)).collect();
    let backfill = || timed(|| support::maintenance(&db));
    let ((cycles, time), searched) = support::during(&store, &searches, backfill)?;
    line(&name("backfill"), seconds(time), "s");
    line(&name("backfill_cycles"), cycles?, "cycles");
    support::spread(&name("find_during_backfill"), &searched);
    let reader = support::session(&store, READER_LIMIT)?;
    for (what, among) in [("find_one", 1), ("find_all", contexts)] {
        let each = |tail: &str, question: &[f32]| find(among, tail, question);
        support::modes(&name(what), &reader, &each, &questions, 1)?;
    }
    Ok(db.close()?)
}

/// `vector_search bound <rows> <store>`: on the store `vector_search sightings <rows>` built, in one read
/// session under the reader's limit, the fixture's hundred questions with `LIMIT 8` and a bound
/// on the distance at 0.5, under AUTO and under INDEXED. First,
/// untimed, each is asked under EXACT with no bound: that gives its rows inside the bound and
/// the premise that 0.5 parts the two kinds (a stored subject's nearest row inside it, a never
/// stored one's outside); the run stops if the premise fails. Then each question is asked with
/// the bound and timed by itself. It counts when it came back within 200 ms and is right: no row
/// for a subject never stored; for a stored one at least one row, every row inside the bound. In
/// each mode the run fails unless at least 76 of the 80 stored and 19 of the 20 never stored
/// count, and the answers together hold at least 95 in 100 of EXACT's rows inside the bound, a
/// refused question holding none. The same find without the bound is asked after; its lines
/// decide nothing.
pub fn bound(rows: usize, store: &Path) -> Fallible<()> {
    const BOUND: f64 = 0.5;
    let questions = Sightings::new(rows).questions();
    let reader = support::session(store, READER_LIMIT)?;
    let ask = |filter: &str, tail: &str, question: &[f32]| -> Fallible<_> {
        let sql = format!(
            "SELECT id, embedding <=> $query AS distance FROM items{filter} ORDER BY distance{tail}"
        );
        let values = params! { "query" => question.to_vec() };
        let (found, time) = timed(|| reader.execute(&sql, &values));
        let found = found?;
        let rows = found
            .rows()
            .iter()
            .map(|row| match (row.first(), row.last()) {
                (Some(Value::Int64(id)), Some(Value::Float64(distance))) => (*id, *distance),
                _ => (-1, f64::NAN),
            });
        let counted = (found.distance_evaluations(), found.rows_examined());
        Ok((time, counted, rows.collect::<Vec<_>>()))
    };
    let never = |j: usize| j % 5 == 4;
    let mut inside: Vec<Vec<i64>> = Vec::new();
    for (j, question) in questions.iter().enumerate() {
        let (_, _, exact) = ask("", " USE VECTOR EXACT LIMIT 8", question)?;
        let nearest = exact.first().map_or(f64::INFINITY, |row| row.1);
        if (nearest < BOUND) == never(j) {
            let kind = if never(j) { "never stored" } else { "stored" };
            let premise = format!("EXACT's nearest at {nearest}: {BOUND} does not part the kinds");
            return Err(format!("question {j} ({kind}): {premise}").into());
        }
        let within = exact.iter().filter(|row| row.1 < BOUND);
        inside.push(within.map(|row| row.0).collect());
    }
    let total = inside.iter().map(Vec::len).sum::<usize>();
    let name = |what: &str| format!("sightings_{rows}_bound_{what}");
    support::setting(&name("search"), READER_LIMIT);
    line(&name("distance"), BOUND, "-");
    let within = format!(" WHERE embedding <=> $query < {BOUND}");
    let mut failed = Vec::new();
    for (mode, tail) in [
        ("auto", " LIMIT 8"),
        ("indexed", " USE VECTOR INDEXED LIMIT 8"),
    ] {
        let name = |what: &str| name(&format!("{mode}_{what}"));
        for (filter, which) in [(within.as_str(), "with"), ("", "without")] {
            let (mut right, mut refused, mut held) = ([0; 2], 0, 0);
            let mut asked = support::Asked::default();
            for (j, question) in questions.iter().enumerate() {
                let Ok((time, (evaluations, examined), found)) = ask(filter, tail, question)
                    .map_err(|error| eprintln!("{mode} {which} the bound, question {j}: {error}"))
                else {
                    refused += 1;
                    continue;
                };
                let good = match never(j) {
                    true => found.is_empty(),
                    false => !found.is_empty() && found.iter().all(|row| row.1 < BOUND),
                };
                let late = time > std::time::Duration::from_millis(200);
                right[usize::from(never(j))] += usize::from(good && !late);
                let ids: Vec<_> = found.iter().map(|row| row.0).collect();
                held += inside[j].iter().filter(|id| ids.contains(id)).count();
                asked.p50.push(time);
                asked.evaluations.push(evaluations);
                asked.examined.push(examined);
            }
            line(&name(&format!("{which}_refused")), refused, "statements");
            // Every question refused leaves nothing to time.
            if !asked.p50.is_empty() {
                asked.p95 = vec![percentile(&asked.p50, 0.95)];
                asked.p50 = vec![percentile(&asked.p50, 0.5)];
                support::times(&name(which), &asked);
                support::counted(&name(which), &asked);
            }
            if which == "without" {
                continue;
            }
            let share = format!("{:.1}", 100.0 * held as f64 / total as f64);
            line(&name("with_stored_right"), right[0], "of_80_against_76");
            line(&name("with_never_right"), right[1], "of_20_against_19");
            line(&name("with_exact_rows_held"), share, "in_100_against_95");
            if right[0] < 76 || right[1] < 19 || held * 100 < 95 * total {
                let rows = format!("{held} of {total} rows");
                failed.push(format!("{mode}: {right:?} right of [80, 20], {rows}"));
            }
        }
    }
    match failed.is_empty() {
        true => Ok(()),
        false => Err(format!("the bound's bar failed: {}", failed.join("; ")).into()),
    }
}

/// What the program does when it starts itself: opens the built store and runs one search for
/// the vector the file holds.
pub fn first(store: &Path, prefix: &str, question: &Path) -> Fallible<()> {
    let question = std::fs::read(question)?;
    let (numbers, _) = question.as_chunks::<4>();
    let question: Vec<f32> = numbers
        .iter()
        .map(|four| f32::from_le_bytes(*four))
        .collect();
    let names = (format!("{prefix}open"), format!("{prefix}find_auto_first"));
    support::first(
        store,
        (&names.0, &names.1),
        &nearest(support::AUTO, &question),
    )
}
