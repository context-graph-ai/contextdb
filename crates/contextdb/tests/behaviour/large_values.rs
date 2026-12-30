//! Large text and JSON values: one that the store keeps beside its row reads back byte for byte
//! whether or not the store keeps it compressed. The room and the memory such a value takes are
//! held in `limits/large_values.rs`.
//!
//! Nothing here names compression, because nothing in the library does: a test sees it in what a
//! statement returns.

use crate::support;
use crate::support::large_values::*;
use contextdb::serde_json;
use contextdb::{Database, DatabaseOpenOptions, Error, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use support::{Child, Kind, Run, data_file};

// ---- shared by the tests of this file ----

// ---- every kind and size, three ways ----

/// One row of `docs` for each kind of text at each size, and one for each kind of `LONGEST`.
const DOCS: i64 = (Kind::ALL.len() * SIZES.len() + LONGEST.len()) as i64;

/// The meta of row `id`, of the same size as its body: of the kind that shrinks in the rows
/// with an odd id and of the kind that does not in the others, so every size has both.
fn meta(id: i64) -> serde_json::Value {
    let id = if id == 15 { 13 } else { id };
    support::large_json(id % 2 == 1, id, shape(id).1)
}

/// The rows of `docs` that are there: all of them at first, and all but every third once the
/// bodies have been changed.
fn kept(changes: usize) -> Vec<i64> {
    (1..=DOCS)
        .filter(|id| changes == 0 || id % 3 != 0)
        .collect()
}

/// Asserts that `docs` holds exactly the rows it is to hold, and that the body and the meta
/// of each read back as a `Value::Text` and a `Value::Json` equal to what was put in. Returns
/// how many rows matched.
fn assert_docs_are(on: &impl Run, changes: usize, what: &str) -> u64 {
    let kept = kept(changes);
    let ids: Vec<Vec<Value>> = kept.iter().map(|id| vec![Value::Int64(*id)]).collect();
    support::assert_same_rows(
        &support::rows(on, "SELECT id FROM docs ORDER BY id"),
        &ids,
        &format!("{what}: the ids of docs"),
    );
    assert_eq!(
        support::int(on, "SELECT COUNT(*) FROM docs"),
        kept.len() as i64,
        "{what}: the kept count of docs"
    );
    for id in &kept {
        let what = format!("{what}: row {id}, {:?}", shape(*id));
        match answered(on, "SELECT body, meta FROM docs WHERE id = $id", *id) {
            Ok(rows) => match rows.as_slice() {
                [row] => {
                    support::assert_text_is(&row[0], &body(*id, changes), &format!("{what}: body"));
                    support::assert_json_is(&row[1], &meta(*id), &format!("{what}: meta"));
                }
                rows => panic!("{what}: {} rows were returned, not one", rows.len()),
            },
            Err(error) => panic!("{what}: the select was refused: {error:?}"),
        }
    }
    kept.len() as u64
}

/// Runs one statement for each row of `docs`, four rows to a transaction.
fn four_to_a_transaction(db: &Database, each: impl Fn(&contextdb::Transaction<'_>, i64)) {
    for first in (1..=DOCS).step_by(4) {
        let tx = db.transaction().expect("begin");
        for id in first..(first + 4).min(DOCS + 1) {
            each(&tx, id);
        }
        tx.commit().expect("commit four rows");
    }
}

#[test]
fn large_text_and_json_come_back_byte_for_byte() {
    if let Some(role) = support::role() {
        return reader_of_docs(&role);
    }
    let test = "large_text_and_json_come_back_byte_for_byte";
    let folder = support::folder("large-values-come-back");
    // Read through the writer, through the writer after close and reopen, and through a
    // reader in another process, which makes the same content from the ids.
    let three_ways = |db: Database, changes: usize| -> Database {
        assert_docs_are(&db, changes, "through the writer");
        support::close(db);
        let db = support::open(&folder);
        assert_docs_are(&db, changes, "after close and reopen");
        let role = format!("reader changes={changes}");
        let lines = Child::start(test, &role, &folder).end();
        assert_eq!(
            support::last_number(&lines, "matched"),
            Some(kept(changes).len() as u64),
            "the rows a reader in another process found equal"
        );
        db
    };

    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, meta JSON)",
    );
    four_to_a_transaction(&db, |tx, id| {
        let values = params! { "id" => id, "body" => body(id, 0), "meta" => meta(id) };
        if let Err(error) = tx.execute(
            "INSERT INTO docs (id, body, meta) VALUES ($id, $body, $meta)",
            &values,
        ) {
            panic!("row {id}, {:?}, was refused: {error:?}", shape(id));
        }
    });
    let db = three_ways(db, 0);

    // What a loaded value is counted as does not depend on how it is stored. Rows 13 and 15
    // are alike but for their bodies, 4,000 bytes each: one repeats and is stored compressed,
    // the other is scattered and is stored as it is. A result that holds either row holds the
    // same number of bytes.
    assert_eq!(
        (shape(13), shape(15)),
        ((Kind::Repeating, 4000), (Kind::Scattered, 4000))
    );
    let held = |id: i64| {
        let before = support::used(&db);
        let result = db.execute("SELECT * FROM docs WHERE id = $id", &params! { "id" => id });
        let rows = result.as_ref().map_or(0, |result| result.rows().len());
        assert_eq!(rows, 1, "row {id} was not returned once");
        support::used(&db) - before
    };
    // The first run of the form adds the record's line, once; the figure is of a run after it.
    let _ = held(13);
    let (compressed, plain) = (held(13), held(15));
    assert!(
        compressed > 4000,
        "a held row of 4,000 bytes was counted as {compressed} bytes"
    );
    assert_eq!(
        compressed, plain,
        "a row whose body is stored compressed and one whose body is not are counted alike"
    );

    // Every body gives way to one of the next kind, so that a value stored compressed is
    // replaced by one stored as it is and the other way round; then every third row goes.
    four_to_a_transaction(&db, |tx, id| {
        let values = params! { "id" => id, "body" => body(id, 1) };
        match tx.execute("UPDATE docs SET body = $body WHERE id = $id", &values) {
            Ok(result) => assert_eq!(result.rows_affected(), 1, "the update of row {id}"),
            Err(error) => panic!("the update of row {id} was refused: {error:?}"),
        }
    });
    let tx = db.transaction().expect("begin");
    for id in (3..=DOCS).step_by(3) {
        let deleted = tx.execute("DELETE FROM docs WHERE id = $id", &params! { "id" => id });
        match deleted {
            Ok(result) => assert_eq!(result.rows_affected(), 1, "the delete of row {id}"),
            Err(error) => panic!("the delete of row {id} was refused: {error:?}"),
        }
    }
    tx.commit().expect("commit the deletes");
    assert_eq!(kept(1).len() as i64, DOCS - DOCS / 3);
    three_ways(db, 1);
}

/// Opens the store for reading, checks every row of `docs` against the content made from its
/// id, and announces `matched <rows>`.
fn reader_of_docs(role: &support::Role) {
    let reader = support::open_reader(&role.folder, None);
    let changes = role.number("changes") as usize;
    let matched = assert_docs_are(&reader, changes, "a reader in another process");
    support::say(format!("matched {matched}"));
}

// ---- the room large values take in the data file ----

#[test]
fn a_value_that_does_not_shrink_is_kept_as_it_is() {
    // The bytes put in: 1,000 ids of 8 bytes and 1,000 bodies of 4,000 bytes. And the most
    // bytes the data file may have: what the same store takes with no compression at all.
    const PUT_IN: u64 = 4_008_000;
    const RECORDED: u64 = PUT_IN * 5 / 4; // set from the first run

    // Scattered text does not shrink by an eighth, so every body is stored byte for byte as
    // it is. Nothing in the content, its order or the store depends on a clock, a random
    // number or a thread, so the file has the same length on every machine and every run.
    let notes = (Kind::Scattered, 1000, 4000);
    stored_within("does-not-shrink", notes, PUT_IN, RECORDED);
}

#[test]
fn a_text_longer_than_one_mebibyte_and_a_vector_are_stored_as_they_are() {
    // A little over 1 MiB of one sentence repeated. Compressed it would take a few kilobytes.
    const OVER: usize = 1_100_000;
    const { assert!(OVER > LONGEST_COMPRESSED && MARGIN < LONGEST_COMPRESSED / 2) };

    // One byte over the longest value that is compressed, and a good deal over.
    for len in [LONGEST_COMPRESSED + 1, OVER] {
        let folder = support::folder(&format!("longer-than-one-mebibyte-{len}"));
        let body = support::large_text(Kind::Repeating, 1, len);
        let db = support::open(&folder);
        support::run(&db, NOTES);
        insert_note(&db, 1, &body);
        support::close(db);
        // The file holds the value's own bytes: it is at least as long as the value.
        let length = data_file(&folder);
        assert!(
            length >= len as u64,
            "the data file is {length} bytes long: too short to hold a text of {len} bytes as \
             it is, so a text longer than {LONGEST_COMPRESSED} bytes was stored compressed"
        );

        // It reads back under a limit that fits it once. `SELECT *` hands the row over as it
        // was read; a select list that names the column works its value out as a copy.
        let sql = "SELECT * FROM notes WHERE id = $id";
        let what = format!("a text of {len} bytes");
        read_once(&folder, sql, &[Value::Int64(1)], &body, &what);
    }

    // A value of exactly 1 MiB of the same text is stored compressed: its data file is too
    // short to hold it as it is. It reads back equal all the same.
    let folder = support::folder("exactly-one-mebibyte");
    let body = support::large_text(Kind::Repeating, 1, LONGEST_COMPRESSED);
    let calls = Arc::new(AtomicU64::new(0));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let calls = calls.clone();
        move |call| {
            if matches!(call, support::Call::Write(..) | support::Call::Sync) {
                calls.fetch_add(1, SeqCst);
            }
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::run(&db, NOTES);
    insert_note(&db, 1, &body);
    let position = support::watermark(&db);
    let mut previous = data_file(&folder);
    // The pass runs until it reports its end of work; the file never grows on the way.
    for step in 0.. {
        assert!(step < 1000, "no end of work in 1,000 cycles");
        let report = db.finish_background_work().unwrap();
        let length = data_file(&folder);
        assert!(
            length <= previous,
            "cycle {step} grew {previous} -> {length}"
        );
        assert_eq!(report.reclaimed_bytes, Some(previous - length));
        assert_eq!(support::watermark(&db), position);
        previous = length;
        if report.work_remaining == Some(false) {
            break;
        }
    }
    // Each later cycle makes no physical or logical commit.
    let idle = (previous, position);
    for _ in 0..3 {
        let began = calls.load(SeqCst);
        let report = db.finish_background_work().unwrap();
        assert_eq!(report.compacted_pages, Some(0));
        assert_eq!(report.reclaimed_bytes, Some(0));
        assert_eq!(
            calls.load(SeqCst),
            began,
            "idle maintenance writes and syncs nothing"
        );
        assert_eq!((data_file(&folder), support::watermark(&db)), idle);
    }
    support::close(db);
    let length = data_file(&folder);
    assert!(
        length < LONGEST_COMPRESSED as u64,
        "the data file is {length} bytes long: a repeating text of {LONGEST_COMPRESSED} bytes \
         was stored as it is"
    );
    assert_note_is(
        &support::open_reader(&folder, None),
        1,
        &body,
        "exactly 1 MiB",
    );

    // A standalone vector load already funds its stored and decoded copies.
    let folder = support::folder("vector-two-copies");
    let db = support::open(&folder);
    const WIDE: usize = 65_536;
    support::run(
        &db,
        &format!("CREATE TABLE wide (id INTEGER PRIMARY KEY, v VECTOR({WIDE}))"),
    );
    let vector = vec![0.5_f32; WIDE];
    db.execute(
        "INSERT INTO wide (id, v) VALUES (1, $v)",
        &params! { "v" => vector.clone() },
    )
    .expect("store the standalone vector");
    support::close(db);
    let sql = "SELECT * FROM wide WHERE id = 1";
    let opened = support::opening::opening_charge(&folder, None);
    let cap = opened + support::statement_text_bytes(sql) + 2 * (9 + 4 * WIDE) + 4096;
    let reader = support::open_reader(&folder, Some(cap));
    assert_eq!(
        support::rows(&reader, sql),
        [[Value::Int64(1), Value::Vector(vector)]]
    );
    // A reader with room for the row but not for the vector answers around it and refuses it.
    let room = opened + (64 << 10);
    let tight = support::open_reader(&folder, Some(room));
    assert_eq!(support::int(&tight, "SELECT COUNT(*) FROM wide"), 1);
    assert_eq!(support::ids(&tight, "SELECT id FROM wide"), [1]);
    let refused = support::refusal(&tight, "SELECT v FROM wide");
    assert!(
        matches!(refused, Error::MemoryLimitExceeded { .. }),
        "{refused:?}"
    );

    // A vector is never compressed, whatever it holds. A thousand vectors of 1,024 equal
    // numbers are 4,096,000 bytes that would shrink to a few kilobytes; each is kept beside
    // its row, and the file holds them as they are.
    const NUMBERS: usize = 1024;
    let folder = support::folder("vectors-as-they-are");
    let db = support::open(&folder);
    support::run(
        &db,
        &format!("CREATE TABLE shapes (id INTEGER PRIMARY KEY, v VECTOR({NUMBERS}))"),
    );
    let same = vec![0.5_f32; NUMBERS];
    for first in (1..=1000_i64).step_by(500) {
        let tx = db.transaction().expect("begin");
        for id in first..first + 500 {
            tx.execute(
                "INSERT INTO shapes (id, v) VALUES ($id, $v)",
                &params! { "id" => id, "v" => same.clone() },
            )
            .unwrap_or_else(|error| panic!("shape {id} was refused: {error:?}"));
        }
        tx.commit().expect("commit five hundred shapes");
    }
    support::close(db);
    let (length, put_in) = (data_file(&folder), 1000 * 4 * NUMBERS as u64);
    assert!(
        length >= put_in,
        "the data file is {length} bytes long: too short to hold {put_in} bytes of vectors as \
         they are, so a vector was stored compressed"
    );
    let reader = support::open_reader(&folder, None);
    let last = support::rows(&reader, "SELECT v FROM shapes WHERE id = 1000");
    assert!(
        last == [[Value::Vector(same)]],
        "the vector of shape 1000 did not read back as it was written"
    );
}

// ---- the memory limit ----
