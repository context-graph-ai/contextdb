//! Large text and JSON values: one that the store keeps beside its row reads back byte for
//! byte whether or not the store keeps it compressed; text that repeats takes less room in
//! the data file than its own bytes and text that does not shrink takes no more than it did;
//! a value longer than 1 MiB and a vector are never compressed; the memory limit holds while
//! a compressed value is read and while one is written.
//!
//! Nothing here names compression, because nothing in the library does: a test sees it in
//! what a statement returns, in the length of the data file and in the memory counted.

mod support;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use contextdb::serde_json;
use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, Value, params};

use support::{Child, Kind, Run, data_file};

const KIB: usize = 1 << 10;

/// The longest text or JSON value the store compresses: 1 MiB. One byte more is stored as it
/// is, whatever it holds.
const LONGEST_COMPRESSED: usize = 1_048_576;

// ---- shared by the tests of this file ----

/// The outcome of a statement that selects large values, with the rows left out of what a
/// failure prints: a megabyte of text does not belong in a test's output.
fn answered(on: &impl Run, sql: &str, id: i64) -> contextdb::Result<Vec<Vec<Value>>> {
    on.run(sql, &params! { "id" => id })
        .map(|result| result.rows().to_vec())
}

/// The table of every test below but the first: a key and one text.
const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)";

/// Inserts one row of `notes`.
fn insert_note(on: &impl Run, id: i64, body: &str) {
    if let Err(error) = on.run(
        "INSERT INTO notes (id, body) VALUES ($id, $body)",
        &params! { "id" => id, "body" => body },
    ) {
        panic!("note {id}, of {} bytes, was refused: {error:?}", body.len());
    }
}

/// Asserts that the body of one row of `notes` reads back as exactly this text.
fn assert_note_is(on: &impl Run, id: i64, wanted: &str, what: &str) {
    let what = format!("{what}: the body of note {id}");
    match answered(on, "SELECT body FROM notes WHERE id = $id", id) {
        Ok(rows) => match rows.as_slice() {
            [row] => support::assert_text_is(&row[0], wanted, &what),
            rows => panic!("{what}: {} rows were returned, not one", rows.len()),
        },
        Err(error) => panic!("{what}: the select was refused: {error:?}"),
    }
}

/// What a reader's limit leaves beside a large value: room for the row it comes in and for
/// the stored bytes of a compressed value, and well under what a second copy would need.
const MARGIN: usize = 256 * KIB;

/// Reads note 1 through a reader whose limit fits its body once and not twice: what an open
/// sets aside, the value's record of 9 + its length, and `MARGIN`. The row must be `first`
/// and then the body, byte for byte; once it is dropped the reader holds what its open set
/// aside and the record's line for `sql`. Returns the reader.
fn read_once(folder: &Path, sql: &str, first: &[Value], body: &str, what: &str) -> ReadSession {
    let opened = support::opening::reader_charge(folder, None);
    let reader = support::open_reader(folder, Some(opened + 9 + body.len() + MARGIN));
    drop(reader.table_names().expect("admit the reader catalog"));
    assert_eq!(
        support::memory_used(&reader),
        opened,
        "set aside by the open"
    );
    match answered(&reader, sql, 1) {
        Ok(rows) => match rows.as_slice() {
            [row] => {
                assert_eq!(
                    row[..row.len() - 1],
                    *first,
                    "{what}: the columns of the row"
                );
                support::assert_text_is(&row[first.len()], body, what);
            }
            rows => panic!("{} rows were returned, not one", rows.len()),
        },
        Err(error) => panic!("{what} was refused under a limit that fits it once: {error:?}"),
    }
    assert_eq!(
        support::memory_used(&reader),
        opened + support::form_charge(sql),
        "memory in use once the row is dropped: the open's and the record's line"
    );
    reader
}

/// A new store whose `notes` holds rows 1 to `rows`, the body of each `len` bytes of `kind`,
/// 500 rows to a transaction, closed. Returns the bytes put in: 8 for each id and the bytes
/// of each body.
fn store_of_notes(folder: &Path, kind: Kind, rows: i64, len: usize) -> u64 {
    let db = support::open(folder);
    support::run(&db, NOTES);
    let mut put_in = 0_u64;
    for first in (1..=rows).step_by(500) {
        let tx = db.transaction().expect("begin");
        for id in first..(first + 500).min(rows + 1) {
            let body = support::large_text(kind, id, len);
            put_in += 8 + body.len() as u64;
            insert_note(&tx, id, &body);
        }
        tx.commit().expect("commit five hundred notes");
    }
    support::close(db);
    put_in
}

/// Asserts that every row [`store_of_notes`] wrote reads back equal, and that no other row is
/// there.
fn assert_notes_are(on: &impl Run, kind: Kind, rows: i64, len: usize, what: &str) {
    assert_eq!(
        support::int(on, "SELECT COUNT(*) FROM notes"),
        rows,
        "{what}"
    );
    for id in 1..=rows {
        assert_note_is(on, id, &support::large_text(kind, id, len), what);
    }
}

// ---- every kind and size, three ways ----

/// The sizes of the first test: the last text that stays in its row and the first that does
/// not, and two between. Each is taken by every kind of text.
const SIZES: [usize; 4] = [1015, 1016, 4000, 70_000];

/// The rows after those: the first size too long to be compressed, in one kind that shrinks and
/// one that does not.
const LONGEST: [Kind; 2] = [Kind::Repeating, Kind::Scattered];

/// One row of `docs` for each kind of text at each size, and one for each kind of `LONGEST`.
const DOCS: i64 = (Kind::ALL.len() * SIZES.len() + LONGEST.len()) as i64;

/// The kind of text row `id` of `docs` is first written with, and the size of its body and
/// of its meta.
fn shape(id: i64) -> (Kind, usize) {
    let at = (id - 1) as usize;
    match SIZES.get(at / Kind::ALL.len()) {
        Some(size) => (Kind::ALL[at % Kind::ALL.len()], *size),
        None => (
            LONGEST[at - Kind::ALL.len() * SIZES.len()],
            LONGEST_COMPRESSED + 1,
        ),
    }
}

/// The body of row `id`: of the row's own kind when it is inserted, `changes` 0, and of the
/// next kind once it has been updated, `changes` 1.
fn body(id: i64, changes: usize) -> String {
    let (kind, size) = shape(id);
    support::large_text(kind.after(changes), id, size)
}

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

/// Stores `notes` (their kind, count and length) in a new store and closes it; asserts the
/// bytes put in, every note after a reopen, and that the data file is no longer than
/// `recorded`; and gives the file's length.
fn stored_within(
    name: &str,
    (kind, rows, len): (Kind, i64, usize),
    put_in: u64,
    recorded: u64,
) -> u64 {
    let folder = support::folder(name);
    assert_eq!(
        store_of_notes(&folder, kind, rows, len),
        put_in,
        "the bytes this test put in"
    );
    let length = data_file(&folder);
    let db = support::open(&folder);
    assert_notes_are(&db, kind, rows, len, "after close and reopen");
    assert!(
        length <= recorded,
        "the data file is {length} bytes long; the most recorded for this store is {recorded} \
         bytes, and {put_in} bytes were put in"
    );
    length
}

#[test]
fn a_store_of_repeating_text_is_smaller_than_the_text() {
    // The bytes put in: 1,500 ids of 8 bytes and 1,500 bodies of 6,000 bytes. And the most
    // bytes the data file may have.
    const PUT_IN: u64 = 9_012_000;
    const RECORDED: u64 = PUT_IN - 1; // set from the first run

    // Words from a list of 64 repeat, so every body is stored compressed, to about half. The
    // length is the same on every machine and every run, as in the test above.
    let notes = (Kind::Words, 1500, 6000);
    let length = stored_within("smaller-than-the-text", notes, PUT_IN, RECORDED);
    assert!(
        length < PUT_IN,
        "the data file is {length} bytes long, which is not shorter than the {PUT_IN} bytes of \
         repeating text that were put in"
    );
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
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once (design 4, S4).
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::run(&db, NOTES);
    insert_note(&db, 1, &body);
    let position = support::watermark(&db);
    let mut previous = data_file(&folder);
    // The pass runs until it reports its end of work; the file never grows on the way.
    for step in 0.. {
        assert!(step < 1000, "no end of work in 1,000 cycles");
        let report = db.run_maintenance_cycle().unwrap();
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
        let report = db.run_maintenance_cycle().unwrap();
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
        matches!(refused, Error::MemoryBudgetExceeded { .. }),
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

/// A new store whose `notes` holds row 1, with this body, and row 2, with the body `small`,
/// each its own commit; closed.
fn store_of_one_large_note(folder: &Path, body: &str) {
    let db = support::open(folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once (design 4, S4).
    support::run(&db, "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS");
    support::run(&db, NOTES);
    insert_note(&db, 1, body);
    insert_note(&db, 2, "small");
    support::maintenance(&db);
    support::close(db);
}

#[test]
fn a_compressed_value_too_large_for_the_limit_is_refused() {
    // The largest value the store compresses: 1 MiB of one sentence repeated.
    const LEN: usize = LONGEST_COMPRESSED;
    // The limit: what an open sets aside and 64 KiB. Reading the value asks for its
    // stored record first, which for this text is a little over 4 KiB (an LZ4 block is never
    // under a 255th of what it decodes to) and has room sixteen times over; then for 9 + LEN
    // bytes, the value's real size, before any of its bytes is produced, and that is sixteen
    // times what is left. So the select is refused after the stored bytes are in hand.
    const ROOM: usize = 64 * KIB;
    const { assert!(9 + LEN.div_ceil(255) < ROOM / 2 && ROOM < 9 + LEN) };

    let folder = support::folder("compressed-over-the-limit");
    let body = support::large_text(Kind::Repeating, 1, LEN);
    store_of_one_large_note(&folder, &body);
    // The value is stored compressed: the file is too short to hold it as it is.
    let length = data_file(&folder);
    assert!(
        length < LEN as u64,
        "the data file is {length} bytes long: a repeating text of {LEN} bytes was stored as \
         it is, and this test would show nothing about a compressed value"
    );

    // Through a reader with the limit, then through a writer with it.
    let refused = |on: &dyn Run, door: &str, opened: usize| {
        let (before, limit) = (support::memory_used(&on), opened + ROOM);
        assert_eq!(before, opened, "{door}: set aside by the open");
        // Asked three times: the first refusal adds the form's line to the record, once; the refusal after it left nothing more counted, so the next is the same.
        let mut refusals = Vec::new();
        for _ in 0..3 {
            match answered(&on, "SELECT body FROM notes WHERE id = $id", 1) {
                Err(Error::MemoryBudgetExceeded {
                    operation,
                    requested_bytes,
                    available_bytes,
                    budget_limit_bytes,
                    ..
                }) => {
                    assert_eq!(operation, "materialize_answer", "{door}");
                    assert_eq!(budget_limit_bytes, limit as u64, "{door}");
                    refusals.push((requested_bytes, available_bytes));
                }
                Err(other) => panic!("{door}: the select was refused as {other:?}"),
                Ok(rows) => panic!("{door}: the select was answered with {} rows", rows.len()),
            }
            assert_eq!(
                support::memory_used(&on),
                before + support::form_charge("SELECT body FROM notes WHERE id = $id"),
                "{door}: memory in use after the refusal: the open's, and the record's line"
            );
        }
        assert_eq!(
            refusals[1], refusals[2],
            "{door}: a refused read left memory counted"
        );
        // What was refused is the room for the value's real bytes, and by then the statement
        // held the stored record.
        let (requested, available) = refusals[0];
        assert_eq!(
            requested,
            9 + LEN as u64,
            "{door}: the bytes that were asked for and refused"
        );
        let held = (ROOM as u64).checked_sub(available);
        assert!(
            held.is_some_and(|held| held >= 9 + (LEN as u64).div_ceil(255)),
            "{door}: with {available} of {ROOM} bytes free, the statement did not hold the \
             stored record when it was refused"
        );
        // The rest of the table answers in the same session.
        assert_note_is(&on, 2, "small", door);
        assert_eq!(support::int(&on, "SELECT COUNT(*) FROM notes"), 2, "{door}");
        assert_eq!(
            support::memory_used(&on),
            before
                + support::form_charge("SELECT body FROM notes WHERE id = $id")
                + support::form_charge("SELECT COUNT(*) FROM notes"),
            "{door}: memory in use at the end: the record's line for each of the two forms run"
        );
    };
    let read = support::opening::reader_charge(&folder, None);
    let reader = support::open_reader(&folder, Some(read + ROOM));
    drop(reader.table_names().expect("admit the reader catalog"));
    refused(&reader, "a reader", read);
    drop(reader);
    let write = support::opening::opening_charge(&folder, None);
    let db = support::open_limited(&folder, write + ROOM);
    refused(&db, "the writer", write);
    assert_eq!(
        support::used(&db),
        write
            + support::form_charge("SELECT body FROM notes WHERE id = $id")
            + support::form_charge("SELECT COUNT(*) FROM notes")
    );
    support::close(db);

    // The store is unharmed: a reader under 512 MiB returns the value byte for byte.
    assert_note_is(
        &support::open_reader(&folder, None),
        1,
        &body,
        "under 512 MiB",
    );
}

#[test]
fn a_commit_with_no_room_to_compress_is_written_plain() {
    const LEN: usize = LONGEST_COMPRESSED;
    // What the compressor works in for a value of LEN bytes: 20 bytes more than 1.1 times
    // the value. The commit asks the budget for it and, refused, writes the value as it is.
    const BUFFER: usize = LEN + LEN / 10 + 20;
    // One encoded copy fits beside the freed-page workspace, but the compressor's second
    // buffer does not. The encoded row has its count, scalar id and text header.
    let room = LEN + 2 + 9 + 9 + (512 * KIB).max(support::limit_commit_bytes());
    assert!(
        room - LEN - 20 < BUFFER,
        "no room for the compressor beside the encoded copy"
    );
    assert_eq!(BUFFER, 1_153_453);
    let body = support::large_text(Kind::Repeating, 1, LEN);

    // With no room. The row is staged under no limit; then the limit is set, through the
    // transaction, to what is in use, the row included, rounded up to whole KiB, and ROOM.
    let folder = support::folder("no-room-to-compress");
    let db = support::open(&folder);
    support::run(&db, NOTES);
    let tx = db.transaction().expect("begin");
    insert_note(&tx, 1, &body);
    let kib = (support::used(&db) + room).div_ceil(KIB);
    support::run(&tx, &format!("SET MEMORY_LIMIT '{kib}K'"));
    assert_eq!(support::limit_bytes(&db), kib * KIB, "the limit was taken");
    let free = kib * KIB - support::used(&db);
    assert!(
        (room..room + KIB).contains(&free),
        "{free} bytes are free at the commit, where {room} were to be"
    );
    // Compression never refuses a commit that would be written without it.
    if let Err(error) = tx.commit() {
        panic!("a commit with {free} bytes free, too few to compress in, was refused: {error:?}");
    }
    support::close(db);
    // The value went in as it is: the file is longer than the value.
    let length = data_file(&folder);
    assert!(
        length > LEN as u64,
        "the data file is {length} bytes long: too short to hold a text of {LEN} bytes as it \
         is, so it was compressed in a buffer the budget had no room for"
    );
    // Read under 512 MiB; the store remembers its declared limit for the next writer.
    let reader = support::open_reader(&folder, None);
    assert_note_is(&reader, 1, &body, "written with no room to compress");

    // With room: the same row, committed the same way with no limit set, is compressed.
    let folder = support::folder("room-to-compress");
    let db = support::open(&folder);
    support::run(&db, NOTES);
    let tx = db.transaction().expect("begin");
    insert_note(&tx, 1, &body);
    tx.commit().expect("commit under no limit");
    for _ in 0..3 {
        db.run_maintenance_cycle().unwrap();
    }
    support::close(db);
    let length = data_file(&folder);
    assert!(
        length < LEN as u64,
        "the data file is {length} bytes long: with room to compress, a repeating text of \
         {LEN} bytes was stored as it is"
    );
    assert_note_is(
        &support::open_reader(&folder, None),
        1,
        &body,
        "written with room",
    );
}

#[test]
fn a_large_text_selected_by_name_is_held_once() {
    // A text of about 900,000 bytes: under the 1 MiB up to which a text may be compressed.
    const LEN: usize = 900_000;
    const { assert!(LEN < LONGEST_COMPRESSED && MARGIN < LEN / 2 && LEN / 255 < MARGIN / 2) };

    // Stored as it is (scattered text does not shrink) and stored compressed (one sentence
    // repeated shrinks to a few kilobytes): the statement holds the value once either way.
    for (kind, name, as_it_is) in [
        (Kind::Scattered, "plain", true),
        (Kind::Repeating, "compressed", false),
    ] {
        let folder = support::folder(&format!("selected-by-name-{name}"));
        let body = support::large_text(kind, 1, LEN);
        store_of_one_large_note(&folder, &body);
        let length = data_file(&folder);
        assert_eq!(
            length >= LEN as u64,
            as_it_is,
            "the data file of a {kind:?} text of {LEN} bytes is {length} bytes long"
        );

        // The select list names the column. The value is one text, whichever way the
        // statement asks for it, and a limit with room for it once is room enough.
        let sql = "SELECT body FROM notes WHERE id = $id";
        let reader = read_once(
            &folder,
            sql,
            &[],
            &body,
            &format!("a {kind:?} text by name"),
        );
        // The small row beside it answers too, and the count.
        assert_note_is(&reader, 2, "small", "under the same limit");
    }
}

/// A table that keeps no versions, in a store where no table keeps one: an UPDATE that replaces
/// a large value and a DELETE of a row holding one free the value at once, so the store keeps no
/// large value, as a store that never held one keeps none.
#[test]
fn an_update_or_delete_on_a_table_that_keeps_no_versions_frees_the_large_value_it_replaced() {
    let folder = support::folder("current-only-frees-large-values");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL) \
         HISTORY CURRENT ONLY SYNC OFF",
    );
    let large = |id| support::large_text(Kind::Scattered, id, 20_000);
    insert_note(&db, 1, &large(1));
    support::close(db);
    assert!(
        !support::raw::no_large_values(&folder),
        "a note of 20,000 bytes that do not shrink is held beside its row"
    );
    for (id, sql) in [
        (1, "UPDATE notes SET body = 'short' WHERE id = 1"),
        (2, "DELETE FROM notes WHERE id = 2"),
    ] {
        let db = support::open(&folder);
        if id == 2 {
            insert_note(&db, 2, &large(2));
        }
        support::run(&db, sql);
        let versions: u64 = db.verify().unwrap().tables.iter().map(|t| t.versions).sum();
        assert_eq!(versions, 0, "{sql}: no table keeps a version of its rows");
        support::close(db);
        assert!(
            support::raw::no_large_values(&folder),
            "{sql}: the large value the row held is freed with it"
        );
    }
}
