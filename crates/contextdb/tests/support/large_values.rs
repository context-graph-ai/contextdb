//! Shared by `behaviour/large_values.rs` and `limits/large_values.rs`.

use crate::support;
use contextdb::{ReadSession, Value, params};
use std::path::Path;
use support::{Kind, Run, data_file};

pub const KIB: usize = 1 << 10;

/// The longest text or JSON value the store compresses: 1 MiB. One byte more is stored as it
/// is, whatever it holds.
pub const LONGEST_COMPRESSED: usize = 1_048_576;

/// The outcome of a statement that selects large values, with the rows left out of what a
/// failure prints: a megabyte of text does not belong in a test's output.
pub fn answered(on: &impl Run, sql: &str, id: i64) -> contextdb::Result<Vec<Vec<Value>>> {
    on.run(sql, &params! { "id" => id })
        .map(|result| result.rows().to_vec())
}

/// The table of every test below but the first: a key and one text.
pub const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)";

/// Inserts one row of `notes`.
pub fn insert_note(on: &impl Run, id: i64, body: &str) {
    if let Err(error) = on.run(
        "INSERT INTO notes (id, body) VALUES ($id, $body)",
        &params! { "id" => id, "body" => body },
    ) {
        panic!("note {id}, of {} bytes, was refused: {error:?}", body.len());
    }
}

/// Asserts that the body of one row of `notes` reads back as exactly this text.
pub fn assert_note_is(on: &impl Run, id: i64, wanted: &str, what: &str) {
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
pub const MARGIN: usize = 256 * KIB;

/// Reads note 1 through a reader whose limit fits its body once and not twice: what an open
/// sets aside, the value's record of 9 + its length, and `MARGIN`. The row must be `first`
/// and then the body, byte for byte; once it is dropped the reader holds what its open set
/// aside and the record's line for `sql`. Returns the reader.
pub fn read_once(folder: &Path, sql: &str, first: &[Value], body: &str, what: &str) -> ReadSession {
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
pub fn store_of_notes(folder: &Path, kind: Kind, rows: i64, len: usize) -> u64 {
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
pub fn assert_notes_are(on: &impl Run, kind: Kind, rows: i64, len: usize, what: &str) {
    assert_eq!(
        support::int(on, "SELECT COUNT(*) FROM notes"),
        rows,
        "{what}"
    );
    for id in 1..=rows {
        assert_note_is(on, id, &support::large_text(kind, id, len), what);
    }
}

/// The sizes of the first test: the last text that stays in its row and the first that does
/// not, and two between. Each is taken by every kind of text.
pub const SIZES: [usize; 4] = [1015, 1016, 4000, 70_000];

/// The rows after those: the first size too long to be compressed, in one kind that shrinks and
/// one that does not.
pub const LONGEST: [Kind; 2] = [Kind::Repeating, Kind::Scattered];

/// The kind of text row `id` of `docs` is first written with, and the size of its body and
/// of its meta.
pub fn shape(id: i64) -> (Kind, usize) {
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
pub fn body(id: i64, changes: usize) -> String {
    let (kind, size) = shape(id);
    support::large_text(kind.after(changes), id, size)
}

/// Stores `notes` (their kind, count and length) in a new store and closes it; asserts the
/// bytes put in, every note after a reopen, and that the data file is no longer than
/// `recorded`; and gives the file's length.
pub fn stored_within(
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
