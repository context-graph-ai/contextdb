//! The memory and disk limits for the subject of `behaviour/large_values.rs`.

use crate::support;
use crate::support::large_values::*;
use contextdb::Error;
use std::path::Path;
use support::{Kind, Run, data_file};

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

/// A new store whose `notes` holds row 1, with this body, and row 2, with the body `small`,
/// each its own commit; closed.
fn store_of_one_large_note(folder: &Path, body: &str) {
    let db = support::open(folder);
    // Not about the interval: MIN_INTERVAL 0 keeps a pass starting at once.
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
                Err(Error::MemoryLimitExceeded {
                    operation,
                    requested_bytes,
                    available_bytes,
                    limit_bytes,
                    ..
                }) => {
                    assert_eq!(operation, "materialize_answer", "{door}");
                    assert_eq!(limit_bytes, limit as u64, "{door}");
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
    // the value. The commit asks the memory limit for room and, refused, writes the value as it is.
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
         is, so it was compressed in a buffer the limit had no room for"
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
        db.finish_background_work().unwrap();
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
