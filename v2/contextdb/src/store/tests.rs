//! Checks of the pure parts of the store: the order keys take as bytes, the span a pair of
//! bounds stands for, and a row written and read back. And the store's own checks of stored
//! bytes that disagree with themselves: the storage library checks every page it reads, so these
//! tests write the wrong bytes into the data file as a commit of the storage library, which no
//! public call can: a large value with a slice missing, a block that decodes to the recorded
//! length of bytes that are no value of its kind, a reduced vector of another length, a kept
//! count, and an index entry with the place its first long value is cut at. And the one rule by
//! which an index entry is made: never longer than the limit, in the order of its values, and
//! the same bytes every time.

use std::ops::Bound;
use std::path::{Path, PathBuf};

use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};
use redb::{ReadableDatabase, ReadableTable};

use super::{
    Cell, ChangeSet, Compact, CountId, Dropped, EntryShape, EventRoute, IndexId, KEY_LIMIT, Key,
    Read, Retention, Saved, SinkPosition, Store, TableId, VectorId, VectorRecord, keys, record,
};
use crate::DatabaseOpenOptions;
use crate::memory::{PeakLease, Quota};
use crate::types::event::{
    AccessDenialRule, Change, Commit, CommitCause, CommitSummary, Event, EventId, EventType,
    NameList, Principal, PrincipalRef, SchemaObject, SchemaOp, SettingValue, Subject,
};
use crate::types::{Ceiling, ColumnType, Error, Result, SortDirection, TxId, Uuid, Value};

fn key(values: &[Value]) -> Key {
    Key::from_values(values, &[]).expect("these values can be part of a key")
}

/// A key of two columns, the second one descending.
fn second_descending(first: &Value, second: &Value) -> Key {
    let directions = [SortDirection::Asc, SortDirection::Desc];
    Key::from_values(&[first.clone(), second.clone()], &directions)
        .expect("these values can be part of a key")
}

fn text(text: &str) -> Value {
    Value::Text(text.to_owned())
}

#[test]
fn keys_compare_as_their_values_do_with_null_last() {
    // Each list is in rising order of value, with NULL after every value.
    let rising = [
        vec![
            Value::Int64(i64::MIN),
            Value::Int64(-1),
            Value::Int64(0),
            Value::Int64(i64::MAX),
            Value::Null,
        ],
        vec![
            Value::Float64(f64::NEG_INFINITY),
            Value::Float64(-1.5),
            Value::Float64(0.0),
            Value::Float64(f64::MIN_POSITIVE),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::NAN),
            Value::Null,
        ],
        vec![
            text(""),
            text("a"),
            text("a\0"),
            text("a\0b"),
            text("ab"),
            text("b"),
            Value::Null,
        ],
        vec![Value::Bool(false), Value::Bool(true), Value::Null],
        vec![Value::Timestamp(-1), Value::Timestamp(1), Value::Null],
        vec![
            Value::Uuid(Uuid::from_u128(1)),
            Value::Uuid(Uuid::from_u128(u128::MAX)),
            Value::Null,
        ],
        vec![Value::TxId(TxId(1)), Value::TxId(TxId(256)), Value::Null],
    ];
    for values in rising {
        let keys: Vec<Key> = values.iter().map(std::slice::from_ref).map(key).collect();
        assert!(keys.is_sorted(), "{values:?}");
        // The second column decides only between equal first columns.
        let first = key(&[values[0].clone(), Value::Int64(9)]);
        let second = key(&[values[1].clone(), Value::Int64(0)]);
        assert!(first < second, "{values:?}");

        // A descending column is the same order backwards: NULL first, then the greatest.
        let mut falling: Vec<Key> = values
            .iter()
            .map(|value| second_descending(&values[0], value))
            .collect();
        falling.reverse();
        assert!(falling.is_sorted(), "{values:?}, descending");
    }

    // The two zeros are one key, and so is every NaN.
    assert_eq!(key(&[Value::Float64(-0.0)]), key(&[Value::Float64(0.0)]));
    assert_eq!(
        key(&[Value::Float64(-f64::NAN)]),
        key(&[Value::Float64(f64::NAN)])
    );
    assert!(Key::from_values(&[Value::Vector(vec![1.0])], &[]).is_err());
    assert!(Key::from_values(&[Value::Json(serde_json::Value::Null)], &[]).is_err());
}

#[test]
fn a_bound_of_fewer_columns_stands_for_every_key_that_begins_with_it() {
    let inside = |from: Bound<&Key>, to: Bound<&Key>, values: &[Value]| {
        let (start, end) = keys::span(from, to);
        (start..end).contains(&key(values).0)
    };
    let k = key(&[text("k")]);
    let rows = [
        (vec![text("j"), Value::Int64(9)], false, true, false),
        (vec![text("k")], true, false, false),
        (vec![text("k"), Value::Null], true, false, false),
        (vec![text("k"), Value::Int64(9)], true, false, false),
        (vec![text("k\0"), Value::Int64(0)], false, false, true),
        (vec![text("l")], false, false, true),
    ];
    for (values, within, before, after) in rows {
        let both = inside(Bound::Included(&k), Bound::Included(&k), &values);
        assert_eq!(both, within, "{values:?}");
        let below = inside(Bound::Unbounded, Bound::Excluded(&k), &values);
        assert_eq!(below, before, "{values:?}");
        let above = inside(Bound::Excluded(&k), Bound::Unbounded, &values);
        assert_eq!(above, after, "{values:?}");
        // The same keys lie from the bound to the end of what begins with it.
        let end = k.prefix_end().expect("a key of one text has an end");
        let to_end = inside(Bound::Included(&k), Bound::Excluded(&end), &values);
        assert_eq!(to_end, within, "{values:?}");
    }
    assert!(key(&[]).prefix_end().is_none());
    // Bounds that cross hold nothing.
    let (start, end) = keys::span(Bound::Excluded(&k), Bound::Excluded(&k));
    assert_eq!(start, end);
}

#[test]
fn a_row_reads_back_as_written_packed_or_not_with_its_large_values_beside_it() {
    let long = "long text, ".repeat(400);
    let values = vec![
        Value::Null,
        Value::Bool(true),
        Value::Int64(i64::MIN),
        Value::Float64(f64::MIN_POSITIVE),
        text("it's \"quoted\"\0 \u{65e5}\u{672c}"),
        Value::Uuid(Uuid::from_u128(7)),
        Value::Timestamp(-1),
        // A number that the JSON package reads back wrongly unless it is told to be exact.
        Value::Json(serde_json::json!({ "k": [1, -1.1193133179981887e-17, "x", null] })),
        Value::Vector(vec![f32::MAX, f32::MIN_POSITIVE, -1.0]),
        Value::TxId(TxId(u64::MAX)),
        text(&long),
        Value::Vector(vec![0.25; 384]),
    ];
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let mut cover = quota.peak_lease("encode fixture").expect("a cover");
    let mut kept = Vec::new();
    let row = record::encode_row(&values, &[], (None, &[]), &mut cover, |large| {
        kept.push(large.to_vec());
        Ok::<_, crate::types::Error>(kept.len() as u64 - 1)
    })
    .expect("nothing refuses");
    assert_eq!(kept.len(), 2, "the long text and the long vector");
    assert!(row.len() < 400, "the row holds {} bytes", row.len());
    let read: Vec<_> = record::decode_row(&row, values.len())
        .unwrap()
        .into_iter()
        .map(|cell| match cell {
            Cell::Here(value) => value,
            Cell::Beside(beside) => {
                let large = &kept[beside.place as usize];
                assert_eq!(beside.bytes, large.len() as u64);
                record::decode_value(large).expect("the value just written is sound")
            }
        })
        .collect();
    assert_eq!(read, values);
    let reduced = [
        &[0x88][..],
        &2_u64.to_le_bytes(),
        &1_f32.to_le_bytes(),
        &[1, 255],
        &row[row.len() - 17..],
    ]
    .concat();
    let (_, beside) = record::without_cell(&reduced, 1).unwrap().unwrap();
    assert!(beside.is_some());
    for at in [0, 1] {
        let mut broken = reduced.clone();
        broken[at] = 255;
        assert!(record::without_cell(&broken, 1).is_err());
    }

    // Through a store. A row's record (35 bytes, the text, and a large text beside the row) of
    // 256 bytes or more is kept as one block when that saves an eighth; a shorter one, and one
    // that does not shrink, as is.
    let (same, scatter, long) = ("packs well, ".repeat(100), scattered(600), scattered(2000));
    let cases = [
        (&same[..220], false),
        (&same[..221], true),
        (scatter.as_str(), false),
    ];
    let folder = fresh_folder("packed-rows");
    let put = |changes: &mut ChangeSet, id: i64, cells: Vec<Cell>, new_key: bool| {
        let key = key(&[Value::Int64(id)]);
        changes.put_row(TableId(1), key, cells, vec![], new_key, new_key)
    };
    let here = |id: i64, middle: &str| {
        [Value::Int64(id), text(middle), text(&long)]
            .map(Cell::Here)
            .to_vec()
    };
    commit_staged(&folder, |changes| {
        for (id, (body, _)) in (1..).zip(cases) {
            put(changes, id, here(id, body), true).unwrap();
        }
    });
    for ((_, bytes), (body, packed)) in records(&folder, ROWS).iter().zip(cases) {
        let (plain, stored) = (35 + body.len(), bytes.len());
        if packed {
            assert!(
                stored <= plain - plain / 8,
                "{plain} bytes packed to {stored}"
            );
        } else {
            assert_eq!(stored, plain);
        }
    }
    // The large text a row's cell keeps beside it, loaded.
    let large = |read: &dyn Read, cell: &Cell| {
        let Cell::Beside(at) = cell else {
            panic!("the large text is kept beside its row")
        };
        let loaded = read.load(at, &mut quota.lease(0, "query").unwrap());
        assert_eq!(loaded.expect("load"), text(&long), "the large text");
    };
    let before = on_the_newest_moment(&folder, |read, cover| {
        let scan = read
            .rows(TableId(1), Bound::Unbounded, Bound::Unbounded, false, cover)
            .and_then(Iterator::collect::<Result<Vec<_>>>)
            .unwrap();
        for ((key, row), (id, (body, _))) in scan.iter().zip((1..).zip(cases)) {
            let by_key = read.row(TableId(1), key, cover).expect("read");
            assert_eq!(by_key.as_ref(), Some(row), "row {id} by key and by scan");
            assert_eq!(row.cells[..2], here(id, body)[..2], "row {id} as written");
            large(read, &row.cells[2]);
        }
        scan
    });

    // An UPDATE that does not assign the large text hands its cell back as read: the text stays
    // where it is, inside a row that is packed.
    let (second, kept) = (&before[1].0, &before[1].1.cells[2]);
    commit_staged(&folder, |changes| {
        let cells = [&here(2, &same[..300])[..2], std::slice::from_ref(kept)].concat();
        put(changes, 2, cells, false).unwrap();
    });
    on_the_newest_moment(&folder, |read, cover| {
        let row = read.row(TableId(1), second, cover).unwrap().unwrap();
        assert_eq!(
            row.cells[1],
            Cell::Here(text(&same[..300])),
            "the assigned cell is new"
        );
        assert_eq!(&row.cells[2], kept, "the large text is kept where it was");
        large(read, &row.cells[2]);
    });
    // Dropping the text column rewrites both packed and plain rows with the remaining cells.
    commit_staged(&folder, |c| {
        c.stage_drop(Dropped::Cell(TableId(1), 1)).unwrap()
    });
    on_the_newest_moment(&folder, |read, cover| {
        for id in 1..=3 {
            let row = read.row(TableId(1), &key(&[Value::Int64(id)]), cover);
            let cells = row.expect("read").expect("the row").cells;
            assert_eq!(cells[0], Cell::Here(Value::Int64(id)), "row {id}");
            assert_eq!(cells.len(), 2, "row {id} lost its text cell only");
            large(read, &cells[1]);
        }
    });
    let before = records(&folder, ROWS);
    for next in [u64::MAX - 1, u64::MAX] {
        tamper(&folder, NUMBERS, |t| {
            std::mem::drop(t.insert(2, next).unwrap())
        });
        let wrote = try_commit(&folder, |c| put(c, 4, here(4, "a new row"), true));
        assert_damage(&folder, wrote, "the write");
        assert_eq!(records(&folder, ROWS), before);
        tamper(&folder, BESIDE, |t| {
            assert!(t.range(next..).unwrap().next().is_none())
        });
    }
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

/// The storage library's table of large values, as `disk` declares it: place to slice.
const BESIDE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("beside");

/// The storage library's table of rows, as `disk` declares it.
const ROWS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("rows");

const NUMBERS: redb::TableDefinition<u64, u64> = redb::TableDefinition::new("numbers");

/// The bytes of one slice of a large value, as `disk` cuts them.
const SLICE: u64 = 243;

/// Changes one of the storage library's tables as a commit of that library, so the page
/// checksums are right for what it leaves.
fn tamper<K: redb::Key + 'static, V: redb::Value + 'static>(
    folder: &Path,
    table: redb::TableDefinition<K, V>,
    change: impl FnOnce(&mut redb::Table<'_, K, V>),
) {
    let data = redb::Database::open(folder.join("data")).expect("open the data file");
    let write = data.begin_write().expect("begin");
    change(&mut write.open_table(table).expect("the table"));
    write.commit().expect("commit");
}

/// The one row of the stores the tests below write: table 1, key 1.
fn the_row() -> (TableId, Key) {
    (TableId(1), key(&[Value::Int64(1)]))
}

/// A folder of this name that holds nothing, for one test.
fn fresh_folder(name: &str) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("contextdb-{name}-{}", std::process::id()));
    if folder.exists() {
        std::fs::remove_dir_all(&folder).expect("clear the folder an earlier run left");
    }
    folder
}

/// Writes a store of this one row (table 1, key 1) with these vector cells kept reduced, under
/// no memory limit, so that a value the store compresses is compressed, and closes it.
fn store_row(folder: &Path, cells: Vec<Cell>, reduced: Vec<Compact>) {
    let (id, key) = the_row();
    try_commit(folder, |c| c.put_row(id, key, cells, reduced, true, true)).unwrap();
}

/// Writes a store of one row, the number 1 and then `value`.
fn store_one_row(folder: &Path, value: Value) {
    let cells = [Value::Int64(1), value].map(Cell::Here).to_vec();
    store_row(folder, cells, vec![]);
}

/// Letters in a fixed scatter, which no compressor makes shorter, so that a text or JSON value
/// of them is stored plain.
fn scattered(count: usize) -> String {
    const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let letters = (0..count).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        char::from(LETTERS[(state >> 58) as usize])
    });
    letters.collect()
}

// ---- the kept count and the index entry, as records ----

/// The storage library's tables of kept counts and of index entries, as `disk` declares them.
const COUNTS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("counts");
const INDEX: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("index");

/// Every record of a kept count, in key order, or the refusal of the read.
fn kept(read: &dyn Read, count: CountId) -> Result<Vec<(Key, u64)>> {
    read.kept(count, Bound::Unbounded, Bound::Unbounded)
        .and_then(|counts| counts.collect())
}

/// Every entry of an index, in entry order, each with its row key and the place its first long
/// value is cut at, or the refusal of the read.
fn entries(read: &dyn Read, index: IndexId) -> Result<Vec<(Key, Key, Option<usize>)>> {
    read.index(index, Bound::Unbounded, Bound::Unbounded, false)
        .and_then(|entries| entries.collect())
}

/// The store in this folder, opened for writing under no memory limit, with its quota.
fn opened(folder: &Path) -> (Store, Quota) {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open the store");
    (store, quota)
}

/// Opens the store in this folder under no memory limit and runs `read` on its newest moment.
fn on_the_newest_moment<T>(folder: &Path, read: impl FnOnce(&dyn Read, &mut PeakLease) -> T) -> T {
    let (store, quota) = opened(folder);
    let view = store.view().expect("a view");
    let mut cover = quota.peak_lease("query").expect("a cover");
    read(&view, &mut cover)
}

/// Stages with `stage` on the store's newest moment and commits, or says why it could not.
fn try_commit(folder: &Path, stage: impl FnOnce(&mut ChangeSet) -> Result<()>) -> Result<TxId> {
    let (store, quota) = opened(folder);
    let mut changes = ChangeSet::new(store.view()?, &quota)?;
    stage(&mut changes)?;
    store.commit(changes)
}

/// Stages with `stage` on the store's newest moment and commits.
fn commit_staged(folder: &Path, stage: impl FnOnce(&mut ChangeSet)) {
    try_commit(folder, |changes| {
        stage(changes);
        Ok(())
    })
    .expect("commit");
}

fn assert_damage<T: std::fmt::Debug>(
    folder: &Path,
    result: Result<T>,
    detail: impl std::fmt::Display,
) {
    match result {
        Err(Error::StoreCorrupted { path, .. }) => assert_eq!(path, folder, "{detail}"),
        other => panic!("expected damage at {folder:?} for {detail}, got {other:?}"),
    }
}

/// Every record of one of the storage library's tables, as (key, value).
fn records(folder: &Path, table: redb::TableDefinition<&[u8], &[u8]>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let data = redb::Database::open(folder.join("data")).expect("open the data file");
    let read = data.begin_read().expect("begin");
    let table = read.open_table(table).expect("the table");
    table
        .iter()
        .expect("read the table")
        .map(|record| {
            let (key, value) = record.expect("read a record");
            (key.value().to_vec(), value.value().to_vec())
        })
        .collect()
}

/// Writes `value` under `key` in one of the storage library's tables, as a commit of that
/// library, which then hands the record over as a page that passes its check.
fn write_record(
    folder: &Path,
    table: redb::TableDefinition<&[u8], &[u8]>,
    key: &[u8],
    value: &[u8],
) {
    tamper(folder, table, |records| {
        records.insert(key, value).expect("write the record");
    });
}

#[test]
fn a_kept_count_that_reaches_zero_leaves_no_record() {
    // No public call tells a zero record from none: the count reads 0 either way.
    let folder = fresh_folder("kept-count-zero");
    let (count, group) = (CountId(3), key(&[Value::Int64(1)]));
    commit_staged(&folder, |changes| {
        changes.add_kept(count, group.clone(), 2).expect("stage");
    });
    assert_eq!(records(&folder, COUNTS).len(), 1);
    commit_staged(&folder, |changes| {
        changes.add_kept(count, group.clone(), -2).expect("stage");
        let laid = kept(&*changes, count).expect("read");
        assert!(
            laid.is_empty(),
            "a staged -2 is laid over the stored 2: {laid:?}"
        );
    });
    assert!(
        records(&folder, COUNTS).is_empty(),
        "a count taken down to zero keeps no record"
    );
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

/// The most bytes a TEXT column takes in an index entry (the engine's `ENTRY_TEXT`, which tests
/// cannot name). Every shape below leaves each of its TEXT columns at least this much.
const TEXT_ROOM: usize = 256;

/// The longest text an entry keeps whole: of its room a cut text gives 19 to its tag, its mark
/// and its digest, and a longer one is kept as this many bytes and those.
const WHOLE: usize = TEXT_ROOM - 19;

/// An index over an INTEGER and a TEXT column, both ascending.
fn integer_and_text() -> EntryShape {
    let directions = [SortDirection::Asc, SortDirection::Asc];
    EntryShape::new(&[ColumnType::Integer, ColumnType::Text], &directions)
}

/// Commits two entries of index 2: one whose text is short, for row 1, and one whose text is
/// cut, for row 2. Returns what reading the index must give back.
fn store_two_entries(folder: &Path) -> Vec<(Key, Key, Option<usize>)> {
    let shape = integer_and_text();
    let values = [
        [Value::Int64(1), text("short")],
        [Value::Int64(1), text(&"x".repeat(5000))],
    ];
    let rows = [key(&[Value::Int64(1)]), key(&[Value::Int64(2)])];
    let entry = |at: usize| shape.entry(&values[at]).expect("an entry");
    assert_eq!(entry(0).cut, None, "a short text is kept whole");
    // Nine bytes of the INTEGER, the text's tag, and the bytes kept of the text.
    let cut = Some(9 + 1 + WHOLE);
    assert_eq!(entry(1).cut, cut, "where the long text is cut");
    let wanted = vec![
        (entry(0).key, rows[0].clone(), None),
        (entry(1).key, rows[1].clone(), cut),
    ];
    commit_staged(folder, |changes| {
        for (at, row) in rows.iter().enumerate() {
            changes
                .put_index(IndexId(2), entry(at), row.clone())
                .expect("stage");
        }
        // A change set reads the entries it has staged, each with its place.
        assert_eq!(entries(changes, IndexId(2)).expect("read"), wanted);
    });
    wanted
}

// ---- how an index entry is made ----

/// The 128-bit FNV-1a digest of a text, most significant byte first.
fn digest(text: &str) -> [u8; 16] {
    let mut digest: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for byte in text.bytes() {
        digest ^= u128::from(byte);
        digest = digest.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    digest.to_be_bytes()
}

/// The bytes of the entry these values make.
fn entry_bytes(shape: &EntryShape, values: &[Value]) -> Vec<u8> {
    let entry = shape.entry(values).expect("an entry");
    entry.key.as_bytes().to_vec()
}

#[test]
fn an_entry_is_never_longer_than_the_limit_and_is_the_same_bytes_every_time() {
    use ColumnType::{Boolean, Integer, Text, Timestamp, Uuid as UuidType};
    use SortDirection::{Asc, Desc};
    assert_eq!(KEY_LIMIT, 2704);
    // Texts that an entry keeps whole and texts it must cut, for any share of an entry a TEXT
    // column can have: short ones, zero bytes (each is two bytes in an entry), characters of
    // several bytes, and lengths on both sides of every place a text is cut at below.
    let mut texts = vec![
        String::new(),
        "a".to_owned(),
        "a\0b".to_owned(),
        "\0".repeat(3000),
        format!("{}\0{}", "z".repeat(60), "z".repeat(5000)),
        "\u{65e5}\u{672c}".repeat(1000),
        scattered(60_000),
    ];
    for len in [
        64,
        65,
        66,
        WHOLE - 1,
        WHOLE,
        WHOLE + 1,
        TEXT_ROOM,
        KEY_LIMIT,
    ] {
        texts.push("x".repeat(len));
    }
    let other = |column_type: ColumnType| match column_type {
        Integer => Value::Int64(-7),
        Boolean => Value::Bool(true),
        Timestamp => Value::Timestamp(1),
        _ => Value::Uuid(Uuid::from_u128(7)),
    };
    let shapes: Vec<(Vec<ColumnType>, Vec<SortDirection>)> = vec![
        (vec![Text], vec![Asc]),
        (vec![Text], vec![Desc]),
        (vec![Text, Text], vec![Asc, Desc]),
        (vec![UuidType, Text, Text, Text], vec![Asc; 4]),
        (
            vec![Integer, Text, Timestamp, Text, Boolean],
            vec![Desc, Asc, Asc, Desc, Asc],
        ),
        (
            vec![UuidType, UuidType, Text, UuidType, Text, Text],
            vec![Asc; 6],
        ),
        (vec![Text; 32], vec![Asc; 32]),
    ];
    for (types, directions) in shapes {
        let shape = EntryShape::new(&types, &directions);
        // Every text in every TEXT column at once, the same text in each, then each text
        // beside the one after it, then NULL in every column.
        let mut rows: Vec<Vec<Value>> = Vec::new();
        for at in 0..texts.len() {
            let mut next = at;
            let mut row = Vec::new();
            let mut same = Vec::new();
            for column_type in &types {
                if *column_type == Text {
                    row.push(text(&texts[next % texts.len()]));
                    same.push(text(&texts[at]));
                    next += 1;
                } else {
                    row.push(other(*column_type));
                    same.push(other(*column_type));
                }
            }
            rows.extend([row, same]);
        }
        rows.push(vec![Value::Null; types.len()]);
        for row in rows {
            let entry = shape.entry(&row).expect("an entry");
            let bytes = entry.key.as_bytes();
            assert!(
                bytes.len() <= KEY_LIMIT,
                "an entry of {} bytes over {types:?}",
                bytes.len()
            );
            // The same values give the same bytes and the same place.
            let again = shape.entry(&row).expect("an entry");
            assert!(
                bytes == again.key.as_bytes(),
                "two entries of one row differ"
            );
            assert_eq!(entry.cut, again.cut);
            let longest = row
                .iter()
                .any(|value| matches!(value, Value::Text(text) if text.len() > WHOLE));
            assert!(
                !longest || entry.cut.is_some(),
                "a text longer than any share of an entry was kept whole over {types:?}"
            );
            // Given only its leading values, the entry begins every entry with those values.
            for leading in 0..row.len() {
                let begins = entry_bytes(&shape, &row[..leading]);
                assert!(
                    bytes.starts_with(&begins),
                    "{leading} leading values of {types:?}"
                );
            }
        }
    }
}

#[test]
fn an_entry_keeps_a_text_whole_up_to_its_share_and_cuts_a_longer_one_to_its_digest() {
    // One TEXT column has the room of an entry: a text of `WHOLE` bytes is kept whole, as a key
    // keeps it, and one byte more is cut to `WHOLE` bytes, the mark and the digest of the whole
    // text.
    let shape = EntryShape::new(&[ColumnType::Text], &[SortDirection::Asc]);
    let whole = "w".repeat(WHOLE);
    let entry = shape.entry(&[text(&whole)]).expect("an entry");
    assert_eq!(entry.cut, None);
    assert!(
        entry.key == key(&[text(&whole)]),
        "a whole text is not as a key keeps it"
    );

    let long = format!("{whole}w");
    let entry = shape.entry(&[text(&long)]).expect("an entry");
    let bytes = entry.key.as_bytes();
    let kept = 1 + WHOLE;
    assert_eq!((bytes.len(), entry.cut), (TEXT_ROOM, Some(kept)));
    assert!(bytes[..kept] == key(&[text(&whole)]).as_bytes()[..kept]);
    assert_eq!(bytes[kept..kept + 2], [0, 1], "the mark of a cut text");
    assert_eq!(
        bytes[kept + 2..],
        digest(&long),
        "the digest of the whole text"
    );
    // A descending column turns every bit of the same form.
    let descending = EntryShape::new(&[ColumnType::Text], &[SortDirection::Desc]);
    let turned: Vec<u8> = bytes.iter().map(|byte| !byte).collect();
    assert!(entry_bytes(&descending, &[text(&long)]) == turned);

    // A zero byte is two bytes in an entry, and a cut never falls between the two.
    let zeros = "\0".repeat(3000);
    let entry = shape.entry(&[text(&zeros)]).expect("an entry");
    let cut = entry.cut.expect("3,000 zero bytes are cut");
    assert_eq!(
        cut,
        1 + WHOLE / 2 * 2,
        "whole zero bytes are kept, two bytes each"
    );
    assert_eq!(entry.key.as_bytes().len(), cut + 2 + 16);
    assert_eq!(entry.key.as_bytes()[cut + 2..], digest(&zeros));

    // Three TEXT columns after a UUID each have `TEXT_ROOM` too, so a text of `WHOLE` bytes is
    // whole and one byte more is cut. Two texts of 60,000 bytes after a short one make an entry
    // of two full rooms after the short one, and the place it records is that of the first cut
    // text.
    let types = [
        ColumnType::Uuid,
        ColumnType::Text,
        ColumnType::Text,
        ColumnType::Text,
    ];
    let shape = EntryShape::new(&types, &[SortDirection::Asc; 4]);
    let row = |value: &str| {
        let id = Value::Uuid(Uuid::from_u128(7));
        [id, text("command"), text(value), text(value)]
    };
    assert_eq!(
        shape.entry(&row(&"v".repeat(WHOLE))).expect("an entry").cut,
        None
    );
    let entry = shape.entry(&row(&"v".repeat(WHOLE + 1))).expect("an entry");
    assert_eq!(entry.cut, Some(17 + 10 + 1 + WHOLE));
    let entry = shape.entry(&row(&scattered(60_000))).expect("an entry");
    assert_eq!(
        (entry.key.as_bytes().len(), entry.cut),
        (17 + 10 + 2 * TEXT_ROOM, Some(17 + 10 + 1 + WHOLE))
    );
}

#[test]
fn entries_are_in_the_order_of_their_values_whole_or_cut() {
    // Rising texts, whole and cut: no two of the cut ones begin with the same kept bytes.
    let rising = [
        Value::Text(String::new()),
        text("a"),
        text("a\0"),
        text("a\0b"),
        text("ab"),
        text("b"),
        text(&"b".repeat(WHOLE)),
        text(&"b".repeat(5000)),
        text("c"),
        text(&"c".repeat(2001)),
        text(&format!("{}{}", "c".repeat(2500), "a".repeat(3000))),
        text(&format!("{}{}", "c".repeat(2000), "d".repeat(3000))),
        text("d"),
        Value::Null,
    ];
    let ascending = EntryShape::new(&[ColumnType::Text], &[SortDirection::Asc]);
    let descending = EntryShape::new(&[ColumnType::Text], &[SortDirection::Desc]);
    let up: Vec<Vec<u8>> = rising
        .iter()
        .map(|value| entry_bytes(&ascending, std::slice::from_ref(value)))
        .collect();
    assert!(
        up.windows(2).all(|pair| pair[0] < pair[1]),
        "entries of rising values do not rise"
    );
    let down: Vec<Vec<u8>> = rising
        .iter()
        .map(|value| entry_bytes(&descending, std::slice::from_ref(value)))
        .collect();
    assert!(
        down.windows(2).all(|pair| pair[0] > pair[1]),
        "entries of rising values in a descending column do not fall"
    );
    // The column after a cut text decides only between rows whose text is the same text.
    let two = EntryShape::new(
        &[ColumnType::Text, ColumnType::Integer],
        &[SortDirection::Asc, SortDirection::Asc],
    );
    let long = "b".repeat(5000);
    let longer = format!("{long}b");
    let pair = |value: &str, number: i64| entry_bytes(&two, &[text(value), Value::Int64(number)]);
    assert!(pair(&long, 1) < pair(&long, 2));
    assert!(pair("b", 9) < pair(&long, 0) && pair(&long, 9) < pair("c", 0));
    assert!(pair(&long, 1) != pair(&longer, 1));

    // Texts that begin with the same kept bytes differ by their digests alone, and follow each
    // other in the order of those.
    let alike: Vec<String> = (0..6)
        .map(|n| format!("{}{}", "m".repeat(3000), scattered(100 + n)))
        .collect();
    let mut by_entry: Vec<&String> = alike.iter().collect();
    by_entry.sort_by_key(|value| entry_bytes(&ascending, &[text(value)]));
    let mut by_digest: Vec<&String> = alike.iter().collect();
    by_digest.sort_by_key(|value| digest(value));
    assert!(
        by_entry == by_digest,
        "a run of cut entries is not in digest order"
    );
    let first = ascending.entry(&[text(&alike[0])]).expect("an entry");
    let cut = first.cut.expect("a text of more than 3,000 bytes is cut");
    for value in &alike {
        let entry = ascending.entry(&[text(value)]).expect("an entry");
        assert_eq!(entry.cut, Some(cut));
        assert!(entry.key.as_bytes()[..cut] == first.key.as_bytes()[..cut]);
    }
}

#[test]
fn a_key_gives_its_values_back() {
    let lists = [
        vec![],
        vec![Value::Bool(false), Value::Bool(true)],
        vec![
            Value::Int64(i64::MIN),
            Value::Int64(-1),
            Value::Int64(i64::MAX),
        ],
        vec![
            Value::Float64(-1.5),
            Value::Float64(0.0),
            Value::Float64(f64::INFINITY),
        ],
        vec![
            text(""),
            text("a"),
            text("a\0b\0"),
            text("\u{65e5}\u{672c}"),
        ],
        vec![Value::Uuid(Uuid::from_u128(7)), Value::Timestamp(-1)],
        vec![
            Value::TxId(TxId(u64::MAX)),
            Value::Null,
            text("after a NULL"),
        ],
    ];
    for values in lists {
        let made = key(&values);
        assert_eq!(made.values(), Some(values.clone()), "{values:?}");
        assert_eq!(key(&made.values().expect("the values")), made);
    }
    // Bytes that are no key of ascending columns: an unknown tag, and a value cut short.
    assert_eq!(Key::from_bytes(&[0x7F]).values(), None);
    for whole in [key(&[Value::Int64(5)]), key(&[text("cut")])] {
        let bytes = whole.as_bytes();
        let short = Key::from_bytes(&bytes[..bytes.len() - 1]);
        assert_eq!(short.values(), None, "{bytes:?} without its last byte");
    }
}

/// `count` numbers that are each a whole code from -127 to 127 times one scale, with the
/// scale and the codes.
fn reduced(count: usize) -> (Vec<f32>, f32, Vec<i8>) {
    let scale = 0.031_25_f32;
    let codes: Vec<i8> = (0..count)
        .map(|at| ((at % 255) as i16 - 127) as i8)
        .collect();
    let numbers = codes.iter().map(|code| scale * f32::from(*code)).collect();
    (numbers, scale, codes)
}

/// Writes a store of one row, the number 1 and then a vector of `count` reduced numbers, handed
/// to the store with its scale and codes.
fn store_reduced_vector(folder: &Path, count: usize) {
    let (numbers, scale, codes) = reduced(count);
    let row = vec![
        Cell::Here(Value::Int64(1)),
        Cell::Here(Value::Vector(numbers)),
    ];
    store_row(
        folder,
        row,
        vec![Compact {
            at: 1,
            scale,
            codes,
        }],
    );
}

#[test]
fn the_records_of_an_ivf_keep_their_keys_apart() {
    use VectorRecord::*;
    let column = VectorId(3);
    let (tuple, row) = (key(&[text("a")]), key(&[Value::Int64(1)]));
    // A partition numbered 5 and its IVF numbered 6: every kind of record of the two.
    let records = [
        Partition(column, &tuple),
        Pending(column, 5, &row),
        Block(column, 5, 0),
        Block(column, 6, 0),
        Ivf(column, 6),
        Centroids(column, 6, 0),
        Build(column, 5),
        Assigned(column, 6, 0),
        Binary(column, 5, 0),
        Binary(column, 6, 0),
        Mean(column, 5),
        Left(column, 5, &row),
        Slot(column, 5, &row),
    ];
    let stored = records.map(keys::vector);
    let apart: std::collections::BTreeSet<&Vec<u8>> = stored.iter().collect();
    assert_eq!(apart.len(), records.len(), "two records share a key");
    for (record, stored) in records.iter().zip(&stored) {
        let mut held = key(&[]);
        assert_eq!(keys::vector_of(stored, &mut held), Some(*record));
        // Blocks, centroids and binary codes are kept together; everything else is small.
        let large = matches!(record, Block(..) | Centroids(..) | Binary(..));
        assert_eq!(keys::with_blocks(stored[0]), large, "{record:?}");
    }
    // The binary codes of an IVF's blocks come in the order of the blocks, before the next
    // number's.
    let code = |under, block| keys::vector(Binary(column, under, block));
    assert!(code(6, 0) < code(6, 1) && code(6, 1) < code(7, 0));
}

// ---- damaged records ----

/// A record the store writes sound. The large value of the one row: a text or JSON of letters
/// no compressor makes shorter, kept plain; a vector of 384 numbers; a text or JSON of 16 KiB
/// of one letter, or a text of a sentence repeated to 16 KiB, kept compressed; a vector of
/// 2,000 numbers kept reduced. Or the plain text's row, the row packed into one block, the row
/// with a short text or JSON as its last cell, a kept count, or the short (0) or the cut (1) of
/// two index entries. Or, of a store declared through SQL, the record of the named table at this
/// place: the count of `c`, the row of `i` or the entry of `i`'s index, after `c`'s.
#[derive(Clone, Copy)]
enum Sound {
    Plain,
    PlainJson,
    Vector,
    Letters,
    JsonLetters,
    Repeated,
    Reduced,
    Packed,
    PlainRow,
    InRow,
    JsonInRow,
    Count,
    Entry(usize),
    Declared(&'static str, usize),
}

/// What is done to a sound record as a commit of the storage library: the last slice of a
/// large value taken away; the block of a compressed value replaced by the block of these
/// bytes, as many as the value has; the recorded length made this, from the recorded length
/// and the bytes of the block; the record's bytes made these; the record taken away.
#[derive(Clone, Copy)]
enum Fault<'a> {
    LastSlice,
    Gone,
    Block(&'a [u8]),
    Length(fn(u64, u64) -> u64),
    Bytes(fn(&[u8]) -> Vec<u8>),
    Place(&'static str, bool, fn(&[u8]) -> Vec<u8>),
}

/// The bytes of the 16 KiB values.
const LEN: usize = 16 << 10;

/// The cells of the packed row: 35 bytes, a text that packs well, and a text kept beside it.
fn packed() -> Vec<Cell> {
    let well = text(&"A packed row repeats itself. ".repeat(10));
    let cells = [Value::Int64(1), well, text(&scattered(2000))];
    cells.map(Cell::Here).to_vec()
}

fn plant(folder: &Path, sound: Sound) {
    let json = |text: String| Value::Json(serde_json::Value::String(text));
    let value = match sound {
        Sound::Reduced => return store_reduced_vector(folder, 2000),
        Sound::Packed => return store_row(folder, packed(), Vec::new()),
        Sound::Entry(_) => return drop(store_two_entries(folder)),
        Sound::Declared(..) => {
            let db = crate::Database::open(folder).expect("open the store");
            let sql = "CREATE TABLE c (id INTEGER PRIMARY KEY, g INTEGER, UNIQUE (g, id)) \
                       MAINTAIN COUNT (g); \
                       CREATE TABLE i (id INTEGER PRIMARY KEY, g INTEGER); \
                       CREATE INDEX i_g ON i (g); INSERT INTO c (id, g) VALUES (1, 1); \
                       INSERT INTO i (id, g) VALUES (1, 1); \
                       CREATE TABLE v (id INTEGER PRIMARY KEY, v VECTOR(2)); \
                       INSERT INTO v VALUES (1, [1.0, 0.0])";
            let none = std::collections::HashMap::new();
            for one in sql.split("; ") {
                db.execute(one, &none).expect(one);
            }
            return db.close().expect("close");
        }
        Sound::Count => {
            let group = key(&[text("group")]);
            return commit_staged(folder, |changes| {
                changes.add_kept(CountId(1), group, 7).unwrap()
            });
        }
        Sound::Plain | Sound::PlainRow => text(&scattered(2000)),
        Sound::PlainJson => json(scattered(2000)),
        Sound::Vector => Value::Vector((0..384_u16).map(|n| f32::from(n) / 8.0).collect()),
        Sound::Letters => text(&"a".repeat(LEN)),
        Sound::JsonLetters => json("a".repeat(LEN - 2)),
        Sound::Repeated => text(&"A store keeps what it is given. ".repeat(512)),
        Sound::InRow => text(&scattered(20)),
        Sound::JsonInRow => json(scattered(20)),
    };
    store_one_row(folder, value);
}

/// The record with the fault, which for a packed row records its length in four bytes and for
/// a large value in eight.
fn changed(record: &[u8], width: usize, fault: Fault) -> Vec<u8> {
    if let Fault::Bytes(wrong) = fault {
        return wrong(record);
    }
    let mut recorded = [0; 8];
    recorded[..width].copy_from_slice(&record[1..=width]);
    let (recorded, block) = (u64::from_le_bytes(recorded), record.len() - 1 - width);
    match fault {
        Fault::Length(wrong) => {
            assert!(width == 8 || block < recorded as usize, "stored packed");
            let wrong = wrong(recorded, block as u64).to_le_bytes();
            [&record[..1], &wrong[..width], &record[1 + width..]].concat()
        }
        Fault::Block(wrong) => {
            assert!(record[0] & 0x80 != 0, "the value is stored compressed");
            assert_eq!(recorded, wrong.len() as u64, "the value's length");
            let mut block = vec![0; get_maximum_output_size(wrong.len())];
            let length = compress_into(wrong, &mut block).expect("any block fits");
            let whole = [&record[..9], &block[..length]].concat();
            assert_eq!(whole.len(), record.len(), "a record as long as the value's");
            whole
        }
        _ => panic!("only a value kept in slices loses its last"),
    }
}

fn damage(folder: &Path, sound: Sound, fault: Fault) {
    use Sound::{Count, Declared, Entry, InRow, JsonInRow, Packed, PlainRow};
    if let Declared("numbers", _) = sound {
        return tamper(folder, NUMBERS, |t| {
            t.insert(super::disk::count_of(1), 2).unwrap();
        });
    }
    let (table, at) = match sound {
        Count => (COUNTS, 0),
        Entry(at) => (INDEX, at),
        Declared(name, at) => (redb::TableDefinition::new(name), at),
        _ => (ROWS, 0),
    };
    if let Packed | PlainRow | InRow | JsonInRow | Count | Entry(_) | Declared(..) = sound {
        let (key, bytes) = records(folder, table).swap_remove(at);
        let remove = || tamper(folder, table, |t| drop(t.remove(key.as_slice()).unwrap()));
        return match fault {
            Fault::Place(name, copy, change) => {
                let dest = redb::TableDefinition::new(name);
                write_record(folder, dest, &change(&key), &bytes);
                if !copy {
                    remove();
                }
            }
            Fault::Gone => remove(),
            _ => write_record(folder, table, &key, &changed(&bytes, 4, fault)),
        };
    }
    tamper(folder, BESIDE, |kept| {
        let slices: Vec<_> = kept
            .iter()
            .unwrap()
            .map(std::result::Result::unwrap)
            .map(|(place, slice)| (place.value(), slice.value().to_vec()))
            .collect();
        let (first, last) = (slices[0].0, slices[slices.len() - 1].0);
        if let Fault::LastSlice = fault {
            assert!(slices[0].1[0] & 0x80 == 0, "the value is stored plain");
            assert!(last > first, "the value is kept in more than one slice");
            return drop(kept.remove(last).expect("remove the last slice"));
        }
        let record: Vec<u8> = slices.into_iter().flat_map(|(_, slice)| slice).collect();
        let record = changed(&record, 8, fault);
        for (place, slice) in (first..).zip(record.chunks(SLICE as usize)) {
            kept.insert(place, slice).expect("write a slice");
        }
    });
}

/// What the first reader of the record returned. A large value loads with `room` under the
/// memory limit, or with no limit. The statement releases every charge when the load ends.
fn read(folder: &Path, sound: Sound, room: Option<u64>) -> Result<()> {
    if let Sound::Declared(..) = sound {
        return crate::Database::open(folder)?.verify().map(drop);
    }
    let (store, quota) = opened(folder);
    quota.set_ceiling(room.map_or(Ceiling::Unlimited, |room| {
        Ceiling::Bytes(quota.used() + room)
    }))?;
    let view = store.view().expect("a view");
    let (table, row_key) = the_row();
    let mut cover = quota.peak_lease("query")?;
    match sound {
        Sound::Packed | Sound::InRow | Sound::JsonInRow => {
            view.row(table, &row_key, &mut cover).map(drop)
        }
        Sound::Count => kept(&view, CountId(1)).map(drop),
        Sound::Entry(_) => entries(&view, IndexId(2)).map(drop),
        _ => {
            let row = view.row(table, &row_key, &mut cover).unwrap().unwrap();
            let Some(Cell::Beside(beside)) = row.cells.last() else {
                panic!("the value was kept in its row");
            };
            let before = quota.used();
            let mut held = quota.lease(0, "query").expect("a lease");
            let loaded = view.load(beside, &mut held).map(drop);
            assert!(loaded.is_ok() || held.bytes() == 0, "held after {loaded:?}");
            drop(held);
            assert_eq!(quota.used(), before, "counted after the load");
            loaded
        }
    }
}

/// What every path that meets the record gave: the whole-store check (which walks every record,
/// owned by a declared table or not), the first reader, for a row's own record a scan,
/// and for the packed row an update, a delete and a drop of the table and of a column.
fn met(folder: &Path, sound: Sound) -> Vec<(&'static str, Result<()>)> {
    let check = crate::Database::open(folder).and_then(|db| db.verify());
    let mut given = vec![("the whole-store check", check.map(drop))];
    if let Sound::Declared(..) = sound {
        return given;
    }
    // Room for a value of 16 KiB, its record and what is read from it.
    given.push(("the reader", read(folder, sound, Some(64 << 10))));
    if let Sound::PlainRow = sound {
        given.push(("the reader with no memory limit", read(folder, sound, None)));
    }
    let (table, row) = the_row();
    if let Sound::Packed | Sound::InRow | Sound::JsonInRow = sound {
        let scan = on_the_newest_moment(folder, |read, cover| {
            let scan = read.rows(table, Bound::Unbounded, Bound::Unbounded, false, cover);
            scan.and_then(Iterator::collect::<Result<Vec<_>>>).map(drop)
        });
        given.push(("a scan", scan));
    }
    if let Sound::Packed = sound {
        let change =
            |stage: &dyn Fn(&mut ChangeSet) -> Result<()>| try_commit(folder, stage).map(drop);
        let update =
            |c: &mut ChangeSet| c.put_row(table, row.clone(), packed(), vec![], false, false);
        given.extend([
            ("an update", change(&update)),
            ("a delete", change(&|c| c.delete_row(table, &row))),
            (
                "a drop of the table",
                change(&|c| c.stage_drop(Dropped::Rows(table))),
            ),
            (
                "a drop of a column",
                change(&|c| c.stage_drop(Dropped::Cell(table, 1))),
            ),
        ]);
    }
    given
}

/// A saved event wider than the memory left, an erased-event count past its largest value, a
/// stored setting out of its range, a start ratio not above the stop ratio, a pending vector count
/// past its largest and a commit number at its largest are each refused or told as damage by
/// every path that meets them.
#[test]
fn numbers_and_events_past_their_bounds_are_refused_or_damage() {
    let events = fresh_folder("event-boundaries");
    let options = DatabaseOpenOptions {
        maintenance: crate::Maintenance::Caller,
        ..Default::default()
    };
    let open = || crate::Database::open_with_options(&events, options.clone());
    let db = open().unwrap();
    for sql in [
        "CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, d INT, e INT)",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE SINK listener TYPE callback",
        "CREATE ROUTE added_route EVENT added TO listener",
        "INSERT INTO t (a) VALUES (1)",
        "CREATE TABLE v (id INT PRIMARY KEY, x VECTOR(2) INDEXING_THRESHOLD 1)",
        "INSERT INTO v VALUES (1, [1.0, 0.0])",
    ] {
        db.execute(sql, &Default::default()).unwrap();
    }
    for sql in [
        "SET STORAGE_COMPACTION STOP_RATIO 0.05",
        "SET STORAGE_COMPACTION STOP_RATIO 0.1",
    ] {
        assert!(matches!(
            db.execute(sql, &Default::default()),
            Err(Error::PlanError(_))
        ));
    }
    for sql in [
        "SET STORAGE_COMPACTION START_RATIO 0.2",
        "SET STORAGE_COMPACTION STOP_RATIO 0.1",
    ] {
        db.execute(sql, &Default::default()).unwrap();
    }
    for sql in [
        "SET STORAGE_COMPACTION START_RATIO 0.1",
        "SET STORAGE_COMPACTION START_RATIO 0.05",
        "SET STORAGE_COMPACTION START_RATIO DEFAULT",
    ] {
        assert!(matches!(
            db.execute(sql, &Default::default()),
            Err(Error::PlanError(_))
        ));
    }
    for sql in [
        "SET STORAGE_COMPACTION STOP_RATIO DEFAULT",
        "SET STORAGE_COMPACTION START_RATIO DEFAULT",
    ] {
        db.execute(sql, &Default::default()).unwrap();
    }
    db.close().unwrap();
    let (id, row) = records(&events, redb::TableDefinition::new("vectors"))
        .into_iter()
        .filter_map(|(key, row)| super::events::event_id(&key).map(|id| (id, row)))
        .find(|(_, row)| kept_event(row).row_header().is_some())
        .unwrap();
    let charge = (5 * size_of::<Value>()) as u64;
    let EmptyView { _store, view } = empty_view("wide-row-event");
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    quota
        .set_ceiling(Ceiling::Bytes(quota.used() + charge - 1))
        .unwrap();
    assert!(
        matches!(kept_event(&row).change(&view, &mut scratch(&quota)),
        Err(Error::MemoryLimitExceeded { requested_bytes, available_bytes, .. })
        if (requested_bytes, available_bytes) == (charge, charge - 1))
    );
    let erased = try_commit(&events, |changes| {
        changes.erased_event_bytes = u64::MAX;
        let refused = changes.erase_event(id);
        assert!(changes.vectors.is_empty());
        refused
    });
    assert!(matches!(erased, Err(Error::StoreCorrupted { reason, .. })
        if reason == "erased event bytes overflow"));

    // A start ratio equal to or below the stop ratio is damage, and so is a stop ratio at or
    // above the default start ratio, the pair a reset of the start ratio could once save.
    use crate::settings::Setting::{CompactionStart, CompactionStop, MaintenancePollInterval};
    for (setting, bad) in [
        (CompactionStart, f64::NAN.to_bits()),
        (CompactionStart, CompactionStop.default()),
        (CompactionStart, 0.01f64.to_bits()),
        (CompactionStop, CompactionStart.default()),
        (CompactionStop, 0.1f64.to_bits()),
        (MaintenancePollInterval, 0),
    ] {
        let slot = super::disk::setting_key(setting as usize);
        tamper(&events, NUMBERS, |t| {
            t.insert(slot, bad).unwrap();
        });
        assert_damage(&events, open().map(|_| ()), bad);
        tamper(&events, NUMBERS, |t| drop(t.remove(slot).unwrap()));
    }
    let db = open().unwrap();
    db.run_maintenance_cycle().unwrap();
    db.close().unwrap();
    let pending = super::disk::vector_number_at(super::VectorNumber::Pending);
    tamper(&events, NUMBERS, |t| {
        t.insert(pending, u64::MAX).unwrap();
    });
    let db = open().unwrap();
    assert!(
        matches!(db.run_maintenance_cycle(), Err(Error::StoreCorrupted { reason, .. })
        if reason == "maintenance vectors remaining exceed their largest count")
    );
    db.close().unwrap();
    std::fs::remove_dir_all(&events).unwrap();

    let folder = fresh_folder("exhausted-commit-number");
    drop(opened(&folder));
    tamper(&folder, NUMBERS, |t| {
        drop(t.insert(0, u64::MAX - 1).unwrap())
    });
    let db = crate::Database::open(&folder).unwrap();
    assert_damage(&folder, db.transaction().map(drop), "a transaction");
    let insert = db.execute("INSERT INTO absent VALUES (1)", &crate::params! {});
    assert_damage(&folder, insert, "an insert");
    drop(db);
    assert_damage(&folder, try_commit(&folder, |_| Ok(())), "a commit");
    tamper(&folder, NUMBERS, |t| drop(t.insert(0, u64::MAX).unwrap()));
    assert_damage(&folder, crate::Database::open(&folder).map(drop), "an open");
    std::fs::remove_dir_all(&folder).unwrap();
}

#[test]
fn every_damaged_record_is_told_as_damage_by_each_path_that_meets_it() {
    use {Fault::*, Sound::*};
    // The JSON text with a brace where each of its quotation marks is.
    let braced = format!("{{{}}}", "a".repeat(LEN - 2)).into_bytes();
    let (more, less) = (Length(|n, _| n + 1), Length(|n, _| n - 1));
    // 255 times its bytes is the most a block decodes to; past it is damage before any memory
    // is asked for.
    let past = Length(|_, b| 255 * b + 1);
    let (three, longer) = (Bytes(|b| b[..3].to_vec()), Bytes(|b| [b, &[0]].concat()));
    let (none, eight) = (Bytes(|_| Vec::new()), Bytes(|b| [b, &[0; 8]].concat()));
    // A row's own record: its last byte made one no text or JSON ends with, or taken away, or
    // a cell after its last whose tag names no kind of value.
    let unended = Bytes(|b| [&b[..b.len() - 1], &[0xFF]].concat());
    let cut = Bytes(|b| b[..b.len() - 1].to_vec());
    let unknown = Bytes(|b| [b, &[0xEE; 9]].concat());
    // The plain text's row, the length it records of its large value made 2^63 bytes more,
    // the last byte of the eight before the value's place: within no memory limit, past what
    // any machine can hold.
    let longest = Bytes(|b| [&b[..b.len() - 9], &[0x80], &b[b.len() - 8..]].concat());
    // A kept count's first byte one more.
    let one = Bytes(|b| [&[b[0] + 1], &b[1..]].concat());
    let orphan = Place("counts", true, |k| [&k[..k.len() - 1], &[2]].concat());
    let wrong_table = Place("vector_blocks", false, |k| k.to_vec());
    let wrong_key = Place("vectors", false, |k| [k, &[0]].concat());
    let wrong_index = Bytes(|b| [&b[..b.len() - 1], &[2]].concat());
    let bad_vector = Bytes(|_| vec![8, 1, 0, 0, 0, 0, 0, 0, 0, 0]);
    let short_count = Bytes(|b| b[..7].to_vec());
    let cut_past_end = Bytes(|b| [&b[..4], &[0xFF; 4]].concat());
    let vector = Declared("vectors", 0);
    let counted_row = Declared("rows", 1);
    let rows = [
        ("plain text, last slice gone", Plain, LastSlice),
        ("plain JSON, last slice gone", PlainJson, LastSlice),
        ("vector, last slice gone", Vector, LastSlice),
        ("text, decoding to no text", Letters, Block(&[0xFF; LEN])),
        ("JSON, decoding to no JSON", JsonLetters, Block(&braced)),
        ("reduced vector, a number more", Reduced, more),
        ("plain text, a byte more", Plain, more),
        ("plain text, a byte less", Plain, less),
        ("compressed text, a byte more", Repeated, more),
        ("compressed text, a byte less", Repeated, less),
        ("compressed text, past 255 blocks", Repeated, past),
        ("packed row, a byte more", Packed, more),
        ("packed row, a byte less", Packed, less),
        ("packed row, past 255 blocks", Packed, past),
        ("kept count of seven bytes", Count, short_count),
        ("kept count of a byte more", Count, longer),
        ("kept count of no bytes", Count, none),
        ("cut entry cut past its end", Entry(1), cut_past_end),
        ("text in its row, not text", InRow, unended),
        ("JSON in its row, not JSON", JsonInRow, unended),
        ("row, its last cell cut short", InRow, cut),
        ("row, a cell of no known tag", InRow, unknown),
        ("plain text, 2^63 bytes more in its row", PlainRow, longest),
        // Records that agree with themselves and not with each other, met by the check alone.
        ("table count differs", Declared("numbers", 0), one),
        ("count, one more than its rows", Declared("counts", 0), one),
        ("deleted counted row", Declared("rows", 0), Gone),
        ("orphan count", Declared("counts", 0), orphan),
        ("vector in blocks table", vector, wrong_table),
        ("partition key has extra cell", vector, wrong_key),
        ("undeclared cell", counted_row, longer),
        ("wrong index value", counted_row, wrong_index),
        ("invalid boolean", InRow, Bytes(|_| vec![1, 2])),
        ("vector length", InRow, bad_vector),
        ("index entry, its row gone", counted_row, Gone),
        ("row, its index entry gone", Declared("index", 1), Gone),
        ("uncut index entry, only three bytes", Entry(0), three),
        ("uncut index entry, one extra byte", Entry(0), longer),
        ("uncut index entry, no bytes", Entry(0), none),
        ("uncut index entry, eight extra bytes", Entry(0), eight),
        ("cut index entry, only three bytes", Entry(1), three),
        ("cut index entry, one extra byte", Entry(1), longer),
        ("cut index entry, no bytes", Entry(1), none),
        ("cut index entry, eight extra bytes", Entry(1), eight),
    ];
    let mut failures = Vec::new();
    for (at, (what, sound, fault)) in rows.into_iter().enumerate() {
        let folder = fresh_folder(&format!("damaged-{at}"));
        plant(&folder, sound);
        read(&folder, sound, Some(64 << 10)).unwrap_or_else(|error| panic!("{what}: {error:?}"));
        damage(&folder, sound, fault);
        for (path, given) in met(&folder, sound) {
            match given {
                Err(Error::StoreCorrupted { path: told, .. }) => assert_eq!(told, folder, "{what}"),
                other => failures.push(format!("{what}, met by {path}, gave {other:?}")),
            }
        }
        std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    }

    // 255 times its block is asked of the memory limit before it is taken, and is no damage.
    let folder = fresh_folder("damaged-limit");
    plant(&folder, Repeated);
    damage(&folder, Repeated, Length(|_, block| 255 * block));
    // Room for the value and its record, and for no more than that.
    match read(&folder, Repeated, Some(17 << 10)) {
        Err(Error::MemoryLimitExceeded { operation, .. }) => assert_eq!(operation, "query"),
        other => panic!("a length of 255 times the block gave {other:?}"),
    }
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    assert!(failures.is_empty(), "{failures:#?}");
}

/// A pinned commit is charged for the roots of its tables at their own size, before anything of
/// it is opened, and every pin, however many, is given back exactly: a pin that is dropped is
/// paid back when the next pin is inserted, never left charged.
#[test]
fn each_pinned_commit_is_charged_its_roots_and_given_back_when_pruned() {
    use redb::ReadableTableMetadata;
    const LEN: usize = 300_000;
    const PINS: usize = 3;
    let folder = fresh_folder("pin-charge");
    let (store, quota) = opened(&folder);
    let (table, row_key) = the_row();
    let put = |n: i64| {
        let view = store.view().expect("a view");
        let mut changes = ChangeSet::new(view, &quota).expect("begin");
        let cells = vec![
            Cell::Here(Value::Int64(n)),
            Cell::Here(text(&scattered(LEN))),
        ];
        changes
            .put_row(table, row_key.clone(), cells, Vec::new(), n == 0, n == 0)
            .expect("stage");
        store.commit(changes).expect("commit");
    };
    put(0);
    {
        let read = store.data.begin_read().unwrap();
        let stats = read.open_table(ROWS).unwrap().stats().unwrap();
        assert_eq!(stats.tree_height(), 1, "one root page");
    }
    let dropped = quota.used();
    let mut pins = Vec::new();
    let charges: [u64; PINS] = std::array::from_fn(|n| {
        put(n as i64 + 1);
        let before = quota.used();
        pins.push(store.view().unwrap());
        quota.used() - before
    });
    let charge = charges[0];
    assert!(charge >= 4096, "a pin retains at least the root page");
    assert_eq!(charges, [charge; PINS]);
    assert_eq!(quota.used() - dropped, charges.iter().sum::<u64>());
    // A pin that does not fit is refused before it opens anything, and charges nothing.
    put(PINS as i64 + 1);
    let used = quota.used();
    let limit = Ceiling::Bytes(used + charge - 1);
    quota.set_ceiling(limit).unwrap();
    let refused = store.view();
    assert!(matches!(refused, Err(Error::MemoryLimitExceeded { .. })));
    assert_eq!(quota.used(), used, "a refused pin left memory charged");
    quota.set_ceiling(Ceiling::Unlimited).unwrap();
    // Dropping pins returns the charges immediately. The next pin prunes dead entries.
    drop(pins);
    assert_eq!(quota.used(), dropped, "pins released their charges");
    put(PINS as i64 + 2);
    let before = quota.used();
    let _pin = store.view().unwrap();
    assert_eq!(quota.used() - before, charge);
    let pins = store.pins.lock().unwrap();
    assert!(pins.values().all(|pin| pin.strong_count() > 0), "dead pin");
}

#[test]
fn a_range_read_from_the_far_end_is_the_forward_read_reversed_on_the_file_and_in_a_transaction() {
    // 2,000-byte keys that differ in their last four bytes: every page shares a prefix.
    let at = |n: i64| key(&[Value::Text(format!("{:k<2000}{n:04}", ""))]);
    let put = |changes: &mut ChangeSet, n: i64| {
        let cells = vec![Cell::Here(Value::Int64(n))];
        changes
            .put_row(TableId(1), at(n), cells, Vec::new(), true, true)
            .unwrap();
    };
    let folder = fresh_folder("range-far-end");
    commit_staged(&folder, |c| (0..800).step_by(2).for_each(|n| put(c, n)));
    let ends = [
        (Bound::Unbounded, Bound::Unbounded),
        (Bound::Included(at(101)), Bound::Excluded(at(699))),
        (Bound::Included(at(900)), Bound::Excluded(at(901))),
    ];
    let check = |read: &dyn Read, cover: &mut PeakLease, what: &str, sizes: [usize; 3]| {
        for ((from, to), size) in ends.iter().zip(sizes) {
            let mut scan = |back| {
                let rows = read.rows(TableId(1), from.as_ref(), to.as_ref(), back, cover);
                rows.and_then(Iterator::collect::<Result<Vec<_>>>)
                    .expect("scan")
            };
            let (forward, mut backward) = (scan(false), scan(true));
            backward.reverse();
            assert_eq!(forward.len(), size, "{what}: the rows of {from:?}");
            assert!(
                forward == backward,
                "{what}: far end is the forward read reversed"
            );
        }
    };
    on_the_newest_moment(&folder, |read, cover| {
        check(read, cover, "file", [400, 299, 0])
    });
    // The transaction's own rows lie between the file's.
    let (store, quota) = opened(&folder);
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    (1..800).step_by(2).for_each(|n| put(&mut changes, n));
    let mut cover = quota.peak_lease("query").unwrap();
    check(&changes, &mut cover, "transaction", [800, 598, 0]);
}

#[test]
fn a_batch_with_no_allowance_left_keeps_the_mark_of_the_slices_it_reaches() {
    use super::drop::{SLICES, VECTOR, VERSIONS, mark};
    let folder = fresh_folder("slices-past-the-allowance");
    drop(opened(&folder));
    // Owed slices 0..1022 leave a batch of 1,024 one for the next mark, which reads it.
    tamper(&folder, BESIDE, |t| {
        (0..1024).for_each(|n| drop(t.insert(n, &[][..]).unwrap()))
    });
    let vectors = redb::TableDefinition::new("vectors");
    let slice_mark = |from: u64| mark(SLICES, &from.to_be_bytes());
    for (from, to) in [(0, 1022u64), (1022, 1024)] {
        write_record(&folder, vectors, &slice_mark(from), &to.to_le_bytes());
    }
    let reclaim = || {
        try_commit(&folder, |c| {
            c.reclaim = Some(Default::default());
            Ok(())
        })
    };
    reclaim().unwrap();
    reclaim().unwrap();
    tamper(&folder, BESIDE, |t| {
        assert!(t.iter().unwrap().next().is_none())
    });
    let version = |id: &[u8]| mark(VERSIONS, id);
    let cursor = [&[0; 11][..], &[1], &[0xFF; 9]].concat();
    let verify = || crate::Database::open(&folder)?.verify().map(drop);
    for (what, key, value) in [
        ("missing owed record kind", vec![super::OWED], vec![0; 8]),
        ("reserved vector ID", mark(VECTOR, &[0xFF; 4]), vec![0; 8]),
        ("reversed slice range", slice_mark(1), vec![0; 8]),
        ("slice end out of range", slice_mark(0), vec![255; 8]),
        ("long version key", version(&[0, 0, 0, 1, 2]), vec![0; 8]),
        ("short slice end", slice_mark(0), vec![0; 7]),
        ("invalid version cursor", version(&[0, 0, 0, 1]), cursor),
    ] {
        write_record(&folder, vectors, &key, &value);
        for (reader, result) in [("verify", verify()), ("reclaim", reclaim().map(drop))] {
            assert_damage(&folder, result, format_args!("{reader} on {what}"));
        }
        assert_eq!(records(&folder, vectors), [(key, value)], "{what}");
        tamper(&folder, vectors, |t| drop(t.pop_first().unwrap()));
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// A data file whose close fails, as the last write of a close on a full disk does.
#[derive(Debug)]
struct Unclosable(std::fs::File);

impl super::StorageBackend for Unclosable {
    fn len(&self) -> std::io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(&self.0, out, offset)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.0.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::write_all_at(&self.0, data, offset)
    }
    fn close(&self) -> std::io::Result<()> {
        Err(std::io::Error::other("the disk is full"))
    }
}

#[test]
fn a_space_file_that_failed_to_be_written_is_written_at_the_next_chance() {
    let folder = fresh_folder("space-written-again");
    let (store, _) = opened(&folder);
    let read = || super::Space::read(&std::fs::File::open(&folder).unwrap()).full;
    // A folder where the replacement goes refuses the write, and the file stays as it was.
    std::fs::create_dir(folder.join("space.tmp")).unwrap();
    store.remember(|space| space.full = vec![(VectorId(1), 2, 3, true)]);
    assert!(read().is_empty());
    std::fs::remove_dir(folder.join("space.tmp")).unwrap();
    store.remember(|_| {});
    assert_eq!(read(), [(VectorId(1), 2, 3, true)]);

    store.room.get().unwrap().counted(0);
    let limit = Ceiling::Bytes(u64::MAX - 2);
    store.set_disk_ceiling(limit);
    assert_eq!(store.recovery_state().unwrap().limit, limit);
}

#[test]
fn the_space_file_and_an_export_are_replaced_whole_and_an_export_never_over_a_folder_made_meanwhile()
 {
    let folder = fresh_folder("space-past-a-mebibyte");
    // 2^20 refused partitions of 17 bytes each pass 1 MiB, and the file's limit too; each
    // keeps whether the disk was full.
    let full: Vec<_> = (0..1 << 20)
        .map(|n| (VectorId(n), n, u64::from(n), n % 2 == 1))
        .collect();
    let (store, _quota) = opened(&folder);
    store.remember(|space| (space.retry, space.full) = (((1, 2), 3, true), full.clone()));
    let read = super::Space::read(&std::fs::File::open(&folder).unwrap());
    assert_eq!(read.retry, ((1, 2), 3, true), "the retry is never dropped");
    assert!(read.full.len() > 1 << 16 && full.starts_with(&read.full));
    assert!(
        !folder.join("space.tmp").exists(),
        "the replacement was moved over the file"
    );
    let around = fresh_folder("export-publish");
    std::fs::create_dir_all(&around).unwrap();
    let dest = around.join("copy");
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let staged = |storage: Option<&super::WrapStorage>, dest: &std::path::Path| {
        let temp = super::Export::beside(dest).unwrap();
        let options = super::WriteOpenOptions {
            storage,
            ..Default::default()
        };
        (temp.writer(&quota, &options).unwrap(), temp)
    };
    let names = |at: &std::path::Path| {
        let names = std::fs::read_dir(at)
            .unwrap()
            .map(|e| e.unwrap().file_name());
        names.collect::<Vec<_>>()
    };
    let left = || names(&around);
    // A close that fails is the export's failure, and its folder goes with it.
    let unclosable: super::WrapStorage = std::sync::Arc::new(|file| Ok(Box::new(Unclosable(file))));
    let (store, temp) = staged(Some(&unclosable), &dest);
    let closed = store.publish(temp, &dest);
    assert!(matches!(closed, Err(Error::StoreIo { .. })), "{closed:?}");
    assert!(left().is_empty(), "a failed export leaves nothing");
    // Of two exports to one destination the first to finish has it; the other leaves nothing.
    let (first, second) = (staged(None, &dest), staged(None, &dest));
    assert!(first.0.publish(first.1, &dest).unwrap() > 0);
    let refused = second.0.publish(second.1, &dest);
    assert!(matches!(refused, Err(Error::StoreIo { .. })), "{refused:?}");
    assert_eq!(left(), ["copy"]);
    // A destination made while an export ran, empty as a plain rename would replace it, is
    // refused and kept as it was.
    std::fs::remove_dir_all(&dest).unwrap();
    let (store, temp) = staged(None, &dest);
    std::fs::create_dir(&dest).unwrap();
    let refused = store.publish(temp, &dest);
    assert!(matches!(refused, Err(Error::StoreIo { .. })), "{refused:?}");
    assert_eq!(left(), ["copy"]);
    assert_eq!(
        std::fs::read_dir(&dest).unwrap().count(),
        0,
        "it is untouched"
    );
    // A destination name of 255 bytes, the longest a folder takes, is exported to.
    let long = around.join("n".repeat(255));
    let (store, temp) = staged(None, &long);
    assert!(store.publish(temp, &long).unwrap() > 0 && long.is_dir());
    // The folder that holds the destination is fixed when the export starts: a link on the
    // way to it pointed elsewhere meanwhile neither receives the copy nor loses anything.
    let (first, other, link) = (
        around.join("first"),
        around.join("other"),
        around.join("link"),
    );
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&other).unwrap();
    std::fs::write(other.join("sentinel"), b"kept").unwrap();
    let point = |at: &std::path::Path| {
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(at, &link).unwrap();
    };
    point(&first);
    let (store, temp) = staged(None, &link.join("copy"));
    point(&other);
    assert!(store.publish(temp, &link.join("copy")).unwrap() > 0);
    point(&first);
    let (store, temp) = staged(None, &link.join("later"));
    point(&other);
    drop((store, temp));
    assert_eq!(
        names(&first),
        ["copy"],
        "published where it began; the failed one left nothing"
    );
    assert_eq!(
        names(&other),
        ["sentinel"],
        "the folder pointed to meanwhile is untouched"
    );
    // A destination named as the next export folder would be is not shown before it is whole.
    let made = |at: &Path| {
        names(at)
            .into_iter()
            .find(|n| n.to_string_lossy().starts_with(".c"))
    };
    let probe = super::Export::beside(&around.join("probe")).unwrap();
    let probed = made(&around).unwrap();
    let (name, n) = probed.to_str().unwrap().rsplit_once('-').unwrap();
    let clash = around.join(format!("{name}-{}", n.parse::<u64>().unwrap() + 1));
    drop(probe);
    let (store, temp) = staged(None, &clash);
    assert!(
        !clash.exists(),
        "the destination is absent while the copy is written"
    );
    assert!(store.publish(temp, &clash).unwrap() > 0 && clash.is_dir());
    // An export's folder is removed from the folder it was made in, wherever that has moved;
    // the folder now at its old path, holding one of the same name, is untouched.
    let (home, moved) = (around.join("home"), around.join("moved"));
    std::fs::create_dir(&home).unwrap();
    let (store, temp) = staged(None, &home.join("copy"));
    let other = home.join(made(&home).unwrap());
    drop(store);
    std::fs::rename(&home, &moved).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("sentinel"), b"kept").unwrap();
    drop(temp);
    assert_eq!(names(&other), ["sentinel"]);
    assert!(names(&moved).is_empty(), "the export's own folder is gone");
    // A store opened in it after it moved, on every system, is written, published and measured
    // where it went; the folder now at its old path, holding one of the same name, is untouched.
    let (home, moved) = (around.join("home-2"), around.join("moved-2"));
    std::fs::create_dir(&home).unwrap();
    let temp = super::Export::beside(&home.join("copy")).unwrap();
    let other = home.join(made(&home).unwrap());
    std::fs::rename(&home, &moved).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("data"), b"x").unwrap();
    let store = temp.writer(&quota, &Default::default()).unwrap();
    store.remember(|space| space.retry.1 = 1);
    let changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    store.commit(changes).unwrap();
    let bytes = store.publish(temp, &home.join("copy")).unwrap();
    let copy = moved.join("copy");
    assert_eq!(bytes, std::fs::metadata(copy.join("data")).unwrap().len());
    assert_eq!(
        super::Space::read(&std::fs::File::open(&copy).unwrap())
            .retry
            .1,
        1
    );
    assert_eq!(
        (names(&other), std::fs::read(other.join("data")).unwrap()),
        (vec!["data".into()], b"x".to_vec())
    );
}

#[test]
fn a_store_is_opened_through_a_link_and_an_export_opens_nothing_through_one() {
    use std::os::unix::fs::symlink;
    let around = fresh_folder("linked-files");
    let (home, elsewhere) = (around.join("home"), around.join("elsewhere"));
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&elsewhere).unwrap();
    // A store whose data file is a link to another folder is written there, as it always was.
    std::fs::File::create(elsewhere.join("data")).unwrap();
    symlink(elsewhere.join("data"), home.join("data")).unwrap();
    let (store, quota) = opened(&home);
    store
        .commit(ChangeSet::new(store.view().unwrap(), &quota).unwrap())
        .unwrap();
    store.close().unwrap();
    assert!(std::fs::metadata(elsewhere.join("data")).unwrap().len() > 0);
    // In an export's own folder no file is opened through a link: one planted there is refused
    // and the empty file it points at, which a store would be written into, is left empty.
    let temp = super::Export::beside(&around.join("copy")).unwrap();
    let mut names = std::fs::read_dir(&around)
        .unwrap()
        .map(|e| e.unwrap().file_name());
    let made = names.find(|n| n.to_string_lossy().starts_with(".contextdb-export-"));
    std::fs::File::create(around.join("target")).unwrap();
    symlink(
        around.join("target"),
        around.join(made.unwrap()).join("data"),
    )
    .unwrap();
    assert!(temp.writer(&quota, &Default::default()).is_err());
    assert_eq!(std::fs::metadata(around.join("target")).unwrap().len(), 0);
}

// ---- saved events: the record each is stored as, and bytes that are no record ----

/// The commit layer most event tests save under: commit 5, at -5, made by `principal`.
fn layer(principal: PrincipalRef<'_>) -> Commit<'_> {
    Commit::new(TxId(5), -5, principal, None)
}

/// A declaration's change: `op` on the table `orders`, made by `statement`.
fn declared(op: SchemaOp, statement: &str) -> Change<'_> {
    Change::Schema {
        op,
        object: SchemaObject::Table,
        name: "orders",
        statement,
    }
}

const DENIAL: Change<'static> = Change::AccessDenied {
    target: "orders",
    rule: AccessDenialRule::Grant,
    count: 1,
};

/// What `change` is stored as under `commit`, with no limit on memory.
fn stored(commit: Commit<'_>, change: Change<'_>) -> Vec<u8> {
    let event = Event::new(commit, 2, change);
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let mut lease = quota.lease(0, "encode").expect("a lease");
    let len = super::events::encoded_len(&event).expect("every length fits");
    super::events::encode(&event, len, &mut lease).record
}

/// The kept event `bytes` hold.
fn kept_event(bytes: &[u8]) -> super::events::EventRecord<'_> {
    match super::events::read_event(bytes) {
        Some(super::events::StoredEvent::Kept(record)) => record,
        _ => panic!("a kept event"),
    }
}

/// An empty store kept open while a test uses its view to decode records whose bodies are stored
/// in the record itself.
struct EmptyView {
    _store: Store,
    view: super::View,
}

fn empty_view(name: &str) -> EmptyView {
    let (store, _) = opened(&fresh_folder(name));
    let view = store.view().expect("a view");
    EmptyView {
        _store: store,
        view,
    }
}

/// Scratch for reading an event's change, charged to `quota`.
fn scratch(quota: &Quota) -> super::events::EventScratch {
    super::events::EventScratch::new(quota.lease(0, "read").expect("a lease"))
}

#[test]
fn every_change_reads_back_from_its_record_as_it_was_saved_packed_or_not() {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let EmptyView { _store, view } = empty_view("every-change-reads-back");
    let names = ["orders".to_owned(), "people".to_owned()];
    let long = "SELECT ? FROM orders WHERE id = ? ".repeat(40);
    let ratio = SettingValue::Ratio(0.25);
    let mut changes = vec![
        Change::CommitSummary(CommitSummary::new(u64::MAX, NameList::staged(&names))),
        Change::CommitSummary(CommitSummary::new(0, NameList::staged(&[]))),
        Change::Setting {
            name: "disk_limit",
            from: SettingValue::Default,
            to: SettingValue::Whole(1 << 40),
        },
        Change::Setting {
            name: "storage_compaction_start_ratio",
            from: ratio,
            to: SettingValue::Unlimited,
        },
        declared(
            SchemaOp::Create,
            "CREATE TABLE orders (id INTEGER PRIMARY KEY)",
        ),
        declared(SchemaOp::Alter, &long),
        declared(SchemaOp::Drop, "DROP TABLE orders"),
        DENIAL,
    ];
    for object in SchemaObject::ALL {
        let name = object.as_str();
        let (op, statement) = (SchemaOp::Drop, "DROP IT");
        changes.push(Change::Schema {
            op,
            object,
            name,
            statement,
        });
    }
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    let principals = [
        Principal::HOST,
        Principal::SYSTEM,
        Principal::of(id("agent", "gate-agent")),
        Principal::of(id("human", "ann")),
        Principal::delegated(id("iroh", "node-1"), id("oidc/okta", "sub-9")),
        Principal::delegated(Subject::System, Subject::Host),
    ];
    for change in changes {
        for principal in principals {
            let bytes = stored(layer(principal), change);
            let record = kept_event(&bytes);
            let summary = matches!(change, Change::CommitSummary(_));
            let subject = match change {
                Change::Setting { name, .. } | Change::Schema { name, .. } => Some(name),
                Change::AccessDenied { target, .. } => Some(target),
                _ => None,
            };
            assert_eq!(record.event_type(), change.event_type());
            assert_eq!(record.subject(), subject);
            assert_eq!(
                record.commit_layer(),
                summary.then_some((-5, principal, None))
            );
            let mut scratch = scratch(&quota);
            let read = record.change(&view, &mut scratch).unwrap();
            assert_eq!(read, Some(change));
        }
    }
    // A long statement is kept as one block, and unpacks into what it was.
    let packed = stored(layer(Principal::HOST), declared(SchemaOp::Alter, &long));
    assert!(
        packed.len() < long.len() / 2,
        "{} of {}",
        packed.len(),
        long.len()
    );
    assert_eq!(packed[0], 2, "the packed form");
}

#[test]
fn each_event_type_and_schema_object_keeps_its_frozen_code_and_record_bytes() {
    let types = EventType::ALL.map(|kind| (kind.code(), kind.as_str()));
    let expected = [
        (1, "commit"),
        (2, "setting.set"),
        (3, "schema.create"),
        (4, "schema.alter"),
        (5, "schema.drop"),
        (10, "row.insert"),
        (11, "row.update"),
        (12, "row.delete"),
        (13, "row.purge"),
        (30, "access.denied"),
        (20, "schedule.due"),
    ];
    assert_eq!(types, expected);
    for event_type in EventType::ALL {
        assert_eq!(EventType::from_code(event_type.code()), Some(event_type));
    }
    let objects = SchemaObject::ALL.map(|object| (object.code(), object.as_str()));
    let expected = [
        (1, "table"),
        (2, "trigger"),
        (3, "event type"),
        (4, "sink"),
        (5, "route"),
        (6, "schedule"),
        (7, "index"),
        (8, "function"),
    ];
    assert_eq!(objects, expected);
    for object in SchemaObject::ALL {
        assert_eq!(SchemaObject::from_code(object.code()), Some(object));
    }
    // A key: the EVENT tag, the commit's number and the index, both big-endian.
    let key = super::events::key(EventId::new(TxId(5), 2)).0;
    assert_eq!(key, [13, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 2]);
    let rejected = |key: &[u8], value: &[u8]| super::read_record(key, value).is_none();
    let last = EventId::new(TxId(5), u32::MAX - 1);
    assert_eq!(last.following(), EventId::new(TxId(6), 0));
    let mut position = [0; 58];
    position[20] = 6; // missed_before and last_failure are present.
    position[41] = 6; // cascade limit
    position[42..50].copy_from_slice(&123_u64.to_le_bytes());
    position[50..58].copy_from_slice(&4_u64.to_le_bytes());
    assert!(matches!(
        super::read_record(b"\x0ePs", &position),
        Some(super::SinkRecord::Position("s", decoded))
            if decoded.waiting_bytes == 123 && decoded.missed_deliveries == 4
                && decoded.last_failure == Some(super::DeliveryFailure::CascadeLimit)
    ));
    for (field, at) in [("next", 8), ("missed_before", 37)] {
        let mut bytes = position;
        bytes[at..at + 4].copy_from_slice(&(u32::MAX - 1).to_le_bytes());
        assert!(!rejected(b"\x0ePs", &bytes), "valid {field}");
        bytes[at] = 0xFF;
        assert!(rejected(b"\x0ePs", &bytes), "reserved {field}");
    }
    let mut pending = *b"\x0eQ\0\0\0\x01s\0\0\0\0\0\0\0\x01\xff\xff\xff\xfer";
    assert!(!rejected(&pending, &[0; 9]));
    pending[18] = 0xFF;
    assert!(rejected(&pending, &[0; 9]), "pending event index");
    // A summary: form, type, at, flags, optional cause and who made it. The agent's id holds
    // its tag, issuer and name. The rows, table count and names come last.
    let names = ["t".to_owned()];
    let tables = NameList::staged(&names);
    let summary = Change::CommitSummary(CommitSummary::new(2, tables));
    let agent = layer(Principal::of(
        Subject::id_ref("agent", "ai").expect("named"),
    ));
    let bytes = [
        &[1, 1][..],
        &(-5_i64).to_le_bytes(),
        &[0, 2],
        &5_u32.to_le_bytes(),
        b"agent",
        &2_u32.to_le_bytes(),
        b"ai",
        &2_u64.to_le_bytes(),
        &1_u32.to_le_bytes(),
        &1_u32.to_le_bytes(),
        b"t",
    ];
    let plain = bytes.concat();
    assert_eq!(stored(agent, summary), plain);
    let cause = CommitCause {
        event_id: EventId::new(TxId(3), 2),
        depth: 1,
    };
    let caused = Commit::new(agent.id(), agent.at(), agent.principal(), Some(cause));
    let recorded = stored(caused, summary);
    let cause_bytes = [
        &[1][..],
        &3_u64.to_le_bytes(),
        &2_u32.to_le_bytes(),
        &1_u32.to_le_bytes(),
    ]
    .concat();
    assert_eq!(
        recorded,
        [&plain[..10], &cause_bytes, &plain[11..]].concat()
    );
    assert_eq!(
        kept_event(&recorded).commit_layer(),
        Some((-5, agent.principal(), Some(cause)))
    );
    // The host and the engine are one byte each. An actor acting for someone else has the
    // high bit set on its tag, and the subject it acted for follows.
    for (principal, code) in [(Principal::HOST, 0), (Principal::SYSTEM, 1)] {
        assert_eq!(stored(layer(principal), summary)[11..12], [code]);
    }
    let for_the_host =
        Principal::delegated(Subject::id_ref("iroh", "n").expect("named"), Subject::Host);
    let principal = [
        &[0x82][..],
        &4_u32.to_le_bytes(),
        b"iroh",
        &1_u32.to_le_bytes(),
        b"n",
        &[0],
    ];
    assert_eq!(
        stored(layer(for_the_host), summary)[11..26],
        principal.concat()
    );
    assert_eq!(
        stored(
            layer(Principal::delegated(Subject::System, Subject::Host)),
            summary
        )[11..13],
        [0x81, 0]
    );
    // A setting: its name, then from and to, each a kind and a number when it has one.
    let setting = |from, to| Change::Setting {
        name: "x",
        from,
        to,
    };
    let (default, whole) = (SettingValue::Default, SettingValue::Whole(3));
    let bytes = [&[1, 2, 1, 0, 0, 0, b'x', 1, 3][..], &3_u64.to_le_bytes()];
    assert_eq!(
        stored(layer(Principal::HOST), setting(default, whole)),
        bytes.concat()
    );
    let (unlimited, half) = (SettingValue::Unlimited, SettingValue::Ratio(0.5));
    let bytes = [
        &[1, 2, 1, 0, 0, 0, b'x', 2, 4][..],
        &0.5_f64.to_bits().to_le_bytes(),
    ];
    assert_eq!(
        stored(layer(Principal::HOST), setting(unlimited, half)),
        bytes.concat()
    );
    // A declaration: its type, the object's code, the name, then the statement to the end.
    for (op, op_code) in [
        (SchemaOp::Create, 3),
        (SchemaOp::Alter, 4),
        (SchemaOp::Drop, 5),
    ] {
        for object in SchemaObject::ALL {
            let code = object.code();
            let change = Change::Schema {
                op,
                object,
                name: "n",
                statement: "S",
            };
            let bytes = [1, op_code, code, 1, 0, 0, 0, b'n', b'S'];
            assert_eq!(stored(layer(Principal::HOST), change), bytes);
        }
    }
}

#[test]
fn a_long_principal_with_a_compressible_body_packs_in_place_and_reads_back() {
    let long_actor = "a".repeat(2048);
    let names: Vec<String> = (0..32)
        .map(|i| format!("repeated_table_name_{i:02}"))
        .collect();
    let tables = NameList::staged(&names);
    let commit = layer(Principal::of(
        Subject::id_ref("agent", long_actor.as_str()).expect("non-empty"),
    ));
    let raw = stored(
        commit,
        Change::CommitSummary(CommitSummary::new(42, tables)),
    );
    assert_eq!(
        raw[0], 2,
        "a long principal with a compressible body must pack in place"
    );
    let record = kept_event(&raw);
    let quota = Quota::new(crate::types::Ceiling::Unlimited).expect("quota");
    let EmptyView { _store, view } = empty_view("packed-summary-reads-back");
    let mut scratch = scratch(&quota);
    let change = record
        .change(&view, &mut scratch)
        .expect("decode")
        .expect("valid change");
    assert!(matches!(
        change,
        Change::CommitSummary(summary) if summary.row_count() == 42
    ));
}

/// Whether `bytes` has a valid event header followed by a body that reads as no change.
fn body_is_damaged(bytes: &[u8]) -> bool {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let EmptyView { _store, view } = empty_view("damaged-event-body");
    let record = kept_event(bytes);
    let mut scratch = scratch(&quota);
    let change = record
        .change(&view, &mut scratch)
        .expect("no memory refusal");
    change.is_none()
}

#[test]
fn bytes_no_event_was_saved_as_are_none_and_unpacking_past_memory_is_refused() {
    let names = ["orders".to_owned()];
    let tables = NameList::staged(&names);
    let summary = stored(
        layer(Principal::of(
            Subject::id_ref("human", "ann").expect("named"),
        )),
        Change::CommitSummary(CommitSummary::new(1, tables)),
    );
    let setting = stored(
        layer(Principal::HOST),
        Change::Setting {
            name: "x",
            from: SettingValue::Default,
            to: SettingValue::Whole(3),
        },
    );
    let schema = stored(
        layer(Principal::HOST),
        declared(SchemaOp::Create, "CREATE TABLE orders ()"),
    );
    let denial = stored(layer(Principal::HOST), DENIAL);
    let with = |bytes: &[u8], at: usize, byte: u8| {
        let mut changed = bytes.to_vec();
        changed[at] = byte;
        changed
    };
    let longer = |bytes: &[u8]| [bytes, &[0]].concat();
    // The summary with who made it, `human:ann` in bytes 11 to 28, replaced by `principal`.
    let made_by =
        |principal: &[&[u8]]| [&summary[..11], &principal.concat(), &summary[28..]].concat();
    let (none, iroh) = (
        &0_u32.to_le_bytes()[..],
        &[&4_u32.to_le_bytes()[..], b"iroh"].concat(),
    );
    let n = &[&1_u32.to_le_bytes()[..], b"n"].concat();
    assert!(super::events::read_event(&made_by(&[&[2], iroh, n])).is_some());
    // A header that is no event's: an unknown form, type, object or subject tag, an id with an
    // empty issuer or name, an actor acting for one who acts for another, a cut name and a
    // name that is not UTF-8.
    for damaged in [
        with(&schema, 0, 3),
        with(&schema, 1, 9),
        with(&schema, 2, 9),
        with(&summary, 10, 2),
        with(&summary, 11, 7),
        with(&summary, 11, 3),
        with(&summary, 11, 0x83),
        made_by(&[&[2], none, n]),
        made_by(&[&[2], iroh, none]),
        made_by(&[&[0x80, 0x81]]),
        made_by(&[&[0x80, 0x82], iroh, n]),
        schema[..5].to_vec(),
        schema[..9].to_vec(),
        with(&schema, 7, 0xff),
    ] {
        assert!(super::events::read_event(&damaged).is_none(), "{damaged:?}");
    }
    // A body that does not hold what its header says: a byte past the table names, a cut
    // name, a count of more names than there are, an unknown setting kind, a byte past the
    // setting's values, a statement that is not UTF-8, an unknown access rule or zero refusals.
    let count = summary.len() - 4 - names[0].len() - 4;
    for damaged in [
        longer(&summary),
        summary[..summary.len() - 1].to_vec(),
        with(&summary, count, 2),
        with(&setting, setting.len() - 9, 9),
        longer(&setting),
        with(&schema, schema.len() - 1, 0xff),
        with(&denial, denial.len() - 9, 0),
        with(&denial, denial.len() - 8, 0),
    ] {
        assert!(body_is_damaged(&damaged), "{damaged:?}");
    }
    // A packed body that unpacks past the memory left is refused before it is unpacked, and a
    // packed body whose block is damaged is none.
    let statement = "x".repeat(1 << 19);
    let packed = stored(
        layer(Principal::HOST),
        declared(SchemaOp::Create, &statement),
    );
    assert_eq!(packed[0], 2, "the packed form");
    let tight = Quota::new(Ceiling::Bytes(1 << 20)).expect("a quota");
    let EmptyView { _store, view } = empty_view("unpacking-past-memory");
    let record = kept_event(&packed);
    let mut scratch = scratch(&tight);
    let used = tight.used();
    let refused = record
        .change(&view, &mut scratch)
        .map(|change| change.is_some());
    assert!(
        matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
        "{refused:?}"
    );
    assert_eq!(tight.used(), used, "nothing was unpacked");
    assert!(body_is_damaged(&packed[..packed.len() - 1]));
}

// ---- how events and records are stored packed, and what packing is charged ----

/// An event whose change declares the table `orders` with `statement`. Its header takes 13
/// bytes: the form, the type, the object, and the name's length and its six letters.
fn statement_event(statement: &str) -> Event<'_> {
    Event::new(
        layer(Principal::HOST),
        0,
        declared(SchemaOp::Create, statement),
    )
}

/// `len` letters of which the first `same` are one letter repeated, and the rest scattered.
fn partly_repeated(len: usize, same: usize) -> String {
    "a".repeat(same) + &scattered(len - same)
}

/// A lease of its own quota with exactly `free` bytes left to take; the filler lease holds the
/// rest of the quota.
struct LeaseFixture {
    _quota: Quota,
    lease_under_test: super::Lease,
    _filler: super::Lease,
}

fn lease_with_free(free: u64) -> LeaseFixture {
    let quota = Quota::new(Ceiling::Bytes(1 << 30)).expect("a quota");
    let lease_under_test = quota.lease(0, "under test").expect("a lease");
    let mut filler = quota.lease(0, "filler").expect("a lease");
    filler
        .grow(lease_under_test.free() - free)
        .expect("fill the quota");
    assert_eq!(lease_under_test.free(), free);
    LeaseFixture {
        _quota: quota,
        lease_under_test,
        _filler: filler,
    }
}

/// An encoded statement event, and the bytes its lease still holds after `encode`.
struct StoredStatement {
    encoded: super::events::EncodedEvent,
    held_bytes: u64,
}

/// Encodes the event with `statement` from a lease with `free` bytes left.
fn stored_statement(statement: &str, free: u64) -> StoredStatement {
    let event = statement_event(statement);
    let mut fixture = lease_with_free(free);
    let len = super::events::encoded_len(&event).expect("every length fits");
    let encoded = super::events::encode(&event, len, &mut fixture.lease_under_test);
    let held_bytes = fixture.lease_under_test.bytes();
    StoredStatement {
        encoded,
        held_bytes,
    }
}

/// The event with `statement` plain: as it is stored with no room left for the compressor.
fn plain_statement(statement: &str) -> Vec<u8> {
    stored_statement(statement, 0).encoded.record
}

/// The room the compressor is asked for to pack `len` bytes.
fn compressor_room(len: usize) -> u64 {
    get_maximum_output_size(len) as u64
}

/// Asserts that `packed`, after its first `front` bytes, is one LZ4 block of `plain`.
fn assert_one_block_of(packed: &[u8], front: usize, plain: &[u8]) {
    let mut unpacked = vec![0; plain.len()];
    let len = decompress_into(&packed[front..], &mut unpacked).expect("one LZ4 block");
    assert_eq!((len, &unpacked[..]), (plain.len(), plain));
}

/// An input `make` builds from a count of letters and how many of them repeat.
struct CompressionBoundary {
    letters: usize,
    repeated_letters: usize,
}

/// Finds the letters and repeated letters at which compressing `make`'s input from `from`,
/// behind `front` bytes, saves exactly an eighth. Repeating one fewer letter misses it.
fn at_the_eighth(
    make: impl Fn(usize, usize) -> Vec<u8>,
    from: usize,
    front: usize,
) -> CompressionBoundary {
    let packed = |bytes: &[u8]| {
        let mut block = vec![0; get_maximum_output_size(bytes.len() - from)];
        front + compress_into(&bytes[from..], &mut block).expect("it fits")
    };
    let allowed = |bytes: &[u8]| bytes.len() - (bytes.len() - from) / 8;
    (256..2_048)
        .find_map(|letters| {
            let fits = |same| {
                let bytes = make(letters, same);
                packed(&bytes) <= allowed(&bytes)
            };
            if !fits(letters) {
                return None;
            }
            let (mut low, mut high) = (0, letters);
            while low < high {
                let mid = (low + high) / 2;
                match fits(mid) {
                    true => high = mid,
                    false => low = mid + 1,
                }
            }
            let (exact, short) = (make(letters, low), make(letters, low.checked_sub(1)?));
            let at = packed(&exact) == allowed(&exact) && packed(&short) > allowed(&short);
            at.then_some(CompressionBoundary {
                letters,
                repeated_letters: low,
            })
        })
        .expect("some bytes save exactly an eighth")
}

#[test]
fn an_event_is_stored_as_its_head_and_body_or_packed_behind_its_head_and_the_bodys_length() {
    let statement = "a".repeat(2_000);
    let plain = plain_statement(&statement);
    // Plain: the form 1, the type `schema.create` (3), the object `table` (1), and the name's
    // length and the name; then the body, the statement.
    let head = [&[1, 3, 1][..], &6_u32.to_le_bytes(), b"orders"].concat();
    assert_eq!(plain[..13], head[..]);
    assert_eq!(plain[13..], *statement.as_bytes());
    // Packed: the form 2, the same head, the body's length, then the body as one LZ4 block.
    let packed = stored_statement(&statement, 1 << 29).encoded.record;
    assert_eq!(packed[0], 2);
    assert_eq!(packed[1..13], plain[1..13]);
    assert_eq!(packed[13..17], ((plain.len() - 13) as u32).to_le_bytes());
    assert_one_block_of(&packed, 17, &plain[13..]);
}

#[test]
fn an_event_is_packed_from_256_body_bytes_to_1_mib_when_that_saves_an_eighth() {
    // A body of exactly `body` bytes, of one letter repeated.
    let body_of = |statement: &str| plain_statement(statement).len() - 13;
    let sized = |body: usize| {
        let letters = body - (body_of(&"a".repeat(body)) - body);
        let statement = "a".repeat(letters);
        assert_eq!(body_of(&statement), body);
        statement
    };
    // Below 256 and past 1 MiB the compressor is not asked for room; between, it is, and the
    // lease holds it until the caller gives it back.
    for (body, form) in [(255, 1), (256, 2), (1 << 20, 2), ((1 << 20) + 1, 1)] {
        let stored = stored_statement(&sized(body), 1 << 29);
        let asked = if form == 2 { compressor_room(body) } else { 0 };
        let (encoded, held) = (stored.encoded, stored.held_bytes);
        assert_eq!(
            (encoded.record[0], encoded.compressor_room, held),
            (form, asked, asked),
            "a body of {body}"
        );
    }
    // Packed when that saves exactly an eighth; one fewer repeated letter is left plain, its
    // compressor's room asked for all the same.
    let make = |letters, same| plain_statement(&partly_repeated(letters, same));
    let CompressionBoundary {
        letters,
        repeated_letters,
    } = at_the_eighth(make, 13, 17);
    for (same, form) in [(repeated_letters, 2), (repeated_letters - 1, 1)] {
        let statement = partly_repeated(letters, same);
        let room = compressor_room(body_of(&statement));
        let StoredStatement {
            encoded,
            held_bytes,
        } = stored_statement(&statement, 1 << 29);
        assert_eq!(
            (encoded.record[0], encoded.compressor_room, held_bytes),
            (form, room, room),
            "{same} repeated"
        );
    }
}

#[test]
fn an_event_is_packed_with_exactly_the_compressors_room_free_and_left_plain_one_byte_short() {
    let statement = "a".repeat(2_000);
    let plain = plain_statement(&statement);
    let room = compressor_room(plain.len() - 13);
    let packed = stored_statement(&statement, room);
    assert_eq!(
        (
            packed.encoded.record[0],
            packed.encoded.compressor_room,
            packed.held_bytes
        ),
        (2, room, room),
        "packed, its room held"
    );
    let short = stored_statement(&statement, room - 1);
    assert_eq!(
        (
            short.encoded.record,
            short.encoded.compressor_room,
            short.held_bytes
        ),
        (plain, 0, 0),
        "plain, nothing taken"
    );
}

#[test]
fn the_shared_compressor_packs_rows_values_and_events_behind_their_fronts_at_an_eighth_saved() {
    // A row has no bytes ahead of its block and a front of 5, a large value 9 of each, and an
    // event 13 ahead and a front of 17.
    for (from, front) in [(0, 5), (9, 9), (13, 17)] {
        let front_bytes = vec![0xEE; front];
        let squeezed = |bytes: &[u8], free| {
            let mut fixture = lease_with_free(free);
            let lease = &mut fixture.lease_under_test;
            let mut record = bytes.to_vec();
            let room = super::record::squeeze(&mut record, from, &front_bytes, lease);
            (record, room, lease.bytes())
        };
        let make = |letters, same| partly_repeated(from + letters, same).into_bytes();
        let CompressionBoundary {
            letters,
            repeated_letters: same,
        } = at_the_eighth(make, from, front);
        // Saving exactly an eighth, it is packed: the front, then one block of what was after
        // the bytes ahead, the compressor's room held.
        let exact = make(letters, same);
        let room = compressor_room(exact.len() - from);
        let (record, answered, held) = squeezed(&exact, room);
        assert_eq!(record[..front], front_bytes[..], "{from} ahead");
        assert_one_block_of(&record, front, &exact[from..]);
        assert_eq!((answered, held), (room, room), "{from} ahead");
        // Saving less, it is left as it was, the room asked for all the same.
        let short = make(letters, same - 1);
        let room = compressor_room(short.len() - from);
        assert_eq!(
            squeezed(&short, 1 << 29),
            (short, room, room),
            "{from} ahead"
        );
        // With one byte less than the room free, it is left as it was and nothing is taken.
        let room = compressor_room(exact.len() - from);
        assert_eq!(squeezed(&exact, room - 1), (exact, 0, 0), "{from} ahead");
    }
}

#[test]
fn a_packed_events_compressor_room_counts_towards_a_part_while_it_is_staged() {
    let (store, quota) = opened(&fresh_folder("event-part"));
    let text = "a".repeat(4_096);
    let change = declared(SchemaOp::Create, &text);
    let event = statement_event(&text);
    let len = super::events::encoded_len(&event).expect("every length fits");
    let room = get_maximum_output_size(len - 13) as u64;
    let begin = |fill: u64| {
        let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
        store.through(&mut changes);
        changes.reserved.grow(fill).expect("fill the reservation");
        changes
    };
    // What staging the event leaves in the reservation, where no part is written.
    let mut changes = begin(0);
    let start = changes.reserved.bytes();
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert!(changes.derived > 0, "no part was written");
    let kept = changes.reserved.bytes() - start;
    // A part is written when the reservation, the compressor's room in it, reaches PART_BYTES.
    let fill = super::PART_BYTES - start - kept - room;
    let mut changes = begin(fill);
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert_eq!(changes.derived, 0, "a part was written");
    let mut changes = begin(fill - 1);
    changes
        .put_event(layer(Principal::HOST), change)
        .expect("stage the event");
    assert!(changes.derived > 0, "one byte short, no part was written");
    assert_eq!(
        changes.reserved.bytes(),
        fill - 1 + start + kept,
        "the room was given back"
    );
}

// ---- saved events: which are kept, the bytes they take, and which are deleted first ----

const ALL_EVENTS: u64 = u64::MAX;

/// Commits `count` saved events of `len` scattered letters each, and with them deletes the
/// oldest from before them until those kept take `keep` bytes or `cap` is reached. Answers the
/// ids it saved, and the oldest-event mark and the bytes kept after the commit. `through`
/// writes it through its own open storage transaction, as a long write is.
fn save_and_delete_old(
    (store, quota): &(Store, Quota),
    (count, len): (usize, usize),
    (keep, cap): (u64, u64),
    through: bool,
) -> (Vec<EventId>, EventId, u64) {
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    if through {
        store.through(&mut changes);
    }
    let statement = scattered(len);
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let change = declared(SchemaOp::Create, &statement);
    let saved = (0..count).map(|_| changes.put_event(commit, change).expect("stage an event"));
    let saved = saved.collect();
    let keep = Ceiling::Bytes(keep);
    changes
        .stage_old_events_deletion(keep, cap, &mut Retention::default(), None, None, &|_| false)
        .expect("delete old events");
    store.commit(changes).expect("commit");
    let view = store.view().expect("a view");
    let oldest = view.oldest_event_mark().expect("the oldest-event mark");
    (saved, oldest, view.saved_event_bytes().expect("the bill"))
}

/// The ids of the saved events the newest moment keeps, in order, and the bytes they are
/// counted as: 13 for each key and the stored value.
fn kept_events(store: &Store) -> (Vec<EventId>, u64) {
    let (mut ids, mut bytes) = (Vec::new(), 0);
    let view = store.view().expect("a view");
    let mut each = |id, value: &[u8]| {
        ids.push(id);
        bytes += 13 + value.len() as u64;
        Ok(true)
    };
    view.events_oldest_first((Bound::Unbounded, Bound::Unbounded), &mut each)
        .expect("the saved events");
    (ids, bytes)
}

#[test]
fn a_count_of_saved_event_bytes_below_the_events_is_damage_when_they_are_deleted() {
    let folder = fresh_folder("understated-event-bytes");
    let held = opened(&folder);
    save_and_delete_old(&held, (65, 40), (u64::MAX, ALL_EVENTS), false);
    drop(held);
    // The store counts 1 byte for its 65 saved events.
    tamper(&folder, NUMBERS, |t| {
        drop(t.insert(super::disk::EVENT_BYTES, 1).unwrap())
    });
    let (store, quota) = opened(&folder);
    let damaged = |outcome: Result<()>| matches!(outcome, Err(Error::StoreCorrupted { .. }));
    let delete = |changes: &mut ChangeSet| {
        let mut scan = Retention::default();
        changes.stage_old_events_deletion(
            Ceiling::Bytes(0),
            ALL_EVENTS,
            &mut scan,
            None,
            None,
            &|_| false,
        )
    };
    // Deleting meets an event of more bytes than the count has left.
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    let deleted = delete(&mut changes);
    assert!(damaged(deleted.map(drop)), "staged");
    // The count the commit stages includes the 65 new events, which hides the damaged stored
    // count; the commit takes off the deleted events before adding the new ones, so the
    // underflow shows and the commit is refused.
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    let (commit, statement) = (
        Commit::new(changes.commit_number(), 0, Principal::HOST, None),
        scattered(40),
    );
    for _ in 0..65 {
        let change = declared(SchemaOp::Create, &statement);
        changes.put_event(commit, change).expect("stage an event");
    }
    let staged = delete(&mut changes);
    assert!(
        staged.expect("the new events cover the old"),
        "old events are deleted"
    );
    assert!(damaged(store.commit(changes).map(drop)), "committed");
}

#[test]
fn a_sink_owed_an_event_that_counts_nothing_waiting_is_damage_when_the_event_goes() {
    let held = opened(&fresh_folder("owed-nothing-waiting"));
    let (store, quota) = &held;
    // A tick routed to sink `s`, whose position counts nothing waiting though it is owed it.
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let route = EventRoute {
        sink: "s",
        event_type: "due",
        route: "r",
    };
    let tick = changes.put_schedule_due(commit, "nightly", &[route]);
    let (tick, _) = tick.expect("stage the tick");
    let position = SinkPosition::new(tick);
    changes.put_sink_position("s", &position).expect("stage");
    store.commit(changes).expect("commit");
    save_and_delete_old(&held, (1, 40), (u64::MAX, ALL_EVENTS), false);
    let damaged = |outcome: Result<bool>| matches!(outcome, Err(Error::StoreCorrupted { .. }));
    // Deleted as the oldest, and erased, the event takes a delivery off a count of zero.
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let deleted = changes.stage_old_events_deletion(
        Ceiling::Bytes(0),
        1,
        &mut Retention::default(),
        None,
        None,
        &|_| false,
    );
    assert!(damaged(deleted), "deleted as the oldest");
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    assert!(damaged(changes.erase_event(tick).map(|()| true)), "erased");
}

#[test]
fn saved_events_give_way_oldest_first_to_their_cap_never_a_commits_own_and_with_no_drift() {
    let held = opened(&fresh_folder("event-retention"));
    let cap = 16 * 1024;
    // Commits of 65 events each cross the cap again and again; after each, the events kept are
    // one run up to the newest, starting at the oldest-event mark, counted to the byte, and
    // under the cap.
    let mut saved = Vec::new();
    for round in 1..=12 {
        let (ids, oldest, bytes) = save_and_delete_old(&held, (65, 40), (cap, ALL_EVENTS), false);
        saved.extend(ids);
        let (kept, counted) = kept_events(&held.0);
        assert_eq!(kept[..], saved[saved.len() - kept.len()..], "round {round}");
        assert_eq!(
            kept.first(),
            Some(&oldest),
            "round {round}: the mark is the oldest"
        );
        assert_eq!(counted, bytes, "round {round}: the bill is the bytes kept");
        assert!(bytes <= cap, "round {round}: {bytes} bytes kept");
    }
    assert!(
        kept_events(&held.0).0.len() < saved.len(),
        "older events gave way"
    );
    // An event larger than the cap is kept whole, every older one deleted, and the next commit
    // deletes it.
    let (big, oldest, bytes) = save_and_delete_old(&held, (1, 20_000), (cap, ALL_EVENTS), false);
    assert_eq!((kept_events(&held.0).0, oldest), (big.clone(), big[0]));
    assert!(bytes > cap, "{bytes}");
    let (next, oldest, bytes) = save_and_delete_old(&held, (1, 40), (cap, ALL_EVENTS), false);
    assert!(oldest == next[0] && bytes <= cap, "{oldest} {bytes}");
    // A batch deletes at most its keys.
    save_and_delete_old(&held, (3, 40), (u64::MAX, ALL_EVENTS), false);
    let (before, _) = kept_events(&held.0);
    let (_, oldest, _) = save_and_delete_old(&held, (0, 0), (0, 1), false);
    assert_eq!(
        oldest, before[1],
        "one batch of one key deletes the oldest alone"
    );
    // With every event deleted nothing is counted and the mark is just past the last deleted;
    // the next event begins the run again.
    let (_, oldest, bytes) = save_and_delete_old(&held, (0, 0), (0, ALL_EVENTS), false);
    let last = before[before.len() - 1];
    let past = EventId::new(last.commit(), last.index() + 1);
    assert_eq!((oldest, bytes), (past, 0));
    assert_eq!(kept_events(&held.0), (Vec::new(), 0));
    let (again, oldest, _) = save_and_delete_old(&held, (1, 40), (0, ALL_EVENTS), false);
    assert_eq!(oldest, again[0]);
}

#[test]
fn a_write_through_whose_event_exceeds_the_cap_deletes_all_older_events() {
    let held = opened(&fresh_folder("event-retention-through"));
    save_and_delete_old(&held, (200, 40), (u64::MAX, ALL_EVENTS), false);
    // Its one event is larger than the cap, so all 200 older ones are deleted in its commit.
    let (own, oldest, bytes) =
        save_and_delete_old(&held, (1, 30_000), (16 * 1024, ALL_EVENTS), true);
    assert_eq!(oldest, own[0]);
    assert_eq!(kept_events(&held.0), (own, bytes));
}

#[test]
fn a_commit_written_through_numbers_its_events_on_across_its_parts() {
    let held = opened(&fresh_folder("event-parts"));
    let (store, quota) = &held;
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    store.through(&mut changes);
    let commit = Commit::new(changes.commit_number(), 0, Principal::HOST, None);
    let change = declared(SchemaOp::Create, "CREATE TABLE orders ()");
    // A part is written after each event: the next event still takes the next index.
    let mut saved = Vec::new();
    for _ in 0..3 {
        saved.push(changes.put_event(commit, change).expect("stage an event"));
        changes.put_part(false).expect("write a part");
    }
    store.commit(changes).expect("commit");
    let ids: Vec<_> = (0..3)
        .map(|index| EventId::new(commit.id(), index))
        .collect();
    assert_eq!(saved, ids);
    let view = store.view().expect("a view");
    let bill = view.saved_event_bytes().expect("the bill");
    assert_eq!(
        kept_events(store),
        (ids.clone(), bill),
        "each part counted once"
    );
    assert_eq!(view.oldest_event_mark().expect("the mark"), ids[0]);
}

#[test]
fn a_commit_deleted_one_event_at_a_time_reads_its_commit_layer_until_its_summary_goes() {
    let held = opened(&fresh_folder("event-layer"));
    let (store, quota) = &held;
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let commit = Commit::new(
        changes.commit_number(),
        42,
        Principal::of(Subject::id_ref("human", "ann").expect("named")),
        None,
    );
    for op in [SchemaOp::Create, SchemaOp::Alter, SchemaOp::Drop] {
        changes
            .put_event(commit, declared(op, "S"))
            .expect("stage an event");
        if op == SchemaOp::Create {
            let route = EventRoute {
                sink: "s",
                event_type: "due",
                route: "r",
            };
            let (tick, bill) = changes
                .put_schedule_due(commit, "nightly", &[route])
                .expect("stage a tick");
            changes
                .add_waiting("s", tick.following(), 1, bill)
                .expect("stage the owed delivery");
            let id = super::PendingId {
                sink: "s",
                event: tick,
                route: "r",
            };
            changes
                .put_pending(id, super::PendingDelivery::FRESH)
                .expect("stage the pending record");
        }
    }
    let names = ["orders".to_owned()];
    let tables = NameList::staged(&names);
    let summary = Change::CommitSummary(CommitSummary::new(1, tables));
    changes
        .put_event(commit, summary)
        .expect("stage the summary");
    store.commit(changes).expect("commit");
    let (later, ..) = save_and_delete_old(&held, (1, 40), (u64::MAX, ALL_EVENTS), false);
    // Each event of the commit, newest first, as its index and its commit layer.
    let layers = |below| {
        let (view, mut seen) = (store.view().expect("a view"), Vec::new());
        let mut lease = quota.lease(0, "walk").expect("a lease");
        let mut each = |saved: Saved<'_>| {
            let layer = (saved.commit.at(), saved.commit.principal().into_owned());
            if saved.id.commit() == commit.id() {
                seen.push((saved.id.index(), layer));
            }
            Ok(true)
        };
        view.events_newest_first(below, &mut lease, &mut each)
            .expect("the walk");
        seen
    };
    let ann = (42, Principal::human("ann").expect("named"));
    // The later commit saved no summary of its own, so the walks start below it.
    let below_later = Some(EventId::new(later[0].commit(), 0));
    let inside = Some(EventId::new(commit.id(), 4));
    let delete = |changes: &mut ChangeSet, keys, last, before, pinned: bool| {
        changes
            .stage_old_events_deletion(
                Ceiling::Unlimited,
                keys,
                &mut Retention::default(),
                Some(last),
                Some(before),
                &|sink| pinned && sink == "s",
            )
            .expect("check age and commit bounds")
    };
    let begin = || ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    let expected = |indices: &[u32]| {
        indices
            .iter()
            .map(|&index| (index, ann.clone()))
            .collect::<Vec<_>>()
    };
    let mut changes = begin();
    for (last, before) in [(commit.id(), 42), (TxId(commit.id().get() - 1), 43)] {
        assert!(!delete(&mut changes, ALL_EVENTS, last, before, true));
    }
    assert_eq!(layers(below_later), expected(&[4, 3, 2, 1, 0]));
    // The window spans two deletions and the pinned tick between them.
    assert!(delete(&mut changes, 3, commit.id(), 43, true));
    store.commit(changes).expect("commit");
    let view = store.view().expect("a view");
    assert_eq!(
        view.oldest_event_mark().expect("the mark"),
        EventId::new(commit.id(), 1)
    );
    assert_eq!(layers(below_later), expected(&[4, 3, 1]));
    assert_eq!(layers(inside), expected(&[3, 1]));
    drop(view);
    // A pending hold leaves its summary readable after later events of the same commit go.
    for (indices, holds) in [(&[4, 1][..], true), (&[4][..], false), (&[][..], false)] {
        let mut changes = begin();
        let keys = if holds { 2 } else { 1 };
        assert!(delete(&mut changes, keys, commit.id(), 43, holds));
        store.commit(changes).expect("commit");
        assert_eq!(layers(below_later), expected(indices));
    }
    assert_eq!(
        kept_events(store).0,
        later,
        "the later commit's own event stays"
    );
}
