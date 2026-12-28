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
    Read, Retention, Saved, SinkPosition, Store, TableId, VectorId, VectorRecord, WordRecord, keys,
    record,
};
use crate::DatabaseOpenOptions;
use crate::memory::{PeakLease, Quota};
use crate::types::event::{
    AccessDenialRule, Change, Commit, CommitCause, EventId, EventType, NameList, Principal,
    PrincipalRef, SchemaObject, SchemaOp, SettingValue, Subject,
};
use crate::types::{Ceiling, ColumnType, Error, Result, SortDirection, TxId, Uuid, Value};

#[path = "tests/rows_and_keys/tests.rs"]
mod rows_and_keys;
pub(super) use rows_and_keys::opened;
use rows_and_keys::{
    BESIDE, COUNTS, INDEX, NUMBERS, ROWS, SLICE, TEXT_ROOM, WHOLE, assert_damage, digest, entries,
    entry_bytes, kept, on_the_newest_moment, records, scattered, second_descending, store_one_row,
    store_reduced_vector, store_row, store_two_entries, tamper, text, the_row, try_commit,
    write_record,
};
pub(crate) use rows_and_keys::{commit_staged, fresh_folder, key};

#[path = "tests/damage_and_recovery/tests.rs"]
mod damage_and_recovery;
use damage_and_recovery::{Fault, LEN, Sound, Unclosable, damage, met, plant, read};

#[path = "tests/events/tests.rs"]
mod event_checks;
use event_checks::{EmptyView, empty_view, kept_event, scratch};

thread_local! {
    /// Records of word indexes that walks on this thread have met, and records it asked for by key.
    pub(crate) static WORD_RECORDS_MET: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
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

#[test]
fn a_kept_count_that_reaches_zero_leaves_no_record() {
    // No public call tells a zero record from none: the count reads 0 either way.
    let folder = fresh_folder("kept-count-zero");
    let (count, group) = (CountId(3), key(&[Value::Int64(1)]));
    commit_staged(&folder, |changes| {
        changes
            .add_to_maintained_count(count, group.clone(), 2)
            .expect("stage");
    });
    assert_eq!(records(&folder, COUNTS).len(), 1);
    commit_staged(&folder, |changes| {
        changes
            .add_to_maintained_count(count, group.clone(), -2)
            .expect("stage");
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
        Departed(column, 5, &row),
        SlotPlaces(column, 5, &row),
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

/// A walk over the words of a word index meets the stored ones of one block and the staged ones of
/// the next, each once, and ends with the block.
#[test]
fn a_walk_over_words_meets_stored_and_staged_blocks() {
    let blocks = [0, 1].map(|block| ["a", "b"].map(|w| WordRecord::Word(IndexId(3), block, w)));
    let stage = |changes: &mut ChangeSet, records: &[WordRecord<'_>]| {
        let mut records = records.iter();
        records.try_for_each(|record| changes.stage_word(*record, Some(vec![7])))
    };
    let folder = fresh_folder("word-records");
    try_commit(&folder, |changes| stage(changes, &blocks[0])).expect("commit the first block");
    let (store, quota) = opened(&folder);
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    stage(&mut changes, &blocks[1]).expect("stage the second block");
    for block in blocks {
        let mut met = 0;
        let mut meet = |record: WordRecord<'_>, _: &[u8]| {
            assert_eq!(record, block[met], "in the order of the keys");
            met += 1;
            Ok(true)
        };
        changes.words(block[0], &mut meet).expect("walk");
        assert_eq!(met, block.len(), "every word of the block is met");
    }
}

/// A saved event wider than the memory left, an erased-event count past its largest value, a
/// stored setting out of its range, a start ratio not above the stop ratio, a pending vector count
/// past its largest and a commit number at its largest are each refused or told as damage by
/// every path that meets them.
#[test]
fn numbers_and_events_past_their_bounds_are_refused_or_damage() {
    let events = fresh_folder("event-boundaries");
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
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
        "SET UNINDEXED_VECTOR_LIMIT 1",
    ] {
        db.execute(sql, &Default::default()).unwrap();
    }
    for sql in [
        "SET STORAGE_COMPACTION STOP_RATIO 0.05",
        "SET STORAGE_COMPACTION STOP_RATIO 0.1",
    ] {
        assert!(matches!(
            db.execute(sql, &Default::default()),
            Err(Error::CompactionRatios { .. })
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
            Err(Error::CompactionRatios { .. })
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
        if reason == crate::Damage::EventCounts));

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
    db.step_background_work().unwrap();
    db.close().unwrap();
    let pending = super::disk::vector_number_at(super::VectorNumber::Pending);
    tamper(&events, NUMBERS, |t| {
        t.insert(pending, u64::MAX).unwrap();
    });
    let db = open().unwrap();
    assert!(
        matches!(db.step_background_work(), Err(Error::StoreCorrupted { reason, .. })
        if reason == crate::Damage::VectorCount)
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
        let _ = store.commit(changes).expect("commit");
    };
    put(0);
    {
        let read = store.data().begin_read().unwrap();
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
        (
            "missing owed record kind",
            vec![super::DROPPED_RANGE],
            vec![0; 8],
        ),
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

#[test]
fn a_space_file_that_failed_to_be_written_is_written_at_the_next_chance() {
    let folder = fresh_folder("space-written-again");
    let (store, _) = opened(&folder);
    let read = || super::RefusedMaintenance::read(&std::fs::File::open(&folder).unwrap()).full;
    // A folder where the replacement goes refuses the write, and the file stays as it was.
    std::fs::create_dir(folder.join("refused_maintenance.tmp")).unwrap();
    store.remember(|refused| refused.full = vec![(VectorId(1), 2, 3, true)]);
    assert!(read().is_empty());
    std::fs::remove_dir(folder.join("refused_maintenance.tmp")).unwrap();
    store.remember(|_| {});
    assert_eq!(read(), [(VectorId(1), 2, 3, true)]);

    store.disk_usage.get().unwrap().set_used_bytes(0);
    let limit = Ceiling::Bytes(u64::MAX - 2);
    store.put_disk_limit_in_force(limit);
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
    store.remember(|refused| (refused.retry, refused.full) = (((1, 2), 3, true), full.clone()));
    let read = super::RefusedMaintenance::read(&std::fs::File::open(&folder).unwrap());
    assert_eq!(read.retry, ((1, 2), 3, true), "the retry is never dropped");
    assert!(read.full.len() > 1 << 16 && full.starts_with(&read.full));
    assert!(
        !folder.join("refused_maintenance.tmp").exists(),
        "the replacement was moved over the file"
    );
    let around = fresh_folder("export-publish");
    std::fs::create_dir_all(&around).unwrap();
    let dest = around.join("copy");
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let staged = |storage: Option<&super::WrapStorage>, dest: &std::path::Path| {
        let temp = super::export::Export::beside(dest).unwrap();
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
    let probe = super::export::Export::beside(&around.join("probe")).unwrap();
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
    let temp = super::export::Export::beside(&home.join("copy")).unwrap();
    let other = home.join(made(&home).unwrap());
    std::fs::rename(&home, &moved).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("data"), b"x").unwrap();
    let store = temp.writer(&quota, &Default::default()).unwrap();
    store.remember(|refused| refused.retry.1 = 1);
    let changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    let _ = store.commit(changes).unwrap();
    let bytes = store.publish(temp, &home.join("copy")).unwrap();
    let copy = moved.join("copy");
    assert_eq!(bytes, std::fs::metadata(copy.join("data")).unwrap().len());
    assert_eq!(
        super::RefusedMaintenance::read(&std::fs::File::open(&copy).unwrap())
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
    let _ = store
        .commit(ChangeSet::new(store.view().unwrap(), &quota).unwrap())
        .unwrap();
    store.close().unwrap();
    assert!(std::fs::metadata(elsewhere.join("data")).unwrap().len() > 0);
    // In an export's own folder no file is opened through a link: one planted there is refused
    // and the empty file it points at, which a store would be written into, is left empty.
    let temp = super::export::Export::beside(&around.join("copy")).unwrap();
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

// Keep the event tests registered under their original paths.

#[test]
fn every_change_reads_back_from_its_record_as_it_was_saved_packed_or_not() {
    event_checks::every_change_reads_back_from_its_record_as_it_was_saved_packed_or_not();
}

#[test]
fn each_event_type_and_schema_object_keeps_its_frozen_code_and_record_bytes() {
    event_checks::each_event_type_and_schema_object_keeps_its_frozen_code_and_record_bytes();
}

#[test]
fn a_long_principal_with_a_compressible_body_packs_in_place_and_reads_back() {
    event_checks::a_long_principal_with_a_compressible_body_packs_in_place_and_reads_back();
}

#[test]
fn bytes_no_event_was_saved_as_are_none_and_unpacking_past_memory_is_refused() {
    event_checks::bytes_no_event_was_saved_as_are_none_and_unpacking_past_memory_is_refused();
}

#[test]
fn an_event_is_stored_as_its_head_and_body_or_packed_behind_its_head_and_the_bodys_length() {
    event_checks::an_event_is_stored_as_its_head_and_body_or_packed_behind_its_head_and_the_bodys_length();
}

#[test]
fn an_event_is_packed_from_256_body_bytes_to_1_mib_when_that_saves_an_eighth() {
    event_checks::an_event_is_packed_from_256_body_bytes_to_1_mib_when_that_saves_an_eighth();
}

#[test]
fn an_event_is_packed_with_exactly_the_compressors_room_free_and_left_plain_one_byte_short() {
    event_checks::an_event_is_packed_with_exactly_the_compressors_room_free_and_left_plain_one_byte_short();
}

#[test]
fn the_shared_compressor_packs_rows_values_and_events_behind_their_fronts_at_an_eighth_saved() {
    event_checks::the_shared_compressor_packs_rows_values_and_events_behind_their_fronts_at_an_eighth_saved();
}

#[test]
fn a_packed_events_compressor_room_counts_towards_a_part_while_it_is_staged() {
    event_checks::a_packed_events_compressor_room_counts_towards_a_part_while_it_is_staged();
}

#[test]
fn a_count_of_saved_event_bytes_below_the_events_is_damage_when_they_are_deleted() {
    event_checks::a_count_of_saved_event_bytes_below_the_events_is_damage_when_they_are_deleted();
}

#[test]
fn a_sink_owed_an_event_that_counts_nothing_waiting_is_damage_when_the_event_goes() {
    event_checks::a_sink_owed_an_event_that_counts_nothing_waiting_is_damage_when_the_event_goes();
}

#[test]
fn saved_events_give_way_oldest_first_to_their_cap_never_a_commits_own_and_with_no_drift() {
    event_checks::saved_events_give_way_oldest_first_to_their_cap_never_a_commits_own_and_with_no_drift();
}

#[test]
fn a_write_through_whose_event_exceeds_the_cap_deletes_all_older_events() {
    event_checks::a_write_through_whose_event_exceeds_the_cap_deletes_all_older_events();
}

#[test]
fn a_commit_written_through_numbers_its_events_on_across_its_parts() {
    event_checks::a_commit_written_through_numbers_its_events_on_across_its_parts();
}

#[test]
fn a_commit_deleted_one_event_at_a_time_reads_its_commit_layer_until_its_summary_goes() {
    event_checks::a_commit_deleted_one_event_at_a_time_reads_its_commit_layer_until_its_summary_goes();
}

#[test]
fn a_damaged_row_in_a_temporary_file_names_the_store_folder() {
    let folder = fresh_folder("damaged-temporary-row");
    let (store, quota) = opened(&folder);
    store.put_disk_limit_in_force(Ceiling::Unlimited);
    let view = store.view().unwrap();
    let mut lease = quota.lease(0, "sort").unwrap();
    let mut rows = super::StatementSpill::new(&view)
        .table(&mut lease, (&[false], "sort"))
        .unwrap();
    // A truncated row in a two-column sort. SQL cannot write rows of different widths.
    rows.put(&[Value::Int64(1)], &[Value::Null], 16).unwrap();
    rows.put(&[Value::Int64(2)], &[Value::Null, Value::Null], 32)
        .unwrap();
    rows.flush().unwrap();
    let error = rows
        .scan(
            (Bound::Unbounded, Bound::Unbounded),
            &mut lease,
            &mut |_, _, _| Ok(true),
        )
        .unwrap_err();
    let Error::StoreCorrupted { path, reason } = error else {
        panic!("expected a damaged row: {error:?}");
    };
    assert!(
        matches!(reason, crate::types::Damage::WorkRow { holder: "sort" }),
        "{reason}"
    );
    assert_eq!(path, folder);
}

#[test]
fn the_empty_pages_are_not_counted_while_a_write_takes_them() {
    let (store, _quota) = opened(&fresh_folder("uncounted-in-a-write"));
    let _write = store.data().begin_write().unwrap();
    assert_eq!(store.empty_bytes().unwrap(), None);
}
