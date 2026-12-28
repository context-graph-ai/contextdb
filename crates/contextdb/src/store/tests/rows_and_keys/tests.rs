use super::*;

#[test]
fn streamed_row_values_keep_their_bytes_and_first_place_with_one_page_of_scratch() {
    let page = 16 * SLICE as usize;
    let aligned = ((1_usize << 20) + 10).next_multiple_of(page);
    let values = [
        Value::Text("a".repeat(aligned - 9)),
        Value::Json(serde_json::json!("x\n".repeat(350_000))),
        Value::Vector(vec![0.25; (1 << 18) + 1]),
        Value::Vector(vec![-0.5; 1 << 20]),
    ];
    let compact = [Compact {
        at: 3,
        scale: 0.5,
        codes: vec![-1; 1 << 20],
    }];
    let mut records = Vec::new();
    for value in &values[..3] {
        let mut bytes = Vec::new();
        record::put_value(&mut bytes, value);
        records.push(bytes);
    }
    let mut reduced = vec![0x88];
    reduced.extend((1_u64 << 20).to_le_bytes());
    reduced.extend(0.5_f32.to_le_bytes());
    reduced.resize(13 + (1 << 20), 255);
    records.push(reduced);

    // Give compression room of its own so a mistaken attempt to pack a part would succeed.
    let mut compressor = Quota::new(Ceiling::Unlimited)
        .unwrap()
        .lease(0, "compress")
        .unwrap();
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut cover = quota.peak_lease("encode").unwrap();
    let room = quota.used() + (17 * values.len() + page) as u64;
    quota.set_ceiling(Ceiling::Bytes(room - 1)).unwrap();
    let refused: Result<_> = record::encode_row(&values, &compact, (None, &[]), &mut cover, |_| {
        panic!("the buffer must fit before the first write")
    });
    assert!(matches!(refused, Err(Error::MemoryLimitExceeded { .. })));
    quota.set_ceiling(Ceiling::Bytes(room)).unwrap();
    let mut expected = Vec::new();
    let (mut column, mut offset, mut free) = (0, 0, 23);
    let row = record::encode_row(&values, &compact, (None, &[]), &mut cover, |mut part| {
        let record = &records[column];
        if offset == 0 {
            expected.push(Cell::Beside(crate::store::Beside {
                bytes: record.len() as u64,
                place: free,
            }));
        }
        assert_eq!(part.compress(&mut compressor), 0);
        assert_eq!(part.remaining(), (record.len() - offset) as u64);
        let end = (offset + page).min(record.len());
        assert_eq!(&*part, &record[offset..end]);
        offset = end;
        if offset == record.len() {
            offset = 0;
            column += 1;
        }
        let place = free;
        free += (part.len() as u64).div_ceil(SLICE);
        Ok::<_, Error>(place)
    })
    .unwrap();
    assert_eq!(column, values.len());
    assert_eq!(record::decode_row(&row, values.len()).unwrap(), expected);
}

#[test]
fn a_streamed_row_refusal_counts_the_tail_after_the_failed_chunk() {
    use crate::store::{disk::NEXT_PLACE, failure::Failed, write};
    let (store, quota) = opened(&fresh_folder("streamed-row-shortfall"));
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    store.through(&mut changes);
    let (table, key) = the_row();
    let value = Value::Json(serde_json::json!("x\n".repeat(350_000)));
    let bytes = record::value_len(&value) as u64;
    let cells = vec![Cell::Here(Value::Int64(1)), Cell::Here(value)];
    changes
        .put_row(table, key, cells, vec![], true, true)
        .unwrap();
    let txn = changes.writing().unwrap();
    // The first page of slices fits. The second runs out of place numbers.
    txn.open_table(NUMBERS)
        .unwrap()
        .insert_discard(NEXT_PLACE, u64::MAX - 16)
        .unwrap();
    assert!(matches!(
        write::put(&txn, &mut changes),
        Err(Failed::Damaged(crate::types::Damage::Record))
    ));
    assert_eq!(changes.unwritten, bytes - 16 * SLICE);
    txn.abort().unwrap();
}

/// The columns a write drops are looked at to its end.
#[test]
fn a_part_that_is_written_gives_back_the_memory_of_its_rows_alone() {
    use crate::store::Dropped;
    let (table, key) = the_row();
    for dropped in [None, Some(Dropped::Cell(table, 1))] {
        let (store, quota) = opened(&fresh_folder("memory-of-a-part"));
        let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
        store.through(&mut changes);
        if let Some(dropped) = dropped {
            changes.stage_drop(dropped).unwrap();
        }
        let kept = changes.bytes_staged();
        let cells = vec![Cell::Here(Value::Int64(1)), Cell::Here(Value::Null)];
        changes
            .put_row(table, key.clone(), cells, vec![], true, true)
            .unwrap();
        assert!(changes.bytes_staged() > kept);
        changes.put_part(true).unwrap();
        assert_eq!(changes.bytes_staged(), kept);
    }
}

#[test]
fn reading_a_standalone_value_keeps_only_its_heap() {
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut held = quota.lease(17, "read value").unwrap();
    let before = quota.used();
    let value = Value::Json(serde_json::json!([1, {"name": "two"}]));
    let mut encoded = Vec::new();
    record::put_value(&mut encoded, &value);

    let mut rest = encoded.as_slice();
    let found = record::read_value(&mut rest, &mut held).unwrap().unwrap();
    let heap = crate::types::heap_bytes(&found);
    assert_eq!(found, value);
    assert!(rest.is_empty());
    assert_eq!(held.bytes(), 17 + heap);
    assert_eq!(quota.used(), before + heap);
    drop(found);
    held.shrink(heap);

    let mut broken = encoded.clone();
    *broken.last_mut().unwrap() = b'!';
    assert_eq!(
        record::read_value(&mut broken.as_slice(), &mut held).unwrap(),
        None
    );
    assert_eq!(held.bytes(), 17);
    assert_eq!(quota.used(), before);

    quota.set_ceiling(Ceiling::Bytes(before)).unwrap();
    assert!(matches!(
        record::read_value(&mut encoded.as_slice(), &mut held),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(held.bytes(), 17);
    assert_eq!(quota.used(), before);
}

#[test]
fn reading_a_spilled_row_keeps_only_its_stored_charge() {
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut lease = quota.lease(17, "query").unwrap();
    let before = quota.used();
    let values = [Value::Text("one".into()), Value::Text("two".into())];
    let decoded = (size_of_val(&values) + 6) as u64;
    let bytes = decoded + 64;
    let mut good = bytes.to_be_bytes().to_vec();
    let first = good.len() + record::value_len(&values[0]);
    values
        .iter()
        .for_each(|value| record::put_value(&mut good, value));
    quota.set_ceiling(Ceiling::Bytes(before + bytes)).unwrap();
    assert_eq!(
        record::spill_row(&good, 2, &mut lease).unwrap(),
        Some((values.to_vec(), bytes))
    );
    assert_eq!(lease.bytes(), 17 + bytes);
    assert_eq!(quota.used(), before + bytes);
    lease.shrink(bytes);

    for limit in [before + decoded - 1, before + bytes - 1] {
        quota.set_ceiling(Ceiling::Bytes(limit)).unwrap();
        assert!(matches!(
            record::spill_row(&good, 2, &mut lease),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(lease.bytes(), 17);
        assert_eq!(quota.used(), before);
    }

    for end in [5, first, good.len() - 1] {
        assert_eq!(
            record::spill_row(&good[..end], 2, &mut lease).unwrap(),
            None
        );
        assert_eq!(lease.bytes(), 17);
        assert_eq!(quota.used(), before);
    }
    quota.set_ceiling(Ceiling::Bytes(before + bytes)).unwrap();
    assert_eq!(
        record::spill_row(&good, usize::MAX, &mut lease).unwrap(),
        None
    );
    assert_eq!(record::spill_row(&good, 1, &mut lease).unwrap(), None);
    good.push(0xFF);
    assert_eq!(record::spill_row(&good, 2, &mut lease).unwrap(), None);
    assert_eq!(lease.bytes(), 17);
    assert_eq!(quota.used(), before);

    // Some graph entries use their slots only while the stored representation is decoded.
    let values = [Value::Int64(1), Value::Int64(2)];
    let mut good = 0_u64.to_be_bytes().to_vec();
    for value in &values {
        record::put_value(&mut good, value);
    }
    assert_eq!(
        record::spill_row(&good, 2, &mut lease).unwrap(),
        Some((values.to_vec(), 0))
    );
    assert_eq!(lease.bytes(), 17);
    assert_eq!(quota.used(), before);
}

pub(crate) fn key(values: &[Value]) -> Key {
    Key::from_values(values, &[]).expect("these values can be part of a key")
}

/// A key of two columns, the second one descending.
pub(super) fn second_descending(first: &Value, second: &Value) -> Key {
    let directions = [SortDirection::Asc, SortDirection::Desc];
    Key::from_values(&[first.clone(), second.clone()], &directions)
        .expect("these values can be part of a key")
}

pub(super) fn text(text: &str) -> Value {
    Value::Text(text.to_owned())
}

/// The storage library's table of large values, as `disk` declares it: place to slice.
pub(super) const BESIDE: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("beside");

/// The storage library's table of rows, as `disk` declares it.
pub(super) const ROWS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("rows");

pub(super) const NUMBERS: redb::TableDefinition<u64, u64> = redb::TableDefinition::new("numbers");

/// The bytes of one slice of a large value, as `disk` cuts them.
pub(super) const SLICE: u64 = 243;

/// Changes one of the storage library's tables as a commit of that library, so the page
/// checksums are right for what it leaves.
pub(super) fn tamper<K: redb::Key + 'static, V: redb::Value + 'static>(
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
pub(super) fn the_row() -> (TableId, Key) {
    (TableId(1), key(&[Value::Int64(1)]))
}

/// A folder of this name that holds nothing, for one test.
pub(crate) fn fresh_folder(name: &str) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("contextdb-{name}-{}", std::process::id()));
    if folder.exists() {
        std::fs::remove_dir_all(&folder).expect("clear the folder an earlier run left");
    }
    folder
}

/// Writes a store of this one row (table 1, key 1) with these vector cells kept reduced, under
/// no memory limit, so that a value the store compresses is compressed, and closes it.
pub(super) fn store_row(folder: &Path, cells: Vec<Cell>, reduced: Vec<Compact>) {
    let (id, key) = the_row();
    try_commit(folder, |c| c.put_row(id, key, cells, reduced, true, true)).unwrap();
}

/// Writes a store of one row, the number 1 and then `value`.
pub(super) fn store_one_row(folder: &Path, value: Value) {
    let cells = [Value::Int64(1), value].map(Cell::Here).to_vec();
    store_row(folder, cells, vec![]);
}

/// Letters in a fixed scatter, which no compressor makes shorter, so that a text or JSON value
/// of them is stored plain.
pub(super) fn scattered(count: usize) -> String {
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
pub(super) const COUNTS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("counts");
pub(super) const INDEX: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("index");

/// Every record of a kept count, in key order, or the refusal of the read.
pub(super) fn kept(read: &dyn Read, count: CountId) -> Result<Vec<(Key, u64)>> {
    read.maintained_count_groups(count, Bound::Unbounded, Bound::Unbounded)
        .and_then(|counts| counts.collect())
}

/// Every entry of an index, in entry order, each with its row key and the place its first long
/// value is cut at, or the refusal of the read.
pub(super) fn entries(read: &dyn Read, index: IndexId) -> Result<Vec<(Key, Key, Option<usize>)>> {
    read.index(index, Bound::Unbounded, Bound::Unbounded, false)
        .and_then(|entries| entries.collect())
}

/// The store in this folder, opened for writing under no memory limit, with its quota.
pub(in crate::store) fn opened(folder: &Path) -> (Store, Quota) {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open the store");
    (store, quota)
}

/// Opens the store in this folder under no memory limit and runs `read` on its newest moment.
pub(super) fn on_the_newest_moment<T>(
    folder: &Path,
    read: impl FnOnce(&dyn Read, &mut PeakLease) -> T,
) -> T {
    let (store, quota) = opened(folder);
    let view = store.view().expect("a view");
    let mut cover = quota.peak_lease("query").expect("a cover");
    read(&view, &mut cover)
}

/// Stages with `stage` on the store's newest moment and commits, or says why it could not.
pub(super) fn try_commit(
    folder: &Path,
    stage: impl FnOnce(&mut ChangeSet) -> Result<()>,
) -> Result<TxId> {
    let (store, quota) = opened(folder);
    let mut changes = ChangeSet::new(store.view()?, &quota)?;
    stage(&mut changes)?;
    store.commit(changes).map(|saved| saved.number())
}

/// Stages with `stage` on the store's newest moment and commits.
pub(crate) fn commit_staged(folder: &Path, stage: impl FnOnce(&mut ChangeSet)) {
    try_commit(folder, |changes| {
        stage(changes);
        Ok(())
    })
    .expect("commit");
}

pub(super) fn assert_damage<T: std::fmt::Debug>(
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
pub(super) fn records(
    folder: &Path,
    table: redb::TableDefinition<&[u8], &[u8]>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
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
pub(super) fn write_record(
    folder: &Path,
    table: redb::TableDefinition<&[u8], &[u8]>,
    key: &[u8],
    value: &[u8],
) {
    tamper(folder, table, |records| {
        records.insert(key, value).expect("write the record");
    });
}

/// The most bytes a TEXT column takes in an index entry (the engine's `ENTRY_TEXT`, which tests
/// cannot name). Every shape below leaves each of its TEXT columns at least this much.
pub(super) const TEXT_ROOM: usize = 256;

/// The longest text an entry keeps whole: of its room a cut text gives 19 to its tag, its mark
/// and its digest, and a longer one is kept as this many bytes and those.
pub(super) const WHOLE: usize = TEXT_ROOM - 19;

/// An index over an INTEGER and a TEXT column, both ascending.
fn integer_and_text() -> EntryShape {
    let directions = [SortDirection::Asc, SortDirection::Asc];
    EntryShape::new(&[ColumnType::Integer, ColumnType::Text], &directions)
}

/// Commits two entries of index 2: one whose text is short, for row 1, and one whose text is
/// cut, for row 2. Returns what reading the index must give back.
pub(super) fn store_two_entries(folder: &Path) -> Vec<(Key, Key, Option<usize>)> {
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
pub(super) fn digest(text: &str) -> [u8; 16] {
    let mut digest: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for byte in text.bytes() {
        digest ^= u128::from(byte);
        digest = digest.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    digest.to_be_bytes()
}

/// The bytes of the entry these values make.
pub(super) fn entry_bytes(shape: &EntryShape, values: &[Value]) -> Vec<u8> {
    let entry = shape.entry(values).expect("an entry");
    entry.key.as_bytes().to_vec()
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
pub(super) fn store_reduced_vector(folder: &Path, count: usize) {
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
