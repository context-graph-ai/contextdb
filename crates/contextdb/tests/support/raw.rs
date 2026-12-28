//! The storage library's own view of a store's data file, for the tests that prove what is on
//! disk. It is the one test file that names the library.
use std::collections::BTreeMap;
use std::path::Path;

use contextdb::EventId;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};

/// The storage library's bounded freed-page workspace, which every write transaction holds.
pub const DRAIN_BYTES: usize = redb::WriteTransaction::DRAIN_BYTES;

/// The refusal that a data file gives when it has no room to grow.
pub fn no_room() -> std::io::Error {
    std::io::Error::other(redb::FileSizeLimit(1, 1))
}

/// The first byte of a saved event's key, in the table that also holds the vector records.
const SAVED_EVENT: u8 = 13;
/// The first two bytes of a sink's position key, in that table too.
const SINK_POSITION: [u8; 2] = [14, b'P'];
/// The first two bytes of a sink's pending delivery key, in that table too.
const SINK_PENDING: [u8; 2] = [14, b'Q'];

/// The documented vector records of a closed store, by key. Saved events and sink positions,
/// which share their table, are left out; a sink's pending deliveries are kept, so a delivery
/// left behind by an erased event still shows.
pub fn vector_records(folder: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let mut records = BTreeMap::new();
    for name in ["vectors", "vector_blocks"] {
        let table = read
            .open_table(TableDefinition::<&[u8], &[u8]>::new(name))
            .unwrap();
        for entry in table.iter().unwrap() {
            let (key, value) = entry.unwrap();
            let key = key.value();
            if key[0] != SAVED_EVENT && !key.starts_with(&SINK_POSITION) {
                records.insert(key.to_vec(), value.value().to_vec());
            }
        }
    }
    records
}

/// Whether a closed store keeps no large value apart from its row.
pub fn no_large_values(folder: &Path) -> bool {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let beside = read
        .open_table(TableDefinition::<u64, &[u8]>::new("beside"))
        .unwrap();
    beside.is_empty().unwrap()
}

/// Makes at `path` a file the storage library wrote alone, with one row in a table `numbers`:
/// a file no contextdb release made.
pub fn stock(path: &Path) {
    let file = redb::Database::create(path).unwrap();
    let write = file.begin_write().unwrap();
    let numbers = TableDefinition::<u64, u64>::new("numbers");
    write.open_table(numbers).unwrap().insert(1, 1).unwrap();
    write.commit().unwrap();
}

/// Cuts the last byte off the binary-code block `block` of a closed store's vectors.
pub fn damage_binary_block(folder: &Path, block: u32) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    {
        let mut blocks = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("vector_blocks"))
            .unwrap();
        let (key, mut bytes) = blocks
            .iter()
            .unwrap()
            .map(Result::unwrap)
            .find_map(|(k, v)| {
                let key = k.value();
                (key[0] == 7 && key[9..] == block.to_be_bytes())
                    .then(|| (key.to_vec(), v.value().to_vec()))
            })
            .expect("the target binary block exists");
        bytes.pop();
        blocks.insert(key.as_slice(), bytes.as_slice()).unwrap();
    }
    write.commit().unwrap();
}

/// Changes the bytes of the one saved event (`EVENT` records, key byte 13) of the closed store
/// in `folder` whose bytes hold `text`, through the storage library, so its page checks stay
/// whole and the damage is the event's alone.
pub fn change_saved_event(
    folder: &std::path::Path,
    text: &[u8],
    change: impl FnOnce(&mut Vec<u8>),
) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    {
        let mut records = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
            .unwrap();
        let found: Vec<(Vec<u8>, Vec<u8>)> = records
            .iter()
            .unwrap()
            .map(Result::unwrap)
            .map(|(key, value)| (key.value().to_vec(), value.value().to_vec()))
            .filter(|(key, value)| {
                key[0] == SAVED_EVENT && value.windows(text.len()).any(|w| w == text)
            })
            .collect();
        let [(key, mut bytes)] = <[_; 1]>::try_from(found).expect("one saved event holds the text");
        change(&mut bytes);
        records.insert(key.as_slice(), bytes.as_slice()).unwrap();
    }
    write.commit().unwrap();
}

/// Where a store keeps the numbers of its saved events: the oldest kept event's commit and its
/// index, and the bytes of those kept.
const SAVED_EVENT_NUMBERS: [u64; 3] = [9 << 32, 10 << 32, 11 << 32];

/// The oldest-event mark and the bytes counted of the saved events of a closed store.
pub fn saved_event_numbers(folder: &Path) -> (EventId, u64) {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let numbers = read
        .open_table(TableDefinition::<u64, u64>::new("numbers"))
        .unwrap();
    let [commit, index, bytes] =
        SAVED_EVENT_NUMBERS.map(|at| numbers.get(at).unwrap().map_or(0, |n| n.value()));
    (super::event_id(commit, index), bytes)
}

/// Where each saved event of a closed store sits, oldest first, read from their keys alone.
pub fn saved_event_ids(folder: &Path) -> Vec<EventId> {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let records = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
        .unwrap();
    let saved = records.range([SAVED_EVENT].as_slice()..[SAVED_EVENT + 1].as_slice());
    saved
        .unwrap()
        .map(|entry| saved_event_id(entry.unwrap().0.value()))
        .collect()
}

/// Each pending delivery of a closed store, in key order: the sink, the event and the route,
/// read from the key alone. A key holds the sink's name after its big-endian length, then the
/// event's commit and index, both big-endian, then the route.
pub fn pending_deliveries(folder: &Path) -> Vec<(String, EventId, String)> {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let records = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
        .unwrap();
    let end = [SINK_PENDING[0], SINK_PENDING[1] + 1];
    let pending = records
        .range(SINK_PENDING.as_slice()..end.as_slice())
        .unwrap();
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    let named = |key: &[u8]| {
        let length = u32::from_be_bytes(key[2..6].try_into().unwrap()) as usize;
        let (sink, rest) = key[6..].split_at(length);
        let commit = u64::from_be_bytes(rest[..8].try_into().unwrap());
        let index = u32::from_be_bytes(rest[8..12].try_into().unwrap());
        let event = super::event_id(commit, u64::from(index));
        (text(sink), event, text(&rest[12..]))
    };
    pending
        .map(|entry| named(entry.unwrap().0.value()))
        .collect()
}

/// The record of each saved event of a closed store, by where it sits.
pub fn saved_event_records(folder: &Path) -> BTreeMap<EventId, Vec<u8>> {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let records = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
        .unwrap();
    let saved = records.range([SAVED_EVENT].as_slice()..[SAVED_EVENT + 1].as_slice());
    let entries = saved.unwrap().map(Result::unwrap);
    entries
        .map(|(key, value)| (saved_event_id(key.value()), value.value().to_vec()))
        .collect()
}

/// The id a saved event's key names: the commit's number and the index after the tag, both
/// big-endian.
fn saved_event_id(key: &[u8]) -> EventId {
    let commit = u64::from_be_bytes(key[1..9].try_into().unwrap());
    let index = u32::from_be_bytes(key[9..13].try_into().unwrap());
    super::event_id(commit, u64::from(index))
}

/// The key a store keeps the saved event `id` under: its tag, then the commit's number and the
/// index, both big-endian.
fn saved_event_key(id: EventId) -> Vec<u8> {
    [
        &[SAVED_EVENT][..],
        &id.commit().get().to_be_bytes(),
        &id.index().to_be_bytes(),
    ]
    .concat()
}

/// Inserts an event in a closed store without changing its retention metadata.
pub fn insert_saved_event(folder: &Path, id: EventId, record: &[u8]) {
    insert_record(folder, &saved_event_key(id), record);
}

/// Writes one record that no SQL statement can put in a closed store.
pub fn insert_record(folder: &Path, key: &[u8], record: &[u8]) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    let vectors = TableDefinition::<&[u8], &[u8]>::new("vectors");
    write
        .open_table(vectors)
        .unwrap()
        .insert(key, record)
        .unwrap();
    write.commit().unwrap();
}

/// The oldest-event mark and the bytes counted to write in place of a store's own, by their
/// keys in `SAVED_EVENT_NUMBERS`: a number `numbers` gives, and without bytes given, the count
/// `counted` less the `removed` bytes.
fn event_number_updates(
    counted: u64,
    removed: u64,
    (oldest, bytes): (Option<EventId>, Option<u64>),
) -> [(u64, Option<u64>); 3] {
    let bytes = bytes.or(Some(counted - removed));
    let changed = [
        oldest.map(|id| id.commit().get()),
        oldest.map(|id| u64::from(id.index())),
        bytes,
    ];
    let [commit, index, count] = SAVED_EVENT_NUMBERS;
    [
        (commit, changed[0]),
        (index, changed[1]),
        (count, changed[2]),
    ]
}

/// Removes from a closed store the saved events `gone`, and puts the oldest-event mark and the
/// bytes counted that `numbers` gives in place of its own. Without bytes given, the count
/// follows the removal.
pub fn remove_events_and_update_retention_metadata(
    folder: &Path,
    gone: &[EventId],
    numbers: (Option<EventId>, Option<u64>),
) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    {
        let mut records = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
            .unwrap();
        let mut removed = 0;
        for at in gone {
            let key = saved_event_key(*at);
            let value = records.remove(key.as_slice()).unwrap();
            let value = value.unwrap_or_else(|| panic!("the store saved no event {at:?}"));
            removed += (key.len() + value.value().len()) as u64;
        }
        let mut kept = write
            .open_table(TableDefinition::<u64, u64>::new("numbers"))
            .unwrap();
        let counted = kept
            .get(SAVED_EVENT_NUMBERS[2])
            .unwrap()
            .map_or(0, |n| n.value());
        for (at, number) in event_number_updates(counted, removed, numbers) {
            if let Some(number) = number {
                kept.insert(at, number).unwrap();
            }
        }
    }
    write.commit().unwrap();
}

/// Copies the saved place of sink `from` in the closed store in `folder` to a place for sink
/// `to`, changed by `change`, through the storage library, so the store holds that place for a
/// sink of that name. A place's bytes 12 to 19 are the count of deliveries waiting.
pub fn copy_sink_place(folder: &Path, (from, to): (&str, &str), change: impl FnOnce(&mut [u8])) {
    let key = |sink: &str| [&SINK_POSITION[..], sink.as_bytes()].concat();
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    {
        let mut records = write
            .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
            .unwrap();
        let place = records.get(key(from).as_slice()).unwrap();
        let mut place = place.unwrap().value().to_vec();
        change(&mut place);
        records
            .insert(key(to).as_slice(), place.as_slice())
            .unwrap();
    }
    write.commit().unwrap();
}

/// Goes through a table of a closed store, whose records no statement can damage. `change` may
/// change a record, and answers whether it stays.
pub fn change_records(folder: &Path, table: &str, mut change: impl FnMut(&mut Vec<u8>) -> bool) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    {
        let table = TableDefinition::<&[u8], &[u8]>::new(table);
        let mut table = write.open_table(table).unwrap();
        let records = table.iter().unwrap().map(Result::unwrap);
        let records: Vec<_> = records
            .map(|(key, record)| (key.value().to_vec(), record.value().to_vec()))
            .collect();
        for (key, mut record) in records {
            if change(&mut record) {
                table.insert(key.as_slice(), record.as_slice()).unwrap();
            } else {
                table.remove(key.as_slice()).unwrap();
            }
        }
    }
    write.commit().unwrap();
}

/// Removes one record of a closed store's vectors, as no statement can.
pub fn remove_record(folder: &Path, key: &[u8]) {
    let file = redb::Database::open(folder.join("data")).unwrap();
    let write = file.begin_write().unwrap();
    let vectors = TableDefinition::<&[u8], &[u8]>::new("vectors");
    {
        let mut vectors = write.open_table(vectors).unwrap();
        let removed = vectors.remove(key).unwrap();
        assert!(removed.is_some(), "the store has the record to remove");
    }
    write.commit().unwrap();
}
