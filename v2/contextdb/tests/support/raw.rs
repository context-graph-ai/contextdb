//! The storage library's own view of a store's data file, for the tests that prove what is on
//! disk. It is the one test file that names the library.
use std::collections::BTreeMap;
use std::path::Path;

use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};

/// The storage library's bounded freed-page workspace, which every write transaction holds.
pub const DRAIN_BYTES: usize = redb::WriteTransaction::DRAIN_BYTES;

/// The first byte of a saved event's key, in the table that also holds the vector records.
const SAVED_EVENT: u8 = 13;

/// The documented vector records of a closed store, by key; saved events, which share their
/// table, are left out.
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
            if key.value()[0] != SAVED_EVENT {
                records.insert(key.value().to_vec(), value.value().to_vec());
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
pub fn saved_event_numbers(folder: &Path) -> (super::EventAt, u64) {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let numbers = read
        .open_table(TableDefinition::<u64, u64>::new("numbers"))
        .unwrap();
    let [commit, index, bytes] =
        SAVED_EVENT_NUMBERS.map(|at| numbers.get(at).unwrap().map_or(0, |n| n.value()));
    ((commit, index), bytes)
}

/// Where each saved event of a closed store sits, oldest first, read from their keys alone.
pub fn saved_event_ids(folder: &Path) -> Vec<super::EventAt> {
    let db = redb::Builder::new()
        .open_read_only(folder.join("data"))
        .unwrap();
    let read = db.begin_read().unwrap();
    let records = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("vectors"))
        .unwrap();
    let saved = records.range([SAVED_EVENT].as_slice()..[SAVED_EVENT + 1].as_slice());
    let at = |key: &[u8]| {
        let commit = u64::from_be_bytes(key[1..9].try_into().unwrap());
        (
            commit,
            u64::from(u32::from_be_bytes(key[9..13].try_into().unwrap())),
        )
    };
    saved
        .unwrap()
        .map(|entry| at(entry.unwrap().0.value()))
        .collect()
}

/// The key a store keeps the saved event `at` under: its tag, then the commit's number and the
/// index, both big-endian.
fn saved_event_key((commit, index): super::EventAt) -> Vec<u8> {
    let index = u32::try_from(index).expect("an index takes four bytes");
    [
        &[SAVED_EVENT][..],
        &commit.to_be_bytes(),
        &index.to_be_bytes(),
    ]
    .concat()
}

/// Removes from a closed store the saved events `gone`, and puts the oldest-event mark and the
/// bytes counted that `numbers` gives in place of its own. Without bytes given, the count
/// follows the removal.
pub fn change_saved_events(
    folder: &Path,
    gone: &[super::EventAt],
    numbers: (Option<super::EventAt>, Option<u64>),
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
        let (oldest, bytes) = (numbers.0, numbers.1.or(Some(counted - removed)));
        let changed = [oldest.map(|at| at.0), oldest.map(|at| at.1), bytes];
        for (at, number) in SAVED_EVENT_NUMBERS.into_iter().zip(changed) {
            if let Some(number) = number {
                kept.insert(at, number).unwrap();
            }
        }
    }
    write.commit().unwrap();
}
