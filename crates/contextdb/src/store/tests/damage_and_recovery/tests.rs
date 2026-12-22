use super::*;

// ---- damaged records ----

/// A record the store writes sound. The large value of the one row: a text or JSON of letters
/// no compressor makes shorter, kept plain; a vector of 384 numbers; a text or JSON of 16 KiB
/// of one letter, or a text of a sentence repeated to 16 KiB, kept compressed; a vector of
/// 2,000 numbers kept reduced. Or the plain text's row, the row packed into one block, the row
/// with a short text or JSON as its last cell, a kept count, or the short (0) or the cut (1) of
/// two index entries. Or, of a store declared through SQL, the record of the named table at this
/// place: the count of `c`, the row of `i` or the entry of `i`'s index, after `c`'s.
#[derive(Clone, Copy)]
pub(super) enum Sound {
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
pub(super) enum Fault<'a> {
    LastSlice,
    Gone,
    Block(&'a [u8]),
    Length(fn(u64, u64) -> u64),
    Bytes(fn(&[u8]) -> Vec<u8>),
    Place(&'static str, bool, fn(&[u8]) -> Vec<u8>),
}

/// The bytes of the 16 KiB values.
pub(super) const LEN: usize = 16 << 10;

/// The cells of the packed row: 35 bytes, a text that packs well, and a text kept beside it.
fn packed() -> Vec<Cell> {
    let well = text(&"A packed row repeats itself. ".repeat(10));
    let cells = [Value::Int64(1), well, text(&scattered(2000))];
    cells.map(Cell::Here).to_vec()
}

pub(super) fn plant(folder: &Path, sound: Sound) {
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

pub(super) fn damage(folder: &Path, sound: Sound, fault: Fault) {
    use Sound::{Count, Declared, Entry, InRow, JsonInRow, Packed, PlainRow};
    if let Declared("numbers", _) = sound {
        return tamper(folder, NUMBERS, |t| {
            t.insert(super::super::disk::count_of(1), 2).unwrap();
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
pub(super) fn read(folder: &Path, sound: Sound, room: Option<u64>) -> Result<()> {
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
pub(super) fn met(folder: &Path, sound: Sound) -> Vec<(&'static str, Result<()>)> {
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

/// A data file whose close fails, as the last write of a close on a full disk does.
#[derive(Debug)]
pub(super) struct Unclosable(pub(super) std::fs::File);

impl super::super::StorageBackend for Unclosable {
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
