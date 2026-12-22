use super::*;

use super::super::disk::{
    OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX, SCHEMA_COMMIT, SINK_POS, STORE_ID_HIGH, STORE_ID_LOW,
    VECTORS, VERSIONS, entry_of, setting_key,
};
use super::super::{PendingDelivery, PendingId, SinkRecord, read_record};
use crate::{Database, Maintenance, ReadSession, params};

fn manual_writer(folder: &Path) -> Database {
    let options = DatabaseOpenOptions {
        maintenance: Maintenance::Caller,
        ..DatabaseOpenOptions::default()
    };
    Database::open_with_options(folder, options).unwrap()
}

fn on_read_only_view<T>(folder: &Path, check: impl FnOnce(&super::super::View, &Quota) -> T) -> T {
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let store = super::super::ReadStore::open(folder, &quota, None, None).unwrap();
    let view = store.view().unwrap();
    check(&view, &quota)
}

fn verify_view(folder: &Path) -> Result<()> {
    on_read_only_view(folder, |view, quota| {
        let catalog = crate::schema::Catalog::load(view, quota).unwrap();
        crate::maintenance::verify(view, &catalog, quota).map(drop)
    })
}

#[test]
fn sink_records_refuse_invalid_counts_and_keys() {
    let place_key = [SINK_POS, b'P', b's'];
    let place = [0; 58];
    assert!(matches!(
        read_record(&place_key, &place),
        Some(SinkRecord::Position("s", _))
    ));
    assert!(read_record(&[SINK_POS + 1, b'P', b's'], &place).is_none());
    assert!(read_record(&place_key[..2], &place).is_none());
    let mut waiting = place;
    waiting[12] = 1;
    waiting[42] = 1;
    assert!(read_record(&place_key, &waiting).is_some());

    let mut pending = vec![SINK_POS, b'Q', 0, 0, 0, 1, b's'];
    pending.extend([0; 12]);
    pending.push(b'r');
    let delivery = [0; 9];
    assert!(matches!(
        read_record(&pending, &delivery),
        Some(SinkRecord::Pending(
            PendingId {
                sink: "s",
                route: "r",
                ..
            },
            _
        ))
    ));
    assert!(read_record(&pending[..pending.len() - 1], &delivery).is_none());
    pending[5] = 0;
    pending.remove(6);
    assert!(read_record(&pending, &delivery).is_none());

    let folder = fresh_folder("sink-counts-damage");
    manual_writer(&folder).close().unwrap();
    for offset in [12, 42] {
        let mut damaged = place;
        damaged[offset] = 1;
        assert!(read_record(&place_key, &damaged).is_none());
        write_record(&folder, VECTORS, &place_key, &damaged);
        on_read_only_view(&folder, |view, quota| {
            let mut held = quota.lease(7, "sink position").unwrap();
            assert_damage(&folder, view.sink_position("s", &mut held), offset);
            assert_eq!(held.bytes(), 7);
        });
    }
}

#[test]
fn sink_lookups_charge_exact_temporary_keys_and_release_them() {
    let folder = fresh_folder("sink-lookup-quota");
    let (store, quota) = opened(&folder);
    let sink = "s".repeat(63);
    let long_sink = format!("{sink}s");
    let position = SinkPosition::new(EventId::new(TxId(1), 0));
    let long_position = SinkPosition::new(EventId::new(TxId(1), 1));
    let mut setup = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    setup.put_sink_position(&sink, &position).unwrap();
    setup.put_sink_position(&long_sink, &long_position).unwrap();
    store.commit(setup).unwrap();

    let view = store.view().unwrap();
    let mut held = quota.lease(100, "sink position").unwrap();
    let mut empty = quota.lease(0, "sink position").unwrap();
    let used = quota.used();
    quota.set_ceiling(Ceiling::Bytes(used)).unwrap();
    assert_eq!(
        view.sink_position(&sink, &mut held).unwrap(),
        Some(position)
    );
    assert_eq!(
        view.sink_position(&sink, &mut empty).unwrap(),
        Some(position)
    );
    assert_eq!(held.bytes(), 100);
    assert_eq!(empty.bytes(), 0);
    assert_eq!(quota.used(), used);

    let position_bytes = (2 + long_sink.len()) as u64;
    quota
        .set_ceiling(Ceiling::Bytes(used + position_bytes - 1))
        .unwrap();
    assert!(matches!(
        view.sink_position(&long_sink, &mut held),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    assert_eq!(quota.used(), used);
    quota
        .set_ceiling(Ceiling::Bytes(used + position_bytes))
        .unwrap();
    assert_eq!(
        view.sink_position(&long_sink, &mut held).unwrap(),
        Some(long_position)
    );
    assert_eq!(held.bytes(), 100);
    assert_eq!(quota.used(), used);

    let route = "r".repeat(63);
    let id = PendingId {
        sink: &sink,
        event: EventId::new(TxId(1), 0),
        route: &route,
    };
    let pending_bytes = (18 + sink.len() + route.len()) as u64;
    let changes = ChangeSet::new(view, &quota).unwrap();
    quota
        .set_ceiling(Ceiling::Bytes(used + pending_bytes - 1))
        .unwrap();
    assert!(matches!(
        changes.staged_pending(id),
        Err(Error::MemoryLimitExceeded { .. })
    ));
    quota
        .set_ceiling(Ceiling::Bytes(used + pending_bytes))
        .unwrap();
    assert_eq!(changes.staged_pending(id).unwrap(), None);
    assert_eq!(quota.used(), used);
}

#[test]
fn removing_pending_keys_fits_staging_plus_the_batch_slots() {
    let (store, quota) = opened(&fresh_folder("sink-removal-quota"));
    let sink = "s".repeat(63);
    let route = "r".repeat(63);
    let ids: Vec<_> = (0..257)
        .map(|index| PendingId {
            sink: &sink,
            event: EventId::new(TxId(1), index),
            route: &route,
        })
        .collect();
    let mut setup = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    for &id in &ids {
        setup.put_pending(id, PendingDelivery::FRESH).unwrap();
    }
    store.commit(setup).unwrap();

    let quota = quota.for_statement();
    let mut individual = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    for &id in &ids {
        individual.remove_pending(id).unwrap();
    }
    let staging_peak = quota.peak_bytes();
    let staged_bytes = quota.used();
    drop(individual);
    let slots = (256 * size_of::<Key>()) as u64;
    quota
        .set_ceiling(Ceiling::Bytes(staging_peak + slots))
        .unwrap();
    let mut batch = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    batch.remove_pending_of(&sink).unwrap();
    assert_eq!(quota.used(), staged_bytes);
    for id in ids {
        assert_eq!(batch.staged_pending(id).unwrap(), None);
    }
}

#[test]
fn exports_keep_the_schema_commit_and_new_ddl_refreshes_cached_readers() {
    let source = fresh_folder("export-schema-commit");
    let db = manual_writer(&source);
    db.execute(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        &params! {},
    )
    .unwrap();
    let schema_commit = db.committed_watermark().unwrap();
    let tx = db.transaction().unwrap();
    // Two MiB of plain slices plus their staging overhead fill four 1 MiB export batches,
    // all from one row commit.
    let body = scattered(64 << 10);
    for id in 1..=32_i64 {
        tx.execute(
            "INSERT INTO notes VALUES ($id, $body)",
            &params! { "id" => id, "body" => body.clone() },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let commit = db.committed_watermark().unwrap();
    assert_eq!(commit.get(), schema_commit.get() + 1);
    assert!(db.verify().unwrap().tables[0].large_values >= 32 * 64 * 1024);
    for backup in [false, true] {
        let dest = fresh_folder(if backup {
            "backup-schema-commit"
        } else {
            "snapshot-schema-commit"
        });
        let report = if backup {
            db.export_backup(&dest)
        } else {
            db.export_snapshot(&dest)
        }
        .unwrap();
        assert_eq!(report.snapshot_tx, commit);
        on_read_only_view(&dest, |view, _| {
            assert_eq!(view.commit(), commit);
            assert_eq!(view.schema_commit().unwrap(), schema_commit);
        });
        let copy = manual_writer(&dest);
        let session = ReadSession::open(&dest, Default::default()).unwrap();
        let count = session
            .execute("SELECT COUNT(*) FROM notes", &params! {})
            .unwrap();
        assert_eq!(count.rows(), [[Value::Int64(32)]]);
        let stale = copy.transaction().unwrap();
        stale
            .execute("INSERT INTO notes VALUES (33, 'stale')", &params! {})
            .unwrap();
        copy.execute("CREATE TABLE labels (id INTEGER PRIMARY KEY)", &params! {})
            .unwrap();
        assert_eq!(copy.committed_watermark().unwrap().get(), commit.get() + 2);
        let labels = session
            .execute("SELECT COUNT(*) FROM labels", &params! {})
            .unwrap();
        assert_eq!(labels.rows(), [[Value::Int64(0)]]);
        assert!(matches!(
            stale.commit(),
            Err(Error::SchemaInvalid { reason }) if reason.contains("while this transaction was open")
        ));
        let count = session
            .execute("SELECT COUNT(*) FROM notes", &params! {})
            .unwrap();
        assert_eq!(count.rows(), [[Value::Int64(32)]]);
    }
}

#[test]
fn verify_rejects_damaged_settings_id_and_schema_commit() {
    let cases = [
        (
            "setting",
            vec![(
                setting_key(crate::settings::CompactionStart as usize),
                2.0_f64.to_bits(),
            )],
        ),
        ("identity", vec![(STORE_ID_HIGH, 0), (STORE_ID_LOW, 0)]),
        ("schema-commit", vec![(SCHEMA_COMMIT, 2)]),
    ];
    for (case, numbers) in cases {
        let folder = fresh_folder(&format!("verify-{case}"));
        let db = manual_writer(&folder);
        assert_eq!(db.committed_watermark().unwrap().get(), 0);
        db.verify().unwrap();
        db.close().unwrap();
        tamper(&folder, NUMBERS, |table| {
            for (key, value) in numbers {
                table.insert(key, value).unwrap();
            }
        });
        assert_damage(&folder, verify_view(&folder), case);
        match case {
            "identity" => {
                assert_damage(&folder, Database::open(&folder).map(drop), "writer open");
                assert_damage(
                    &folder,
                    ReadSession::open(&folder, Default::default())
                        .and_then(|reader| reader.store_id()),
                    "reader identity",
                );
                on_read_only_view(&folder, |view, _| {
                    assert_eq!(view.number(STORE_ID_HIGH).unwrap(), 0);
                    assert_eq!(view.number(STORE_ID_LOW).unwrap(), 0);
                });
            }
            "setting" => assert_damage(&folder, Database::open(&folder).map(drop), "writer open"),
            _ => assert_damage(&folder, manual_writer(&folder).verify(), case),
        }
    }
}

#[test]
fn verify_rejects_an_invalid_oldest_mark_even_when_the_log_is_empty() {
    for (case, commit, index) in [("index", 1, u64::from(u32::MAX)), ("commit", 2, 0)] {
        let folder = fresh_folder(&format!("verify-oldest-event-{case}"));
        let db = manual_writer(&folder);
        assert_eq!(db.committed_watermark().unwrap().get(), 0);
        db.verify().unwrap();
        db.close().unwrap();
        on_read_only_view(&folder, |view, _| {
            assert_eq!(view.newest_saved_event().unwrap(), None);
            assert_eq!(view.saved_event_bytes().unwrap(), 0);
        });
        tamper(&folder, NUMBERS, |table| {
            table.insert(OLDEST_EVENT_COMMIT, commit).unwrap();
            table.insert(OLDEST_EVENT_INDEX, index).unwrap();
        });
        let db = manual_writer(&folder);
        assert_damage(&folder, db.verify(), case);
    }
}

#[test]
fn verify_loads_the_slices_belonging_only_to_a_historical_row() {
    let folder = fresh_folder("verify-historical-slice");
    let db = manual_writer(&folder);
    db.execute(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        &params! {},
    )
    .unwrap();
    db.execute(
        "INSERT INTO notes VALUES (1, $body)",
        &params! { "body" => scattered(2000) },
    )
    .unwrap();
    db.execute("UPDATE notes SET body = 'current'", &params! {})
        .unwrap();
    let checked = db.verify().unwrap();
    assert!(checked.tables[0].versions > 0);
    assert_eq!(checked.tables[0].large_values, 0);
    db.close().unwrap();
    damage(&folder, Sound::Plain, Fault::LastSlice);
    let db = manual_writer(&folder);
    let current = db.execute("SELECT body FROM notes", &params! {}).unwrap();
    assert_eq!(current.rows(), [[text("current")]]);
    assert_damage(&folder, db.verify(), "a missing slice of a historical row");
}

#[test]
fn the_physical_walk_rejects_short_version_keys_and_oversized_key_components() {
    for (case, table) in [
        ("short-version", VERSIONS),
        ("row", ROWS),
        ("version", VERSIONS),
        ("index-key", INDEX),
        ("index-row", INDEX),
    ] {
        let folder = fresh_folder(&format!("verify-key-{case}"));
        let db = manual_writer(&folder);
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
            "CREATE INDEX t_v ON t (v)",
            "INSERT INTO t VALUES (1, 1)",
            "UPDATE t SET v = 2",
        ] {
            db.execute(sql, &params! {}).unwrap();
        }
        db.verify().unwrap();
        db.close().unwrap();
        let (key, value) = records(&folder, table).pop().unwrap();
        let mut wrong = key.clone();
        let mut bytes = value.clone();
        match case {
            "short-version" => wrong.truncate(11),
            "row" => wrong.resize(4 + KEY_LIMIT + 1, 0),
            "version" => {
                let commit = wrong.split_off(wrong.len() - 8);
                wrong.resize(4 + KEY_LIMIT + 1, 0);
                wrong.extend(commit);
            }
            _ => {
                let (length, cut) = entry_of(&key[4..], &value).unwrap();
                let row = wrong.split_off(4 + length);
                if case == "index-key" {
                    wrong.resize(4 + KEY_LIMIT + 1, 0);
                    bytes[..4].copy_from_slice(&((KEY_LIMIT + 1) as u32).to_le_bytes());
                }
                wrong.extend(row);
                if case == "index-row" {
                    wrong.resize(4 + length + KEY_LIMIT + 1, 0);
                }
                let (entry, row) = if case == "index-key" {
                    (KEY_LIMIT + 1, key.len() - 4 - length)
                } else {
                    (length, KEY_LIMIT + 1)
                };
                assert_eq!(entry_of(&wrong[4..], &bytes), Some((entry, cut)));
                assert_eq!(wrong.len(), 4 + entry + row);
            }
        }
        tamper(&folder, table, |records| {
            records.remove(key.as_slice()).unwrap();
            records.insert(wrong.as_slice(), bytes.as_slice()).unwrap();
        });
        on_read_only_view(&folder, |view, quota| {
            assert_damage(&folder, view.records(quota, |_, _| Ok(())), case);
        });
        let db = manual_writer(&folder);
        assert_damage(&folder, db.verify(), case);
    }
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

#[path = "exports/tests.rs"]
mod exports;
