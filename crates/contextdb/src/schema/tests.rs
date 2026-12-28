//! What `schema` makes of a schema record that disagrees with itself, and of the numbers a
//! vector column's index clauses give: no declaration writes such a record, so these tests write
//! one through the store itself. What a declaration is stored as and printed back as is proved
//! through the public calls in `tests/behaviour/declarations.rs`.
//!
//! Every table is declared through the public calls, in a store of its own, and then read as
//! `schema` reads it: `Catalog::load` over the newest commit.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::{Catalog, Table, render};
use crate::memory::Quota;
use crate::store::{ChangeSet, Store};
use crate::types::{Ceiling, Error};
use crate::{Database, DatabaseOpenOptions};

/// An empty folder for one test's store.
fn folder(test: &str) -> PathBuf {
    let folder =
        std::env::temp_dir().join(format!("contextdb-schema-{test}-{}", std::process::id()));
    if folder.exists() {
        std::fs::remove_dir_all(&folder).expect("clear the folder an earlier run left");
    }
    folder
}

fn open(folder: &Path) -> Database {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    Database::open_with_options(folder, options).expect("open the store")
}

fn declare(folder: &Path, statements: &[&str]) {
    let db = open(folder);
    for sql in statements {
        if let Err(error) = db.execute(sql, &HashMap::new()) {
            panic!("{sql}\nwas refused: {error:?}");
        }
    }
    db.close().expect("close");
}

fn writable(folder: &Path, quota: &Quota) -> Store {
    Store::open_for_writing(folder, quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open the store")
}

/// One table of the store in a folder.
fn table(folder: &Path, name: &str) -> Table {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = writable(folder, &quota);
    let catalog = Catalog::load(&store.view().unwrap(), &quota).expect("the tables");
    let found = catalog.table(name);
    found.unwrap_or_else(|| panic!("no table {name}")).clone()
}

#[test]
fn every_damaged_schema_record_is_told_as_damage_or_read_as_tables_that_print() {
    // The second table declares rules of many kinds, so that its schema record holds most of
    // the parts a record may have.
    let folder = folder("damaged");
    declare(
        &folder,
        &[
            "CREATE TABLE a_parents (id UUID PRIMARY KEY, context_id UUID NOT NULL, \
             UNIQUE (context_id, id))",
            "CREATE TABLE z_rules (id UUID PRIMARY KEY, context_id UUID CONTEXT_ID NOT NULL, \
             parent_id UUID REFERENCES a_parents(id) ON STATE archived PROPAGATE SET stale \
             MAX DEPTH 2 ABORT ON FAILURE, \
             kind TEXT NOT NULL IMMUTABLE, scope TEXT SCOPE_LABEL_READ ('r', 'w') WRITE ('w'), \
             status TEXT NOT NULL DEFAULT 'open', made_at TXID, doc JSON DEFAULT '{}', \
             confidence REAL DEFAULT 0.5, \
             v VECTOR(4) PARTITION_KEY (context_id) MAX_PARTITIONS 8 SEARCH_MODE EXACT, \
             UNIQUE (context_id, kind), \
             FOREIGN KEY (context_id, parent_id) REFERENCES a_parents(context_id, id)) \
             STATE MACHINE (status: open -> [stale, closed], stale -> [closed]) \
             PROPAGATE ON EDGE CITES INCOMING STATE stale SET stale MAX DEPTH 3 \
             PROPAGATE ON STATE closed EXCLUDE VECTOR \
             RETAIN 48 HOURS SYNC SAFE HISTORY ALL SYNC PUSH ONLY SYNC CONFLICT KEEP FIRST \
             MAINTAIN COUNT (context_id)",
            "CREATE INDEX z_by_kind ON z_rules (kind DESC, status)",
            "CREATE INDEX z_by_owner ON z_rules ((doc -> 'owner'))",
        ],
    );
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = writable(&folder, &quota);
    let view = store.view().unwrap();
    let catalog = Catalog::load(&view, &quota).unwrap();
    let original = catalog.table("z_rules").unwrap();
    // The records are in name order, so z_rules is last.
    let mut record = Vec::new();
    let keep = |bytes: &[u8]| {
        record = bytes.to_vec();
        Ok(())
    };
    view.each_schema(keep).unwrap();
    drop(view);
    assert!(record.len() > 200, "a record of {} bytes", record.len());
    // What `schema` reads once the store alone has written this record for `z_rules`.
    let load_with = |record: Vec<u8>| {
        let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
        changes.put_schema("z_rules", record).expect("stage");
        let _ = store.commit(changes).expect("commit the record");
        Catalog::load(&store.view().expect("the newest commit"), &quota)
    };
    let splice =
        |at: usize, len: usize, to: &[u8]| [&record[..at], to, &record[at + len..]].concat();
    let locate = |pattern: &[u8]| {
        let mut matches = record
            .windows(pattern.len())
            .enumerate()
            .filter(|(_, window)| *window == pattern);
        let start = matches.next().expect("pattern in record").0;
        assert!(matches.next().is_none(), "{pattern:?} twice");
        start + pattern.len() - 1
    };
    let last = |pattern: &[u8], byte| splice(locate(pattern), 1, &[byte]);
    let default_at = locate(b"doc\x04\0\0\0\0\x01\0\0\x01\x01\x04");
    let default = |bytes: &[u8]| splice(default_at, 11, bytes);
    let dimension = |n: u32| splice(locate(b"v\x08\x04\0\0\0") - 3, 4, &n.to_le_bytes());
    let real = locate(b"confidence\x01\0\0\0\0\x01\0\0\x01\x01\x03") + 1;
    let infinity = f64::INFINITY.to_le_bytes();
    let json = b"\x07\x07\0\0\0\0\0\0\0{\"x\":0}";
    let vector = b"\x08\x04\0\0\0\0\0\0\0\0\0\x80\x3f";
    let reduced = b"\x88\x01\0\0\0\0\0\0\0\0\0\x80\x3f\x01";
    let partition = b"v\x01\0\0\0\x0a\0\0\0context_id";
    let state = b"\0\x01\x06\0\0\0status";
    let status = b"status\x02\0\0\0\0\0\0\0\x01\x01\x04";
    let fields = [
        ("JSON literal default", default(json)),
        ("vector literal default", default(vector)),
        ("reduced vector literal default", default(reduced)),
        ("zero vector dimensions", dimension(0)),
        ("vector dimensions over the limit", dimension(65_537)),
        ("infinite real default", splice(real, 8, &infinity)),
        ("next schema version", splice(0, 1, &[record[0] + 1])),
        ("schema version 255", splice(0, 1, &[0xFF])),
        ("unknown PARTITION_KEY column", last(partition, b'x')),
        ("unknown STATE MACHINE column", last(state, b'x')),
        ("wrong text default type", last(status, 6)),
    ];
    type Damage = fn(&mut Table);
    let rules: [(&str, Damage); 4] = [
        ("missing retention column", |t| t.rules.retain_since = None),
        ("reserved vector ID", |t| t.vectors[0].id.0 = u32::MAX),
        ("reserved index ID", |t| t.index_ids[0].0 = u32::MAX),
        ("reserved count ID", |t| t.rules.counts[0].id.0 = u32::MAX),
    ];
    let rules = rules.map(|(what, damage)| {
        let mut table = original.clone();
        damage(&mut table);
        (what, super::record::encode(&mut table))
    });
    let check = |what, at, bytes, must_fail: bool| match load_with(bytes) {
        Err(Error::StoreCorrupted { path, reason }) => {
            assert_eq!(path, folder, "{what} ({at})");
            assert!(!reason.to_string().is_empty(), "{what} ({at})");
            true
        }
        Ok(catalog) if !must_fail => {
            for table in catalog.tables() {
                let sql = render::declaration(table);
                assert!(sql.starts_with("CREATE TABLE "), "{what} ({at}): {sql}");
            }
            false
        }
        Err(other) => panic!("{what} ({at}) was read as {other:?}"),
        Ok(_) => panic!("{what} ({at}) was read as tables"),
    };
    for (at, (what, bytes)) in fields.into_iter().chain(rules).enumerate() {
        check(what, at, bytes, true);
    }
    for at in 0..record.len() {
        check("truncated record", at, record[..at].to_vec(), true);
    }
    let mut damaged = false;
    for at in 0..record.len() {
        damaged |= check("byte set to 255", at, splice(at, 1, &[0xFF]), false);
    }
    assert!(damaged, "no byte set to 255 caused damage");
    let view = store.view().unwrap();
    for bytes in [&[1, 255][..], &[0, 1][..]] {
        let mut held = quota.lease(0, "schema damage fixture").expect("a lease");
        let mut cover = quota.peak_lease("schema damage fixture").expect("a cover");
        let decoded = super::record::decode_named(bytes, &view, &mut held, &mut cover);
        assert!(matches!(decoded, Err(Error::StoreCorrupted { .. })));
    }
    drop((view, store));
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

#[test]
fn the_index_clauses_of_a_vector_column_give_the_numbers_in_force() {
    use super::{Compaction, Quantization, VectorColumn};
    use crate::store::VectorId;
    assert!(Database::declared_table("CREATE TABLE t (v VECTOR(65536))").is_ok());
    assert!(matches!(
        Database::declared_table("CREATE TABLE t (v VECTOR(65537))"),
        Err(Error::InvalidVectorOption { index, option:"VECTOR dimensions", value,.. }) if index.table=="t" && index.column=="v" && value=="65537"
    ));
    let column = |id, indexing_threshold, compaction, quantization| VectorColumn {
        id: VectorId(id),
        column: format!("v{id}"),
        partition_key: Vec::new(),
        max_partitions: None,
        search_mode: None,
        indexing_threshold,
        probes: None,
        compaction,
        quantization,
    };
    let percent = |change, tombstone| Some(Compaction::Percent { change, tombstone });
    let vectors = [
        column(0, None, None, Quantization::F32),
        column(1, Some(1000), Some(Compaction::None), Quantization::Sq8),
        column(
            2,
            Some(u64::MAX),
            percent(Some(50), None),
            Quantization::F32,
        ),
        column(3, Some(1), percent(None, Some(100)), Quantization::Sq8),
        column(4, Some(50), percent(Some(1), Some(2)), Quantization::F32),
    ];
    // The size from which the column is grouped, the size from which a partition of it is,
    // and the two shares at which a partition is grouped again.
    let in_force: Vec<_> = vectors
        .iter()
        .map(|vector| {
            (
                vector.effective_indexing_threshold(),
                vector.grouped_from(),
                vector.effective_compaction(),
            )
        })
        .collect();
    assert_eq!(
        in_force,
        [
            (100_000, 1000, Some((20, 10))),
            (1000, 10, None),
            (u64::MAX, u64::MAX / 100, Some((50, 10))),
            (1, 1, Some((20, 100))),
            (50, 1, Some((1, 2))),
        ]
    );
}

#[test]
fn dropping_a_vector_column_leaves_no_record_of_any_kind_for_it() {
    use crate::store::VectorRecord::*;
    use crate::store::{Key, Read, VectorNumber};
    let folder = folder("drop-vector-records");
    declare(
        &folder,
        &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, \
             v VECTOR(4) PARTITION_KEY (ctx) INDEXING_THRESHOLD 1000)",
            "INSERT INTO t VALUES (1, 1, [1.0, 0.0, 0.0, 0.0])",
        ],
    );
    let before = table(&folder, "t");
    let (table_id, id) = (before.id, before.vectors[0].id);
    // One record of every kind the vector part keeps for the column, as sealing and building
    // an index leave them; each is the place the check scans from. The row's insert wrote the
    // partition record as the engine encodes it, which every open reads; the rest are staged.
    let tuple = Key::from_values(&[crate::Value::Int64(1)], &[]).unwrap();
    let row = Key::from_bytes(&[1]);
    let records = [
        Partition(id, &tuple),
        Pending(id, 1, &row),
        Block(id, 1, 0),
        Ivf(id, 2),
        Centroids(id, 2, 0),
        Build(id, 1),
        Assigned(id, 2, 0),
        Binary(id, 1, 0),
        Mean(id, 1),
        Departed(id, 1, &row),
        SlotPlaces(id, 1, &row),
    ];
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    {
        let store = writable(&folder, &quota);
        let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
        for record in &records[1..] {
            changes.put_vector(*record, vec![0; 8]).expect("stage");
        }
        changes
            .put_vector_number(VectorNumber::Partitions(id), u64::MAX)
            .unwrap();
        let _ = store.commit(changes).expect("commit the records");
    }
    let db = open(&folder);
    let tx = db.transaction().unwrap();
    assert!(matches!(
        tx.execute("INSERT INTO t VALUES (2, 2, [1.0, 0.0, 0.0, 0.0])", &HashMap::new()),
        Err(Error::StoreCorrupted { path, reason })
            if path == folder && reason == crate::Damage::VectorCount
    ));
    tx.rollback();
    db.close().unwrap();
    declare(&folder, &["ALTER TABLE t DROP COLUMN v"]);
    let store = writable(&folder, &quota);
    let view = store.view().expect("the newest commit");
    let mut left = Vec::new();
    for start in records {
        let kind = format!("{start:?}");
        let mine = format!("{}({id:?},", &kind[..kind.find('(').expect("a kind")]);
        view.vectors(start, &mut |record, _| {
            let name = format!("{record:?}");
            let ours = name.starts_with(&mine);
            if ours {
                left.push(name);
            }
            Ok(ours)
        })
        .expect("scan");
    }
    assert!(
        left.is_empty(),
        "a dropped column keeps nothing in the vector part, yet these records remain: {left:?}"
    );
    drop((view, store));
    // Removing a declaration retires its number, even after close and reopen.
    declare(&folder, &["DROP TABLE t"]);
    declare(&folder, &["CREATE TABLE next (id INTEGER PRIMARY KEY)"]);
    assert_ne!(
        table(&folder, "next").id,
        table_id,
        "a dropped table's number is never reused"
    );
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

#[test]
fn all_prefixes_keeps_a_list_that_two_indexes_share_once() {
    let folder = folder("prefix-lists");
    declare(
        &folder,
        &[
            "CREATE TABLE r (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, \
             UNIQUE (a, b, id)) MAINTAIN COUNT ALL PREFIXES",
            "CREATE INDEX r_by_ac ON r (a, c)",
        ],
    );
    assert_eq!(
        table(&folder, "r").rules.counts.len(),
        3,
        "(a) once, (a, b), (a, c)"
    );
}
