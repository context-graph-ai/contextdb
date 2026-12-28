use super::*;

// ---- damage in a built store, through the public calls ----

pub(super) const BUILT: usize = 16;

/// Row `n` of a built store: one of eight directions at right angles, moved a little.
pub(super) fn gathered(n: u64) -> Vec<f32> {
    let moved = vector(n, BUILT);
    let direction = (n % 8) as usize;
    let lifted = |at: usize| f32::from(u8::from(at / 2 == direction));
    (0..BUILT).map(|at| lifted(at) + 0.05 * moved[at]).collect()
}

pub(crate) fn fresh(test: &str) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("contextdb-{test}-{}", std::process::id()));
    if folder.exists() {
        std::fs::remove_dir_all(&folder).expect("clear the folder an earlier run left");
    }
    folder
}

pub(super) fn insert_gathered(db: &Database, ids: std::ops::RangeInclusive<u64>) {
    let tx = db.transaction().expect("begin");
    for id in ids {
        tx.execute(
            "INSERT INTO docs (id, v) VALUES ($id, $v)",
            &crate::params! { "id" => id as i64, "v" => gathered(id) },
        )
        .expect("insert a row");
    }
    tx.commit().expect("commit");
}

/// Opens the store in a folder with every maintenance cycle left to the test.
pub(super) fn opened(folder: &Path) -> Database {
    let mut options = crate::DatabaseOpenOptions::default();
    options.hold_background_work();
    Database::open_with_options(folder, options).expect("open the store")
}

/// Whether the one partition, with its build's phase (`None` with no build), is as wanted.
type Reached = fn(&Partition, Option<Phase>) -> bool;

/// The IVF of 45 groups is in force and no build is under way.
pub(super) const IN_FORCE: Reached = |entry, phase| entry.ivf.is_some() && phase.is_none();

/// A 2,000-vector store advanced to the requested maintenance state.
pub(super) fn a_store_with_vectors(test: &str, reached: Reached) -> (PathBuf, Database) {
    let (folder, db) = vectors_for_damage(test, 2000);
    let db = advance_to(&folder, db, reached);
    (folder, db)
}

pub(super) fn vectors_for_damage(test: &str, count: u64) -> (PathBuf, Database) {
    let folder = fresh(test);
    let db = opened(&folder);
    let threshold = if count == 0 {
        String::new()
    } else {
        format!(" INDEXING_THRESHOLD {}", count.min(1000))
    };
    let table =
        format!("CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, v VECTOR(16){threshold})");
    db.execute(&table, &HashMap::new()).expect("declare");
    insert_gathered(&db, 1..=count);
    (folder, db)
}

pub(super) fn advance_to(folder: &Path, mut db: Database, reached: Reached) -> Database {
    db.execute("SET UNINDEXED_VECTOR_LIMIT 1", &HashMap::new())
        .unwrap();
    for cycle in 1..=40 {
        db.step_background_work().expect("discover due builds");
        db.step_background_work().expect("step each build");
        let (store, quota, column, entry) = beneath(folder, db);
        let view = store.view().expect("the newest commit");
        let held = &mut quota.lease(0, "query").expect("a lease");
        let build = Build::read(&view, column, entry.number, BUILT, held).expect("read the build");
        let now = reached(&entry, build.map(|build| build.phase));
        drop((view, store));
        db = opened(folder);
        if now {
            return db;
        }
        assert!(cycle < 40, "40 cycles and the partition is at {entry:?}");
    }
    unreachable!("the loop returns or fails")
}

/// The first record of the kind of `from` that the column of `from` keeps, with its value.
pub(super) fn first_record(
    view: &View,
    from: VectorRecord<'static>,
) -> (VectorRecord<'static>, Vec<u8>) {
    let mut found = None;
    view.vectors(from, &mut |record, value| {
        let record = match record {
            VectorRecord::Block(c, n, at) => VectorRecord::Block(c, n, at),
            VectorRecord::Ivf(c, n) => VectorRecord::Ivf(c, n),
            VectorRecord::Mean(c, n) => VectorRecord::Mean(c, n),
            VectorRecord::Centroids(c, n, at) => VectorRecord::Centroids(c, n, at),
            VectorRecord::Binary(c, n, at) => VectorRecord::Binary(c, n, at),
            VectorRecord::Assigned(c, n, at) => VectorRecord::Assigned(c, n, at),
            other => panic!("looked for {from:?} and the next record is {other:?}"),
        };
        found = Some((record, value.to_vec()));
        Ok(false)
    })
    .expect("read the records");
    let (record, value) = found.unwrap_or_else(|| panic!("no record from {from:?} on"));
    assert_eq!(
        std::mem::discriminant(&record),
        std::mem::discriminant(&from),
        "the first record from {from:?} on"
    );
    (record, value)
}

/// Closes the store, changes the first record from `from` on with `damage`, and opens it.
pub(super) fn damaged(
    folder: &Path,
    db: Database,
    from: fn(VectorId) -> VectorRecord<'static>,
    damage: fn(&mut Vec<u8>),
) -> Database {
    // So that the check's word on the damaged store is the damage's, not a store it never passes.
    db.verify().expect("the check passes the sound built store");
    let (store, quota, column, _) = beneath(folder, db);
    let view = store.view().expect("the newest commit");
    let (record, mut value) = first_record(&view, from(column));
    damage(&mut value);
    drop(view);
    put(&store, &quota, record, value);
    drop(store);
    opened(folder)
}

/// The ids a search of ten returns under this mode.
pub(super) fn ten(db: &Database, mode: &str) -> crate::types::Result<Vec<Value>> {
    let sql = format!(
        "SELECT id, v <=> $q AS distance FROM docs ORDER BY distance USE VECTOR {mode} LIMIT 10"
    );
    let result = db.execute(&sql, &crate::params! { "q" => gathered(40_003) })?;
    Ok(result.rows().iter().map(|row| row[0].clone()).collect())
}

/// Closes the store and opens it as these tests write to it: the store, its quota, the
/// column of `docs.v` and the entry of its one partition.
pub(super) fn beneath(folder: &Path, db: Database) -> (Store, Quota, VectorId, Partition) {
    db.close().expect("close");
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open the store");
    let view = store.view().expect("the newest commit");
    let catalog = Catalog::load(&view, &quota).expect("the tables");
    let declared = &catalog.table("docs").expect("the table").vectors[0];
    let column = declared.id;
    let none = Key::from_values(&[], &[]).expect("the key of no values");
    let entry = partition::find(&view, declared, &none).expect("read the partition");
    drop(view);
    (store, quota, column, entry.expect("the one partition"))
}

/// The build the one partition of a store is making, read as [`beneath`] opens the store.
pub(super) fn build_under_way(
    store: &Store,
    column: VectorId,
    entry: &Partition,
    held: &mut Lease,
) -> Build {
    let view = store.view().expect("the newest commit");
    let build = Build::read(&view, column, entry.number, BUILT, held).expect("read the build");
    build.expect("a build under way")
}

/// How many records of the kind of `from` the column of `from` keeps, from `from` on.
pub(super) fn records_from(view: &View, from: VectorRecord<'_>) -> usize {
    let column = |record: VectorRecord<'_>| match record {
        VectorRecord::Partition(column, _)
        | VectorRecord::Pending(column, ..)
        | VectorRecord::Block(column, ..)
        | VectorRecord::Ivf(column, _)
        | VectorRecord::Centroids(column, ..)
        | VectorRecord::Build(column, _)
        | VectorRecord::Assigned(column, ..)
        | VectorRecord::Binary(column, ..)
        | VectorRecord::Mean(column, _)
        | VectorRecord::Departed(column, ..)
        | VectorRecord::SlotPlaces(column, ..) => column,
    };
    let mut count = 0;
    view.vectors(from, &mut |record, _| {
        let same = std::mem::discriminant(&record) == std::mem::discriminant(&from)
            && column(record) == column(from);
        count += usize::from(same);
        Ok(same)
    })
    .expect("read the records");
    count
}

/// The one partition of `docs.v` as SHOW gives it: its maintenance state and the reason.
pub(super) fn maintenance_shown(db: &Database, state: &str) -> [Value; 2] {
    let shown = db
        .execute("SHOW VECTOR_PARTITIONS FOR docs.v", &HashMap::new())
        .unwrap_or_else(|told| panic!("{state}: SHOW answers beside a damaged build: {told:?}"));
    ["maintenance_state", "maintenance_reason"].map(|field| {
        let at = shown.columns().iter().position(|column| column == field);
        shown.rows()[0][at.expect("a field of SHOW")].clone()
    })
}

/// Closes the store: how many slots its `SlotPlaces` records note in blocks the partition keeps
/// no more, and how many `Departed` records the column keeps.
pub(super) fn loose(folder: &Path, db: Database) -> (usize, usize) {
    let (store, _, column, p) = beneath(folder, db);
    let (view, none, mut loose) = (store.view().unwrap(), Key::from_bytes(&[]), 0);
    let live = |&[under, block, _]: &[u32; 3]| {
        (under == p.number && block >= p.ungrouped_start)
            || p.ivf.is_some_and(|g| g.number == under)
    };
    let slots = VectorRecord::SlotPlaces(column, p.number, &none);
    let ours = |r: &VectorRecord| matches!(r, VectorRecord::SlotPlaces(c, n, _) if (*c, *n) == (column, p.number));
    view.vectors(slots, &mut |record, value| {
        loose +=
            usize::from(ours(&record)) * partition::slot_places(value).filter(|s| !live(s)).count();
        Ok(ours(&record))
    })
    .unwrap();
    (
        loose,
        records_from(&view, VectorRecord::Departed(column, 0, &none)),
    )
}

/// Damaged fixtures use real saved maintenance checkpoints or standalone records.
type RecordFrom = fn(VectorId) -> VectorRecord<'static>;
pub(super) enum Damage {
    Alone(Kind, Vec<u8>),
    Tuple,
    NoVector(i64),
    Reduced(f32, i8),
    Live,
    Header(bool, usize, f32),
    Named(u8),
    Built(&'static str, RecordFrom, fn(&mut Vec<u8>)),
    Building(&'static str, fn(Build) -> Build),
    Place(&'static str, RecordFrom, Option<u32>),
    Left(&'static str, usize),
}

/// The record a [`Damage::Alone`] is, and for centroids how many groups it is read as.
#[derive(Clone, Copy)]
pub(super) enum Kind {
    Partition,
    Ivf,
    Centroids(u32),
    Mean,
    Build,
}

/// Sound stores saved once, with one vector except where binary codes and two nonempty
/// groups need three. Each damaged case gets its own copy of a closed data file.
pub(super) fn damage_stores() -> HashMap<&'static str, Vec<u8>> {
    let mut saved = HashMap::new();
    for count in [0, 1, 3, 2000] {
        let states: &[&str] = match count {
            0 => &["pending", "later-pending"],
            1 => &["begun", "assigned", "left-building", "left-sweeping"],
            3 => &["packed", "width", "switch", "built", "sparse-sweeping"],
            _ => &["training"],
        };
        let (folder, mut db) = vectors_for_damage(&format!("damage-source-{count}"), count);
        for (at, &name) in states.iter().enumerate() {
            if count == 0 {
                insert_gathered(&db, at as u64 + 1..=at as u64 + 1);
            } else {
                if name == "sparse-sweeping" {
                    let moved = crate::params! { "v" => gathered(50_000) };
                    let left = db.execute("UPDATE docs SET v = $v WHERE id > 1", &moved);
                    left.expect("leave one packed slot of the two groups");
                }
                if name == "left-building" {
                    db = advance_to(&folder, db, IN_FORCE);
                    db.execute(
                        "UPDATE docs SET v = $v WHERE id = 1",
                        &crate::params! { "v" => gathered(50_000) },
                    )
                    .expect("leave one stale slot");
                }
                let reached: Reached = match name {
                    "begun" | "left-building" => {
                        |_, p| matches!(p, Some(Phase::Assign { next: 0 }))
                    }
                    "training" => |_, p| matches!(p, Some(Phase::Train { round: 1 })),
                    "assigned" => |_, p| matches!(p, Some(Phase::WriteGroups { group: 0 })),
                    "packed" => |_, p| matches!(p, Some(Phase::MeasureGap { done: 0, .. })),
                    "width" => |_, p| matches!(p, Some(Phase::MeasureWidth { .. })),
                    "switch" => |_, p| matches!(p, Some(Phase::PutInForce { .. })),
                    "left-sweeping" | "sparse-sweeping" => {
                        |_, p| matches!(p, Some(Phase::RemoveDeparted { .. }))
                    }
                    _ => IN_FORCE,
                };
                db = advance_to(&folder, db, reached);
            }
            if matches!(name, "assigned" | "built") {
                db.verify()
                    .expect("the sound checkpoint passes verification");
                if name == "built" {
                    assert_eq!(ten(&db, "INDEXED").unwrap().len(), 3);
                }
            }
            db.close().expect("close");
            let bytes = std::fs::read(folder.join("data")).expect("save the state");
            saved.insert(name, bytes);
            db = opened(&folder);
        }
        db.close().expect("close");
        std::fs::remove_dir_all(folder).expect("remove the source");
    }
    saved
}

/// Runs a step, checking that a refusal leaves no staged records or memory charge.
fn staged(store: &Store, quota: &Quota, stage: StageWith) -> crate::types::Result<()> {
    let view = store.view().expect("the newest commit");
    let mut changes = ChangeSet::new(view.clone(), quota).expect("a change set");
    let counted = quota.used();
    let given =
        Catalog::load(&view, quota).and_then(|catalog| stage(&mut changes, &catalog, quota));
    assert!(
        given.is_ok() || changes.is_empty(),
        "the refusal left records staged"
    );
    // A refusal before any write holds nothing; after its first write this transaction
    // retains exactly the drain workspace, including when its staged records rewind.
    let held = quota.used() - counted;
    assert!(
        given.is_ok() || [0, crate::store::DRAIN_BYTES as u64].contains(&held),
        "memory counted after the refusal beyond the transaction's drain workspace"
    );
    drop(changes);
    assert_eq!(
        quota.used(),
        counted,
        "abort releases the transaction's workspace"
    );
    given
}

type StageWith<'a> = &'a dyn Fn(&mut ChangeSet, &Catalog, &Quota) -> crate::types::Result<()>;

type Paths = Vec<(&'static str, crate::types::Result<()>)>;

/// Each path's answer after changing one record in its own copy of a sound store.
pub(super) fn met(test: &str, damage: Damage, saved: &HashMap<&str, Vec<u8>>) -> (PathBuf, Paths) {
    let state = match &damage {
        Damage::Alone(..) => None,
        Damage::Tuple | Damage::Live => Some("built"),
        Damage::NoVector(2) => Some("later-pending"),
        Damage::Header(true, ..) => Some("built"),
        Damage::NoVector(_)
        | Damage::Named(_)
        | Damage::Reduced(..)
        | Damage::Header(false, ..) => Some("pending"),
        Damage::Built(state, ..)
        | Damage::Building(state, _)
        | Damage::Left(state, _)
        | Damage::Place(state, ..) => Some(*state),
    };
    let folder = fresh(test);
    if let Some(state) = state {
        std::fs::create_dir(&folder).expect("a case's folder");
        std::fs::write(folder.join("data"), &saved[state]).expect("copy the sound state");
    }
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(&folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open");
    let view = store.view().expect("the newest commit");
    let catalog = Catalog::load(&view, &quota).expect("tables");
    let cycle: StageWith = &|changes, catalog, quota| {
        let c = &catalog.table("docs").unwrap().vectors[0];
        let mut held = quota.lease(262080, "maintenance")?;
        let pending = changes.vector_number(crate::store::VectorNumber::Pending)?;
        let dimension = catalog.table("docs").unwrap().dimension(c).get();
        let mut first = None;
        crate::vector::partition::for_each(&*changes, c, None, &mut |tuple, p| {
            first = Some((tuple.clone(), p));
            Ok(false)
        })?;
        if let Some((tuple, p)) = first {
            let of = (c, dimension);
            crate::vector::ungrouped_blocks::write_pending(
                changes,
                of,
                (&tuple, p),
                &mut held,
                4096,
                pending,
            )?;
        }
        Ok(())
    };
    let given = match damage {
        Damage::Tuple | Damage::Live => {
            let declared = &catalog.table("docs").unwrap().vectors[0];
            let empty = Key::from_values(&[], &[]).unwrap();
            let mut p = partition::find(&view, declared, &empty).unwrap().unwrap();
            let tuple = if matches!(damage, Damage::Live) {
                p.live = u64::MAX;
                empty
            } else {
                key(1)
            };
            put(
                &store,
                &quota,
                VectorRecord::Partition(declared.id, &tuple),
                p.encode(),
            );
            vec![]
        }
        Damage::Alone(kind, bytes) => {
            let (tuple, number) = (key(1), GROUPED.number);
            let record = match kind {
                Kind::Partition => VectorRecord::Partition(COLUMN, &tuple),
                Kind::Ivf => VectorRecord::Ivf(COLUMN, number),
                Kind::Centroids(_) => VectorRecord::Centroids(COLUMN, number, 0),
                Kind::Mean => VectorRecord::Mean(COLUMN, number),
                Kind::Build => VectorRecord::Build(COLUMN, number),
            };
            if !bytes.is_empty() {
                put(&store, &quota, record, bytes);
            }
            let view = store.view().expect("the newest commit");
            let held = &mut quota.lease(0, "query").expect("a lease");
            let declared = crate::schema::VectorColumn {
                id: COLUMN,
                column: "v".into(),
                partition_key: vec!["ctx".into()],
                max_partitions: None,
                search_mode: None,
                indexing_threshold: None,
                probes: None,
                compaction: None,
                quantization: Default::default(),
            };
            let read = match kind {
                Kind::Partition => partition::find(&view, &declared, &tuple).map(drop),
                Kind::Ivf => Ivf::read(&view, COLUMN, GROUPED, held).map(drop),
                Kind::Centroids(groups) => {
                    centroids(&view, COLUMN, number, groups, 16, held).map(drop)
                }
                Kind::Mean => mean(&view, COLUMN, number, 16, held).map(drop),
                Kind::Build => Build::read(&view, COLUMN, number, BUILT, held).map(drop),
            };
            vec![("its reader", read)]
        }
        Damage::NoVector(_) | Damage::Reduced(..) => {
            let table = catalog.table("docs").unwrap().id;
            let (id, value, compact) = match damage {
                Damage::NoVector(id) => (id, Value::Null, vec![]),
                Damage::Reduced(scale, code) => {
                    let compact = crate::store::Compact {
                        at: 2,
                        scale,
                        codes: vec![code; BUILT],
                    };
                    (1, Value::Vector(gathered(1)), vec![compact])
                }
                _ => unreachable!(),
            };
            let mut changes = ChangeSet::new(view, &quota).unwrap();
            let row = [Value::Int64(id), Value::Null, value]
                .map(Cell::Here)
                .to_vec();
            changes
                .put_row(table, key(id), row, compact, false, false)
                .unwrap();
            let _ = store.commit(changes).unwrap();
            Vec::new()
        }
        Damage::Header(sealed, at, number) => {
            let declared = &catalog.table("docs").unwrap().vectors[0];
            let tuple = Key::from_values(&[], &[]).unwrap();
            let p = partition::find(&view, declared, &tuple).unwrap().unwrap();
            let key = key(1);
            let record = if sealed {
                VectorRecord::Block(declared.id, p.ivf.unwrap().number, 0)
            } else {
                VectorRecord::Pending(declared.id, p.number, &key)
            };
            let mut bytes = partition::kept(&view, record, <[u8]>::to_vec)
                .unwrap()
                .unwrap();
            bytes[at..at + 4].copy_from_slice(&number.to_le_bytes());
            put(&store, &quota, record, bytes);
            let sealing = (!sealed).then(|| ("sealing", staged(&store, &quota, cycle)));
            drop((view, store));
            let db = opened(&folder);
            std::iter::once(("an EXACT search", ten(&db, "EXACT").map(drop)))
                .chain(sealing)
                .collect()
        }
        Damage::Named(column) => {
            let table = catalog.table("docs").expect("docs").id;
            let mut record = None;
            view.each_schema(|bytes| {
                if record.is_none() {
                    record = Some(bytes.to_vec());
                }
                Ok(())
            })
            .expect("the schema records");
            let mut record = record.expect("the table's record");
            // The VECTOR entry names `v`, followed by six zero bytes for its undeclared policies.
            // The column declaration also names `v`, but is followed by its nonzero type.
            let entry = [1, 0, 0, 0, b'v', 0, 0, 0, 0, 0, 0];
            let found = (0..record.len()).filter(|at| record[*at..].starts_with(&entry));
            let [at] = found.collect::<Vec<_>>()[..] else {
                panic!("one VECTOR entry for `v`")
            };
            record[at + 4] = column;
            let mut changes = ChangeSet::new(view, &quota).expect("a change set");
            changes.put_schema("docs", record).expect("stage");
            let _ = store.commit(changes).expect("commit the damage");
            let write: StageWith = &|changes, catalog, quota| {
                let key = Key::from_values(&[Value::Int64(2)], &[]).expect("a key");
                let (id, n) = (Value::Int64(2), Value::Int64(20));
                let cells = [id, n, Value::Vector(gathered(2))].map(Cell::Here).to_vec();
                changes.put_row(table, key, cells, Vec::new(), true, true)?;
                let totals = super::super::Totals::load(changes.base(), catalog)?;
                stage_records(changes, catalog, quota, &totals).map(drop)
            };
            vec![
                ("a write", staged(&store, &quota, write)),
                ("a cycle", staged(&store, &quota, cycle)),
            ]
        }
        damage => {
            let declared = &catalog.table("docs").expect("docs").vectors[0];
            let column = declared.id;
            let none = Key::from_values(&[], &[]).expect("the partition key");
            let entry = partition::find(&view, declared, &none)
                .expect("read the partition")
                .expect("one partition");
            let left = matches!(damage, Damage::Left(..));
            let building = matches!(damage, Damage::Building(..));
            let mut check_only = matches!(&damage, Damage::Built(_, from, _) if matches!(from(column), VectorRecord::Block(..)));
            match damage {
                Damage::Built(_, from, change) => {
                    let (record, mut value) = first_record(&view, from(column));
                    check_only |= matches!(record, VectorRecord::Mean(..));
                    change(&mut value);
                    put(&store, &quota, record, value);
                }
                Damage::Place(_, from, place) => {
                    let (record, value) = first_record(&view, from(column));
                    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
                    changes.delete_vector(record).unwrap();
                    if let VectorRecord::Block(v, n, at) = record {
                        changes
                            .delete_vector(VectorRecord::Binary(v, n, at))
                            .unwrap();
                    }
                    check_only |=
                        matches!(record, VectorRecord::Block(..) | VectorRecord::Mean(..));
                    if let Some(at) = place {
                        let moved = match record {
                            VectorRecord::Binary(v, n, _) => VectorRecord::Binary(v, n, at),
                            VectorRecord::Assigned(v, n, _) => VectorRecord::Assigned(v, n, at),
                            _ => unreachable!(),
                        };
                        changes.put_vector(moved, value).unwrap();
                    }
                    let _ = store.commit(changes).unwrap();
                }
                Damage::Building(_, change) => {
                    let held = &mut quota.lease(0, "query").expect("a lease");
                    let original = if state == Some("built") {
                        a_build(Phase::Train { round: 0 })
                    } else {
                        build_under_way(&store, column, &entry, held)
                    };
                    let build = change(original);
                    check_only |= Some(build.number) != entry.building.map(|(number, _)| number);
                    put(
                        &store,
                        &quota,
                        VectorRecord::Build(column, entry.number),
                        build.encode(),
                    );
                }
                Damage::Left(_, bytes) => {
                    let key = Key::from_values(&[Value::Int64(1)], &[]).expect("the stale row");
                    let record = VectorRecord::Departed(column, entry.number, &key);
                    put(&store, &quota, record, vec![0; bytes]);
                }
                _ => unreachable!(),
            };
            drop((view, store));
            if check_only {
                return (folder, Vec::new());
            }
            let mut db = opened(&folder);
            let given = if state == Some("built") {
                let exact = ten(&db, "EXACT").expect("EXACT reads no record of the index");
                let auto = ten(&db, "AUTO").expect("AUTO answers over a damaged index");
                assert_eq!((exact.len(), &auto), (3, &exact));
                db.close().expect("close");
                db = opened(&folder);
                ("a search USE VECTOR INDEXED", ten(&db, "INDEXED").map(drop))
            } else if building {
                // SHOW answers and names the damage, and the cycles build the index again.
                assert_eq!(
                    maintenance_shown(&db, "a changed build record"),
                    ["pending", "damaged"].map(|word| Value::Text(word.into())),
                    "SHOW says that the build is damaged and is to be made again"
                );
                let check = db.verify().map(drop);
                for _ in 0..99 {
                    db.step_background_work().unwrap();
                }
                let last = db.step_background_work().unwrap().vector;
                assert_eq!(count(last.maintenance_vectors_remaining), 0);
                assert_eq!(ten(&db, "INDEXED").unwrap(), ten(&db, "EXACT").unwrap());
                ("the whole-store check", check)
            } else {
                let path = if left { "a later step" } else { "a step" };
                let outcome = db.finish_background_work().and_then(|_| {
                    let jobs = db.maintenance_jobs()?;
                    for job in jobs.iter() {
                        if let crate::JobState::Failed(crate::Failure::Other(error)) = &job.state
                            && let Error::StoreCorrupted { path, reason } = error.as_ref()
                        {
                            return Err(Error::StoreCorrupted {
                                path: path.clone(),
                                reason: reason.clone(),
                            });
                        }
                    }
                    Ok(())
                });
                (path, outcome)
            };
            if building {
                assert_eq!(loose(&folder, db), (0, 0), "discarded build notes");
            } else {
                db.close().expect("close");
            }
            vec![given]
        }
    };
    (folder, given)
}
