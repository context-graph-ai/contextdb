//! What a handle and a transaction promise the compiler, and what a lookup does with a damaged
//! index.

use std::collections::HashMap;

use super::{Database, DatabaseOpenOptions, Transaction};
use crate::types::{Ceiling, Error, Value};

impl Transaction<'_> {
    /// What it has staged, over the moment it began at.
    pub(crate) fn staged(&self) -> std::cell::Ref<'_, crate::commit::OpenTransaction> {
        self.staged.borrow()
    }
}

impl Database {
    /// The open store under the handle.
    pub(crate) fn open_store(&self) -> std::sync::Arc<crate::commit::OpenStore> {
        (*self.opened().unwrap()).clone()
    }
}

fn shared<T: Send + Sync>() {}
fn sent<T: Send>() {}

/// No test may start a thread, so what "calls may be made from many threads" rests on is
/// checked here by the compiler.
#[test]
fn a_handle_is_shared_between_threads_and_a_transaction_moves_to_one() {
    shared::<Database<super::Full>>();
    shared::<Database<super::Scoped>>();
    shared::<crate::ReadSession>();
    sent::<Transaction<'_>>();
}

/// An index entry whose row is not in the table is damage of the store, never an empty answer:
/// a lookup through the index reads the row it names, and a row that is not there means the
/// store disagrees with itself. No public call makes such an entry, so it is staged through
/// the store's own write, as a commit of a store that was damaged would have left it.
#[test]
fn an_index_entry_with_no_row_is_refused_as_damage_by_a_lookup_through_it() {
    use crate::memory::Quota;
    use crate::schema::Catalog;
    use crate::store::{ChangeSet, Key, Store};

    let folder = crate::vector::tests::fresh("orphan-entry");
    let db = Database::open(&folder).expect("open a fresh store");
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, tag INTEGER)",
        "CREATE INDEX t_tag ON t (tag)",
        "INSERT INTO t (id, tag) VALUES (1, 7)",
    ] {
        db.execute(sql, &HashMap::new()).expect(sql);
    }
    drop(db);

    {
        let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
        let store = Store::open_for_writing(&folder, &quota, &DatabaseOpenOptions::default())
            .and_then(Store::publish_new_file)
            .expect("open the store");
        let view = store.view().expect("a view");
        let catalog = Catalog::load(&view, &quota).expect("the tables");
        let table = catalog.table("t").expect("table t");
        // Place 0 is the index behind the primary key; `t_tag` is place 1, the one `tag = 9` walks.
        let entry = table
            .entry_shape(1)
            .entry(&[Value::Int64(9)])
            .expect("an entry for tag 9");
        let absent = Key::from_values(&[Value::Int64(99)], &[]).expect("a key");
        let mut changes = ChangeSet::new(view, &quota).expect("begin");
        changes
            .put_index(table.index_ids[1], entry, absent)
            .expect("stage the entry");
        let _ = store.commit(changes).expect("commit");
    }

    let db = Database::open(&folder).expect("open the store again");
    let found = db
        .execute("SELECT id FROM t WHERE tag = 7", &HashMap::new())
        .expect("a lookup through an entry with its row");
    assert_eq!(
        found.rows(),
        [vec![Value::Int64(1)]],
        "an entry with its row is found"
    );
    let found = db.execute("SELECT id FROM t WHERE tag = 9", &HashMap::new());
    assert!(
        matches!(found, Err(Error::StoreCorrupted { .. })),
        "an index entry naming a row that is not there must be refused as damage, not skipped \
         into an empty answer: {found:?}"
    );
    // An ordered walk of the index meets the entry too, forward and backward (CDB-141).
    for order in ["", " DESC"] {
        let sql = format!("SELECT id FROM t WHERE tag >= 7 ORDER BY tag{order}");
        let found = db.execute(&sql, &HashMap::new());
        let damage = matches!(found, Err(Error::StoreCorrupted { .. }));
        assert!(damage, "{sql} gave {found:?}, not the damage");
    }
    drop(db);
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

use crate::vector::tests::report;

#[test]
fn expiry_uses_current_declarations_and_keeps_every_derived_answer_atomic() {
    use crate::{
        Clock, params,
        store::{Key, Read},
    };
    use std::{
        ops::Bound::Included,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering::SeqCst},
            mpsc,
        },
        time::{Duration, SystemTime, UNIX_EPOCH},
    };
    struct At(
        AtomicU64,
        Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    );
    impl Clock for At {
        fn now(&self) -> SystemTime {
            let gate = self.1.lock().unwrap().take();
            if let Some((entered, release)) = gate {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            UNIX_EPOCH + Duration::from_secs(self.0.load(SeqCst))
        }
    }
    let folder = crate::vector::tests::fresh("expiry-identity");
    std::fs::create_dir_all(&folder).unwrap();
    let clock = Arc::new(At(AtomicU64::new(100), Mutex::new(None)));
    let open = |storage| {
        let mut options = DatabaseOpenOptions {
            clock: Some(clock.clone()),
            storage,
            ..DatabaseOpenOptions::default()
        };
        options.hold_background_work();
        Database::open_with_options(&folder, options).unwrap()
    };
    let run = |db: &Database, sql: &str| db.execute(sql, &params! {}).unwrap();
    let edge = "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL, expires TIMESTAMP EXPIRES) RETAIN 1 SECONDS";
    let graph = "SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) WHERE a.id = '00000000-0000-0000-0000-000000000001' COLUMNS (b.id AS b_id))";
    let graph_answers = |db: &Database, present: bool| {
        let wanted = if present {
            vec![vec![Value::Uuid(crate::Uuid::from_u128(2))]]
        } else {
            vec![]
        };
        assert_eq!(run(db, graph).rows(), wanted);
        let wanted = if present {
            vec![vec![Value::Int64(1)]]
        } else {
            vec![]
        };
        assert_eq!(
            run(db, "SELECT id FROM edges WHERE edge_type = 'E'").rows(),
            wanted
        );
    };
    let parents = |db: &Database, ids: &[i64]| {
        let wanted: Vec<_> = ids.iter().map(|id| vec![Value::Int64(*id)]).collect();
        assert_eq!(
            run(db, "SELECT id FROM a_parent ORDER BY id").rows(),
            wanted
        );
        assert_eq!(
            run(db, "SELECT id FROM a_parent WHERE id >= 0 ORDER BY id").rows(),
            wanted
        );
    };
    let children = |db: &Database, first: bool| {
        let mut keys: Vec<_> = (2..=601).map(|id| vec![Value::Int64(id)]).collect();
        if first {
            keys.insert(0, vec![Value::Int64(1)]);
        }
        keys.push(vec![Value::Int64(10000)]);
        assert_eq!(run(db, "SELECT id FROM b_child ORDER BY id").rows(), keys);
        let mut wanted = if first {
            vec![vec![Value::Int64(1), Value::Int64(1)]]
        } else {
            vec![]
        };
        wanted.extend([
            vec![Value::Int64(5000), Value::Int64(600)],
            vec![Value::Int64(10000), Value::Int64(1)],
        ]);
        assert_eq!(
            run(db, "SELECT p, COUNT(*) FROM b_child GROUP BY p ORDER BY p").rows(),
            wanted
        );
    };
    let db = open(None);
    run(
        &db,
        "CREATE TABLE a_parent (id INT PRIMARY KEY, expires TIMESTAMP EXPIRES) RETAIN 1 SECONDS",
    );
    run(
        &db,
        "CREATE TABLE b_child (id INT PRIMARY KEY, p INT REFERENCES a_parent(id), expires TIMESTAMP EXPIRES, UNIQUE(p, id), UNIQUE(id, p)) RETAIN 1 SECONDS MAINTAIN COUNT(p)",
    );
    db.execute(
        "INSERT INTO a_parent VALUES (1, NULL), (2, NULL), (5000, $pin), (10000, NULL)",
        &params! {"pin"=>Value::Timestamp(i64::MAX)},
    )
    .unwrap();
    db.execute(
        "INSERT INTO b_child VALUES (1, 1, NULL), (10000, 10000, $pin)",
        &params! {"pin"=>Value::Timestamp(i64::MAX)},
    )
    .unwrap();
    let tx = db.transaction().unwrap();
    for id in 2..=601 {
        tx.execute(
            "INSERT INTO b_child VALUES ($id, 5000, $pin)",
            &params! {"id"=>id, "pin"=>Value::Timestamp(i64::MAX)},
        )
        .unwrap();
    }
    tx.commit().unwrap();
    run(&db, "CREATE INDEX parent_id ON a_parent(id)");
    run(&db, edge);
    run(&db, "CREATE INDEX edges_type ON edges(edge_type)");
    run(
        &db,
        "INSERT INTO edges VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'E', NULL)",
    );
    run(
        &db,
        "CREATE TABLE docs (id INT PRIMARY KEY, ctx TEXT NOT NULL, expires TIMESTAMP EXPIRES, v VECTOR(4) PARTITION_KEY(ctx) INDEXING_THRESHOLD 2000) RETAIN 1 SECONDS",
    );
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let load = |ids: std::ops::RangeInclusive<i64>, ctx: &str, due: bool| {
        let tx = db.transaction().unwrap();
        for id in ids {
            tx.execute("INSERT INTO docs VALUES ($id, $ctx, $e, $v)", &params! {"id"=>id, "ctx"=>ctx, "e"=>Value::Timestamp(if due && id <= 1010 {101_000} else {i64::MAX}), "v"=>vec![1.0_f32, (id % 7) as f32, (id % 11) as f32, 0.5]}).unwrap();
        }
        tx.commit().unwrap();
    };
    let drain = |db: &Database| {
        for ran in 1..=100 {
            let v = db.step_background_work().unwrap().vector;
            if v.remaining_partitions == Some(0) && v.maintenance_vectors_remaining == Some(0) {
                break;
            }
            assert!(ran < 100, "the fixture IVF drains");
        }
    };
    load(1..=10, "a", false);
    drain(&db);
    run(&db, "DELETE FROM docs WHERE id <= 2");
    load(1001..=3000, "b", true);
    drain(&db);
    parents(&db, &[1, 2, 5000, 10000]);
    children(&db, true);
    graph_answers(&db, true);
    db.verify().unwrap();
    db.close().unwrap();
    let saved = std::fs::read(folder.join("data")).unwrap();
    let restore = || std::fs::write(folder.join("data"), &saved).unwrap();
    clock.0.store(101, SeqCst);
    for action in ["extend", "drop", "replace"] {
        restore();
        let db = Arc::new(open(None));
        let (entered, seen) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        *clock.1.lock().unwrap() = Some((entered, wait));
        let (answer, result) = mpsc::channel();
        let other = db.clone();
        let thread = crate::system::launch(None, move || {
            answer.send(other.finish_background_work()).unwrap();
        })
        .unwrap();
        seen.recv().unwrap();
        match action {
            "extend" => {
                run(&db, "ALTER TABLE edges SET RETAIN 100 SECONDS");
            }
            "drop" => {
                run(&db, "DROP TABLE edges");
            }
            _ => {
                run(&db, "DROP TABLE edges");
                run(&db, edge);
                run(&db, "CREATE INDEX edges_type ON edges(edge_type)");
                db.execute("INSERT INTO edges VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'E', $past)", &params! {"past"=>Value::Timestamp(99_000)}).unwrap();
            }
        }
        release.send(()).unwrap();
        let cycle = result.recv().unwrap();
        thread.join().unwrap();
        let report = cycle.unwrap();
        if action == "drop" {
            assert!(matches!(
                db.table_meta("edges"),
                Err(Error::TableNotFound { .. })
            ));
        } else {
            graph_answers(&db, action == "extend");
        }
        parents(&db, &[5000, 10000]);
        children(&db, false);
        assert_eq!(
            (
                report.vector.remaining_partitions,
                report.vector.maintenance_vectors_remaining
            ),
            (Some(0), Some(0)),
            "expiry completes work on the exposed partition"
        );
        let shown = run(&db, "SHOW VECTOR_PARTITIONS FOR docs.v");
        assert!(
            shown
                .rows()
                .iter()
                .all(|r| r.iter().any(|v| v == &Value::Text("idle".into())))
        );
        db.verify().unwrap();
        Arc::into_inner(db)
            .expect("the last handle")
            .close()
            .unwrap();
    }
    // Isolate the dependent lookup before replaying its exact cold page in public expiry.
    restore();
    let fault = report::Fault::new("dependent-validation-sentinel");
    let db = open(fault.options(Default::default()).storage);
    let opened = db.opened().unwrap();
    let crate::commit::CommittedState { view, catalog } = opened.last_committed_state().unwrap();
    let child = catalog.table("b_child").unwrap();
    let reference = &child.rules.references[0];
    let key = Key::from_values(&[Value::Int64(10000)], &[]).unwrap();
    let needle = [
        child.index_ids[reference.index].0.to_be_bytes().as_slice(),
        key.as_bytes(),
    ]
    .concat();
    fault.clear();
    assert!(
        view.index(
            child.index_ids[reference.index],
            Included(&key),
            Included(&key),
            false
        )
        .unwrap()
        .next()
        .transpose()
        .unwrap()
        .is_some()
    );
    fault.identify(&needle);
    drop((view, catalog, opened));
    db.close().unwrap();
    restore();
    let db = open(fault.options(Default::default()).storage);
    let db = fault.refuse_cycle(db, || open(fault.options(Default::default()).storage));
    // The failed table's batch is atomic. Independent tables can already be done.
    parents(&db, &[1, 2, 5000, 10000]);
    db.verify().unwrap();
    let report = db.finish_background_work().unwrap();
    assert!(report.deferred_rows.unwrap() >= 1);
    graph_answers(&db, false);
    parents(&db, &[5000, 10000]);
    children(&db, false);
    assert_eq!(
        run(&db, "SELECT count(*) FROM docs").rows(),
        [[Value::Int64(1998)]]
    );
    assert_eq!(db.step_background_work().unwrap().expired_rows, Some(0));
    db.verify().unwrap();
    db.close().unwrap();
}
#[test]
fn a_kept_plan_is_returned_without_parsing_its_text_again() {
    let quota = crate::memory::Quota::new(Ceiling::Unlimited).unwrap();
    let plans = super::KeptPlans::new(&quota, None).unwrap();
    plans.planned("SELECT 1", &quota).unwrap();
    // A sentinel key cannot parse: only the existing hit can return the stored SELECT.
    super::locked(&plans.0).0[0].0 = "this cannot parse".into();
    assert!(matches!(
        plans.planned("this cannot parse", &quota).unwrap().0,
        crate::sql::Plan::Select(_)
    ));
}
/// The cache keeps at most 1,024 statements, and no more than the memory set aside for it holds:
/// 128 bytes for each byte of a statement's text, beside the list of 1,024 places. For a new
/// statement the oldest go, and no more of them than it needs.
#[test]
fn the_statement_cache_drops_the_oldest_at_1024_statements_and_at_its_memory() {
    let quota = crate::memory::Quota::new(Ceiling::Unlimited).unwrap();
    // Short statements under the most memory a cache is given reach the count. Statements of
    // 1,000 letters under the least of it, 1 MiB, reach the memory.
    for (limit, letters) in [(Some(1 << 30), 0), (None, 1000)] {
        let plans = super::KeptPlans::new(&quota, limit).unwrap();
        let text = |n: usize| format!("SELECT {:0>letters$}", n + 1000);
        let room = crate::memory::statement_plan_cache_bytes(limit);
        let ran = 1500;
        for n in 0..ran {
            plans.planned(&text(n), &quota).unwrap();
        }
        let guard = super::locked(&plans.0);
        let kept = &guard.0;
        let places = 1024 * size_of_val(&kept[0]) as u64;
        let held = 128 * text(0).len() as u64;
        let fit = 1024.min((room - places) / held) as usize;
        assert_eq!(
            fit == 1024,
            letters == 0,
            "each limit is met by one of the two: {fit}"
        );
        let texts: Vec<_> = kept.iter().map(|(text, ..)| text.to_string()).collect();
        let newest: Vec<_> = (ran - fit..ran).map(text).collect();
        assert!(
            texts == newest,
            "it keeps the newest {fit} of {ran} statements of {} bytes in {room} bytes, not {}",
            text(0).len(),
            texts.len()
        );
    }
}
#[test]
fn a_declaration_whose_answer_is_refused_keeps_nothing() {
    use crate::{commit::Staging, memory::Quota};
    let db = Database::open(crate::vector::tests::fresh("late-declaration")).unwrap();
    let (open, free) = (
        db.opened().unwrap(),
        Quota::new(Ceiling::Unlimited).unwrap(),
    );
    let mut staged = crate::commit::Staged::on_last_committed_state(&open).unwrap();
    let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY)";
    let plan = crate::sql::plan(crate::sql::parse(sql, &free).unwrap().0).unwrap();
    let (before, catalog) = (staged.catalog.clone(), staged.catalog.next(&free).unwrap());
    // A quota whose open cushion is all of it refuses the answer's first row.
    staged.quota = Quota::new(Ceiling::Bytes(1 << 20)).unwrap().for_statement();
    let kept = crate::commit::Declaration {
        plan,
        text: sql.into(),
        _parsing: free.lease(0, "parse").unwrap(),
        now: 0,
        effect: crate::commit::CatalogEffect::Changed,
        detached: None,
    };
    let refused = staged.keep_declaration(catalog, vec!["t_tag".into()], kept);
    assert!(matches!(refused, Err(Error::MemoryLimitExceeded { .. })));
    assert!(staged.kind == Staging::Empty && std::sync::Arc::ptr_eq(&staged.catalog, &before));
    assert!(staged.declared.is_empty());
}

/// A seek moves the sink it was asked about. When that sink is dropped and one is declared
/// again under its name before the seek holds delivery, the seek is refused and the new sink's
/// place stays where it starts; a seek asked for afterwards moves the new sink.
#[test]
fn a_seek_whose_sink_was_dropped_and_declared_again_before_it_ran_is_refused() {
    let folder = crate::vector::tests::fresh("seek-redeclared");
    let db = Database::open(&folder).expect("open a fresh store");
    let run = |sql| drop(db.execute(sql, &HashMap::new()).expect(sql));
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE made WHEN INSERT ON t",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE a EVENT made TO out",
        "INSERT INTO t VALUES (1), (2)",
    ] {
        run(sql);
    }
    let open = db.opened().expect("open");
    let asked = super::events::asked_sink(&open, "out").expect("asked");
    for sql in [
        "DROP ROUTE a",
        "DROP SINK out",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE b EVENT made TO out",
    ] {
        run(sql);
    }
    let seek = super::events::seek_declared(&open, "out", asked.as_ref(), None);
    drop(open);
    assert!(
        matches!(&seek, Err(Error::SinkNotDeclared { sink_name }) if sink_name == "out"),
        "{seek:?}"
    );
    assert_eq!(db.sink_metrics("out").expect("metrics").waiting, 0);
    db.seek_sink("out", None)
        .expect("the new sink is sent back");
    assert_eq!(db.sink_metrics("out").expect("metrics").waiting, 2);
    db.close().expect("close");
}
