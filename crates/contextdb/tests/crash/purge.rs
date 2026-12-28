use super::*;
use std::collections::BTreeMap;
use support::records::{DIM, assert_derived, grouped, id_of, key_of, number, slots, under};
use support::*;

type Records = BTreeMap<Vec<u8>, Vec<u8>>;

fn records(folder: &Path) -> Records {
    assert!(
        support::raw::no_large_values(folder),
        "erased large values remain"
    );
    support::vector_records(folder)
}

fn snapshot(db: &Database, dest: &Path) -> Records {
    db.verify().expect("all records agree after erasure");
    db.export_snapshot(dest).expect("export committed records");
    records(dest)
}

#[test]
fn purge_erases_a_partition_from_the_maintenance_report() {
    const MARKER: &str = "purge_partition_marker";
    const KEPT: &str = "kept_partition_marker";
    let in_sql = |db: &Database, marker: &str| {
        rows(db, "SHOW MAINTENANCE_JOBS")
            .iter()
            .flatten()
            .any(|value| matches!(value, Value::Text(text) if text.contains(marker)))
    };
    let observe = |db: &Database, folder: &Path, marker: &str| {
        let sql = in_sql(db, marker);
        let file = match fs::read(folder.join("jobs")) {
            Ok(bytes) => bytes
                .windows(marker.len())
                .any(|window| window == marker.as_bytes()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => panic!("read the jobs file: {error}"),
        };
        format!("SQL={sql}, jobs file={file}")
    };

    if let Some(role) = role() {
        let db = open(&role.folder);
        declare_docs(&db, 16, "PARTITION_KEY(ctx) INDEXING_THRESHOLD 20");
        run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        load_docs(&db, 1..=64, MARKER, |n| gathered(n, 16));
        load_docs(&db, 65..=128, KEPT, |n| gathered(n, 16));
        db.step_background_work().unwrap();
        for marker in [MARKER, KEPT] {
            let named = observe(&db, &role.folder, marker);
            assert_eq!(named, "SQL=true, jobs file=true", "{marker}");
        }
        run(&db, &format!("PURGE FROM docs WHERE ctx = '{MARKER}'"));
        assert_eq!(observe(&db, &role.folder, KEPT), "SQL=true, jobs file=true");
        say(observe(&db, &role.folder, MARKER));
        hear();
        return;
    }

    let folder = folder("purge-reported-partition");
    let mut child = Child::start(
        "purge::purge_erases_a_partition_from_the_maintenance_report",
        "purger",
        &folder,
    );
    let after_purge = child.line().expect("observations after PURGE returned");
    child.kill();
    let db = open(&folder);
    let after_reopen = observe(&db, &folder, MARKER);
    let kept = format!("SELECT COUNT(*) FROM docs WHERE ctx = '{KEPT}'");
    assert_eq!(int(&db, &kept), 64);
    assert_eq!(
        [after_purge.as_str(), after_reopen.as_str()],
        ["SQL=false, jobs file=false"; 2],
        "presence of {MARKER} after PURGE returned and after kill and reopen, respectively"
    );
}

#[test]
fn a_purge_leaves_no_copy_in_either_commit_slot() {
    if let Some(role) = role() {
        let db = open(&role.folder);
        run(&db, "PURGE FROM docs");
        say("purged");
        hear(); // killed without a close that could replace the older commit slot
        return;
    }
    // Recovery must select the older slot after the newest slot's checksum is damaged.
    let test = "purge::a_purge_leaves_no_copy_in_either_commit_slot";
    let folder = store_with_vectors("purge-two-slots", 20, 21..=25);
    let mut child = Child::start(test, "purger", &folder);
    child.expect("purged");
    child.kill();
    let file = folder.join("data");
    let mut bytes = fs::read(&file).unwrap();
    let newest = 64 + usize::from(bytes[9] & 1) * 128;
    bytes[newest + 112] ^= 1;
    fs::write(&file, bytes).unwrap();
    let db = open(&folder);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM docs"), 0);
    let copy = folder.join("export");
    assert!(
        snapshot(&db, &copy).is_empty(),
        "vector records survive recovery"
    );
    assert_eq!(int(&open(&copy), "SELECT COUNT(*) FROM docs"), 0);

    for (held, zero) in [(true, true), (true, false), (false, false)] {
        let folder = support::folder(&format!("purge-derived-{held}-{zero}"));
        let mut db = open(&folder);
        declare_docs(&db, DIM, "PARTITION_KEY(ctx) INDEXING_THRESHOLD 1000");
        load_docs(&db, 1..=2000, "a", |n| {
            let mut v = gathered(n, DIM);
            if zero && n == 1 {
                v.fill(0.0);
            }
            v
        });
        load_docs(&db, 20000..=21999, "d", |n| gathered(n, DIM));
        for p in 0..130 {
            load_docs(
                &db,
                30000 + 2 * p..=30001 + 2 * p,
                &format!("z{p:03}"),
                |n| gathered(n, DIM),
            );
        }
        index_all(&db);
        let original = snapshot(&db, &folder.join("original"));
        let (group_blocks, centres, members) = grouped(&original);
        assert!(centres[0].iter().any(|x| *x != 0.0));
        // The zero-vector row survives; its centre must lose the erased direction.
        let mut erased: BTreeSet<i64> = members
            .iter()
            .filter(|(k, _, g)| *g == 0 && (!zero || id_of(k) != 1))
            .map(|(k, _, _)| id_of(k))
            .collect();
        erased.insert(id_of(&members.iter().find(|(_, _, g)| *g == 1).unwrap().0));
        let changed = *erased.first().unwrap();
        db.execute(
            "UPDATE docs SET v = $v WHERE id = $id",
            &params! { "id" => changed, "v" => vector(9000, DIM) },
        )
        .unwrap();
        let neighbours: Vec<_> = members
            .iter()
            .map(|(k, _, _)| id_of(k))
            .filter(|id| *id != 1 && !erased.contains(id))
            .take(2)
            .collect();
        for (id, ctx) in [
            (neighbours[0], "d"),
            (neighbours[0], "e"),
            (neighbours[1], "d"),
            (changed, "b"),
            (changed, "c"),
        ] {
            run(&db, &format!("UPDATE docs SET ctx='{ctx}' WHERE id={id}"));
            index_all(&db);
        }
        run(&db, &format!("UPDATE docs SET v=NULL WHERE id={changed}"));
        load_docs(&db, 2001..=11000, "a", |n| gathered(n, DIM));
        load_docs(&db, 40000..=48999, "d", |n| gathered(n, DIM));
        erased.extend([2001, 30258]);
        let mut before = Records::new();
        // Every vector is due, and one step at a time stops with both partitions' builds under way.
        run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
        for cycle in 0..80 {
            db.step_background_work().unwrap();
            before = snapshot(&db, &folder.join(format!("cycle-{cycle}")));
            if before
                .keys()
                .filter(|k| k[0] == 6)
                .map(|k| under(k))
                .collect::<BTreeSet<_>>()
                .len()
                == 2
            {
                break;
            }
        }
        assert!(before.keys().any(|k| k[0] == 5), "a build is under way");
        let part =
            |ctx| &before[&[vec![1], group_blocks[0][1..5].to_vec(), vec![4, ctx, 0, 0]].concat()];
        let build = number(part(b'a'), 69) as u32;
        assert!(before.keys().any(|k| k[0] == 6 && under(k) == build));
        let (a, d) = (number(part(b'a'), 0) as u32, part(b'd'));
        assert!(before.keys().filter(|k| k[0] == 0 && under(k) == a).count() > 1);
        let (d, building) = (number(d, 0) as u32, number(d, 69) as u32);
        assert!(before.keys().any(|k| k[0] == 9 && under(k) == d));
        let kept: Records = before
            .iter()
            .filter(|(k, _)| [0, 4, 6].contains(&k[0]) && under(k) == building)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert!(kept.keys().any(|k| k[0] == 6));
        // The first two moved on from these partitions and left a vector in each, which nobody reads.
        let moved = [(neighbours[0], a), (neighbours[0], d), (neighbours[1], a)];
        // A PURGE that matches no live row still takes what is owed: a deleted row's version.
        let gone = letters(988, 100);
        run(
            &db,
            "CREATE TABLE gone (id TEXT PRIMARY KEY, n INTEGER) RETAIN 2 DAYS",
        );
        run(&db, &format!("INSERT INTO gone VALUES ('{gone}', 0)"));
        run(&db, "UPDATE gone SET n = 1");
        run(&db, "DELETE FROM gone");
        run(&db, "PURGE FROM gone");
        db.export_snapshot(folder.join("gone")).unwrap();
        let exported = fs::read(folder.join("gone/data")).unwrap();
        assert!(
            !exported.windows(100).any(|w| w == gone.as_bytes()),
            "export keeps the version"
        );
        run(
            &db,
            "CREATE TABLE secrets (id TEXT PRIMARY KEY, body TEXT, v VECTOR(384))",
        );
        // A drop leaves owed what lies past its batch, the marker last: its index entry, and its
        // row, version and large value in a dropped table.
        let ids: String = (0..1024).map(|n| format!("('{n:04}'),")).collect();
        run(&db, &format!("INSERT INTO secrets (id) VALUES {ids}('-')"));
        run(&db, "CREATE INDEX by_id ON secrets (id)");
        run(&db, "CREATE TABLE copies (id TEXT PRIMARY KEY, body TEXT)");
        run(&db, &format!("INSERT INTO copies (id) VALUES {ids}('-')"));
        run(&db, "CREATE EVENT TYPE added WHEN INSERT ON secrets");
        run(&db, "CREATE SINK absent TYPE callback");
        run(&db, "CREATE ROUTE notify EVENT added TO absent");
        let marker = letters(987, 100);
        let vector = vector(987, 384);
        db.execute("INSERT INTO secrets VALUES ($key, $body, $v)", &params! { "key" => marker.as_str(), "body" => letters(1234, 4000), "v" => vector.clone() }).unwrap();
        db.execute("INSERT INTO copies VALUES ($key, $body)", &params! { "key" => marker.as_str(), "body" => format!("{marker}{}", letters(1234, 4000)) }).unwrap();
        run(&db, "UPDATE copies SET body = ''");
        run(&db, "DROP INDEX by_id ON secrets");
        run(&db, "DROP TABLE copies");
        if !held {
            close(db);
            let options = at(100);
            db = Database::open_with_options(&folder, options).unwrap();
        }
        let ids = erased
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        run(
            &db,
            &format!("PURGE FROM docs WHERE id IN ({ids}), secrets"),
        );
        close(db);
        let db = open(&folder);
        let after = snapshot(&db, &folder.join("after"));
        if held {
            assert!(
                kept.iter().all(|(k, v)| after.get(k) == Some(v)),
                "the build of partition d holds no vector of a row that was erased or moved away"
            );
            for (k, v) in before
                .iter()
                .filter(|(k, _)| [3, 8].contains(&k[0]) && under(k) == under(&group_blocks[0]))
            {
                if k[0] == 8 {
                    assert_ne!(after[k], *v, "the mean changed");
                    continue;
                }
                assert!(
                    after.get(k).is_some_and(|now| now.len() == v.len()
                        // The record ends with the reach, 16 counts.
                        && (0..(v.len() - 20 - 4 * 16) / 8).all(|g| {
                            let empty = |at| {
                                members
                                    .iter()
                                    .filter(|(_, _, g)| *g == at)
                                    .all(|(row, _, _)| erased.contains(&id_of(row)))
                            };
                            &now[12 + 8 * g..20 + 8 * g]
                                == if g == 1 && empty(0) {
                                    &[0; 8]
                                } else if g > 0 && empty(g) {
                                    &now[20 + 8 * g..28 + 8 * g]
                                } else {
                                    &v[12 + 8 * g..20 + 8 * g]
                                }
                        })),
                    "group count, live starts and emptied boundaries"
                );
            }
        }
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM docs"),
            22260 - erased.len() as i64
        );
        assert_eq!(int(&db, "SELECT COUNT(*) FROM secrets"), 0);
        for (key, value) in &after {
            if [0, 4, 6, 7, 8].contains(&key[0]) {
                assert_ne!(under(key), build, "abandoned build record remains");
            }
            for id in &erased {
                let row = key_of(*id);
                assert!(
                    !([2, 9].contains(&key[0]) && key.ends_with(&row)),
                    "pending or Left retains erased key"
                );
                if key[0] == 0 {
                    assert!(slots(value).iter().all(|(k, _)| *k != row));
                }
            }
        }
        for (key, block) in before
            .iter()
            .filter(|(k, _)| k[0] == 0 && under(k) != build)
        {
            let kept = slots(
                after
                    .get(key)
                    .expect("a surviving partition keeps its blocks"),
            );
            let old = slots(block);
            assert_eq!(old.len(), kept.len());
            for ((row, slot), kept) in old.into_iter().zip(kept) {
                if !row.is_empty()
                    && !erased.contains(&id_of(row))
                    && !moved.contains(&(id_of(row), under(key)))
                {
                    assert_eq!((row, slot), kept, "neighbour's vector slot changed");
                }
            }
        }
        assert_derived(&after);
        let exported = fs::read(folder.join("after/data")).unwrap();
        for needle in [
            marker.as_bytes().to_vec(),
            vector.iter().flat_map(|x| x.to_le_bytes()).collect(),
        ] {
            assert!(
                !exported.windows(needle.len()).any(|w| w == needle),
                "export retains erased bytes"
            );
        }
        let delivered = Arc::new(Mutex::new(0));
        let seen = delivered.clone();
        let _connected = db
            .connect_sink("absent", None, move |_, _, answer| {
                *seen.lock().unwrap() += 1;
                answer.success()
            })
            .unwrap();
        index_all(&db);
        assert_eq!(*delivered.lock().unwrap(), 0, "erased event was delivered");
        assert_derived(&snapshot(&db, &folder.join("regrouped")));
        run(&db, "PURGE FROM docs");
        let empty = snapshot(&db, &folder.join("empty"));
        assert!(
            empty.is_empty(),
            "empty partitions retain records: {empty:?}"
        );
    }
}

/// A PURGE erases what rows deleted earlier from a table that keeps no copy of them left
/// behind, with compaction off so no build drops it: a queued delivery when the row it holds
/// passes the condition and the reader's sight, and then that row's sealed vector; with no
/// condition, every such delivery and vector. Row 1 was written with tag B, deleted, written
/// with tag A and deleted; row 2 (B) and row 3 (A, in a context the narrowed reader is not in)
/// were deleted. No query reads the vector of a row that is gone, so only of the rows that a PURGE
/// names is it asked here that none is left; a commit subscriber is told of each. A list too long
/// to hold in memory is read from the store for each delivery.
#[test]
fn a_purge_erases_what_rows_deleted_earlier_left_behind_that_it_selects() {
    // Each case: its name, its PURGEs (narrowed or not), the rows they take, which of
    // rows 1 to 3 they name, and the deliveries of rows 1 to 3 still sent.
    type Case<'a> = (
        &'a str,
        &'a [(bool, &'a str)],
        i64,
        &'a [i64],
        &'a [(i64, &'a str)],
    );
    let cases: [Case; 4] = [
        ("all", &[(false, "PURGE FROM docs")], 40, &[1, 2, 3], &[]),
        (
            "tag",
            &[(false, "PURGE FROM docs WHERE tag = 'A'")],
            20,
            &[1, 3],
            &[(1, "B"), (2, "B")],
        ),
        (
            "spilled",
            &[(false, "PURGE FROM docs WHERE id IN (SELECT n FROM many)")],
            40,
            &[1, 2, 3],
            &[],
        ),
        (
            "key-and-tag",
            &[
                (true, "PURGE FROM docs WHERE id = 1 AND tag = 'A'"),
                (true, "PURGE FROM docs WHERE id = 3 AND tag = 'A'"),
            ],
            1,
            &[1],
            &[(1, "B"), (2, "B"), (3, "A")],
        ),
    ];
    for (name, purges, rows, named, gone_sent) in cases {
        let folder = support::folder(&format!("purge-earlier-{name}"));
        let db = open(&folder);
        db.run_all(&[
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, cx UUID CONTEXT_ID, \
             v VECTOR(16) INDEXING_THRESHOLD 1000 COMPACTION NONE) HISTORY CURRENT ONLY SYNC OFF",
            "CREATE EVENT TYPE added WHEN INSERT ON docs",
            "CREATE SINK absent TYPE callback",
            "CREATE ROUTE notify EVENT added TO absent",
            "CREATE TABLE many (n INTEGER PRIMARY KEY)",
        ]);
        let many: Vec<_> = (1..=10_000).map(|n| format!("({n})")).collect();
        run(&db, &format!("INSERT INTO many VALUES {}", many.join(", ")));
        let _told = db.subscribe().unwrap();
        let put = |id: i64, tag: &str| {
            let cx = context(if id == 3 { 2 } else { 1 });
            let given = params! { "id" => id, "tag" => tag, "cx" => cx, "v" => gathered(id, DIM) };
            db.execute("INSERT INTO docs VALUES ($id, $tag, $cx, $v)", &given)
                .unwrap();
        };
        put(1, "B");
        run(&db, "DELETE FROM docs WHERE id = 1");
        for id in 1..=40 {
            put(id, if id % 2 == 1 { "A" } else { "B" });
        }
        seal_all(&db);
        run(&db, "DELETE FROM docs WHERE id IN (1, 2, 3)");
        let narrowed = in_contexts(&db, &[1]);
        let affected = purges.iter().map(|(narrow, sql)| {
            let answer = if *narrow {
                run(&narrowed, sql)
            } else {
                run(&db, sql)
            };
            answer.rows_affected() as i64
        });
        assert_eq!(affected.sum::<i64>(), rows, "{name}: each key taken, once");
        let live = int(&db, "SELECT COUNT(*) FROM docs") as usize;
        drop(narrowed);
        let db = reopen(db, &folder);
        let all = snapshot(&db, &folder.join("export"));
        for id in named {
            assert_eq!(
                vectors_under(&all, *id),
                0,
                "{name}: no vector of {id} is left"
            );
        }
        for id in ids(&db, "SELECT id FROM docs") {
            assert_eq!(
                vectors_under(&all, id),
                1,
                "{name}: row {id} keeps its vector"
            );
        }
        let sent = delivered(&db, |row| format!("{:?}", row["tag"]));
        let gone: Vec<_> = sent.iter().filter(|(id, _)| *id <= 3).cloned().collect();
        let wanted: Vec<_> = gone_sent
            .iter()
            .map(|(id, tag)| (*id, format!("{:?}", Value::Text((*tag).into()))))
            .collect();
        assert_eq!(gone, wanted, "{name}: deliveries of rows deleted earlier");
        assert_eq!(
            sent.len() - gone.len(),
            live,
            "{name}: deliveries of rows there"
        );
    }
}

/// The vectors kept under the key `id` of a store with one table of vectors: its slots in blocks,
/// or the places noted of such slots when those are more, its waiting vectors and the records of
/// rows that left one.
fn vectors_under(all: &Records, id: i64) -> usize {
    let key = key_of(id);
    let blocks = all.iter().filter(|(k, _)| k[0] == 0);
    let kept = blocks
        .flat_map(|(_, v)| slots(v))
        .filter(|(k, _)| *k == key);
    let key = &key;
    let under = |kind| {
        all.iter()
            .filter(move |(k, _)| k[0] == kind && k.ends_with(key))
    };
    let noted: usize = under(37).map(|(_, places)| places.len() / 12).sum();
    kept.count().max(noted) + under(2).count() + under(9).count()
}

/// How many saved events have `name` anywhere in what `SHOW EVENTS` says of them.
fn events_naming(db: &Database, name: &str) -> usize {
    rows(db, "SHOW EVENTS LIMIT 10000")
        .iter()
        .filter(|event| format!("{event:?}").contains(name))
        .count()
}

/// How a store of `people` is written before the PURGE: how it keeps history when Ann is written,
/// what changes that before Bob comes, whether the one transaction that deletes her inserts him,
/// and whether vectors wait, are in blocks or are grouped.
#[derive(Clone, Copy, Debug)]
struct Written {
    clause: &'static str,
    altered: &'static str,
    together: bool,
    vectors: &'static str,
}

const ANN: i64 = 700;
const BOB: i64 = 900;

/// The note, the large text and the vector of the version `of` a person.
fn personal(of: i64) -> [Value; 3] {
    [
        Value::Text(letters(of, 90)),
        Value::Text(large_text(Kind::Scattered, of, 3000)),
        Value::Vector(gathered(of, DIM)),
    ]
}

/// Ann is 17, is changed until nothing of her first values is in her row, and is deleted; Bob
/// takes 17. 18 is Cid, deleted too, who no PURGE of Ann means. The rows of others, there for the
/// index, are all but one saved before any event is routed to the sink.
fn ann_then_bob(db: &Database, how: Written) {
    let threshold = if how.vectors == "grouped" { 100 } else { 1000 };
    let tx = db.transaction().unwrap();
    run(
        &tx,
        &format!(
            "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, seen INTEGER, note TEXT, \
             big TEXT, v VECTOR({DIM}) INDEXING_THRESHOLD {threshold} COMPACTION NONE) {} SYNC OFF",
            how.clause
        ),
    );
    run(&tx, "CREATE INDEX by_note ON people (note)");
    tx.commit().unwrap();
    let tx = db.transaction().unwrap();
    let add = |tx: &contextdb::Transaction<'_>, id: i64, name: &str| {
        tx.execute(
            "INSERT INTO people (id, name, seen, v) VALUES ($id, $name, 0, $v)",
            &params! { "id" => id, "name" => name, "v" => gathered(id, DIM) },
        )
        .unwrap();
    };
    for id in (1..=200).filter(|id| !(16..=18).contains(id)) {
        add(&tx, id, "other");
    }
    tx.commit().unwrap();
    let tx = db.transaction().unwrap();
    run(&tx, "CREATE SINK absent TYPE callback");
    route_to_absent(&tx, "came", "INSERT ON people");
    route_to_absent(&tx, "changed", "UPDATE ON people");
    route_to_absent(&tx, "left", "DELETE ON people");
    tx.commit().unwrap();
    fn given(id: i64, name: &str, of: i64) -> std::collections::HashMap<String, Value> {
        let [note, big, v] = personal(of);
        params! { "id" => id, "name" => name, "note" => note, "big" => big, "v" => v }
    }
    let insert = "INSERT INTO people VALUES ($id, $name, 0, $note, $big, $v)";
    let settle = |db: &Database| {
        if how.vectors != "waiting" {
            seal_all(db);
        }
    };
    let tx = db.transaction().unwrap();
    add(&tx, 16, "other");
    add(&tx, 18, "Cid");
    tx.execute(insert, &given(17, "Ann", ANN)).unwrap();
    tx.commit().unwrap();
    settle(db);
    let change = "UPDATE people SET note = $note, big = $big, v = $v, name = $name WHERE id = $id";
    db.execute(change, &given(17, "Ann", ANN + 1)).unwrap();
    settle(db);
    run(db, "DELETE FROM people WHERE id = 18");
    if how.together {
        run_some(db, how.altered);
        let tx = db.transaction().unwrap();
        run(&tx, "DELETE FROM people WHERE id = 17");
        tx.execute(insert, &given(17, "Bob", BOB)).unwrap();
        tx.commit().unwrap();
    } else {
        run(db, "DELETE FROM people WHERE id = 17");
        run_some(db, how.altered);
        db.execute(insert, &given(17, "Bob", BOB)).unwrap();
    }
    settle(db);
    run(db, "UPDATE people SET seen = 1 WHERE id = 17");
}

fn run_some(db: &Database, sql: &str) {
    if !sql.is_empty() {
        run(db, sql);
    }
}

/// The versions `row_versions` gives of the key `id`, as the names they hold.
fn versions_of(db: &Database, id: i64) -> Vec<Value> {
    let kept = db.row_versions("people", &[Value::Int64(id)], 100).unwrap();
    assert!(!kept.more);
    let rows = kept.rows.rows().iter();
    rows.map(|row| row[2].clone()).collect()
}

fn named(versions: &[Value], name: &str) -> usize {
    versions.iter().filter(|kept| **kept == text(name)).count()
}

/// Whether the exported store at `copy` holds bytes of the values of the version `of` a person:
/// its note, its large text and its vector.
fn holds(copy: &Path, of: i64) -> [bool; 3] {
    let bytes = fs::read(copy.join("data")).unwrap();
    personal(of).map(|value| {
        let wanted = match value {
            Value::Text(text) => text.as_bytes()[20..60].to_vec(),
            Value::Vector(v) => v.iter().flat_map(|x| x.to_le_bytes()).collect(),
            other => panic!("{other:?}"),
        };
        bytes.windows(wanted.len()).any(|w| w == wanted)
    })
}

/// What is there of Ann: her versions, her saved events, vectors under 17 that are not Bob's one,
/// and whether an export made now holds any of her values.
fn left_of_ann(db: &Database, copy: &Path) -> (usize, usize, usize, bool) {
    let versions = named(&versions_of(db, 17), "Ann");
    db.export_snapshot(copy).unwrap();
    let under = vectors_under(&support::vector_records(copy), 17);
    let bytes = [ANN, ANN + 1].map(|of| holds(copy, of).contains(&true));
    (
        versions,
        events_naming(db, "Ann"),
        under.checked_sub(1).expect("Bob has a vector"),
        bytes.contains(&true),
    )
}

/// Asserts that Bob's row, version, events, large text and vector are as he left them, and that a
/// search by his vector and a look-up by his note find him.
fn assert_bob_is_whole(db: &Database, copy: &Path, versions: usize, what: &str) {
    let [note, big, v] = personal(BOB);
    let row = "SELECT name, seen, note, big, v FROM people WHERE id = 17";
    let his = [text("Bob"), Value::Int64(1), note.clone(), big, v.clone()];
    assert_eq!(rows(db, row), [his], "{what}: Bob's row stays as it is");
    assert_eq!(
        named(&versions_of(db, 17), "Bob"),
        versions,
        "{what}: the version Bob's UPDATE left is his own"
    );
    assert_eq!(
        events_naming(db, "Bob"),
        2,
        "{what}: the events of Bob's INSERT and UPDATE stay"
    );
    assert_eq!(holds(copy, BOB), [true; 3], "{what}: an export has Bob");
    for (sql, by) in [
        ("SELECT id, name FROM people WHERE note = $by", note),
        ("SELECT id, name FROM people ORDER BY v <=> $by LIMIT 1", v),
    ] {
        let found = db.execute(sql, &params! { "by" => by }).unwrap();
        assert_eq!(
            found.rows(),
            [[Value::Int64(17), text("Bob")]],
            "{what}: Bob is found by {sql}"
        );
    }
    db.verify().expect("the store agrees with itself");
}

/// Ann is deleted, Bob takes her id, and a PURGE names her: nothing of Ann is left, in her
/// versions, saved events, vectors, large texts or an export, and Bob keeps all that is his,
/// however the table keeps history, before and after a change of that, and wherever vectors are.
fn check_purge_of_an_earlier_row(vectors: &'static str) {
    const CURRENT: &str = "HISTORY CURRENT ONLY";
    const RETAIN: &str = "RETAIN 30 DAYS";
    let histories = [
        ("", ""),
        (CURRENT, ""),
        (RETAIN, ""),
        ("", "ALTER TABLE people SET HISTORY CURRENT ONLY"),
        (CURRENT, "ALTER TABLE people SET HISTORY ALL"),
        (RETAIN, "ALTER TABLE people DROP RETAIN"),
    ];
    for (clause, altered) in histories {
        for together in [false, true] {
            let how = Written {
                clause,
                altered,
                together,
                vectors,
            };
            let what = format!("{how:?}");
            let name = what.replace(|c: char| !c.is_ascii_alphanumeric(), "");
            let folder = support::folder(&name);
            let db = open(&folder);
            ann_then_bob(&db, how);
            // A version is kept of a changed row unless the table keeps current rows alone.
            let current = altered.ends_with("ONLY") || (clause == CURRENT && altered.is_empty());
            let versions = usize::from(!current);
            let before = folder.join("before");
            let left = left_of_ann(&db, &before);
            assert!(
                left.1 > 0 && left.3,
                "{what}: Ann's events and values are there to erase"
            );
            assert_bob_is_whole(&db, &before, versions, &what);
            let cid = (versions_of(&db, 18), events_naming(&db, "Cid"));

            let purge = "PURGE FROM people WHERE name = 'Ann'";
            assert_eq!(
                run(&db, purge).rows_affected(),
                1,
                "{what}: one person of that name was there, before Bob"
            );
            let after = folder.join("after");
            assert_eq!(
                left_of_ann(&db, &after),
                (0, 0, 0, false),
                "{what}: a PURGE that names Ann leaves no version, event, vector or byte of her"
            );
            assert_bob_is_whole(&db, &after, versions, &what);
            assert_derived(&support::vector_records(&after));
            assert_eq!(
                (versions_of(&db, 18), events_naming(&db, "Cid")),
                cid,
                "{what}: what a person of another name left stays"
            );
            let found = db
                .execute(
                    "SELECT id FROM people WHERE note = $by",
                    &params! { "by" => personal(ANN + 1)[0].clone() },
                )
                .unwrap();
            assert!(found.rows().is_empty(), "{what}: no index entry of hers");
            assert_eq!(run(&db, purge).rows_affected(), 0, "{what}: she is gone");
            let sent = delivered(&db, |row| row["name"].clone());
            let of = |name: &str| sent.iter().filter(|(_, n)| *n == text(name)).count();
            assert_eq!(
                (of("Ann"), of("Bob")),
                (0, 2),
                "{what}: a sink is never sent Ann, and is sent Bob's two events"
            );
        }
    }
}

#[test]
fn a_purge_erases_the_earlier_row_of_a_key_in_use_with_vectors_waiting_to_be_indexed() {
    check_purge_of_an_earlier_row("waiting");
}

#[test]
fn a_purge_erases_the_earlier_row_of_a_key_in_use_with_vectors_in_blocks() {
    check_purge_of_an_earlier_row("in blocks");
}

#[test]
fn a_purge_erases_the_earlier_row_of_a_key_in_use_with_vectors_in_groups() {
    check_purge_of_an_earlier_row("grouped");
}

/// An earlier row that two of a statement's conditions mean is one erased row, beside the person
/// its reference names, and an event that leaves the name out does not keep her there.
#[test]
fn a_purge_counts_an_earlier_row_once_and_erases_events_that_leave_the_name_out() {
    let db = open(&support::folder("purge-earlier-guards"));
    db.run_all(&[
        "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)",
        "CREATE TABLE photos (id INTEGER PRIMARY KEY, name TEXT, \
         person INTEGER REFERENCES people(id) FOLLOWS PARENT PURGE)",
        "INSERT INTO people VALUES (17, 'Ann'), (18, 'Cid')",
        "INSERT INTO photos VALUES (5, 'x', 17)",
        "DELETE FROM photos WHERE id = 5",
        "DELETE FROM people WHERE id = 17",
        "INSERT INTO photos VALUES (5, 'y', 18)",
    ]);
    let purge = "PURGE FROM photos WHERE name = 'x', people WHERE name = 'Ann'";
    assert_eq!(
        run(&db, purge).rows_affected(),
        2,
        "Ann and her photo, which its name and its person both mean"
    );
    let photo = db.row_versions("photos", &[Value::Int64(5)], 10).unwrap();
    assert!(
        photo.rows.rows().is_empty(),
        "the photo of Ann leaves no version under the new photo's key"
    );
    assert_eq!(
        rows(&db, "SELECT name, person FROM photos"),
        [[text("y"), Value::Int64(18)]],
        "the new photo stays"
    );

    db.run_all(&[
        "CREATE TABLE quiet (id INTEGER PRIMARY KEY, name TEXT NOT IN EVENTS, mark TEXT) \
         HISTORY CURRENT ONLY SYNC OFF",
        "CREATE SINK absent TYPE callback",
    ]);
    route_to_absent(&db, "said", "INSERT ON quiet");
    db.run_all(&[
        "INSERT INTO quiet VALUES (17, 'Ann', 'first')",
        "DELETE FROM quiet WHERE id = 17",
        "INSERT INTO quiet VALUES (17, 'Bob', 'second')",
        "PURGE FROM quiet WHERE name = 'Ann'",
    ]);
    assert_eq!(
        ["first", "second"].map(|mark| events_naming(&db, mark)),
        [0, 1],
        "the event of the row before Bob goes, though it does not tell a name; Bob's stays"
    );
    db.verify().expect("the store agrees with itself");
}

/// The same PURGE killed at each write it makes: the next open has all of what Ann left or none of
/// it, none once the PURGE had returned, and Bob whole; a PURGE after it leaves nothing of her.
#[test]
fn a_kill_during_a_purge_of_an_earlier_row_keeps_or_erases_it_whole() {
    let purge = "PURGE FROM people WHERE name = 'Ann'";
    if let Some(role) = role() {
        let (db, calls) = open_stopping(&role);
        say(format!("purging {}", calls.load(Ordering::SeqCst)));
        run(&db, purge);
        say("purged");
        close(db);
        say(format!("calls {}", calls.load(Ordering::SeqCst)));
        return;
    }
    let test = "purge::a_kill_during_a_purge_of_an_earlier_row_keeps_or_erases_it_whole";
    for (name, clause, versions) in [("all", "", 1), ("current", "HISTORY CURRENT ONLY", 0)] {
        let how = Written {
            clause,
            altered: "",
            together: false,
            vectors: "in blocks",
        };
        let store = support::folder(&format!("purge-earlier-kill-{name}"));
        let db = open(&store);
        ann_then_bob(&db, how);
        let whole = left_of_ann(&db, &store.join("before"));
        assert!(whole.1 > 0 && whole.2 > 0, "{name}: {whole:?}");
        close(db);
        let counted = support::folder(&format!("purge-earlier-count-{name}"));
        fs::copy(store.join("data"), counted.join("data")).unwrap();
        let (begins, calls, _) = learned(test, name, &counted, Some("purging"));
        assert!(calls > begins, "the PURGE writes");
        for_each_stop(
            test,
            name,
            begins + 1..=calls,
            store,
            |k, folder, before| {
                let what = format!("{name}, killed at storage call {k}");
                let db = open(folder);
                let copy = folder.join("opened");
                let left = left_of_ann(&db, &copy);
                let purged = before.iter().any(|line| line == "purged");
                assert!(
                    left == (0, 0, 0, false) || (left == whole && !purged),
                    "{what}: all of Ann or nothing, and nothing once the PURGE returned: {left:?}"
                );
                assert_bob_is_whole(&db, &copy, versions, &what);
                run(&db, purge);
                let copy = folder.join("again");
                assert_eq!(
                    left_of_ann(&db, &copy),
                    (0, 0, 0, false),
                    "{what}: a PURGE after the kill leaves nothing of Ann"
                );
                assert_bob_is_whole(&db, &copy, versions, &what);
            },
        );
    }
}

/// The words that a note had before, and those it has now, are erased together: killed at each write
/// that the PURGE makes, the store holds all of them or none, and is sound.
#[test]
fn a_kill_during_a_purge_keeps_or_erases_every_word_of_a_note() {
    let purge = "PURGE FROM notes WHERE id = 1";
    if let Some(role) = role() {
        let (db, calls) = open_stopping(&role);
        say(format!("purging {}", calls.load(Ordering::SeqCst)));
        run(&db, purge);
        say("purged");
        close(db);
        say(format!("calls {}", calls.load(Ordering::SeqCst)));
        return;
    }
    let test = "purge::a_kill_during_a_purge_keeps_or_erases_every_word_of_a_note";
    let store = |name| {
        let folder = support::folder(name);
        let db = open(&folder);
        run(
            &db,
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        );
        for (id, text) in (1..).zip(["heronqx", "other", "other", "other"]) {
            run(&db, &format!("INSERT INTO notes VALUES ({id}, '{text}')"));
        }
        run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
        run(&db, "UPDATE notes SET body = 'ploverqx' WHERE id = 1");
        for id in 5..254 {
            run(&db, &format!("INSERT INTO notes VALUES ({id}, 'other')"));
        }
        close(db);
        folder
    };
    let words = |db: &Database, copy: &Path| -> Vec<bool> {
        let records = snapshot(db, copy);
        let has = |word: &str| records.keys().any(|key| key.ends_with(word.as_bytes()));
        ["heronqx", "ploverqx"].map(has).to_vec()
    };
    let (begins, calls, _) = learned(test, "all", &store("purge-words-count"), Some("purging"));
    assert!(calls > begins, "the PURGE writes");
    let source = store("purge-words-kill");
    for_each_stop(
        test,
        "all",
        begins + 1..=calls,
        source,
        |k, folder, before| {
            let db = open(folder);
            let left = words(&db, &folder.join("opened"));
            let purged = before.iter().any(|line| line == "purged");
            assert!(
                left == [false; 2] || left == [true; 2] && !purged,
                "killed at storage call {k}: both texts or neither, and neither once it returned: \
                 {left:?}"
            );
            run(&db, purge);
            let left = words(&db, &folder.join("again"));
            assert_eq!(left, [false; 2], "a PURGE after the kill at {k}");
        },
    );
}

/// A PURGE is what a user runs when the store is full, so a kill in the middle of one must not shut
/// the store: with `data` as long as its DISK_LIMIT, the PURGE is killed at each write it makes,
/// and the open after it at each write that one makes. The next open answers, with all of the
/// PURGE done or none of it, and the store can be written.
#[test]
fn a_full_store_opens_after_a_kill_in_a_purge_and_in_the_open_that_ends_it() {
    const ROWS: i64 = 300;
    const ERASED: i64 = 30;
    let purge = format!("PURGE FROM t WHERE id < {ERASED}");
    if let Some(role) = role() {
        let (db, calls) = open_stopping(&role);
        say(format!("open {}", calls.load(Ordering::SeqCst)));
        if role.name == "purge" {
            run(&db, &purge);
            say("purged");
            close(db);
        }
        say(format!("calls {}", calls.load(Ordering::SeqCst)));
        return;
    }
    let test = "purge::a_full_store_opens_after_a_kill_in_a_purge_and_in_the_open_that_ends_it";
    let store = support::folder("purge-full");
    let db = open(&store);
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    for id in 0..ROWS {
        run(
            &db,
            &format!("INSERT INTO t VALUES ({id}, '{}')", letters(id, 2000)),
        );
    }
    let room = format!("PURGE FROM t WHERE id >= {ERASED} AND id < {}", 5 * ERASED);
    run(&db, &room);
    close(db);
    let data = |folder: &Path| folder.join("data");
    let limit = contextdb::DiskLimit::Bytes(data_file(&store));
    let db = open(&store);
    db.set_disk_limit(limit).unwrap();
    close(db);
    let copy = |name: &str, from: &Path| {
        let folder = support::folder(name);
        fs::copy(data(from), data(&folder)).unwrap();
        folder
    };
    let opens = |folder: &Path, purged: bool, what: &str| {
        let db = Database::open(folder)
            .unwrap_or_else(|error| panic!("{what}: a full store opens, and gave {error}"));
        assert_eq!(
            db.disk_limit().unwrap(),
            limit,
            "{what}: still at its limit"
        );
        db.verify().unwrap();
        let left = int(&db, "SELECT COUNT(*) FROM t");
        let (before, after) = (ROWS - 4 * ERASED, ROWS - 5 * ERASED);
        assert!(
            left == after || left == before && !purged,
            "{what}: all of the PURGE or none, and all once it returned: {left} rows"
        );
        run(&db, &purge);
        run(&db, "INSERT INTO t VALUES (1, 'after')");
        assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), after + 1, "{what}");
        left == after
    };
    let (begins, calls, _) = learned(
        test,
        "purge",
        &copy("purge-full-count", &store),
        Some("open"),
    );
    assert!(calls > begins, "the PURGE writes");
    let mut ended_by_an_open = false;
    for_each_stop(
        test,
        "purge",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let what = format!("the PURGE killed at storage call {k}");
            let purged = before.iter().any(|line| line == "purged");
            let killed = copy(&format!("purge-full-killed-{k}"), folder);
            let done = opens(folder, purged, &what);
            ended_by_an_open |= done && !purged;
            let counted = copy(&format!("purge-full-open-{k}"), &killed);
            let (_, calls, _) = learned(test, "open", &counted, None);
            for_each_stop(test, "open", 1..=calls, killed, |at, folder, _| {
                opens(
                    folder,
                    purged,
                    &format!("{what}, the open after it at {at}"),
                );
            });
        },
    );
    assert!(
        ended_by_an_open,
        "a kill fell between the save and the answer"
    );
}

/// Rows 1, 2 and 3 are deleted from a table that keeps no version, so all they left is their
/// vectors in the index, which no query reads. A PURGE through a handle for one context erases
/// those of the row it names. Of any other, in a context it may not see or never there, its count
/// tells nothing, and every living row keeps its vector.
#[test]
fn a_purge_for_one_context_erases_the_index_vectors_of_its_own_deleted_rows() {
    const VECTOR: &str = "VECTOR(16) INDEXING_THRESHOLD 1000 COMPACTION NONE";
    let left = |db: &Database, copy: &Path, ids: &[i64]| -> Vec<bool> {
        let all = snapshot(db, copy);
        ids.iter().map(|id| vectors_under(&all, *id) > 0).collect()
    };
    for (name, keeps) in [
        ("current", "HISTORY CURRENT ONLY SYNC OFF"),
        ("retain", "RETAIN 7 DAYS"),
    ] {
        let folder = support::folder(&format!("purge-own-vectors-{name}"));
        let db = open(&folder);
        run(
            &db,
            &format!(
                "CREATE TABLE docs (id INTEGER PRIMARY KEY, cx UUID CONTEXT_ID, v {VECTOR}) {keeps}"
            ),
        );
        for id in 1..=20 {
            let cx = context(if id == 3 { 2 } else { 1 });
            let given = params! { "id" => id, "cx" => cx, "v" => gathered(id, DIM) };
            db.execute("INSERT INTO docs VALUES ($id, $cx, $v)", &given)
                .unwrap();
        }
        seal_all(&db);
        run(&db, "DELETE FROM docs WHERE id IN (1, 2, 3)");
        assert_eq!(
            left(&db, &folder.join("deleted"), &[1, 2, 3]),
            [true; 3],
            "{name}: the index holds the vectors until it is built anew"
        );
        let blue = in_contexts(&db, &[1]);
        let purge = |id| run(&blue, &format!("PURGE FROM docs WHERE id = {id}")).rows_affected();
        assert_eq!(
            [3, 999].map(purge),
            [0, 0],
            "{name}: that 3 was there in another context is not told: it counts as 999 does"
        );
        purge(1);
        assert_eq!(
            left(&db, &folder.join("purged"), &[1]),
            [false],
            "{name}: 1 is erased"
        );
        let living: Vec<_> = (4..=20).collect();
        assert_eq!(ids(&db, "SELECT id FROM docs"), living, "{name}");
        assert_eq!(
            left(&db, &folder.join("living"), &living),
            [true; 17],
            "{name}: each living row keeps its vector"
        );
    }

    // The same through a reference: the deleted photo of person 17 goes with 17.
    for partition in ["", "PARTITION_KEY (person)"] {
        let folder = support::folder(&format!("purge-own-photos-{}", partition.is_empty()));
        let db = open(&folder);
        run(
            &db,
            "CREATE TABLE people (id INTEGER PRIMARY KEY, cx UUID CONTEXT_ID) \
             HISTORY CURRENT ONLY SYNC OFF",
        );
        run(
            &db,
            &format!(
                "CREATE TABLE photos (id INTEGER PRIMARY KEY, \
                 person INTEGER NOT NULL REFERENCES people(id) FOLLOWS PARENT PURGE, \
                 cx UUID CONTEXT_ID, \
                 v VECTOR(16) {partition} INDEXING_THRESHOLD 1000 COMPACTION NONE) \
                 HISTORY CURRENT ONLY SYNC OFF"
            ),
        );
        for id in [17i64, 18] {
            let given = params! { "id" => id, "cx" => context(1) };
            db.execute("INSERT INTO people VALUES ($id, $cx)", &given)
                .unwrap();
        }
        for (id, person) in [(1i64, 17i64), (2, 18), (3, 18), (4, 17)] {
            let given = params! {
                "id" => id, "person" => person, "cx" => context(1), "v" => gathered(id, DIM)
            };
            db.execute("INSERT INTO photos VALUES ($id, $person, $cx, $v)", &given)
                .unwrap();
        }
        seal_all(&db);
        run(&db, "DELETE FROM photos WHERE id IN (1, 2)");
        assert_eq!(
            left(&db, &folder.join("deleted"), &[1, 3]),
            [true; 2],
            "the index holds the vector of the deleted photo"
        );
        run(&in_contexts(&db, &[1]), "PURGE FROM people WHERE id = 17");
        assert_eq!(
            left(&db, &folder.join("purged"), &[1, 3]),
            [false, true],
            "{partition:?}: the deleted photo of 17 goes with 17, and photo 3, which lives, stays \
             with its vector"
        );
        assert_eq!(ids(&db, "SELECT id FROM people"), [18]);
        assert_eq!(ids(&db, "SELECT id FROM photos"), [3]);
    }
}

/// Persons 17 and 18 and their photos 1 and 2 are deleted, and no version, event or vector is left
/// of a person. A PURGE of 17 finds nobody to follow: the vector of her photo, which no query
/// reads, goes, and a version or a saved event of a photo, which can be read, stays, for no
/// statement named a photo. Of a person who never was, 999, the answer is the same.
#[test]
fn a_purge_of_a_person_of_whom_nothing_is_left_takes_the_vectors_of_her_photos() {
    for (keeps, versions) in [("HISTORY CURRENT ONLY", 0), ("HISTORY ALL", 1)] {
        for scoped in [false, true] {
            let what = format!("{keeps}, a handle for one context: {scoped}");
            let folder = support::folder(&format!("purge-photos-of-nobody-{versions}-{scoped}"));
            let db = open(&folder);
            db.run_all(&[
                "CREATE TABLE people (id INTEGER PRIMARY KEY, cx UUID CONTEXT_ID) \
                 HISTORY CURRENT ONLY SYNC OFF",
                &format!(
                    "CREATE TABLE photos (id INTEGER PRIMARY KEY, \
                     person INTEGER REFERENCES people(id) FOLLOWS PARENT PURGE, \
                     cx UUID CONTEXT_ID, v VECTOR(16) INDEXING_THRESHOLD 1000 COMPACTION NONE) \
                     {keeps} SYNC OFF"
                ),
                "CREATE SINK absent TYPE callback",
                "CREATE EVENT TYPE taken WHEN INSERT ON photos",
                "CREATE ROUTE notify EVENT taken TO absent",
            ]);
            for (person, photo) in [(17i64, 1i64), (18, 2), (19, 3)] {
                let given = params! {
                    "person" => person, "photo" => photo, "cx" => context(1),
                    "v" => gathered(photo, DIM)
                };
                db.execute("INSERT INTO people VALUES ($person, $cx)", &given)
                    .unwrap();
                db.execute(
                    "INSERT INTO photos VALUES ($photo, $person, $cx, $v)",
                    &given,
                )
                .unwrap();
            }
            seal_all(&db);
            run(&db, "DELETE FROM photos WHERE person < 19");
            run(&db, "DELETE FROM people WHERE id < 19");
            let vectors = |copy: &str| {
                let all = snapshot(&db, &folder.join(copy));
                [1, 3].map(|photo| vectors_under(&all, photo) > 0)
            };
            assert_eq!(vectors("deleted"), [true; 2], "{what}: both are in a block");
            for person in [999, 17] {
                let sql = format!("PURGE FROM people WHERE id = {person}");
                let purged = if scoped {
                    run(&in_contexts(&db, &[1]), &sql)
                } else {
                    run(&db, &sql)
                };
                assert_eq!(purged.rows_affected(), 0, "{what}: {person} is not there");
                let kept = [1, 2].map(|photo| {
                    let kept = db.row_versions("photos", &[Value::Int64(photo)], 10);
                    kept.unwrap().rows.rows().len()
                });
                assert_eq!(
                    kept, [versions; 2],
                    "{what}: a PURGE of {person} names no photo, so their versions stay"
                );
                let sql = "SHOW EVENTS WHERE subject = 'photos' AND type = 'row.insert' LIMIT 9";
                let events = support::shown(&db, sql);
                let photos = events
                    .iter()
                    .map(|e| support::json(e, "body")["row"]["id"].as_i64());
                assert_eq!(
                    photos.collect::<Vec<_>>(),
                    [Some(3), Some(2), Some(1)],
                    "{what}: a PURGE of {person} names no photo, so their events stay"
                );
            }
            // Where a version is kept it holds the vector itself, and the block's copy with it.
            if versions == 0 {
                assert_eq!(
                    vectors("purged"),
                    [false, true],
                    "{what}: the vector of 17's photo is gone, and photo 3, which lives, has its own"
                );
            }
            assert_eq!(ids(&db, "SELECT id FROM photos"), [3], "{what}");
        }
    }
}

/// A PURGE follows every generation that follows a parent's erase, through live rows, kept
/// versions and queued deliveries, as a union with a clause that names a follower table:
/// grandchild 100 of child 10, both deleted earlier, goes with parent 1, and 200 of parent 2
/// stays. A parent deleted earlier is decided by its kept version and takes its children's.
/// Each key is counted once. A table named twice, or with no declared key, is refused first.
#[test]
fn a_purge_follows_every_generation_and_every_clause() {
    for (name, history) in [("delivered", "HISTORY CURRENT ONLY"), ("kept", "")] {
        let folder = support::folder(&format!("purge-generations-{name}"));
        let db = open(&folder);
        let table = |name: &str, columns: &str| {
            format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY{columns}) {history} SYNC OFF")
        };
        let follows = |parent| format!(", up INTEGER REFERENCES {parent}(id) FOLLOWS PARENT PURGE");
        run(&db, &table("parents", ""));
        run(&db, &table("children", &follows("parents")));
        run(&db, &table("grandchildren", &follows("children")));
        run(&db, "CREATE SINK absent TYPE callback");
        for (event, table) in [("born", "children"), ("hatched", "grandchildren")] {
            route_to_absent(&db, event, &format!("INSERT ON {table}"));
        }
        db.run_all(&[
            "INSERT INTO parents VALUES (1), (2), (3)",
            "INSERT INTO children VALUES (10, 1), (11, 1), (20, 2), (30, 3)",
            "INSERT INTO grandchildren VALUES (100, 10), (110, 11), (200, 20)",
            "DELETE FROM grandchildren WHERE id IN (100, 200)",
            "DELETE FROM children WHERE id IN (10, 20, 30)",
            "DELETE FROM parents WHERE id = 3",
        ]);
        let purge = "PURGE FROM parents WHERE id = 1, children WHERE id = 999";
        assert_eq!(
            run(&db, purge).rows_affected(),
            5,
            "{name}: 1, 10, 11, 100, 110"
        );
        // Parent 3 has a copy only where versions are kept.
        let taken = run(&db, "PURGE FROM parents WHERE id = 3").rows_affected();
        let kept = history.is_empty();
        assert_eq!(taken, if kept { 2 } else { 0 }, "{name}: 3 and 30");
        let child = db.row_versions("children", &[Value::Int64(30)], 4).unwrap();
        assert!(
            child.rows.rows().is_empty(),
            "{name}: child 30 keeps no version"
        );
        let sent = delivered_ids(&db);
        let left: &[i64] = if kept { &[20, 200] } else { &[20, 30, 200] };
        assert_eq!(sent, left, "{name}: deliveries left");
        run(&db, "CREATE TABLE loose (n INTEGER)");
        for (sql, reason) in [
            (
                "PURGE FROM parents, parents",
                "table 'parents' is listed twice",
            ),
            (
                "PURGE FROM loose",
                "table 'loose' has no declared erasure key",
            ),
        ] {
            let refused = db.execute(sql, &params! {}).unwrap_err().to_string();
            assert_eq!(refused, reason, "{name}");
        }
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM parents"),
            1,
            "{name}: refused whole"
        );
    }
}

/// A parent deleted earlier follows only values no row holds now in any context, and every
/// value its copies name: a 500-byte name reused by a parent the reader cannot see keeps that
/// parent's child, and both names in one parent's queued deliveries take their children's.
/// A condition that names a key reads no other key's queued body: an 8 MiB one of
/// key 2 is passed by within 16 MiB.
#[test]
fn a_purge_follows_each_value_no_row_holds_and_reads_only_the_keys_it_names() {
    let folder = support::folder("purge-follow-values");
    let db = open(&folder);
    let long = letters(500, 500);
    db.run_all(&[
        "SET EVENT_INLINE_LIMIT 8",
        "CREATE TABLE parents (id INTEGER PRIMARY KEY, name TEXT UNIQUE, cx UUID CONTEXT_ID) \
         HISTORY CURRENT ONLY SYNC OFF",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, \
         up TEXT REFERENCES parents(name) FOLLOWS PARENT PURGE) HISTORY CURRENT ONLY SYNC OFF",
        "CREATE TABLE bodies (id INTEGER PRIMARY KEY, up TEXT REFERENCES parents(name) FOLLOWS PARENT PURGE, body TEXT) HISTORY CURRENT ONLY SYNC OFF",
        "CREATE SINK absent TYPE callback",
    ]);
    for (event, when) in [
        ("named", "INSERT ON parents"),
        ("renamed", "UPDATE ON parents"),
        ("parent_deleted", "DELETE ON parents"),
        ("born", "INSERT ON children"),
        ("child_deleted", "DELETE ON children"),
        ("written", "INSERT ON bodies INCLUDE (body)"),
    ] {
        route_to_absent(&db, event, when);
    }
    let parent = |id: i64, name: &str, cx: u128| {
        let given = params! { "id" => id, "name" => name, "cx" => context(cx) };
        db.execute("INSERT INTO parents VALUES ($id, $name, $cx)", &given)
            .unwrap();
    };
    let child = |id: i64, up: &str| {
        let given = params! { "id" => id, "up" => up };
        db.execute("INSERT INTO children VALUES ($id, $up)", &given)
            .unwrap();
    };
    parent(1, &long, 1);
    run(&db, "DELETE FROM parents WHERE id = 1");
    parent(2, &long, 2);
    child(20, &long);
    parent(3, "first name", 1);
    child(30, "first name");
    run(&db, "DELETE FROM children WHERE id = 30");
    run(&db, "UPDATE parents SET name = 'second name' WHERE id = 3");
    child(31, "second name");
    run(&db, "DELETE FROM children WHERE id = 31");
    run(&db, "DELETE FROM parents WHERE id = 3");
    let body = support::large_text(support::Kind::Scattered, 2, 8 << 20);
    db.execute(
        "INSERT INTO bodies VALUES (2, NULL, $body)",
        &params! { "body" => body },
    )
    .unwrap();
    run(&db, "DELETE FROM bodies WHERE id = 2");
    let narrowed = in_contexts(&db, &[1]);
    let taken = run(&narrowed, "PURGE FROM parents WHERE id IN (1, 3)").rows_affected();
    assert_eq!(taken, 4, "parents 1 and 3, and children 30 and 31");
    assert_eq!(int(&db, "SELECT COUNT(*) FROM children WHERE id = 20"), 1);
    drop(narrowed);
    db.set_memory_limit(16 << 20).unwrap();
    for purge in [
        "PURGE FROM bodies WHERE id = 1",
        "PURGE FROM bodies WHERE id = 999",
    ] {
        assert_eq!(run(&db, purge).rows_affected(), 0, "{purge}");
    }
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
    let sent = delivered_ids(&db);
    assert_eq!(
        sent,
        [2, 2, 20],
        "deliveries left: parent 2, body 2, child 20"
    );
}

fn route_to_absent(db: &impl support::Run, event: &str, when: &str) {
    db.run_all(&[
        &format!("CREATE EVENT TYPE {event} WHEN {when}"),
        &format!("CREATE ROUTE {event}_to EVENT {event} TO absent"),
    ]);
}

fn delivered_ids(db: &Database) -> Vec<i64> {
    let mut ids: Vec<_> = delivered(db, |_| ())
        .into_iter()
        .map(|(id, ())| id)
        .collect();
    ids.sort();
    ids
}

/// Registers the sink `absent`, runs maintenance until no work is left, and gives the id of each
/// row delivered to it, with what `also` takes of the row, in the order they were delivered.
fn delivered<T: Send + 'static>(
    db: &Database,
    also: impl Fn(&std::collections::BTreeMap<String, Value>) -> T + Send + Sync + 'static,
) -> Vec<(i64, T)> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let seen = sent.clone();
    let _connected = db
        .connect_sink("absent", None, move |_, event, answer| {
            let Value::Int64(id) = event.values()["id"] else {
                panic!("an id")
            };
            seen.lock().unwrap().push((id, also(event.values())));
            answer.success()
        })
        .unwrap();
    while db.finish_background_work().unwrap().work_remaining == Some(true) {}
    std::mem::take(&mut *sent.lock().unwrap())
}

pub(super) fn purging(role: Role) {
    let (db, calls) = open_stopping(&role);
    say(format!("purging {}", calls.load(Ordering::SeqCst)));
    run(&db, "PURGE FROM t WHERE id <= 3, other WHERE id >= 3");
    say("purged");
    close(db);
    say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

pub(super) fn kill_workload(test: &str) {
    let store = |k| {
        let folder = store_with_rows(&format!("purge-kill-{k}"), 5);
        let db = open(&folder);
        run(&db, "CREATE TABLE other (id INTEGER PRIMARY KEY)");
        run(&db, "INSERT INTO other VALUES (1), (2), (3), (4), (5)");
        close(db);
        folder
    };
    let (begins, calls, _) = learned(test, "purger", &store(0), Some("purging"));
    assert!(calls > begins);
    for_each_stop(
        test,
        "purger",
        begins + 1..=calls,
        store(1),
        |_, folder, before| {
            let db = open(folder);
            let rows = int(&db, "SELECT COUNT(*) FROM t");
            let other = int(&db, "SELECT COUNT(*) FROM other");
            assert!(
                (rows, other) == (2, 2)
                    || ((rows, other) == (5, 5) && !before.iter().any(|s| s == "purged"))
            );
            assert_rows_are(&db, if rows == 2 { 4..=5 } else { 1..=5 });
            db.verify().unwrap();
            close(db);
            let data = folder.join("data");
            let mut bytes = fs::read(&data).unwrap();
            let newest = 64 + usize::from(bytes[9] & 1) * 128;
            bytes[newest + 112] ^= 1;
            fs::write(&data, bytes).unwrap();
            assert!(
                matches!(
                    open_with(folder, DatabaseOpenOptions::default()),
                    Err(Error::StoreCorrupted { .. })
                ),
                "checksum damage must return StoreCorrupted and leave no handle to read purged rows"
            );
        },
    );
}
