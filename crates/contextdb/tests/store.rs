//! A store is one folder: made with no configuration, the same after close and reopen, and held
//! for writing by one process at a time, for as long as that process has it open and no longer.

#[path = "store/copy_beside_writes.rs"]
mod copy_beside_writes;
mod support;

use contextdb::{Database, DatabaseOpenOptions, Error, ReadSession, StoreId, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use support::{Run, answer, int, printed, rows, run};

#[test]
fn a_fresh_store_is_one_folder_and_works_with_no_configuration() {
    let around = support::folder("fresh-store");
    let folder = around.join("notes");
    let db = support::open(&folder);

    // Nothing was declared, so no table is there: not the user's, and none the engine brought.
    assert!(
        support::names(&db).is_empty(),
        "a fresh store has the tables {:?}",
        support::names(&db)
    );
    match support::refusal(&db, "SELECT * FROM notes") {
        Error::TableNotFound { name: table } => assert_eq!(table, "notes"),
        other => panic!("a fresh store answered {other:?} when asked for a table"),
    }

    support::run(&db, support::NOTES);
    assert_eq!(support::names(&db), ["notes"]);
    db.execute(
        "INSERT INTO notes (id, body) VALUES ($id, $body)",
        &params! { "id" => 1_i64, "body" => "buy milk" },
    )
    .expect("insert into a fresh store");
    assert_eq!(
        support::rows(&db, "SELECT id, body FROM notes ORDER BY id"),
        [[Value::Int64(1), Value::Text("buy milk".to_owned())]]
    );

    // The store is the folder it was opened at. Nothing was written beside it.
    assert_eq!(support::listing(&around), ["notes"]);
    assert_eq!(
        support::listing(&folder),
        ["data", "disk_usage", "lock", "readers", "writer"],
        "the store is its data, the writer's lock, the readers' files, the folder's two numbers \
         and the writer's mark"
    );
    support::close(db);
}

/// A store's creation is all or nothing: a power cut anywhere in it leaves the folder as it was
/// before, with no store or with the old one whole. Each folder here is built as such a cut
/// leaves it: the new store's file `data.creating`, empty, written in part, or written whole
/// but not yet named `data`, in a folder a writer had taken; or written whole beside an
/// established store whose replacement was cut. Where there was no store, a read session and a
/// writer that may not create (or that is told to replace a store) are told the store is
/// missing, never that it is damaged and never an I/O error, and a writer that may create makes
/// a new, empty store that works. Where there was one, every open finds the old store's rows
/// whole, and a writer told to make a fresh store makes it. A writer's open leaves no
/// `data.creating` behind.
#[test]
fn a_creation_cut_anywhere_leaves_no_store_or_the_old_one_whole() {
    use contextdb::{Create, ReadSession};
    let around = support::folder("creation-cut");
    // The file of a store with rows 7 to 9: what a creation that got that far wrote.
    let db = support::open(&around.join("other"));
    support::declare(&db);
    support::insert(&db, 7..=9);
    support::close(db);
    let whole = std::fs::read(around.join("other/data")).unwrap();
    let leftovers: [(&str, &[u8], bool); 4] = [
        ("an empty data.creating", &[], false),
        (
            "a data.creating written in part",
            &whole[..whole.len() / 2],
            false,
        ),
        ("a data.creating written whole", &whole, false),
        ("a replacement cut beside the old store", &whole, true),
    ];
    let creates = [
        ("a writer that may not create", Some(Create::Never)),
        ("a writer that may create", Some(Create::IfMissing)),
        ("a writer told to make a fresh store", Some(Create::Fresh)),
        ("a read session", None),
    ];
    for (n, (case, leftover, replace)) in leftovers.into_iter().enumerate() {
        for (m, (who, create)) in creates.into_iter().enumerate() {
            // The folder a writer had taken, holding rows 1 to 3 when the store was there before.
            let folder = around.join(format!("cut-{n}-{m}"));
            let db = support::open(&folder);
            if replace {
                support::declare(&db);
                support::insert(&db, 1..=3);
            }
            support::close(db);
            if !replace {
                std::fs::remove_file(folder.join("data")).unwrap();
            }
            std::fs::write(folder.join("data.creating"), leftover).unwrap();
            let what = format!("{case}, {who}");
            let fresh = create == Some(Create::Fresh) || !replace;
            let Some(create) = create else {
                let session =
                    ReadSession::open_with_options(&folder, support::reader_options(None));
                match (replace, session) {
                    (true, Ok(session)) => support::assert_rows_are(&session, 1..=3),
                    (false, Err(Error::StoreMissing { path })) => assert_eq!(path, folder),
                    (_, other) => panic!(
                        "{what}: a session is served the old store, or told there is none; it got \
                         {:?}",
                        other.err()
                    ),
                }
                continue;
            };
            let mut options = DatabaseOpenOptions::default();
            options.create = create;
            let db = match (support::open_with(&folder, options), create, replace) {
                (Err(Error::StoreMissing { path }), Create::Never | Create::Fresh, false) => {
                    assert_eq!(path, folder, "{what}: the refusal names the store");
                    continue;
                }
                (Ok(_), Create::Never | Create::Fresh, false) => {
                    panic!("{what}: a store opened where its creation never finished");
                }
                (Ok(db), _, _) => db,
                (Err(error), _, _) => panic!("{what}: the open was refused: {error:?}"),
            };
            assert_eq!(db.created().unwrap(), fresh);
            assert!(
                !support::listing(&folder).contains(&"data.creating".to_owned()),
                "{what}: the writer's open removed what the cut creation left"
            );
            if fresh {
                assert!(
                    support::names(&db).is_empty(),
                    "{what}: the new store is empty, nothing of the cut creation in it"
                );
                support::declare(&db);
                support::insert(&db, 1..=3);
            }
            support::assert_rows_are(&db, 1..=3);
            let on_disk = support::rows(&db, "SHOW DISK_LIMIT")[0][3].clone();
            let data = Value::Int64(support::data_file(&folder) as i64);
            assert_eq!(
                on_disk, data,
                "{what}: room counts the data the open ended with"
            );
            support::assert_rows_are(&support::reopen(db, &folder), 1..=3);
        }
    }
}

#[test]
fn what_was_committed_is_there_after_close_and_reopen() {
    let folder = support::folder("close-and-reopen");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=20);
    support::insert_together(&db, 21..=40);
    support::run(&db, "DELETE FROM t WHERE id > 35");
    let db = support::reopen(db, &folder);
    support::assert_rows_are(&db, 1..=35);

    // The reopened store goes on from there.
    support::insert(&db, 36..=36);
    support::assert_rows_are(&support::reopen(db, &folder), 1..=36);

    // Closes of every clone from many threads at once let go of the store, and the folder then
    // opens for writing.
    let db = support::open(&folder);
    std::thread::scope(|s| {
        let clones = [(); 4].map(|()| db.clone());
        drop(db);
        clones
            .into_iter()
            .for_each(|db| _ = s.spawn(move || drop(db.close())));
    });
    support::assert_rows_are(&support::open(&folder), 1..=36);
}

#[test]
fn an_ivf_is_there_after_close_and_reopen() {
    let (folder, db) = support::built("ivf-after-reopen", 16, "INDEXING_THRESHOLD 1000", 2000);
    let query = support::gathered(99_000, 16);
    let sql = support::by_mode(None, "INDEXED", 10);
    // The partitions as inspection lists them, and an indexed search's rows and work.
    let state = |db: &contextdb::Database| {
        let result = support::answer(db, &sql, &query);
        (
            support::shown(db, "SHOW VECTOR_PARTITIONS"),
            result.rows().to_vec(),
            result.distance_evaluations(),
            support::watermark(db),
        )
    };
    let before = state(&db);
    assert_eq!(support::field(&before.0[0], "lists"), &Value::Int64(45));
    let db = support::reopen(db, &folder);
    assert!(state(&db) == before, "the IVF after reopen");
    // Nothing is left to build: a cycle makes no commit.
    assert_eq!(support::maintenance(&db), (1, 0));
    assert!(state(&db) == before, "after one more cycle");
}

// Extends the reopen journey above: no existing test copies a pinned view to a new store.
#[test]
fn an_exported_snapshot_opens_and_answers_as_its_source_did() {
    let (folder, db) = support::built("export-source", 16, "INDEXING_THRESHOLD 1000", 2000);
    support::close(db);
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    let runs = Arc::new(AtomicU64::new(0));
    let counted = runs.clone();
    options.schedule("advance", move |_| {
        counted.fetch_add(1, SeqCst);
        Ok(())
    });
    let db = support::open_with(&folder, options.clone()).unwrap();
    run(
        &db,
        "CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK advance",
    );
    run(&db, "CREATE INDEX docs_tag ON docs (ctx, tag)");
    run(&db, "ALTER TABLE docs SET MAINTAIN COUNT (ctx)");
    support::insert_doc(&db, 2001, "a", Some(support::gathered(2001, 16))).unwrap();
    db.run_all(&[
        "CREATE TABLE edges (source_id INTEGER REFERENCES docs(id), \
        target_id INTEGER REFERENCES docs(id), edge_type TEXT, PRIMARY KEY (source_id, target_id))",
        "INSERT INTO edges VALUES (1, 2, 'CITES'), (2, 2001, 'CITES')",
    ]);
    db.run_all(&[
        "CREATE TABLE links (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL)",
        "INSERT INTO links VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', 'CITES')",
        "ALTER TABLE links RENAME COLUMN edge_type TO kind",
    ]);
    run(
        &db,
        "CREATE TABLE payloads (id INTEGER PRIMARY KEY, body TEXT, doc JSON)",
    );
    let data = params! {
        "body" => "large text".repeat(4096),
        "doc" => contextdb::serde_json::json!({"text": "large JSON".repeat(4096)})
    };
    db.execute("INSERT INTO payloads VALUES (1, $body, $doc)", &data)
        .unwrap();
    std::fs::write(folder.join("identity.key"), b"source secret").unwrap();
    let around = support::folder("export-copies");
    let dest = around.join("copy");
    let before = support::watermark(&db);
    let checked = db.verify().unwrap();
    db.export_snapshot(&dest).expect("export every record kind");
    assert_eq!(support::watermark(&db), before);
    assert!(!dest.join("identity.key").exists());
    // A reader that moves rows to `spill/` may be the first to open the copy.
    let spilling = "SELECT d.id FROM docs d JOIN payloads p ON p.id = 1 \
                    ORDER BY p.body, d.id DESC LIMIT 1 OFFSET 2000";
    let first = support::open_reader(&dest, Some(16 << 20));
    let first = first
        .execute(spilling, &params! {})
        .map(|answer| answer.rows().to_vec());
    assert_eq!(first.unwrap(), rows(&db, spilling));
    now.store(109, SeqCst);
    let copy = support::open_with(&dest, options).unwrap();
    assert_eq!(*copy.verify().unwrap(), *checked);
    assert_eq!(support::names(&copy), support::names(&db));
    for table in support::names(&db) {
        assert_eq!(printed(&copy, &table), printed(&db, &table));
    }
    for sql in [
        "SELECT * FROM docs ORDER BY id",
        "SELECT * FROM edges ORDER BY source_id, target_id",
        "SELECT * FROM payloads ORDER BY id",
        "SELECT id FROM docs WHERE ctx = 'a' AND tag = 7 ORDER BY id",
        "SELECT ctx, COUNT(*) FROM docs GROUP BY ctx",
        "SHOW VECTOR_INDEXES",
        "SHOW VECTOR_PARTITIONS",
    ] {
        assert_eq!(rows(&copy, sql), rows(&db, sql), "{sql}");
    }
    let graph = "SELECT 1 FROM GRAPH_TABLE(links MATCH (a)-[:CITES]->(b) COLUMNS (b.id AS i))";
    let refused =
        |on: &contextdb::Database| on.execute(graph, &params! {}).unwrap_err().to_string();
    assert_eq!(refused(&copy), refused(&db), "the same relationships: none");
    let sql = support::by_mode(None, "INDEXED", 10);
    let q = support::gathered(99_000, 16);
    assert_eq!(answer(&copy, &sql, &q).rows(), answer(&db, &sql, &q).rows());
    // The copied schedule falls due at the same second as its source's: both run then.
    for (time, due) in [(109, 0), (110, 2)] {
        now.store(time, SeqCst);
        copy.finish_background_work().unwrap();
        db.finish_background_work().unwrap();
        assert_eq!(
            runs.load(SeqCst),
            due,
            "at {time} the copy's schedule and its source's have run alike"
        );
    }
    // Dropped, the schedule needs no code in the opens below.
    for on in [&copy, &db] {
        run(on, "DROP SCHEDULE timer");
    }
    support::insert_doc(&copy, 2002, "a", Some(q)).unwrap();
    assert!(db.export_snapshot(&dest).is_err(), "destination exists");
    // Of two exports racing to one destination one has it; the other leaves nothing behind.
    let raced = around.join("raced");
    let entries = || {
        let names = std::fs::read_dir(&around)
            .unwrap()
            .map(|e| e.unwrap().file_name());
        names.collect::<std::collections::BTreeSet<_>>()
    };
    let before = entries();
    let ends = std::thread::scope(|s| {
        let export = || s.spawn(|| db.export_snapshot(&raced).is_ok());
        [export(), export()].map(|end| end.join().unwrap())
    });
    assert_eq!(ends.iter().filter(|won| **won).count(), 1, "{ends:?}");
    let added: Vec<_> = entries().difference(&before).cloned().collect();
    assert_eq!(
        added,
        ["raced"],
        "the winner's destination is all the race added"
    );
    let copy = support::reopen(copy, &dest);
    assert_eq!(int(&copy, "SELECT COUNT(*) FROM docs"), 2002);
    assert_eq!(int(&db, "SELECT COUNT(*) FROM docs"), 2001);
    support::close(copy);
    support::close(db);
    let db = support::open_limited(&folder, support::opening::opening_charge(&folder, None));
    match db.export_snapshot(around.join("no-room")).map(drop) {
        Err(error @ Error::MemoryLimitExceeded { .. }) => {
            assert!(error.to_string().contains("MEMORY_LIMIT"), "{error}");
        }
        other => panic!("export with no spare memory gave {other:?}"),
    }
    support::close(db);
    let armed = Arc::new(AtomicBool::new(false));
    let storage = support::storage({
        let armed = armed.clone();
        move |call| {
            if let support::Call::Read(_, bytes) = call
                && armed.load(SeqCst)
                && let Some(byte) = bytes.get_mut(16)
            {
                *byte ^= 0xFF;
            }
        }
    });
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    options.memory_limit = contextdb::MemoryLimit::from_mib(64);
    let db = support::open_with(&folder, options).unwrap();
    armed.store(true, SeqCst);
    match db.export_snapshot(around.join("damaged")).map(drop) {
        Err(Error::StoreCorrupted { path, .. }) => assert_eq!(path, folder),
        other => panic!("damage met during export gave {other:?}"),
    }
    armed.store(false, SeqCst);
    support::close(db);
}

/// The storage fork is one dependency named by its address, a fixed commit and its exact
/// release, with the upstream release it carries written above it, and no copy of it sits in
/// the tree. A path named `:memory:` is a durable folder.
#[test]
fn the_storage_fork_is_named_by_address_commit_and_release_and_a_path_named_memory_is_a_folder() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let read = |path: &str| std::fs::read_to_string(root.join(path)).unwrap();
    let engine = read("crates/contextdb/Cargo.toml");
    let lines: Vec<&str> = engine.lines().collect();
    let fork: Vec<usize> = (0..lines.len())
        .filter(|at| lines[*at].contains("\"contextdb-redb\""))
        .collect();
    let [at] = fork[..] else {
        panic!("the engine names the storage fork once: lines {fork:?}")
    };
    let line = lines[at];
    let said = format!("the fork is fetched by address at a fixed commit, exact release: {line}");
    assert!(
        line.contains("git = \"https://github.com/context-graph-ai/redb\""),
        "{said}"
    );
    assert!(line.contains("version = \"=1.0.0\""), "{said}");
    let rev = line
        .split("rev = \"")
        .nth(1)
        .and_then(|r| r.split('"').next());
    let hex = |r: &str| r.len() == 40 && r.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    assert!(rev.is_some_and(hex), "{said}");
    let above = at.checked_sub(1).map(|a| lines[a]);
    let carried = "the upstream release the fork carries is written above it";
    assert_eq!(
        above,
        Some("# contextdb-redb 1.0.0+redb.5.0.0"),
        "{carried}"
    );
    assert!(
        !root.join("redb").exists(),
        "no copy of the fork sits in the tree"
    );
    let cli = "the shell renames no dependency: the storage fork reaches it through the engine";
    assert!(
        !read("crates/contextdb-cli/Cargo.toml").contains("package = "),
        "{cli}"
    );
    // A store works with no internet: no network crate is a dependency that is always built.
    for net in ["iroh", "quinn", "tokio", "hyper", "reqwest"] {
        let always = engine
            .lines()
            .filter(|l| l.starts_with(net) && !l.contains("optional"));
        assert_eq!(always.count(), 0, "{net} is a dependency of every build");
    }
    // There is no in-memory door: this name is a durable folder.
    let memory = support::folder("named-memory").join(":memory:");
    support::close(support::open(&memory));
    assert!(memory.is_dir());
}

#[test]
fn the_thread_count_follows_open_handles_only() {
    // The census counts this process's threads, so it runs alone in a child: other tests of a
    // plain `cargo test` run start and end threads of their own.
    if support::role().is_none() {
        let folder = support::folder("threads-engine-child");
        let test = "the_thread_count_follows_open_handles_only";
        let mut child = support::Child::start(test, "threads", &folder);
        child.expect("threads ok");
        child.end();
        return;
    }
    #[cfg(target_os = "linux")]
    let before_open = support::all_others_wait();
    let clock = Arc::new(support::At(Arc::default()));
    let options = support::clock_options(clock.clone());
    let db = Database::open_with_options(support::folder("threads-engine"), options).unwrap();
    assert!(
        Arc::strong_count(&clock) > 2,
        "the open store holds the clock"
    );
    support::declare(&db);
    support::insert_together(&db, 1..=1000);
    db.finish_background_work().unwrap();

    // A finished run may still be leaving its thread or parking it for reuse.
    // Compare the actual idle threads, without waking unrelated jobs for a second pass.
    #[cfg(target_os = "linux")]
    let after_import = {
        let idle = support::all_others_wait();
        assert!(
            idle.len() > before_open.len(),
            "the open store has a worker"
        );
        idle
    };
    support::insert_together(&db, 1001..=1001);
    #[cfg(target_os = "linux")]
    assert_eq!(
        support::all_others_wait(),
        after_import,
        "an append left another thread"
    );

    support::close(db);
    #[cfg(target_os = "linux")]
    assert_eq!(
        support::all_others_wait(),
        before_open,
        "a thread outlived the handle"
    );
    assert_eq!(Arc::strong_count(&clock), 1, "the clock was released");
    support::say("threads ok");
}

#[test]
fn the_engine_never_replaces_the_hosts_panic_hook() {
    let seen = Arc::new(AtomicU64::new(0));
    let counted = seen.clone();
    std::panic::set_hook(Box::new(move |info| {
        let own = info.payload().downcast_ref::<&str>();
        if own.is_some_and(|text| text.starts_with("hook-probe")) {
            counted.fetch_add(1, SeqCst);
        }
    }));
    let probe = || std::panic::catch_unwind(|| panic!("hook-probe")).unwrap_err();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage(|_| panic!("hook-probe in the door")));
    let door =
        std::panic::AssertUnwindSafe(|| support::open_with(&support::folder("hook-door"), options));
    let _ = std::panic::catch_unwind(door);
    let doors = seen.load(SeqCst);
    assert!(doors > 0, "the door's panic reached the hook");
    support::close(support::open(&support::folder("hook-plain")));
    probe();
    assert_eq!(seen.load(SeqCst), doors + 1, "the host's hook is installed");
}

#[test]
fn a_damaged_index_that_retain_keeps_is_told_with_its_table() {
    let folder = support::folder("retain-index-damaged");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE logs (id INTEGER PRIMARY KEY) RETAIN 7 DAYS",
        "INSERT INTO logs VALUES (1), (2)",
    ]);
    support::close(db);
    let mut lost = false;
    support::raw::change_records(&folder, "index", |_| std::mem::replace(&mut lost, true));
    match support::open(&folder).verify() {
        Err(Error::StoreCorrupted { reason, .. }) => assert_eq!(
            reason.to_string(),
            "the index that RETAIN keeps for logs disagrees with its rows"
        ),
        other => panic!("two rows and one entry: {other:?}"),
    }
}

#[test]
fn the_content_size_is_the_live_bytes_and_its_walk_reads_each_record_once() {
    let size = |db: &Database| rows(db, "SHOW CONTENT_SIZE");
    let twin = |name: &str, live: std::ops::RangeInclusive<i64>| {
        let db = support::open(&support::folder(name));
        support::declare_current_only(&db);
        support::insert_together(&db, live);
        size(&db)
    };
    let folder = support::folder("content-history");
    let db = support::open(&folder);
    support::declare_current_only(&db);
    support::insert_together(&db, 1..=300);
    let full = twin("content-300", 1..=300);
    assert_eq!(size(&db), full, "after the inserts");
    run(&db, "UPDATE t SET name = name WHERE id <= 100");
    assert_eq!(size(&db), full, "a replaced row is counted once");
    run(&db, "DELETE FROM t WHERE id > 250");
    run(&db, "PURGE FROM t WHERE id > 200");
    assert_eq!(size(&db), twin("content-200", 1..=200), "live rows only");
    // A table that declares no history keeps a deleted row's versions, there to read (entry 5).
    let kept = support::open_with_rows(&support::folder("content-kept"), [1]);
    run(&kept, "DELETE FROM t WHERE id = 1");
    let versions = kept.row_versions("t", &[Value::Int64(1)], 1).unwrap();
    assert!(!versions.rows.rows().is_empty(), "history is kept");
    let Value::Int64(bytes) = size(&db)[0][7] else {
        panic!()
    };
    assert!(
        bytes as u64 <= support::data_file(&folder),
        "within the pages"
    );
    // The walk reads each record once: no more bytes than the store holds, at either size.
    for rows in [500, 5000] {
        let folder = support::folder(&format!("content-walk-{rows}"));
        support::close(support::open_with_rows(&folder, 1..=rows));
        let (door, read) = support::counting_bytes_read();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(door);
        let db = support::open_with(&folder, options).unwrap();
        let opened = read.load(SeqCst);
        size(&db);
        let walked = read.load(SeqCst) - opened;
        assert!(
            walked <= support::data_file(&folder),
            "{rows} rows read once"
        );
    }
}

/// A plug-in whose open or close hook fails as set; it counts its closes and keeps every
/// statement it is shown.
#[derive(Default)]
struct Hooks {
    open: bool,
    close: bool,
    closes: AtomicU64,
    heard: std::sync::Mutex<Vec<String>>,
}
impl contextdb::DatabasePlugin for Hooks {
    fn on_open(&self) -> contextdb::Result<()> {
        self.open
            .then(|| Error::Raised {
                message: "open hook".into(),
            })
            .map_or(Ok(()), Err)
    }
    fn on_close(&self) -> contextdb::Result<()> {
        self.closes.fetch_add(1, SeqCst);
        self.close
            .then(|| Error::Raised {
                message: "close hook".into(),
            })
            .map_or(Ok(()), Err)
    }
    fn on_query(&self, sql: &str) -> contextdb::Result<()> {
        self.heard.lock().unwrap().push(sql.into());
        Ok(())
    }
}

/// Who is told of a failed close: a holder that is not the last closes nothing
/// and succeeds; the last holder's close returns the drive's failure, else the close hook's, else
/// success; and the file is closed whatever failed before it.
#[test]
fn the_last_close_returns_the_first_failure_and_closes_the_file() {
    for case in ["", "sync", "sync hook", "hook", "close"] {
        let (fails, hook) = (case.trim_end_matches("hook").trim(), case.contains("hook"));
        let folder = support::folder(&format!("last-close-{fails}-{hook}"));
        let armed = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let (refusing, seen) = (armed.clone(), closed.clone());
        let refused = format!("the drive refused the {fails}");
        let mut options = DatabaseOpenOptions::default();
        options.plugin = Some(Arc::new(Hooks {
            close: hook,
            ..Default::default()
        }));
        options.storage = Some(support::failing_storage(move |call| {
            let call = match call {
                support::Call::Sync => "sync",
                support::Call::Close => {
                    seen.store(true, SeqCst);
                    "close"
                }
                _ => "",
            };
            match refusing.load(SeqCst) && !call.is_empty() && call == fails {
                true => Err(std::io::Error::other(refused.clone())),
                false => Ok(()),
            }
        }));
        let db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert(&db, 1..=3);
        let last = db.scoped_with_constraints(None, None, None);
        armed.store(true, SeqCst);
        let Err(contextdb::CloseError::StillHeld(db)) = db.close() else {
            panic!("a close while another clone is open closes nothing");
        };
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM t"),
            3,
            "a close refused as still held gives back a handle that answers"
        );
        drop(db);
        assert_eq!(
            int(&last, "SELECT COUNT(*) FROM t"),
            3,
            "the store answers the last holder"
        );
        let result = last.close().map_err(contextdb::CloseError::into_error);
        match (fails, hook) {
            ("", false) => assert!(result.is_ok(), "a sound close succeeds: {result:?}"),
            ("", true) => assert!(
                matches!(&result, Err(Error::Raised { message: m }) if m.as_ref() == "close hook"),
                "a hook that fails on a sound drive is what the last close returns: {result:?}"
            ),
            _ => assert!(
                matches!(&result, Err(Error::StoreIo { reason, .. }) if reason.contains(fails)),
                "the drive's failure, which outranks the hook, is what the last close returns: {result:?}"
            ),
        }
        assert!(
            closed.load(SeqCst),
            "{case}: the file is closed in any case"
        );
    }
    // A transaction that is never ended keeps the store open: the close is refused for as long
    // as it is counted, and every refusal gives back a handle that answers.
    let mut db = support::open(&support::folder("last-close-forgotten"));
    support::declare(&db);
    support::insert(&db, 1..=3);
    std::mem::forget(db.transaction().expect("begin"));
    for attempt in 1..=2 {
        let Err(contextdb::CloseError::StillHeld(back)) = db.close() else {
            panic!("close {attempt} tore the store down under a transaction that is still open");
        };
        assert_eq!(
            int(&back, "SELECT COUNT(*) FROM t"),
            3,
            "close {attempt}: the handle a refused close gives back answers"
        );
        db = back;
    }
}

/// The handle's rules at open: a failed `on_open` runs no `on_close`, and
/// `on_query` is shown every submitted statement, one that fails to parse included.
#[test]
fn a_failed_open_hook_runs_no_close_hook_and_on_query_sees_every_statement() {
    let failing = Arc::new(Hooks {
        open: true,
        ..Default::default()
    });
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(failing.clone());
    let opened = support::open_with(&support::folder("hook-open-fails"), options);
    assert!(opened.is_err(), "the open hook's failure refuses the open");
    assert_eq!(failing.closes.load(SeqCst), 0, "no close after failed open");
    let hooks = Arc::new(Hooks::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(hooks.clone());
    let folder = support::folder("hook-hears-all");
    let db = support::open_with(&folder, options.clone()).unwrap();
    support::refusal(&db, "SELEC 1");
    let heard = hooks.heard.lock().unwrap().clone();
    let saw_bad_sql = heard.iter().any(|s| s.contains("SELEC 1"));
    assert!(saw_bad_sql, "on_query sees bad SQL: {heard:?}");
    support::close(db);
    let before = hooks.closes.load(SeqCst);
    let db = support::open_with(&folder, options).unwrap();
    drop(db);
    assert_eq!(hooks.closes.load(SeqCst), before + 1);
}

/// `on_query` is shown each statement of `db.execute` and of a transaction, and the code of a
/// trigger and of a schedule runs inside one: a statement refused before it is planned is shown
/// too, once, in its turn.
#[test]
fn on_query_sees_each_statement_of_trigger_and_schedule_code_once_and_refused_ones_too() {
    const CODE: [&str; 4] = [
        "SELEC 1",
        "SET CASCADE_DEPTH_LIMIT 2",
        "DROP TRIGGER code",
        "SELECT id FROM t",
    ];
    let hooks = Arc::new(Hooks::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(hooks.clone());
    let answers = Arc::new(std::sync::Mutex::new(Vec::new()));
    let run_all = |save: &contextdb::InSave<'_>, answers: &std::sync::Mutex<Vec<_>>| {
        let each = CODE.map(|sql| save.execute(sql, &params! {}).map(drop));
        answers.lock().unwrap().extend(each);
        Ok(())
    };
    let told = answers.clone();
    options.trigger("code", move |save, _| run_all(save, &told));
    let told = answers.clone();
    options.schedule("code", move |save| run_all(save, &told));
    let now = Arc::new(AtomicU64::new(100));
    options.clock = Some(Arc::new(support::At(now.clone())));
    let db = support::open_with(&support::folder("hook-hears-code"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER code ON t WHEN INSERT",
        "CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK code",
    ]);
    for by in ["trigger", "schedule"] {
        hooks.heard.lock().unwrap().clear();
        let submitted: &[&str] = if by == "trigger" {
            run(&db, "INSERT INTO t VALUES (1)");
            &["INSERT INTO t VALUES (1)"]
        } else {
            now.fetch_add(10, SeqCst);
            db.finish_background_work().unwrap();
            &[]
        };
        assert_eq!(
            *hooks.heard.lock().unwrap(),
            [submitted, &CODE].concat(),
            "a host that counts statements misses none of a {by}'s code, and counts none twice"
        );
        let answers: Vec<_> = answers.lock().unwrap().drain(..).collect();
        assert!(
            matches!(
                &answers[..],
                [
                    Err(Error::UnexpectedWord { .. }),
                    Err(Error::CallbackReentry { operation: set }),
                    Err(Error::CallbackReentry { operation: dropped }),
                    Ok(()),
                ] if set.starts_with("SET ") && dropped == "DROP TRIGGER"
            ),
            "being heard changes no answer in a {by}'s code: {answers:?}"
        );
    }
    support::close(db);
}

/// An open that dropped a damaged newest commit and then fails (here, the host's `on_open`) still
/// tells the user: its error is `OpenedPastDamage`, naming the store and the cause. Without that
/// the failed open would end the handle and the next open would stay silent.
#[test]
fn an_open_that_fails_after_dropping_a_damaged_commit_says_so_and_names_the_cause() {
    let folder = support::folder("failed-open-past-damage");
    let live = support::open(&folder.join("live"));
    support::declare(&live);
    support::insert(&live, 1..=5);
    let store = folder.join("store");
    support::damage::left_damaged(&folder.join("live"), &store);
    support::close(live);

    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(Arc::new(Hooks {
        open: true,
        ..Default::default()
    }));
    match support::open_with(&store, options) {
        Err(Error::OpenedPastDamage { path, error }) => {
            assert!(
                path.ends_with("store"),
                "the error names the store: {path:?}"
            );
            assert!(
                matches!(*error, Error::Raised { message: ref cause } if cause.as_ref() == "open hook"),
                "the error carries the cause of the failed open: {error:?}"
            );
        }
        other => panic!("a failed open past a damaged commit got {:?}", other.err()),
    }
}

/// A growth happens whole or leaves nothing. A lengthening that fails part way
/// through writing zeros is cut back to the file's old length, and the store stays usable; when
/// the cut-back fails too, the length is not known and the handle refuses every later call,
/// a full disk included, which is then not told as one to try again.
#[test]
fn a_growth_that_fails_part_way_is_cut_back_or_fails_the_handle() {
    for case in [
        "cut back",
        "cut-back fails",
        "disk full",
        "disk full, cut-back fails",
    ] {
        let cut_back_fails = case.ends_with("cut-back fails");
        let folder = support::folder(&format!("growth-part-way-{}", case.replace(' ', "-")));
        let (armed, file) = (Arc::new(AtomicBool::new(false)), folder.join("data"));
        let growing = armed.clone();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage(move |call| match call {
            support::Call::Resize(len) if growing.load(SeqCst) => {
                let now = std::fs::metadata(&file)?.len();
                if len > now {
                    let zeros = std::fs::OpenOptions::new().write(true).open(&file)?;
                    zeros.set_len(now + (len - now) / 2)?; // the zeros reach half way
                    Err(match case.starts_with("disk full") {
                        true => std::io::ErrorKind::StorageFull.into(),
                        false => std::io::Error::other("the drive gave out writing zeros"),
                    })
                } else if cut_back_fails {
                    Err(std::io::Error::other("the drive refused the cut-back"))
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }));
        let db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert(&db, 1..=1);
        let before = support::data_file(&folder);
        let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
        armed.store(true, SeqCst);
        let body = params! {"body" => support::letters(2, 8 << 20)};
        let grown = db.execute("INSERT INTO t VALUES(2,$body,0)", &body);
        armed.store(false, SeqCst);
        assert!(grown.is_err(), "the growth was refused");
        if case == "disk full" {
            let said = "a full disk is told as one";
            assert!(
                matches!(grown, Err(Error::DiskFull { .. })),
                "{said}: {grown:?}"
            );
        }
        if cut_back_fails {
            assert!(!matches!(grown, Err(Error::DiskFull { .. })), "{grown:?}");
            let later = (
                db.execute("SELECT 1", &params! {}).is_err(),
                db.table_names().is_err(),
                session.execute("SELECT 1", &params! {}).is_err(),
            );
            let said = "a failed cut-back fails the handle and a read session opened before it";
            assert_eq!(later, (true, true, true), "{said}");
        } else {
            let after = support::data_file(&folder);
            assert_eq!(after, before, "a refused growth leaves the length");
            support::insert(&db, 3..=3);
            let rows = int(&db, "SELECT COUNT(*) FROM t");
            assert_eq!(rows, 2, "the store stays usable");
        }
        drop(db);
    }
}

/// Every store this release makes carries its format line, synced before the storage library
/// writes its magic, so no file with that magic lacks one: a
/// new folder, an export, an empty `data`, and a `data` linked to an empty file elsewhere.
#[test]
fn every_new_store_carries_its_line_synced_before_redbs_magic() {
    const MAGIC: &[u8] = b"redb\x1a\x0a\xa9\x0d\x0a";
    let around = support::folder("format-line");
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let calls = calls.clone();
        move |call| match call {
            support::Call::Write(at, bytes) => {
                calls.lock().unwrap().push((at, bytes.starts_with(MAGIC)))
            }
            support::Call::Sync => calls.lock().unwrap().push((u64::MAX, false)),
            _ => {}
        }
    }));
    let db = support::open_with(&around.join("new"), options).unwrap();
    let calls = calls.lock().unwrap().clone();
    let said = format!("the line is written and synced before the magic: {calls:?}");
    assert_eq!(calls[..2], [(3840, false), (u64::MAX, false)], "{said}");
    let magic = calls.iter().position(|c| *c == (0, true));
    assert!(magic > Some(1), "{said}");
    db.export_snapshot(around.join("export")).unwrap();
    support::close(db);
    std::fs::create_dir_all(around.join("linked")).unwrap();
    std::fs::create_dir_all(around.join("empty")).unwrap();
    std::fs::write(around.join("empty/data"), b"").unwrap();
    std::fs::write(around.join("elsewhere"), b"").unwrap();
    std::os::unix::fs::symlink(around.join("elsewhere"), around.join("linked/data")).unwrap();
    let release = env!("CARGO_PKG_VERSION");
    for name in ["new", "export", "empty", "linked"] {
        let folder = around.join(name);
        // An empty `data` file is made a store where it is, even by an open that may not create.
        let mut options = DatabaseOpenOptions::default();
        if name == "empty" {
            options.create = contextdb::Create::Never;
        }
        let db = support::open_with(&folder, options).unwrap();
        assert_eq!(
            db.created().unwrap(),
            matches!(name, "empty" | "linked"),
            "{name}"
        );
        support::close(db);
        let lines = support::format_lines(&folder);
        let said = format!("{name}: line 0 names format 1 and this release; line 1 is unwritten");
        let wanted = [support::format_line(1, release), vec![0; 128]].concat();
        assert_eq!(lines, wanted, "{said}");
        let read = contextdb::ReadSession::open(&folder, Default::default()).unwrap();
        let format = read.store_format().unwrap();
        assert_eq!((format.number, &*format.release), (1, release), "{said}");
    }
}

#[test]
fn a_folder_that_is_no_store_is_told_its_data_file_was_not_changed() {
    let around = support::folder("no-store");
    let [stock, short] = ["stock", "short"].map(|name| around.join(name));
    std::fs::create_dir_all(&stock).unwrap();
    support::raw::stock(&stock.join("data"));
    std::fs::create_dir_all(&short).unwrap();
    std::fs::write(short.join("data"), b"eleven byte").unwrap();
    for folder in [&stock, &short] {
        let data = std::fs::read(folder.join("data")).unwrap();
        let writer = support::open_with(folder, DatabaseOpenOptions::default()).err();
        let reader = ReadSession::open(folder, Default::default()).err();
        for error in [writer, reader] {
            let error = error.expect("the open is refused");
            assert!(matches!(error, Error::NotAStore { .. }), "{error:?}");
            assert_eq!(
                error.to_string(),
                format!(
                    "cannot open {}: its file `data` carries no contextdb store format number, so no \
                 contextdb release made it; `data` was not changed; give the path of a store \
                 contextdb made",
                    folder.display()
                )
            );
        }
        assert!(std::fs::read(folder.join("data")).unwrap() == data);
    }
}

/// A store a later release marked names that release and the step to take.
/// A line whose number changed after its check is no line: the other decides.
#[test]
fn a_store_this_release_did_not_mark_is_refused_by_its_line_and_left_unchanged() {
    let newer = support::folder("format-refusals").join("newer");
    let db = support::open(&newer);
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::close(db);
    let mut line = support::format_line(2, "9.9.9");
    support::write_format_line(&newer, 1, &line);
    let marked: &[&str] = &[
        "contextdb 9.9.9 marked it with store format 2",
        "not damaged",
        "nothing was changed",
        "install that release of contextdb, or a newer one",
    ];
    let data = std::fs::read(newer.join("data")).unwrap();
    let writer = support::open_with(&newer, DatabaseOpenOptions::default()).err();
    let reader = ReadSession::open(&newer, Default::default()).err();
    for error in [writer, reader] {
        support::assert_format_refusal(&error.expect("the open is refused"), marked);
    }
    assert!(std::fs::read(newer.join("data")).unwrap() == data);
    line[23] = b'3'; // the number, changed after its check was written
    support::write_format_line(&newer, 1, &line);
    support::close(support::open(&newer));
    let reader = contextdb::ReadSession::open(&newer, Default::default()).unwrap();
    assert_eq!(int(&reader, "SELECT COUNT(*) FROM t"), 3, "line 0 decides");
}

/// A format line damaged on disk is damage: a writer and a reader each refuse the store as
/// corrupt, naming the bytes the lines hold, never as a store no release made or one a later
/// release marked, and change nothing. While the other line is sound, that line decides.
#[test]
fn a_damaged_format_line_is_refused_as_damage_unless_the_other_line_is_sound() {
    let around = support::folder("format-damage");
    let sound = support::format_line(1, env!("CARGO_PKG_VERSION"));
    let mut flipped = sound.clone();
    flipped[0] ^= 0xff;
    let rows: [(&str, [&[u8]; 2], bool); 3] = [
        ("flipped", [&flipped[..], &[0; 128]], false),
        ("overwritten", [&[0xa5; 128], &[0x5a; 128]], false),
        ("flipped-beside-sound", [&flipped[..], &sound[..]], true),
    ];
    for (name, [line_0, line_1], opens) in rows {
        let folder = around.join(name);
        let db = support::open(&folder);
        support::declare(&db);
        support::insert(&db, 1..=3);
        support::close(db);
        support::write_format_line(&folder, 0, line_0);
        support::write_format_line(&folder, 1, line_1);
        let data = std::fs::read(folder.join("data")).unwrap();
        if opens {
            let said = format!("{name}: the sound line names this format, so the store opens");
            let db = support::open_with(&folder, DatabaseOpenOptions::default()).expect(&said);
            assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), 3, "{said}");
            support::close(db);
            let reader = contextdb::ReadSession::open(&folder, Default::default()).expect(&said);
            assert_eq!(int(&reader, "SELECT COUNT(*) FROM t"), 3, "{said}");
            continue;
        }
        let writer = support::open_with(&folder, DatabaseOpenOptions::default()).err();
        let reader = contextdb::ReadSession::open(&folder, Default::default()).err();
        for error in [writer, reader] {
            let error = error.unwrap_or_else(|| panic!("{name}: a damaged store is refused"));
            let text = error.to_string();
            assert!(
                matches!(error, Error::StoreCorrupted { .. })
                    && text.contains("bytes 3840 to 4095"),
                "{name}: damage naming the lines' bytes, not a format refusal: {error:?}"
            );
        }
        let after = std::fs::read(folder.join("data")).unwrap();
        assert!(after == data, "{name}: data is left as it was");
    }
}

#[test]
fn compacting_with_no_disk_limit_leaves_the_commit_number_and_the_next_commit_is_the_next() {
    // The commit number a user sees counts commits of work. With no disk limit, a compaction
    // step refused while the pages the last commit freed wait is followed by one commit of
    // nothing so the pass goes on into them; that commit is the tidy-up's, so the number stays
    // where it was, through a reopen, and the user's next commit is the next number.
    let folder = support::folder("compaction-keeps-the-number");
    let db = support::open(&folder);
    run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=2000 {
        let row = params! { "id" => id, "body" => "x".repeat(6000) };
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    // A clean close gives back the free pages at the end of the file, so the pages the delete
    // frees are the only room below the end, and they wait for the next commit.
    let db = support::reopen(db, &folder);
    run(&db, "DELETE FROM notes WHERE id < 3");
    let before = support::watermark(&db);
    run(&db, "VACUUM");
    assert_eq!(
        support::watermark(&db),
        before,
        "compaction moved the commit number"
    );
    let db = support::reopen(db, &folder);
    assert_eq!(
        support::watermark(&db),
        before,
        "the reopened store has the commit number of its last commit of work"
    );
    run(&db, "INSERT INTO notes VALUES (1, 'again')");
    let next = support::watermark(&db);
    assert_eq!(
        next.get(),
        before.get() + 1,
        "the user's next commit is the next number"
    );
    let db = support::reopen(db, &folder);
    assert_eq!(support::watermark(&db), next, "and is kept");
    support::close(db);
}

#[test]
fn store_identity_survives_reopen_and_backup_but_export_and_regeneration_are_distinct() {
    let around = support::folder("store-identity");
    let folder = around.join("source");
    let db = support::open(&folder);
    let original = db.store_id().unwrap();
    let reader = db.read_session(Default::default()).unwrap();
    assert_eq!(reader.store_id().unwrap(), original);
    let hyphenated = original.as_uuid().hyphenated().to_string();
    assert_eq!(original.to_string(), hyphenated);
    assert_eq!(hyphenated.parse::<StoreId>().unwrap(), original);
    let json = serde_json::to_string(&original).unwrap();
    assert_eq!(json, format!("\"{hyphenated}\""));
    assert_eq!(serde_json::from_str::<StoreId>(&json).unwrap(), original);
    assert!(matches!(
        "not-a-uuid".parse::<StoreId>(),
        Err(Error::StoreIdInvalid { text }) if text == "not-a-uuid"
    ));
    assert!(serde_json::from_str::<StoreId>(r#""not-a-uuid""#).is_err());
    drop(reader);

    db.export_backup(around.join("backup")).unwrap();
    db.export_snapshot(around.join("copy")).unwrap();
    assert_eq!(
        support::open(&around.join("backup")).store_id().unwrap(),
        original
    );
    assert_ne!(
        support::open(&around.join("copy")).store_id().unwrap(),
        original
    );
    let db = support::reopen(db, &folder);
    assert_eq!(db.store_id().unwrap(), original);
    let pinned = support::snapshot_reader(&db);
    run(&db, "REGENERATE STORE_ID");
    let changed = db.store_id().unwrap();
    assert_ne!(changed, original);
    assert_eq!(pinned.store_id().unwrap(), original);
    drop(pinned);
    let db = support::reopen(db, &folder);
    assert_eq!(db.store_id().unwrap(), changed);
    support::close(db);
    let reader = ReadSession::open_with_options(&folder, support::reader_options(None)).unwrap();
    assert_eq!(reader.store_id().unwrap(), changed);
}

#[test]
fn an_open_refused_while_saving_the_disk_limit_reports_the_dropped_commit() {
    struct Veto;
    impl contextdb::DatabasePlugin for Veto {
        fn before_commit(
            &self,
            _: &contextdb::ChangeSet,
            _: contextdb::CommitSource,
        ) -> contextdb::Result<()> {
            Err(Error::Raised {
                message: "limit refused".into(),
            })
        }
    }
    let folder = support::folder("disk-limit-past-damage");
    let live = support::open(&folder.join("live"));
    support::declare(&live);
    support::insert(&live, 1..=5);
    let store = folder.join("store");
    support::damage::left_damaged(&folder.join("live"), &store);
    support::close(live);
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(Arc::new(Veto));
    options.disk_limit = Some(contextdb::DiskLimit::from_mib(32));
    let refused = support::open_with(&store, options)
        .err()
        .expect("saving the limit is refused");
    let Error::OpenedPastDamage { path, error } = refused else {
        panic!("lost the report of the dropped commit: {refused:?}");
    };
    assert_eq!(path, store);
    assert!(
        matches!(*error, Error::Raised { message: ref cause } if cause.as_ref() == "limit refused"),
        "{error:?}"
    );
}
