//! A store is one folder: made with no configuration, the same after close and reopen, and held
//! for writing by one process at a time, for as long as that process has it open and no longer.

#[path = "store/copy_beside_writes.rs"]
mod copy_beside_writes;
use crate::support;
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
fn a_store_is_made_in_a_folder_that_may_be_written_and_not_listed() {
    use std::os::unix::fs::PermissionsExt;
    let above = support::folder("not-listed");
    let mode = |bits| std::fs::set_permissions(&above, std::fs::Permissions::from_mode(bits));
    mode(0o300).unwrap();
    let made = Database::open(above.join("store"));
    mode(0o700).unwrap();
    run(&made.unwrap(), support::TABLE);
}

/// The code of a trigger and of a schedule gets the refusal of each statement it sends, and goes
/// on: a read after three refused statements answers.
#[test]
fn the_code_of_a_trigger_and_of_a_schedule_gets_each_statements_own_answer() {
    const CODE: [&str; 4] = [
        "SELEC 1",
        "SET CASCADE_DEPTH_LIMIT 2",
        "DROP TRIGGER code",
        "SELECT id FROM t",
    ];
    let mut options = DatabaseOpenOptions::default();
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
    let db = support::open_with(&support::folder("answers-to-code"), options).unwrap();
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "CREATE TRIGGER code ON t WHEN INSERT",
        "CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK code",
    ]);
    for by in ["trigger", "schedule"] {
        if by == "trigger" {
            run(&db, "INSERT INTO t VALUES (1)");
        } else {
            now.fetch_add(10, SeqCst);
            db.finish_background_work().unwrap();
        }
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
            "in a {by}'s code: {answers:?}"
        );
    }
    support::close(db);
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
