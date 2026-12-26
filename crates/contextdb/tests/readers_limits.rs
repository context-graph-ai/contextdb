//! Read-session limits have no SQL-script door. Extends readers.rs and memory.rs.
mod support;
use contextdb::{Create, Error, MemoryLimit, ReadLimits, ReadSession, Value, params};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use support::{Bytes, Observer};
#[test]
fn each_read_limit_refuses_by_name() {
    let folder = support::folder("session-limits");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE h (id INTEGER PRIMARY KEY, v VECTOR(2), source_id UUID, target_id UUID, edge_type TEXT)",
    );
    support::run(
        &db,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(2) RANK_POLICY \
         (JOIN h ON id, FORMULA '{vector_score}', SORT_KEY s))",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=2048_i64 {
        tx.execute(
            "INSERT INTO t VALUES ($id, $v)",
            &params! { "id" => id, "v" => vec![id as f32, 1.0] },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let defaults = ReadLimits::default();
    assert_eq!(defaults.result_rows, Some(500));
    assert_eq!(defaults.result_bytes, Some(4 << 20));
    assert_eq!(defaults.work, None, "no default work ceiling");
    assert_eq!(defaults.statement_timeout, Some(Duration::from_secs(5)));
    assert_eq!(
        defaults.memory,
        MemoryLimit::Default,
        "the size follows the limit of the program that opens the session"
    );
    assert_eq!(defaults.cursor_page_rows, 100);
    assert_eq!(defaults.cursor_page_bytes, 1 << 20);
    assert_eq!(defaults.cursor_idle, Some(Duration::from_secs(300)));
    assert_eq!(defaults.cursor_lifetime, Some(Duration::from_secs(1_800)));
    let size = |mib: i64| Some(mib << 20);
    for (share, memory, shown) in [
        (None, 16, [None, Some(50), Some(50), size(8), size(16)]),
        (Some(0), 16, [Some(0), Some(50), Some(0), Some(0), size(16)]),
        (
            Some(25),
            64,
            [Some(25), Some(25), Some(25), size(16), size(64)],
        ),
    ] {
        let limits = ReadLimits {
            cache_share: share,
            memory: MemoryLimit::Bytes(memory << 20),
            ..defaults.clone()
        };
        let session = db.read_session(limits).unwrap();
        let row = support::rows(&session, "SHOW READ_CACHE_SHARE").remove(0);
        let want = shown.map(|n| n.map_or(Value::Null, Value::Int64));
        assert_eq!(
            row, want,
            "share {share:?} under {memory} MiB: declared, default, effective percent, cache bytes, session memory"
        );
    }
    for (share, shown) in [
        (
            None,
            [
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Int64(8 << 20),
                support::text("unlimited"),
            ],
        ),
        (
            Some(50),
            [
                Value::Int64(50),
                Value::Null,
                Value::Null,
                Value::Int64(8 << 20),
                support::text("unlimited"),
            ],
        ),
        (
            Some(0),
            [
                Value::Int64(0),
                Value::Null,
                Value::Null,
                Value::Int64(0),
                support::text("unlimited"),
            ],
        ),
    ] {
        let limits = ReadLimits {
            cache_share: share,
            memory: MemoryLimit::Unlimited,
            ..defaults.clone()
        };
        let session = db.read_session(limits).unwrap();
        let row = support::rows(&session, "SHOW READ_CACHE_SHARE").remove(0);
        assert_eq!(
            row, shown,
            "unlimited memory with share {share:?}: declared, default, effective percent, cache bytes, session memory"
        );
    }
    let overflow_open = db
        .read_session(ReadLimits {
            cache_share: Some(100),
            memory: MemoryLimit::Bytes(u64::MAX - 1),
            ..defaults.clone()
        })
        .err();
    assert!(
        matches!(overflow_open, Some(Error::MemoryLimitExceeded { .. })),
        "u64::MAX - 1 at 100% cache share must refuse instead of overflowing: {overflow_open:?}"
    );
    let huge = 1u64 << 60;
    let huge_session = db
        .read_session(ReadLimits {
            cache_share: Some(0),
            memory: MemoryLimit::Bytes(huge),
            ..defaults.clone()
        })
        .unwrap();
    assert_eq!(
        support::rows(&huge_session, "SHOW READ_CACHE_SHARE").remove(0),
        [
            Value::Int64(0),
            Value::Int64(25),
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(huge as i64),
        ],
        "SHOW READ_CACHE_SHARE must not overflow on large finite memory limits"
    );
    let max_finite = u64::MAX - 1;
    let max_session = db
        .read_session(ReadLimits {
            cache_share: Some(0),
            memory: MemoryLimit::Bytes(max_finite),
            ..defaults.clone()
        })
        .unwrap();
    assert_eq!(
        support::rows(&max_session, "SHOW READ_CACHE_SHARE").remove(0),
        [
            Value::Int64(0),
            Value::Int64(24),
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(i64::MAX),
        ],
        "SHOW READ_CACHE_SHARE reports numeric byte limits as INTEGER clamped at i64::MAX"
    );
    for share in [95, 100] {
        let limits = ReadLimits {
            cache_share: Some(share),
            ..defaults.clone()
        };
        assert!(
            matches!(
                db.read_session(limits),
                Err(Error::MemoryLimitExceeded { .. })
            ),
            "a cache of {share}% leaves the session no memory"
        );
    }
    let invalid = ReadLimits {
        cache_share: Some(101),
        ..defaults.clone()
    };
    let Err(refused) = ReadSession::open(&folder, invalid) else {
        panic!("101 is refused")
    };
    assert_eq!(refused.name(), "InvalidValue");
    assert!(refused.message().contains("101"), "{refused}");
    assert_eq!(refused.help(), ["give a whole number from 0 to 100"]);
    let mut wide = defaults.clone();
    wide.result_rows = Some(10_000);
    wide.work = Some(1_000_000);
    wide.memory = MemoryLimit::Bytes(64 << 20);
    let all = "SELECT id FROM t";
    assert_eq!(support::rows(&db, all).len(), 2048);
    let bytes = Arc::new(Bytes::default());
    let measured = db
        .read_session_with_progress(wide.clone(), bytes.clone())
        .unwrap();
    assert_eq!(support::rows(&measured, all).len(), 2048);
    let assembled = *bytes.0.lock().unwrap();
    assert!(assembled > 0);
    let search = "SELECT id FROM t WHERE id + 0 > 0 ORDER BY v <=> $q USE VECTOR EXACT LIMIT 4";
    let q = params! { "q" => vec![1.0_f32, 1.0] };
    let mut rules = vec![("result-rows", all, 2048), ("result-bytes", all, assembled)];
    let auto = search.replace("EXACT", "AUTO");
    for sql in [all, "SELECT SUM(id) FROM t", search, auto.as_str()] {
        let reference = db.execute(sql, &q).unwrap();
        let work = reference.rows_examined() + reference.distance_evaluations();
        assert!(work >= 2048, "{sql}");
        if sql.contains("<=>") {
            assert!(reference.distance_evaluations() > 0);
        }
        rules.push(("work", sql, work));
    }
    for sql in ["SHOW VECTOR_INDEXES", "SHOW VECTOR_PARTITIONS"] {
        rules.push(("result-rows", sql, support::rows(&db, sql).len() as u64));
    }
    for file in [false, true] {
        let open = |limits| support::read_session(&db, &folder, file, limits);
        let default = open(defaults.clone()).unwrap();
        assert_eq!(support::memory_shown(&default, "limit"), (16 << 20).into());
        let sql = "SELECT id FROM t WHERE id = 1";
        let pages = || support::pages(default.execute(sql, &params! {}).unwrap().pages()).unwrap();
        let (cold, warm) = (pages(), pages());
        assert!(
            !file || (warm.0 > 0 && warm.1 == 0),
            "a file reader answers a lookup from its cache {cold:?}, {warm:?}"
        );
        let explained = default.explain(sql).unwrap();
        let text: Vec<_> = explained.lines().map(|line| vec![line.into()]).collect();
        assert_eq!(support::rows(&default, &format!("EXPLAIN {sql}")), text);
        // A syntax error is at the `)` of the text it was handed, as for `Database::explain`.
        for (wrong, line, column) in [
            ("SELECT id FROM )", 1, 16),
            ("  SELECT 'é' FROM )", 1, 19),
            ("SELECT id\n  FROM )", 2, 8),
        ] {
            let place = format!("syntax error at line {line}, column {column}, at or near ')'");
            let said = [db.explain(wrong), default.explain(wrong)];
            let said = said.map(|answer| answer.unwrap_err().to_string());
            assert_eq!(said, [&*place, &*place], "file {file}: {wrong}");
        }
        for &(field, sql, at) in &rules {
            let reference = db.execute(sql, &q).unwrap();
            for over in [false, true] {
                let mut limits = wide.clone();
                let cap = Some(at - u64::from(over));
                match field {
                    "result-rows" => limits.result_rows = cap,
                    "result-bytes" => limits.result_bytes = cap,
                    _ => limits.work = cap,
                }
                let session = open(limits).unwrap();
                let result = session.execute(sql, &q);
                if over {
                    let error = result.unwrap_err();
                    assert!(matches!(error, Error::ReadLimitExceeded { .. }));
                    assert!(
                        error.to_string().replace('_', "-").contains(field),
                        "{error}"
                    );
                } else {
                    assert_eq!(result.unwrap().rows(), reference.rows());
                }
                assert_eq!(support::int(&session, "SELECT COUNT(*) FROM t"), 2048);
            }
        }
        let mut floor = wide.clone();
        floor.memory = MemoryLimit::Bytes(1 << 20);
        let bytes = match open(floor.clone()) {
            Err(Error::MemoryLimitExceeded {
                requested_bytes, ..
            }) => requested_bytes,
            _ => panic!("M1: 1 MiB is under a reader's floor, and its refusal names it"),
        };
        floor.memory = MemoryLimit::Bytes(bytes);
        assert!(open(floor.clone()).is_ok());
        floor.memory = MemoryLimit::Bytes(bytes - 1);
        assert!(matches!(
            open(floor),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        let mut small = wide.clone();
        small.memory = MemoryLimit::Bytes(16 << 20);
        small.result_bytes = Some(64 << 20);
        let result = open(small)
            .unwrap()
            .execute("SELECT $body", &params! { "body" => "x".repeat(17 << 20) });
        assert!(matches!(result, Err(Error::MemoryLimitExceeded { .. })));
        let mut tables = wide.clone();
        tables.tables = Some(["t".to_owned()].into());
        let only = open(tables).unwrap();
        assert_eq!(*only.table_names().unwrap(), ["t"]);
        let error = only.declaration("h").err().unwrap();
        assert_eq!(error.name(), "TableNotAllowed");
        assert!(error.message().contains("table h"), "{error}");
        assert_eq!(error.help(), ["open a read session without that list"]);
        for sql in [
            "SELECT id FROM h",
            "SELECT id FROM t WHERE id IN (SELECT id FROM h)",
            "SELECT id FROM t ORDER BY v <=> $q USE RANK s LIMIT 1",
            "WITH h AS (SELECT id FROM t) SELECT b_id FROM GRAPH_TABLE(h MATCH (a)-[e]->(b) COLUMNS (b.id AS b_id))",
            "DELETE FROM h WHERE id = 99",
        ] {
            db.execute(sql, &q).unwrap();
            assert!(only.execute(sql, &q).is_err(), "{sql}");
            assert!(only.explain(sql).is_err(), "{sql}");
        }
        let sql =
            "SELECT x FROM GRAPH_TABLE(t MATCH (a)-[e]->(b) COLUMNS ((SELECT id FROM h) AS x))";
        assert!(matches!(
            only.execute(sql, &q),
            Err(Error::TableNotAllowed { table }) if table == "h"
        ));
        assert_eq!(support::int(&only, "SELECT COUNT(*) FROM t"), 2048);
        for sql in ["SHOW VECTOR_INDEXES", "SHOW VECTOR_PARTITIONS LIMIT 1"] {
            let rows = support::rows(&only, sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(rows[0][0], "t".into(), "{sql}");
        }
    }
    let ddl = |sql| support::run(&db, sql);
    ddl("CREATE TABLE edges (source_id UUID, target_id UUID, edge_type TEXT)");
    ddl("CREATE TABLE secret (id UUID PRIMARY KEY, context_id UUID CONTEXT_ID)");
    wide.tables = Some(["edges".to_owned()].into());
    let session = support::in_contexts(&db, &[1]).read_session(wide).unwrap();
    let node = "00000000-0000-0000-0000-000000000001";
    let sql = "SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[e]->(b) WHERE a.id = '00000000-0000-0000-0000-000000000001' COLUMNS (b.id AS b_id))";
    let probe = || match session.execute(sql, &params! {}) {
        Ok(r) => format!("{:?} {}", r.rows(), r.rows_examined()),
        Err(e) => format!("{e:?}: {e}"),
    };
    let before = probe();
    ddl(&format!("INSERT INTO secret VALUES ('{node}', '{node}')"));
    assert_eq!(before, probe());
    assert!(!probe().contains("secret"));
}

#[test]
fn a_reader_given_the_default_memory_has_sixteen_mebibytes() {
    let db = support::open(&support::folder("reader-default-memory"));
    let limits = ReadLimits {
        memory: MemoryLimit::Default,
        cache_share: Some(10),
        ..ReadLimits::default()
    };
    let reader = db.read_session(limits.clone()).unwrap();
    assert_eq!(
        support::memory_shown(&reader, "limit"),
        Value::Int64(16 << 20)
    );
    let share = support::rows(&reader, "SHOW READ_CACHE_SHARE").remove(0);
    assert_eq!(
        share[3..],
        [Value::Int64(1_677_721), Value::Int64(16 << 20)],
        "a tenth of 16 MiB, under a session of 16 MiB"
    );
    let max = ReadLimits {
        memory: MemoryLimit::Bytes(u64::MAX),
        ..limits
    };
    assert!(matches!(
        db.read_session(max),
        Err(Error::InvalidValue { .. })
    ));
}

#[test]
fn a_session_of_a_program_with_a_small_limit_has_a_quarter_of_it_and_at_least_four_mebibytes() {
    // The program's limit and what a session gets, in MiB: past 64 it has the 16 of any reader.
    for (limit, share) in [(12, 4), (16, 4), (32, 8), (48, 12), (64, 16), (128, 16)] {
        let folder = support::folder(&format!("session-share-{limit}"));
        let db = support::open_limited(&folder, limit << 20);
        support::declare(&db);
        support::insert(&db, 1..=300);
        let session = db.read_session(ReadLimits::default()).unwrap();
        assert_eq!(
            support::memory_shown(&session, "limit"),
            Value::Int64(share << 20),
            "under a limit of {limit} MiB"
        );
        let mut sorted = support::ids(&session, "SELECT id FROM t ORDER BY name DESC");
        sorted.reverse();
        let every: Vec<i64> = (1..=300).collect();
        assert_eq!(sorted, every, "a sort of 300 rows has room in {share} MiB");
        drop(session);
        support::close(db);
    }
}

#[test]
fn a_session_that_declares_its_memory_has_that_much_under_a_small_limit_of_the_program() {
    let db = support::open_limited(&support::folder("session-declared-memory"), 32 << 20);
    let declared = ReadLimits {
        memory: MemoryLimit::Bytes(12 << 20),
        ..ReadLimits::default()
    };
    let session = db.read_session(declared).unwrap();
    assert_eq!(
        support::memory_shown(&session, "limit"),
        Value::Int64(12 << 20),
        "what the program asks for is not changed to a quarter, which is 8 MiB"
    );
}

#[test]
fn a_file_sessions_declaration_hides_rows_counts_and_inspection() {
    use contextdb::{ReadSession, ReadSessionOptions};
    let folder = support::folder("file-declared-visibility");
    let db = support::open(&folder);
    let ddl = "CREATE TABLE scoped (id INT PRIMARY KEY, c UUID CONTEXT_ID, label TEXT SCOPE_LABEL ('public', 'secret'), v VECTOR(2))";
    support::run(&db, ddl);
    let q = params! {"a" => support::context(1), "b" => support::context(2)};
    db.execute("INSERT INTO scoped VALUES (1, $a, 'public', [1, 0]), (2, $a, 'secret', [0, 1]), (3, $b, 'public', [0, 1])", &q).unwrap();
    for contexts in [
        None,
        Some(support::context_set(&[1])),
        Some(Default::default()),
    ] {
        for labels in [
            None,
            Some(support::label_set(&["public"])),
            Some(Default::default()),
        ] {
            let reference = db.scoped_with_constraints(contexts.clone(), labels.clone(), None);
            let mut options = ReadSessionOptions::default();
            options.contexts = contexts.clone();
            options.scope_labels = labels.clone();
            options.limits.cursor_page_rows = 1;
            let session = ReadSession::open_with_options(&folder, options).unwrap();
            for sql in [
                "SELECT id FROM scoped",
                "SELECT COUNT(*) FROM scoped",
                "SELECT DISTINCT label FROM scoped",
            ] {
                let expected = support::rows(&reference, sql);
                assert_eq!(support::rows(&session, sql), expected);
                let mut cursor = session.open_cursor(sql, &q).unwrap();
                let mut rows = Vec::new();
                while cursor.has_more() {
                    rows.extend_from_slice(cursor.fetch(None).unwrap().rows());
                }
                assert_eq!(rows, expected, "{sql}");
            }
            if contexts.is_some() || labels.is_some() {
                let sql = "SHOW VECTOR_INDEXES";
                assert!(matches!(
                    session.execute(sql, &q),
                    Err(Error::AdminRequired { .. })
                ));
                assert!(matches!(
                    session.open_cursor(sql, &q),
                    Err(Error::AdminRequired { .. })
                ));
            }
        }
    }
}

/// A count through an index counts its entries as work, so a read session's work limit holds
/// it: ten entries answer under a limit of ten and are refused under nine, by name. Asked for
/// one more than the work left, a count of a thousand entries reads eleven before it is refused
/// and with LIMIT 0 none; the work the observer is last told
/// is the entries read.
#[test]
fn a_count_of_entries_is_work_the_limit_holds() {
    let db = support::open(&support::folder("count-work-limit"));
    support::run(
        &db,
        "CREATE TABLE c (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX c_tag ON c (tag)");
    let rows: Vec<String> = (1..=1000)
        .map(|id| format!("({id}, {})", if id <= 10 { 1 } else { 2 }))
        .collect();
    support::run(
        &db,
        &format!("INSERT INTO c (id, tag) VALUES {}", rows.join(", ")),
    );
    let sql = "SELECT COUNT(*) FROM c WHERE tag = 1";
    let reference = db.execute(sql, &params! {}).unwrap();
    assert_eq!(
        reference.rows_examined(),
        10,
        "the ten entries it counts are its work"
    );
    let run = |sql: &str, work: u64| {
        let observer = Observer::new(Arc::new(AtomicU64::new(0)), 0, false);
        let limits = ReadLimits {
            work: Some(work),
            ..ReadLimits::default()
        };
        let session = db.read_session_with_progress(limits, observer.clone());
        let result = session.unwrap().execute(sql, &params! {});
        let told = observer.samples.lock().unwrap().last().map(|last| last[2]);
        (
            result,
            told.expect("the observer is told the work at the end"),
        )
    };
    assert_eq!(run(sql, 10).0.unwrap().rows(), reference.rows());
    let refused = run(sql, 9).0.unwrap_err();
    assert!(
        matches!(refused, Error::ReadLimitExceeded { .. }) && refused.to_string().contains("work"),
        "one entry over the limit is refused by the work limit: {refused}"
    );
    let (refused, read) = run("SELECT COUNT(*) FROM c WHERE tag >= 1", 10);
    assert!(
        refused.is_err(),
        "a thousand entries are over a work limit of ten"
    );
    assert!(
        read <= 11,
        "ten entries answer and the eleventh refuses: it read {read} of the thousand"
    );
    let (answer, read) = run("SELECT COUNT(*) FROM c WHERE tag >= 1 LIMIT 0", 50_000);
    assert!(answer.unwrap().rows().is_empty(), "LIMIT 0 answers no row");
    assert_eq!(read, 0, "a statement that returns no row reads no entry");
}

/// M1 and M2: a reader sets aside the same whatever the size of the store's file, inside its
/// door's floor (four terms, under 11 MiB), and opens at that floor; a default reader answers a
/// find with a 768-number vector in its text (M5). A limit below a door's floor is refused at
/// open naming it, and a writer's floor is 10 MiB and 768 KiB for each started 4 GiB of its file;
/// a recreate over that file is sized for the empty file it starts.
#[test]
fn a_default_reader_holds_no_page_maps_and_a_writer_holds_what_it_did() {
    let folder = support::folder("reader-page-maps");
    let db = support::open(&folder);
    let table = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(768))";
    support::run(&db, table);
    let v = support::vector(1, 768);
    db.execute("INSERT INTO t VALUES (1, $v)", &params! {"v" => v.clone()})
        .unwrap();
    support::close(db);
    let find = format!("SELECT id FROM t ORDER BY v <=> {v:?} LIMIT 1");
    let floor = |limit: usize, writer: bool| {
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.memory_limit = MemoryLimit::Bytes(limit as u64);
        let opened = match writer {
            true => support::open_with(&folder, options).map(drop),
            false => ReadSession::open_with_options(&folder, support::reader_options(Some(limit)))
                .map(drop),
        };
        match opened {
            Err(Error::MemoryLimitExceeded {
                requested_bytes, ..
            }) => requested_bytes as usize,
            other => panic!("a limit of {limit} below the floor gave {other:?}"),
        }
    };
    let mut used = Vec::new();
    for (len, maps) in [(None, 1), (Some(9 << 30), 3)] {
        if let Some(len) = len {
            let data = std::fs::OpenOptions::new()
                .write(true)
                .open(folder.join("data"));
            data.unwrap().set_len(len).unwrap();
        }
        let reader = ReadSession::open(&folder, ReadLimits::default()).unwrap();
        assert_eq!(support::ids(&reader, &find), [1], "a default reader's find");
        used.push(support::memory_used(&reader));
        let reader = floor(1 << 20, false);
        assert!(reader < 11 << 20, "the reader's floor {reader}");
        assert_eq!(floor(reader - 1, false), reader, "a reader's floor");
        support::open_reader(&folder, Some(reader));
        used.push(reader);
        let writer = (10 << 20) + maps * (768 << 10);
        assert_eq!(floor(writer - 1, true), writer, "a writer's floor");
    }
    assert_eq!(used[0..2], used[2..], "a reader's use grew with the file");
    let mut fresh = contextdb::DatabaseOpenOptions::default();
    (fresh.memory_limit, fresh.create) =
        (MemoryLimit::Bytes((10 << 20) + (768 << 10)), Create::Fresh);
    support::close(support::open_with(&folder, fresh).expect("a recreate over a 9 GiB file"));
    let held = support::opening::reader_charge(&folder, None)
        + support::form_charge(&support::form_of(&find));
    assert!(used[0] <= held, "a default reader holds past its account");
}

/// M8 rule 2: a read session's open leaves its mark before it reads the newest commit, so two
/// commits the writer makes while that open is stopped cannot change what it checks.
#[test]
fn a_read_session_open_stopped_after_its_mark_finishes_through_two_commits() {
    let folder = support::folder("open-beside-commits");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=200);
    let gate = Arc::new(std::sync::Barrier::new(2));
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (stop, once) = (gate.clone(), armed.clone());
    let mut options = support::reader_options(None);
    options.storage = Some(support::storage(move |call| {
        let past_header = matches!(call, support::Call::Read(offset, _) if offset >= 4096);
        if past_header && once.swap(false, std::sync::atomic::Ordering::SeqCst) {
            stop.wait();
            stop.wait();
        }
    }));
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| ReadSession::open_with_options(&folder, options));
        gate.wait();
        support::run(&db, "UPDATE t SET name = 'second' WHERE id = 1");
        support::run(&db, "UPDATE t SET name = 'third' WHERE id = 2");
        gate.wait();
        let reader = opening
            .join()
            .unwrap()
            .expect("the open finishes with no error");
        assert_eq!(
            support::ids(&reader, "SELECT id FROM t WHERE id <= 2"),
            [1, 2]
        );
    });
}
#[test]
fn a_file_reader_serves_not_null_and_nullable_vectors() {
    let folder = support::folder("file-reader-vectors");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE vs (id INTEGER PRIMARY KEY, must VECTOR(2) NOT NULL, may VECTOR(2))",
    );
    support::run(&db, "INSERT INTO vs (id, must) VALUES (1, [1.0, 2.0])");
    support::run(
        &db,
        "INSERT INTO vs (id, must, may) VALUES (2, [3.0, 4.0], [5.0, 6.0])",
    );
    support::close(db);
    let session = contextdb::ReadSession::open(&folder, ReadLimits::default()).unwrap();
    let rows = support::rows(&session, "SELECT id, must, may FROM vs ORDER BY id");
    assert_eq!(
        rows,
        [
            vec![Value::Int64(1), Value::Vector(vec![1.0, 2.0]), Value::Null],
            vec![
                Value::Int64(2),
                Value::Vector(vec![3.0, 4.0]),
                Value::Vector(vec![5.0, 6.0])
            ],
        ],
        "a NOT NULL vector is served from the file, a nullable one serves NULL when absent and its value when present"
    );
}
