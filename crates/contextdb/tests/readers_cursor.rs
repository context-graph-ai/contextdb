mod support;
use contextdb::{DatabaseOpenOptions, Error, Value, params};
use std::{num::NonZeroUsize, sync::atomic::Ordering::SeqCst};
use support::Run;
#[test]
fn a_cursor_page_reads_its_own_rows() {
    for file in [false, true] {
        let folder = support::folder(&format!("cursor-pages-{file}"));
        let (storage, bytes) = support::counting_bytes_read();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        let db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert_together(&db, 1..=40);
        let mut limits = contextdb::ReadLimits::default();
        (limits.result_rows, limits.cursor_page_rows, limits.work) = (Some(2), 1, Some(3));
        let session = support::read_session(&db, &folder, file, limits.clone()).unwrap();
        // Large rows are for the byte count below, which only the session in this process
        // takes; a file session's rows are small.
        let body = if file { 16 << 10 } else { 512 << 10 };
        let q = params! {"body" => support::letters(1, body)};
        db.execute("UPDATE t SET name = $body", &q).unwrap();
        let sql = "SELECT id, name FROM t";
        bytes.store(0, SeqCst);
        let mut cursor = session.open_cursor(sql, &q).unwrap();
        assert!(
            cursor.has_more(),
            "an unfetched cursor has its first page to give"
        );
        let first = cursor.fetch(None).unwrap();
        let first_page_bytes = bytes.swap(0, SeqCst);
        assert!(file || first_page_bytes > 0);
        assert_eq!(
            first.rows()[0][0],
            Value::Int64(1),
            "the first fetch is the first page"
        );
        support::run(&db, "UPDATE t SET name = 'changed' WHERE id = 20");
        support::close(db);
        bytes.store(0, SeqCst);
        assert_eq!(cursor.fetch(None).unwrap().rows()[0][0], Value::Int64(2));
        assert!(file || bytes.swap(0, SeqCst) <= first_page_bytes);
        let db = support::open(&folder);
        support::run(&db, "DELETE FROM t WHERE id = 30");
        support::insert(&db, 41..=41);
        support::cycle(&db);
        let held = cursor.fetch(NonZeroUsize::new(3)).is_err();
        assert!(held, "the limit still refuses");
        bytes.store(0, SeqCst);
        for id in 3..=40_i64 {
            assert!(cursor.has_more());
            let page = cursor.fetch(None).unwrap();
            assert_eq!(page.rows()[0][0], Value::Int64(id));
            assert_eq!(page.rows()[0][1], q["body"]);
            assert_eq!(page.rows_examined(), 1, "page {id} rescanned");
            assert!(file || bytes.swap(0, SeqCst) <= first_page_bytes);
        }
        assert!(cursor.has_more() && cursor.fetch(None).unwrap().rows().is_empty());
        assert!(!cursor.has_more());
        let limited = "SELECT id FROM t LIMIT 3 OFFSET 2";
        let mut cut = session.open_cursor(limited, &q).unwrap();
        for id in [3, 4, 5] {
            assert_eq!(cut.fetch(None).unwrap().rows(), [vec![Value::Int64(id)]]);
        }
        assert!(!cut.has_more());
        let mut early = session.open_cursor(sql, &q).unwrap();
        let error = early.fetch(NonZeroUsize::new(3)).unwrap_err();
        assert!(matches!(error, Error::ReadLimitExceeded { .. }));
        assert_eq!(
            early.fetch(None).unwrap().rows()[0][0],
            Value::Int64(1),
            "a fetch refused by its limit consumed nothing: the first fetch to succeed gives the first page"
        );
        drop(early);
        let explained = session
            .open_cursor(&format!("EXPLAIN {sql}"), &q)
            .err()
            .unwrap();
        assert!(
            matches!(explained, Error::CursorInvalidStatement),
            "{explained:?}"
        );
        let words =
            "only a SELECT or a SHOW reads through a cursor; run this statement without a cursor";
        assert_eq!(explained.to_string(), words);
        // Whose name `x` is, a cursor, `execute` and `explain` say alike. The innermost SELECT has
        // an `x` of its own, without such a column; and a UNION's ORDER BY reads what the UNION
        // gives, so that the only `x` it can mean is the statement's around it.
        for (sql, name) in [
            (
                "SELECT (SELECT (SELECT x.nope FROM t x) FROM t UNION ALL SELECT x.id FROM t x) \
                 FROM t x",
                "ColumnNotFound",
            ),
            (
                "SELECT (SELECT id FROM t x UNION ALL SELECT id FROM t ORDER BY x.id) FROM t x",
                "CorrelatedSubqueryNotSupported",
            ),
        ] {
            let paged = session.open_cursor(sql, &params! {});
            let refused = [
                session.execute(sql, &params! {}).err(),
                paged.and_then(|mut cursor| cursor.fetch(None)).err(),
                session.explain(sql).err(),
                session
                    .execute(&format!("EXPLAIN {sql}"), &params! {})
                    .err(),
            ];
            for (error, by) in refused
                .iter()
                .zip(["execute", "cursor", "explain", "EXPLAIN"])
            {
                let error = format!("{error:?}");
                assert!(error.contains(name), "{by} says {error}, not {name}: {sql}");
            }
        }
        drop(session.open_cursor(sql, &q).unwrap());
        support::run(&db, "CREATE TABLE s (i INT PRIMARY KEY,c UUID CONTEXT_ID)");
        let p = params! {"c" => support::context(1)};
        db.execute("INSERT INTO s VALUES (1, $c), (2, NULL)", &p)
            .unwrap();
        let scoped = support::in_contexts(&db, &[1]);
        let scoped = scoped.read_session(limits.clone()).unwrap();
        for removed in [0, 2] {
            support::run(&db, &format!("DELETE FROM s WHERE i = {removed}"));
            let mut cursor = scoped.open_cursor("SELECT i FROM s", &p).unwrap();
            assert_eq!(cursor.fetch(None).unwrap().rows(), [vec![Value::Int64(1)]]);
            assert!(cursor.has_more());
            assert!(cursor.fetch(None).unwrap().rows().is_empty());
            assert!(!cursor.has_more());
            assert_eq!(cursor.fetch(None).unwrap().peak_bytes(), None);
        }
        let mut memory = support::reader_options(Some(16 << 20)).limits;
        memory.cursor_page_rows = 1;
        let bounded = support::read_session(&db, &folder, file, memory).unwrap();
        // The whole answer is built by the first fetch: 40 rows of 512 KiB, past the 16 MiB
        // limit, kept in a store in `spill/` and handed out a page at a time until the cursor
        // ends by its last page or is dropped.
        let big = params! {"big" => support::letters(1, 512 << 10)};
        let (work, ids) = (folder.join("spill"), (1..=41).filter(|id| *id != 30));
        let used = |db: &contextdb::Database| match support::rows(db, "SHOW DISK_LIMIT")[0][3] {
            Value::Int64(n) => n as u64,
            ref other => panic!("SHOW DISK_LIMIT on_disk {other:?}"),
        };
        for end in ["last page", "drop", "purge"] {
            let cursor = bounded.open_cursor("SELECT DISTINCT id, $big FROM t", &big);
            let mut cursor = cursor.unwrap();
            let mut read = cursor.fetch(None).unwrap().rows().to_vec();
            let listed = support::listing(&work);
            assert_eq!(listed.len(), 1, "the answer is in spill/");
            // What a statement moves to disk is its owner's alone.
            let mode = |path: std::path::PathBuf| {
                use std::os::unix::fs::PermissionsExt;
                path.metadata().unwrap().permissions().mode() & 0o777
            };
            let held = work.join(&listed[0]);
            let modes = [&work, &held].map(|folder| mode(folder.to_path_buf()));
            assert_eq!(modes, [0o700; 2]);
            assert_eq!(
                ["data", "lock"].map(|file| mode(held.join(file))),
                [0o600; 2]
            );
            // DISTINCT's entries and the answer are both on disk in one store of the statement,
            // the one folder in this store's `spill/`.
            // The open cursor's answer counts against the disk limit: under a limit 8 MiB above
            // `data`, a write of 2 MiB has no room beside it, so it takes the answer's, and the
            // cursor's next page says so. Once the cursor has ended the write fits.
            let data = support::data_file(&folder);
            assert!(used(&db) > data, "an open cursor's answer is not counted");
            // A purge cuts the open cursor's answer to no bytes without waiting for it, and its
            // next page is refused.
            if end == "purge" {
                support::run(&db, "PURGE FROM s WHERE i = 1");
                assert_eq!(
                    used(&db),
                    support::data_file(&folder),
                    "the answer was not cut"
                );
                let cut = cursor.fetch(None).unwrap_err();
                assert!(matches!(cut, Error::AuthoritativeErasure), "{cut:?}");
            }
            db.set_disk_limit(data + (8 << 20)).unwrap();
            let body = params! {"b" => support::letters(2, 2 << 20)};
            let write =
                |db: &contextdb::Database| db.execute("UPDATE t SET name = $b WHERE id = 1", &body);
            if end == "drop" {
                write(&db).expect("the answer of a read gives way to a write");
                assert_eq!(
                    used(&db),
                    support::data_file(&folder),
                    "the answer still counts after a write took its room"
                );
                let ended = cursor.fetch(None).unwrap_err();
                assert!(
                    matches!(
                        ended,
                        Error::ReadEndedForWrite {
                            held: contextdb::HeldByRead::TemporaryFiles
                        }
                    ),
                    "the next page says what became of the answer: {ended:?}"
                );
            }
            while end == "last page" && cursor.has_more() {
                read.extend(cursor.fetch(None).unwrap().rows().iter().cloned());
            }
            if end == "last page" {
                let read: Vec<_> = read.iter().map(|row| row[0].clone()).collect();
                assert_eq!(read, ids.clone().map(Value::Int64).collect::<Vec<_>>());
                assert!(cursor.fetch(None).unwrap().rows().is_empty());
            }
            drop(cursor);
            assert!(
                support::listing(&work).is_empty(),
                "a cursor left its answer in spill/"
            );
            assert_eq!(used(&db), support::data_file(&folder));
            write(&db).unwrap();
            db.set_disk_limit(u64::MAX).unwrap();
        }
        assert!(support::listing(&folder.join("readers")).is_empty());
        for table in ["a", "b", "c"] {
            support::run(&db, &format!("CREATE TABLE {table} (v VECTOR(2))"));
        }
        limits.tables = Some(["a".into(), "c".into()].into());
        (limits.result_rows, limits.cursor_page_rows) = (Some(1), 1);
        let only = support::read_session(&db, &folder, file, limits).unwrap();
        for sql in [
            "SHOW VECTOR_INDEXES",
            "SHOW VECTOR_PARTITIONS",
            "SHOW CONTENT_SIZE",
            "SHOW MEMORY_LIMIT",
            "SHOW STORAGE_COMPACTION",
        ] {
            let expected = support::run(&db, sql);
            let answer = support::run(&bounded, sql);
            assert_eq!(answer.columns(), expected.columns(), "{sql}");
            if sql != "SHOW MEMORY_LIMIT" {
                assert_eq!(answer.rows(), expected.rows(), "{sql}");
            }
            let (columns, expected_rows) = (answer.columns().to_vec(), answer.rows().to_vec());
            // The ordinary result must not change the memory reported by the cursor.
            drop(answer);
            let mut cursor = bounded.open_cursor(sql, &params! {}).unwrap();
            let mut rows = Vec::new();
            while cursor.has_more() {
                let page = cursor.fetch(None).unwrap();
                assert_eq!(page.columns(), columns, "{sql}");
                assert!(page.rows().len() <= 1, "{sql}");
                rows.extend_from_slice(page.rows());
            }
            if sql == "SHOW MEMORY_LIMIT" {
                // The cursor itself is charged while it reports memory, so only the limit is shared.
                let limit = columns.iter().position(|name| name == "limit").unwrap();
                assert_eq!(rows[0][limit], expected_rows[0][limit], "{sql}");
            } else {
                assert_eq!(rows, expected_rows, "{sql}");
            }
        }
        let refused = only.execute("SHOW VECTOR_PARTITIONS", &q).unwrap_err();
        assert!(refused.to_string().contains("result_rows"), "{refused}");
        let mut show = only.open_cursor("SHOW VECTOR_INDEXES", &q).unwrap();
        let page = show.fetch(None).unwrap();
        assert_eq!((page.rows().len(), &page.rows()[0][0]), (1, &"a".into()));
        let page = show.fetch(None).unwrap();
        assert_eq!((page.rows().len(), &page.rows()[0][0]), (1, &"c".into()));
    }
}
/// A page is charged to the reader while it is held, and only its own charge goes back when it
/// is dropped: the cursor keeps no share of a page it gave away. The value in each row is large,
/// so that a page's payload is far above anything else a page carries.
#[test]
fn a_cursors_pages_carry_their_own_charge() {
    const BODY: usize = 64 << 10;
    for file in [false, true] {
        let folder = support::folder(&format!("cursor-page-charge-{file}"));
        let db = support::open_with_rows(&folder, 1..=6);
        let q = params! {"body" => support::letters(1, BODY)};
        db.execute("UPDATE t SET name = $body", &q).unwrap();
        let mut limits = support::reader_options(None).limits;
        limits.cursor_page_rows = 1;
        let session = support::read_session(&db, &folder, file, limits).unwrap();
        for (whole, sql) in [
            (false, "SELECT id, name FROM t"),
            (true, "SELECT id, name FROM t ORDER BY name"),
        ] {
            let who = format!("{sql} (file session: {file})");
            let mut warm = session.open_cursor(sql, &params! {}).unwrap();
            drop(warm.fetch(None).unwrap());
            drop(warm);
            let used = || support::memory_used(&session);
            let base = used();
            let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
            assert!(
                used() - base < BODY,
                "{who}: opening a cursor produced a page; the first fetch is the first page"
            );
            let mut pages: Vec<_> = (0..3).map(|_| Some(cursor.fetch(None).unwrap())).collect();
            let mut give_back = |at: usize| {
                let before = used();
                drop(pages[at].take());
                before - used()
            };
            let middle = give_back(1);
            assert!(
                middle >= BODY,
                "{who}: dropping a page gave back {middle} bytes, less than the {BODY} it held"
            );
            if whole {
                assert!(
                    used() - base >= 5 * BODY,
                    "{who}: the five rows still held (two in pages, three not yet fetched) were \
                     uncharged when one page was drained and dropped"
                );
                drop(cursor);
                assert!(
                    used() - base >= 2 * BODY,
                    "{who}: the pages still held were uncharged when their cursor was dropped"
                );
                for at in [0, 2] {
                    assert!(
                        give_back(at) >= BODY,
                        "{who}: page {at} gave back less than it held"
                    );
                }
            } else {
                for at in [0, 2] {
                    assert_eq!(
                        give_back(at),
                        middle,
                        "{who}: pages of equal rows gave back different charges, so the cursor \
                         kept part of a page's charge after handing the page out"
                    );
                }
                drop(cursor);
            }
            assert_eq!(
                used(),
                base,
                "{who}: the cursor and its pages left memory charged"
            );
        }
    }
}

/// A paged read in an order with ties, and in an order by long texts (Context Graph walks every
/// event of a connector this way): its pages together are the unpaged read, and each page costs
/// its own rows and at most one run of tied keys, never the answer built at its first page.
#[test]
fn pages_in_an_order_with_ties_cost_their_rows_and_one_run() {
    let db = support::open(&support::folder("cursor-tied-pages"));
    let ddl = "CREATE TABLE p (id INTEGER PRIMARY KEY, g INTEGER, n TEXT); CREATE INDEX pg ON p (g); CREATE INDEX pn ON p (n)";
    ddl.split("; ").for_each(|sql| drop(support::run(&db, sql)));
    for id in 1..=120_i64 {
        // Ten rows share each g; four share each 3,000-byte text, which an index cuts.
        let row = params! {"id" => id, "g" => id / 10, "n" => support::letters(id / 4, 3000)};
        db.execute("INSERT INTO p VALUES ($id, $g, $n)", &row)
            .unwrap();
    }
    let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
    for (sql, run) in [
        ("SELECT id FROM p ORDER BY g, id", 10),
        ("SELECT id FROM p ORDER BY n, id", 4),
    ] {
        let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
        let mut paged = Vec::new();
        while cursor.has_more() {
            let page = cursor.fetch(NonZeroUsize::new(7)).unwrap();
            let rows = page.rows().len() as u64;
            let examined = page.rows_examined();
            assert!(
                examined <= rows + run,
                "{sql}: {rows} rows examined {examined}: one run is {run}"
            );
            paged.extend(page.rows().to_vec());
        }
        assert_eq!(
            paged,
            support::rows(&db, sql),
            "{sql}: the pages are the unpaged read"
        );
    }
}

/// A paged read backward in the rows of one indexed value is the forward read reversed, and each
/// page costs its own rows: the rows an index holds under one value are walked from their far end,
/// never the whole value's run nor the table.
#[test]
fn pages_of_one_indexed_value_read_backward_cost_their_rows() {
    let db = support::open(&support::folder("cursor-backward-prefix"));
    support::run(
        &db,
        "CREATE TABLE p (id INTEGER PRIMARY KEY, g INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX pg ON p (g)");
    let values: Vec<String> = (1..=120).map(|id| format!("({id}, {})", id / 10)).collect();
    support::run(
        &db,
        &format!("INSERT INTO p (id, g) VALUES {}", values.join(", ")),
    );
    let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
    let sql = "SELECT id FROM p WHERE g = 5 ORDER BY id DESC";
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    let mut paged = Vec::new();
    while cursor.has_more() {
        let page = cursor.fetch(NonZeroUsize::new(3)).unwrap();
        assert!(
            page.rows_examined() <= page.rows().len() as u64,
            "a page of {} rows examined {}",
            page.rows().len(),
            page.rows_examined()
        );
        paged.extend(page.rows().to_vec());
    }
    assert_eq!(
        paged,
        support::rows(&db, sql),
        "the pages are the unpaged read"
    );
    assert_eq!(paged.len(), 10, "the ten rows of g = 5");
    assert_eq!(
        paged.first(),
        Some(&vec![contextdb::Value::Int64(59)]),
        "the far end first"
    );
}

/// Every charge a page takes is given back (rule 4): a long paged read in an order with ties
/// builds a run of tied rows at each page, and none of those runs stays charged on the cursor
/// until it closes. Under a limit that holds one run and a page with room to spare, but not
/// the sum over 2,000 pages, every page answers and the whole read is the read without a limit.
#[test]
fn a_long_paged_read_in_an_order_with_ties_does_not_creep_toward_the_memory_limit() {
    const VALUES: i64 = 2000;
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::from_mib(256);
    let db = support::open_with(&support::folder("cursor-creep"), options).unwrap();
    support::run(
        &db,
        "CREATE TABLE p (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, v INTEGER NOT NULL)",
    );
    support::run(&db, "CREATE INDEX pg ON p (g)");
    for from in (0..VALUES).step_by(200) {
        let rows: Vec<String> = (from * 10..(from + 200) * 10)
            .map(|id| format!("({id}, {}, {})", id / 10, -id))
            .collect();
        support::run(
            &db,
            &format!("INSERT INTO p (id, g, v) VALUES {}", rows.join(", ")),
        );
    }
    let sql = "SELECT id, g FROM p ORDER BY g, v";
    let whole = support::rows(&db, sql);
    assert_eq!(whole.len() as i64, VALUES * 10);
    let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    let mut paged = cursor.fetch(NonZeroUsize::new(7)).unwrap().rows().to_vec();
    // Room for one run, one page and the cache's moves, a small fraction of what 2,000 pages
    // would hold if each kept even a kilobyte: the sum over the pages does not fit.
    let room = 1 << 20;
    let first = support::memory_used(&session);
    db.set_memory_limit((support::used(&db) + room) as u64)
        .unwrap();
    let mut pages = 1_usize;
    while cursor.has_more() {
        pages += 1;
        if pages.is_multiple_of(500) {
            let grown = support::memory_used(&session).saturating_sub(first);
            assert!(
                grown < 64 << 10,
                "after {pages} pages the cursor holds {grown} bytes more than after the first: a page's charge was not given back"
            );
        }
        let page = cursor
            .fetch(NonZeroUsize::new(7))
            .expect("every page answers: what a page charged was given back");
        paged.extend(page.rows().to_vec());
    }
    assert_eq!(paged, whole, "the pages are the read without a limit");
}
#[test]
fn a_default_cursor_gives_a_hundred_rows_a_page_and_leaves_nothing() {
    let folder = support::folder("cursor-default-page");
    let _db = support::open_with_rows(&folder, 1..=101);
    let s = contextdb::ReadSession::open(&folder, Default::default()).unwrap();
    let (sql, q) = ("SELECT id FROM t", params! {});
    let idle = (drop(s.open_cursor(sql, &q)), support::memory_used(&s)).1;
    let mut c = s.open_cursor(sql, &q).unwrap();
    let pages = [(); 3].map(|()| c.fetch(None).unwrap().rows().len());
    assert_eq!(pages, [100, 1, 0], "default page, then empty");
    assert!(!c.has_more());
    assert!(support::listing(&folder.join("readers")).is_empty());
    assert_eq!(
        support::memory_used(&s),
        idle,
        "a finished cursor gave back"
    );
}

#[test]
fn a_cursor_over_an_index_that_gives_part_of_its_order_pages_a_group_past_memory() {
    // An index on g gives ORDER BY g, v its groups, and each group is put in order of v: one
    // group of 40 rows of 512 KiB is past a 16 MiB reader's memory, and every page that reader
    // fetches is the page an unrestricted reader fetches.
    let folder = support::folder("cursor-tied-run");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, pad TEXT)",
    );
    support::run(&db, "CREATE INDEX t_g ON t (g)");
    for id in 1..=44_i64 {
        let (g, v) = (if id > 40 { id } else { 1 }, id * 7 % 41);
        let row =
            params! {"id" => id, "g" => g, "v" => v, "pad" => support::letters(id, 512 << 10)};
        db.execute("INSERT INTO t VALUES ($id, $g, $v, $pad)", &row)
            .unwrap();
    }
    // Each page also says how many rows it examined: a cursor reads on only as far as a page
    // needs, the whole group for its first page and nothing more until the group is handed out.
    let pages = |sql: &str, limit| {
        let mut limits = support::reader_options(limit).limits;
        limits.cursor_page_rows = 3;
        let session = support::read_session(&db, &folder, false, limits).unwrap();
        let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
        let mut pages = Vec::new();
        while cursor.has_more() {
            let page = cursor.fetch(None).unwrap();
            pages.push((page.rows().to_vec(), page.rows_examined()));
        }
        pages
    };
    let sql = "SELECT id, v, pad FROM t ORDER BY g, v";
    let whole = pages(sql, None);
    assert_eq!(whole.iter().map(|page| page.0.len()).sum::<usize>(), 44);
    assert!(
        whole[0].1 <= 41 && whole[1].1 == 0,
        "{:?}",
        whole.iter().map(|p| p.1).collect::<Vec<_>>()
    );
    assert_eq!(pages(sql, Some(16 << 20)), whole);
    let by_key = pages("SELECT id FROM t ORDER BY id", Some(16 << 20));
    assert!(
        by_key[0].1 <= 4,
        "a page by the table's key reads its rows: {}",
        by_key[0].1
    );
}

#[test]
fn a_fetch_without_a_count_takes_at_most_the_result_row_limit() {
    let folder = support::folder("default-fetch");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert_together(&db, 1..=3);
    let session = db
        .read_session(contextdb::ReadLimits {
            result_rows: Some(2),
            ..Default::default()
        })
        .unwrap();
    let mut cursor = session
        .open_cursor("SELECT id FROM t ORDER BY id", &params! {})
        .unwrap();
    assert_eq!(
        cursor.fetch(None).unwrap().rows(),
        [vec![Value::Int64(1)], vec![Value::Int64(2)]]
    );
    assert_eq!(cursor.fetch(None).unwrap().rows(), [vec![Value::Int64(3)]]);
}

#[test]
fn a_cursor_over_a_report_gives_the_rows_of_the_report() {
    let folder = support::folder("cursor-over-report");
    let db = support::open_with_rows(&folder, 1..=3);
    for file in [false, true] {
        let limits = support::reader_options(None).limits;
        let session = support::read_session(&db, &folder, file, limits).unwrap();
        support::run(&session, "SELECT id FROM t");
        let paged = |sql: &str| {
            let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
            let page = cursor.fetch(None).unwrap();
            (page.columns().to_vec(), page.rows().to_vec())
        };
        let (columns, rows) = paged("SHOW STATEMENT_STATISTICS");
        let at = columns.iter().position(|name| name == "statement").unwrap();
        assert!(
            rows.iter().any(|row| row[at] == "SELECT id FROM t".into()),
            "the statement this session ran has its line, by a cursor too: {rows:?}"
        );
        let sql = "SHOW READ_CACHE_SHARE";
        let whole = support::rows(&session, sql);
        assert!(
            whole[0].iter().any(|value| *value != Value::Null),
            "the report has figures: {whole:?}"
        );
        assert_eq!(paged(sql).1, whole, "a cursor gives what execute gives");
    }
}

#[test]
fn each_page_of_a_cursor_answers_each_of_two_questions_of_one_column() {
    let db = support::open(&support::folder("cursor-two-questions"));
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT)",
        "INSERT INTO t VALUES (1, 'red'), (2, 'blue'), (3, 'green')",
        "CREATE INDEX t_words ON t USING words (b)",
    ]);
    let mut limits = support::reader_options(None).limits;
    limits.cursor_page_rows = 1;
    let session = db.read_session(limits).unwrap();
    // Each word is in one text of three. Both questions have the word of row 2.
    let fit = Some(support::word_fit(1.0, 3.0));
    let sql = "SELECT id, b <@> 'red blue', id, b <@> 'blue' FROM t";
    let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
    for (id, both, blue) in [(1, fit, None), (2, fit, fit), (3, None, None)] {
        let page = cursor.fetch(None).unwrap().rows().to_vec();
        let halves: Vec<_> = page
            .iter()
            .flat_map(|row| row.chunks(2))
            .map(<[_]>::to_vec)
            .collect();
        let what = format!("the page of row {id}: how well it fits 'red blue', and 'blue'");
        support::assert_numbers(&halves, &[(id, both), (id, blue)], &what);
    }
    assert!(
        cursor.fetch(None).unwrap().rows().is_empty(),
        "and no page more"
    );
}

#[test]
fn the_pages_of_a_word_search_have_the_numbers_of_one_answer_and_count_the_words_once() {
    const NOTES: i64 = 20;
    const LENGTH: usize = 40 << 10;
    let folder = support::folder("cursor-word-fit");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, topic TEXT, body TEXT)",
    );
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    let save = |id: i64, word: &str| {
        let body = format!("{word} {}", support::letters(id, LENGTH));
        let values = params! { "id" => id, "topic" => word, "body" => body };
        db.execute("INSERT INTO notes VALUES ($id, $topic, $body)", &values)
            .unwrap();
    };
    (1..=NOTES).for_each(|id| save(id, if id <= 3 { "printer" } else { "invoice" }));

    let (storage, bytes) = support::counting_bytes_read();
    let mut options = support::reader_options(None);
    options.limits.cursor_page_rows = 1;
    // Without a cache every page of the store that a statement needs is read, and counted.
    options.limits.cache_share = Some(0);
    options.storage = Some(storage);
    let session = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
    // Three pages of one row: the rows, the bytes read for each page, and the memory in use after.
    let paged = |asked: &str, between: &dyn Fn()| {
        let sql = format!("SELECT id, body, {asked} AS told FROM notes");
        let mut cursor = session.open_cursor(&sql, &params! {}).unwrap();
        let mut pages = Vec::new();
        for _ in 0..3 {
            bytes.store(0, SeqCst);
            let row = cursor.fetch(None).unwrap().rows()[0].clone();
            let read = bytes.load(SeqCst);
            pages.push((row, read, support::memory_used(&session)));
            between();
        }
        pages
    };
    // The first time, the statement record takes its line for each form.
    paged("id", &|| ());
    let plain = paged("id", &|| ());
    let texts = LENGTH as u64 * NOTES as u64;
    let next = std::cell::Cell::new(NOTES);
    for asked in ["body <@> 'printer'", "body @@ 'printer'", "body @@ topic"] {
        let sql = format!("SELECT id, body, {asked} FROM notes WHERE id <= 3 ORDER BY id");
        let whole = support::rows(&session, &sql);
        // A note saved while the cursor is open makes the word less rare for a later statement.
        let pages = paged(asked, &|| {
            next.set(next.get() + 1);
            save(next.get(), "printer");
        });
        let rows: Vec<_> = pages.iter().map(|(row, ..)| row.clone()).collect();
        assert_eq!(
            rows, whole,
            "{asked}: three pages are one answer, whatever is saved between them"
        );
        for (page, (_, read, _)) in pages.iter().enumerate().skip(1) {
            assert!(
                *read < plain[page].1 + texts / 2,
                "{asked}: page {} reads its own note and not all of them again: {read} bytes, \
                 and {} without the words",
                page + 1,
                plain[page].1
            );
        }
        assert_eq!(
            pages[2].2, pages[0].2,
            "{asked}: the memory in use does not grow from page to page"
        );
    }
}

#[test]
fn a_cursor_pays_once_for_the_words_it_asks_for() {
    let folder = support::folder("cursor-long-question");
    let db = support::open(&folder);
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
        "INSERT INTO notes VALUES (1, 'refund'), (2, 'other'), (3, 'refund')",
    ] {
        support::run(&db, sql);
    }
    // Every second byte of a question may be a word, so one of a megabyte is charged 64 megabytes:
    // the limit has room for it once and not twice.
    let mut options = support::reader_options(Some(96 << 20));
    options.limits.cursor_page_rows = 1;
    options.limits.cache_share = Some(0);
    let session = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
    let values = params! { "words" => format!("refund{}", " ".repeat(1 << 20)) };
    for asked in ["body @@ $words", "body <@> $words"] {
        let sql = format!("SELECT id, {asked} FROM notes");
        let whole = session.execute(&sql, &values).unwrap();
        let mut cursor = session.open_cursor(&sql, &values).unwrap();
        for row in whole.rows() {
            let page = cursor.fetch(None).unwrap_or_else(|error| {
                panic!("{asked}: what execute answers within the limit a cursor does too: {error}")
            });
            assert_eq!(
                page.rows(),
                std::slice::from_ref(row),
                "{asked}: the rows execute gives"
            );
        }
    }
}
