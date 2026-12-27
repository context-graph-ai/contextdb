//! Work of the statements that read more than one table or more than one row for an answer:
//! each holds only what it says it holds, whatever the size of the tables. The rows each reads
//! are counted in `tests/sql/query_work.sql`.

mod support;
use support::Run;

use contextdb::{Database, DatabaseOpenOptions, Error, Value, params};

const MIB: usize = 1 << 20;

/// A store under a limit that leaves a statement 7 MiB, with these tables, each of 48 rows whose
/// `body` is half a mebibyte of text that begins with the table's name and the row's number:
/// 24 MiB a table, which the limit cannot hold, and every body different from every other.
fn large(name: &str, tables: &[&str]) -> Database {
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit =
        contextdb::MemoryLimit::Bytes((support::opening::open_floor() + 7 * MIB) as u64);
    let db = support::open_with(&support::folder(name), options).expect("open under a limit");
    for table in tables {
        support::run(
            &db,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, body TEXT)"),
        );
        for n in 1..=48_i64 {
            db.execute(
                &format!("INSERT INTO {table} (id, body) VALUES ($id, $body)"),
                &params! { "id" => n, "body" => format!("{table}-{n:02}-{}", "x".repeat(MIB / 2)) },
            )
            .expect("insert a large row");
        }
    }
    db
}

/// The first bytes of the one text a statement returns.
fn head(db: &Database, sql: &str) -> String {
    match support::rows(db, sql).as_slice() {
        [row] => match row.as_slice() {
            [Value::Text(text)] => text[..6].to_owned(),
            other => panic!("{sql}\nreturned {other:?}, not one text"),
        },
        other => panic!("{sql}\nreturned {} rows, not one", other.len()),
    }
}

#[test]
fn rows_that_pass_through_a_statement_are_not_held_by_it() {
    // Two tables of 24 MiB under that limit: each answer is right only if the bodies
    // that pass through a WITH name, a UNION ALL, a sort or a grouping are not all held.
    let db = large("rows-pass-through", &["big", "more"]);
    for (sql, wanted) in [
        (
            "WITH named AS (SELECT id, body FROM big) SELECT MAX(body) AS last FROM named",
            "big-48",
        ),
        (
            "WITH whole AS (SELECT body FROM big UNION ALL SELECT body FROM more) \
             SELECT MAX(body) AS last FROM whole",
            "more-4",
        ),
        (
            "SELECT MAX(body) AS last FROM big GROUP BY id / 100",
            "big-48",
        ),
    ] {
        assert_eq!(head(&db, sql), wanted, "{sql}");
    }
    let rows = support::int(
        &db,
        "WITH whole AS (SELECT body FROM big UNION ALL SELECT body FROM more) \
         SELECT COUNT(body) AS n FROM whole",
    );
    assert_eq!(rows, 96, "both tables pass through");
    // A value the key cannot take does not make the join hold the whole right side's bodies.
    let joined = "WITH l AS (SELECT 1.5 AS k UNION ALL SELECT id FROM more) \
                  SELECT MAX(big.body) AS last FROM l JOIN big ON big.id = l.k";
    assert_eq!(
        head(&db, joined),
        "big-48",
        "each of more's ids finds its row of big"
    );
    // A subquery's text is copied into every row it is shown in: 48 rows of half a mebibyte.
    assert_refused_by_the_memory_limit(
        &db,
        "SELECT id, (SELECT body FROM big WHERE id = 1) AS b FROM more",
    );
    // A name read twice is read once and its rows kept: 48 ids fit.
    let twice =
        "WITH n AS (SELECT id FROM big) SELECT COUNT(*) AS c FROM n a JOIN n b ON a.id = b.id";
    assert_eq!(
        support::int(&db, twice),
        48,
        "a name read twice under the limit"
    );
    // A sort keeps the rows that can still leave: LIMIT plus OFFSET of the 48 bodies.
    let page = support::rows(
        &db,
        "SELECT id FROM big ORDER BY body DESC LIMIT 2 OFFSET 3",
    );
    assert_eq!(page, [[Value::Int64(45)], [Value::Int64(44)]]);
    // Forty-five bodies are 22.5 MiB, which the limit cannot hold: the sort moves its rows to a
    // store in `spill/`, answers in order, and leaves no store behind, whatever its keys are.
    let spill = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("rows-pass-through/spill");
    let long = "SELECT id FROM big ORDER BY body DESC LIMIT 40 OFFSET 5";
    assert_eq!(support::ids(&db, long), (4..=43).rev().collect::<Vec<_>>());
    assert!(
        support::listing(&spill).is_empty(),
        "a sort left a store in spill/"
    );
    let by_sum = "SELECT body FROM big ORDER BY id + 1 DESC LIMIT 3 OFFSET 40";
    let heads = |db: &Database| -> Vec<String> {
        let rows = support::rows(db, by_sum);
        let head = |row: &Vec<Value>| match &row[0] {
            Value::Text(text) => text[..6].to_owned(),
            other => panic!("{other:?}, not a text"),
        };
        rows.iter().map(head).collect()
    };
    assert_eq!(heads(&db), ["big-08", "big-07", "big-06"]);
    assert!(
        support::listing(&spill).is_empty(),
        "a sort left a store in spill/"
    );
    // With no room on the disk for the store the sort is refused for the disk, keeping nothing
    // there; once the limit is raised the same sort answers.
    db.set_disk_limit(support::data_file(spill.parent().unwrap()))
        .unwrap();
    let refused = db.execute(by_sum, &params! {}).unwrap_err();
    assert!(
        matches!(
            refused,
            Error::DiskLimitExceeded {
                operation: "sort",
                ..
            }
        ),
        "{refused:?}"
    );
    assert!(
        support::listing(&spill).is_empty(),
        "a refused sort left a store in spill/"
    );
    db.set_disk_limit(u64::MAX).unwrap();
    assert_eq!(heads(&db), ["big-08", "big-07", "big-06"]);
    // Writes come before spills: the last tenth of a disk limit (at most 16 MiB) is kept for
    // `data`. A read whose spill fits under the limit but not under that reserve is refused for
    // the disk, and a write still commits into the reserve.
    let folder = spill.parent().unwrap();
    let used = |db: &Database| match support::rows(db, "SHOW DISK_LIMIT")[0][3] {
        Value::Int64(used) => used as u64,
        ref other => panic!("{other:?}"),
    };
    let reader = support::open_reader(folder, Some(16 << 20));
    // A cursor's answer is built, and held in `spill/`, by its first fetch.
    let all = "SELECT body FROM big ORDER BY id + 1 DESC";
    let fetched = || -> contextdb::Result<_> {
        let mut cursor = reader.open_cursor(all, &params! {})?;
        cursor.fetch(None)?;
        Ok(cursor)
    };
    let before = used(&db);
    let mut spilled = fetched().unwrap();
    let with_spill = used(&db);
    let limit = with_spill + (1 << 20);
    assert!(
        limit > before + (2 << 20),
        "the cursor holds a store in spill/: {before}, {limit}"
    );
    // Under a limit that data + spill/ fill, a write is not refused for a spilled cursor: it
    // takes the cursor's store, whose bytes leave the count, and the cursor says so.
    db.set_disk_limit(with_spill).unwrap();
    let mut raw = Vec::with_capacity(250_000);
    let mut seed = 0x1234_5678_9abc_def0_u64;
    for _ in 0..250_000 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        raw.push(b'a' + ((seed >> 56) as u8 % 26));
    }
    db.execute(
        "INSERT INTO big (id, body) VALUES (999, $body)",
        &params! { "body" => Value::Text(String::from_utf8(raw).unwrap()) },
    )
    .expect("a read can be done again, so its store in spill/ gives way to a write");
    assert_eq!(
        used(&db),
        support::data_file(folder),
        "what the cursor held in spill/ counts no longer"
    );
    let ended = spilled.fetch(None).unwrap_err();
    assert!(
        matches!(
            ended,
            Error::ReadEndedForWrite {
                held: contextdb::HeldByRead::TemporaryFiles
            }
        ),
        "the cursor says what took its rows, and gives no page as if it were at its end: {ended:?}"
    );
    drop(spilled);
    support::run(&db, "DELETE FROM big WHERE id = 999");
    db.set_disk_limit(limit).unwrap();
    let refused = fetched().map(drop).unwrap_err();
    assert!(
        matches!(
            refused,
            Error::DiskLimitExceeded {
                limit_bytes,
                help: contextdb::DiskHelp::KeptForWrites,
                ..
            } if limit_bytes == limit
        ),
        "{refused:?}"
    );
    // Even if the store folder is renamed and another store takes its old path with a different
    // disk limit, a spill refusal still reports the open store's own limit and usage.
    let moved = folder.with_file_name("moved_store");
    std::fs::rename(folder, &moved).unwrap();
    let other = support::open(folder);
    other.set_disk_limit(1 << 30).unwrap();
    let reused = fetched().map(drop).unwrap_err();
    assert!(
        matches!(
            reused,
            Error::DiskLimitExceeded {
                current_bytes,
                limit_bytes,
                ..
            } if limit_bytes == limit && current_bytes >= before
        ),
        "{reused:?}"
    );
    support::close(other);
    std::fs::remove_dir_all(folder).unwrap();
    std::fs::rename(&moved, folder).unwrap();
    // Data writes can still grow past `limit - reserve` into the write reserve.
    let spill_cap = limit - (limit / 10).min(16 << 20);
    let mut extra = 1000_i64;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    while used(&db) <= spill_cap {
        let mut raw = Vec::with_capacity(250_000);
        for _ in 0..250_000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            raw.push(b'a' + ((state >> 56) as u8 % 26));
        }
        let payload = Value::Text(String::from_utf8(raw).unwrap());
        db.execute(
            "INSERT INTO big (id, body) VALUES ($id, $body)",
            &params! { "id" => extra, "body" => payload },
        )
        .unwrap();
        extra += 1;
    }
    assert!(used(&db) > spill_cap && used(&db) <= limit);
    support::run(&db, "DELETE FROM big WHERE id >= 1000");
    drop(reader);
    db.set_disk_limit(u64::MAX).unwrap();
    // A COALESCE that gives text in the first rows and UUIDs in the later ones, the UUIDs through
    // a COALESCE of a number, is sorted on disk as in memory: text before UUIDs, each in order.
    support::run(
        &db,
        "CREATE TABLE mix (id INTEGER PRIMARY KEY, t TEXT, u UUID, x INTEGER, b TEXT)",
    );
    for n in 1..=48_i64 {
        let t = if n <= 24 {
            Value::Text(format!("{n:02}"))
        } else {
            Value::Null
        };
        let u = if n > 24 {
            Value::Uuid(support::context(n as u128))
        } else {
            Value::Null
        };
        let b = "x".repeat(MIB / 2);
        let insert = "INSERT INTO mix (id, t, u, b) VALUES ($n, $t, $u, $b)";
        db.execute(insert, &params! { "n" => n, "t" => t, "u" => u, "b" => b })
            .unwrap();
    }
    for key in ["COALESCE(t, u)", "COALESCE(COALESCE(x, u), t)"] {
        let sql = format!("SELECT id FROM mix ORDER BY {key}, b LIMIT 40");
        assert_eq!(
            support::ids(&db, &sql),
            (1..=40).collect::<Vec<i64>>(),
            "a sort of texts and UUIDs that does not fit in memory is made on disk: {sql}"
        );
    }
    // The 24 MiB of `more` are the right side of a join no index serves, held on disk under
    // the values ON says equal, so each left row reads only the rows its value meets.
    let joined = "SELECT COUNT(*) AS c FROM big a JOIN more b ON a.id + 0 = b.id + 0 \
                  WHERE a.id <= 16";
    assert_eq!(
        support::int(&db, joined),
        16,
        "each row of big meets its row of more"
    );
    // Sixteen bodies are 8 MiB: a name read twice and the right side of a join over it are on
    // disk together, each moved as memory runs short. A name, or a side of the equality that
    // reads both sides, leaves the join to ON whole.
    let mixed = "WITH w AS (SELECT id, body FROM big WHERE id <= 16) SELECT COUNT(*) AS c \
                 FROM (SELECT id FROM w WHERE id <= 2) a JOIN w b ON a.id = b.id + 0 * a.id";
    assert_eq!(
        support::int(&db, mixed),
        2,
        "each of two rows of w meets itself"
    );
    // A name read twice and a GROUP BY of its 48 bodies, or the right side of a join and a
    // GROUP BY of 16 of the left side's bodies, are on disk together in the statement's one
    // store, which opens once within the 7 MiB.
    let grouped = [
        "WITH w AS (SELECT id, body FROM big) SELECT COUNT(*) AS n, MAX(id) AS last \
         FROM (SELECT id, body FROM w UNION ALL SELECT id, body FROM w) \
         GROUP BY body ORDER BY last LIMIT 2",
        "SELECT COUNT(*) AS n, MAX(big.id) AS last FROM big JOIN more ON big.id + 0 = more.id + 0 \
         WHERE big.id <= 16 GROUP BY big.body ORDER BY last LIMIT 2",
    ];
    for (sql, n) in grouped.into_iter().zip([2, 1]) {
        let rows = [[n, 1], [n, 2]].map(|row| row.map(Value::Int64).to_vec());
        assert_eq!(support::rows(&db, sql), rows, "{sql}");
    }
    assert!(
        support::listing(&spill).is_empty(),
        "a statement left a store in spill/"
    );
}

#[test]
fn the_values_of_rows_that_offset_skips_are_not_held() {
    // (rows, bytes of a value, limit): the skipped rows are over what a statement is left.
    for (rows, len, limit) in [
        (20_100_i64, 1_usize << 10, 16 * MIB),
        (2005, 64 << 10, 13 * MIB),
    ] {
        let db = loaded("offset-skips-values", limit, "body", rows, |n| {
            padded(n, len)
        });
        let skip = rows - 5;
        let page = support::rows(
            &db,
            &format!("SELECT id, body FROM t ORDER BY id LIMIT 5 OFFSET {skip}"),
        );
        assert_eq!(page.len(), 5, "five rows after the {skip} skipped");
        for (row, id) in page.iter().zip(skip + 1..) {
            match row.as_slice() {
                [Value::Int64(found), Value::Text(body)] => {
                    assert_eq!(*found, id);
                    assert_eq!(body, &padded(id, len), "the body of row {id}");
                }
                other => panic!("a row of {} values, not a number and a body", other.len()),
            }
        }
    }
}

/// A store whose table `t` is `(id INTEGER PRIMARY KEY, <column> TEXT)` with a row for each
/// number from 1 to `rows`, its text given by `text`. The rows are loaded with no limit, about
/// a mebibyte to a commit, and the store is then opened again under `limit`: of a limit,
/// `support::opening::open_floor()` is set aside by the open and the rest is the room a statement has.
fn loaded(
    name: &str,
    limit: usize,
    column: &str,
    rows: i64,
    text: impl Fn(i64) -> String,
) -> Database {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(
        &db,
        &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, {column} TEXT)"),
    );
    let insert = format!("INSERT INTO t (id, {column}) VALUES ($id, $text)");
    let mut n = 1;
    while n <= rows {
        let tx = db.transaction().expect("begin");
        let mut bytes = 0;
        while n <= rows && bytes < MIB {
            let text = text(n);
            bytes += text.len();
            tx.execute(&insert, &params! { "id" => n, "text" => text })
                .expect("insert a row");
            n += 1;
        }
        tx.commit().expect("commit");
    }
    support::close(db);
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit as u64);
    support::open_with(&folder, options).expect("open under a limit")
}

/// Exactly `len` bytes of text that begin with this number, in six digits.
fn padded(number: i64, len: usize) -> String {
    format!("{number:06}-{}", "x".repeat(len - 7))
}

/// Asserts that the statement is refused, and by the memory limit.
fn assert_refused_by_the_memory_limit(db: &Database, sql: &str) {
    let refusal = support::refusal(db, sql);
    assert!(
        matches!(refusal, Error::MemoryLimitExceeded { .. }),
        "{sql}\nwas refused by {refusal:?}, not by the memory limit"
    );
}

#[test]
fn distinct_holds_one_entry_for_each_different_value() {
    use Value::{Float64, Int64, Text};

    // 384 rows of 64 KiB are 24 MiB in each store, under a limit of 16 MiB.
    const ROWS: i64 = 384;
    const LEN: usize = 64 << 10;
    let few = loaded("distinct-of-ten-values", 16 * MIB, "c", ROWS, |n| {
        padded(n % 10, LEN)
    });
    let found = support::rows(&few, "SELECT DISTINCT c FROM t");
    let mut heads: Vec<_> = found
        .iter()
        .map(|row| match row.as_slice() {
            [Text(text)] if text.len() == LEN => &text[..6],
            _ => panic!(
                "a row of {} values, expected one {LEN}-byte text",
                row.len()
            ),
        })
        .collect();
    heads.sort();
    let wanted: Vec<String> = (0..10).map(|n| format!("{n:06}")).collect();
    assert_eq!(heads, wanted, "each of the ten values once");

    // Every value different: one entry for each is the whole 24 MiB.
    let all = loaded("distinct-of-every-value", 16 * MIB, "c", ROWS, |n| {
        padded(n, LEN)
    });
    // The whole answer is 24 MiB, handed back whole by `execute`.
    assert_refused_by_the_memory_limit(&all, "SELECT DISTINCT c FROM t");
    // The offset skips rows of the answer; the entries the dedup holds go to disk, through a
    // DISTINCT, a UNION, and a DISTINCT over groups.
    for sql in [
        "SELECT DISTINCT c FROM t OFFSET 383",
        "SELECT c FROM t GROUP BY c ORDER BY COALESCE(AVG(id), 0) LIMIT 1 OFFSET 383",
        "SELECT c FROM t UNION SELECT c FROM t OFFSET 383",
        "SELECT DISTINCT MAX(c) AS c FROM t GROUP BY id OFFSET 383",
    ] {
        let last = support::rows(&all, sql);
        let [row] = last.as_slice() else {
            panic!("{sql}: expected one row")
        };
        assert!(
            matches!(row.as_slice(), [Text(c)] if c.starts_with("000384")),
            "{sql}"
        );
    }
    // 384 groups of 64 KiB, each group's entry read back and written again for its second row.
    let grouped = "WITH twice AS (SELECT id, c FROM t UNION ALL SELECT id + 1000 AS id, c FROM t) \
                   SELECT COUNT(*) AS n, MAX(id) AS last, COALESCE(1, AVG(id)), AVG(1e308) \
                   FROM twice GROUP BY c ORDER BY last LIMIT 2";
    let rows = [1001, 1002].map(|last| [Int64(2), Int64(last), Float64(1.0), Float64(1e308)]);
    assert_eq!(support::rows(&all, grouped), rows);
    let work = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("distinct-of-every-value");
    assert!(
        support::listing(&work.join("spill")).is_empty(),
        "a statement left a store in spill/"
    );
}

#[test]
fn bound_limit_and_offset_answer_as_the_literals_and_refuse_what_is_not_a_count() {
    let db = support::open(&support::folder("bound-limit-and-offset"));
    support::declare(&db);
    support::insert_together(&db, 1..=100);

    let bound = "SELECT id FROM t ORDER BY id LIMIT $n OFFSET $m";
    let found = db
        .execute(bound, &params! { "n" => 5_i64, "m" => 10_i64 })
        .expect("LIMIT and OFFSET take bound whole numbers");
    let written = support::rows(&db, "SELECT id FROM t ORDER BY id LIMIT 5 OFFSET 10");
    assert_eq!(found.rows(), written);
    assert_eq!(written, [11_i64, 12, 13, 14, 15].map(|n| [Value::Int64(n)]));

    let not_counts = [
        Value::Int64(-1),
        Value::Float64(1.5),
        Value::Text("5".to_owned()),
        Value::Null,
    ];
    for bad in not_counts {
        for (n, m) in [
            (bad.clone(), Value::Int64(0)),
            (Value::Int64(5), bad.clone()),
        ] {
            match db.execute(bound, &params! { "n" => n, "m" => m }) {
                Err(Error::CountParameterInvalid { .. }) => {}
                other => panic!("with {bad:?} bound, not refused as a plan error: {other:?}"),
            }
        }
    }
}

#[test]
fn a_parameter_nothing_binds_is_a_plan_error_naming_it_before_any_row_is_read() {
    let db = support::open(&support::folder("unbound-parameter"));
    support::declare(&db);
    support::insert_together(&db, 1..=100);
    let before = db.work_done().unwrap().rows_read;
    match db.execute("SELECT id FROM t WHERE id > $floor", &params! {}) {
        Err(Error::ParameterNotBound { name: text }) => assert!(
            text.contains("floor"),
            "the error must name the parameter: {text}"
        ),
        other => panic!("an unbound $floor was not a plan error: {other:?}"),
    }
    assert_eq!(
        db.work_done().unwrap().rows_read,
        before,
        "refused before any row is read"
    );
}

/// Runs `check` on a thread of 2 MiB, less than the main thread of a program has, over a store
/// with the usual table `t`: a statement that nests must be refused by its depth and never
/// overflow the stack (CDB-250). `check` returns what went wrong.
fn on_a_small_stack(name: &'static str, check: fn(&Database) -> Vec<String>) {
    let outcome = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(2 * MIB)
            .spawn_scoped(scope, move || {
                let db = support::open(&support::folder(name));
                support::declare(&db);
                support::insert(&db, 1..=3);
                check(&db)
            })
            .expect("start the thread")
            .join()
    });
    match outcome {
        Ok(told) => assert!(told.is_empty(), "{told:#?}"),
        Err(_) => panic!("a long statement panicked on a stack of 2 MiB"),
    }
}

fn is_refused_by_depth(result: contextdb::Result<contextdb::QueryResult>) -> bool {
    match result {
        Err(error) => error.to_string().contains("deeper than the limit of 64"),
        Ok(_) => false,
    }
}

/// What went wrong, if anything, with `read` of `what` (read) and with `refused` (refused by
/// depth), each run by `ran`.
fn read_and_refused(
    what: &str,
    [read, refused]: [usize; 2],
    ran: impl Fn(usize) -> contextdb::Result<contextdb::QueryResult>,
) -> Vec<String> {
    let mut told = Vec::new();
    if let Err(error) = ran(read) {
        told.push(format!("{read} {what} were refused: {error:?}"));
    }
    if !is_refused_by_depth(ran(refused)) {
        told.push(format!("{refused} {what} were not refused by depth"));
    }
    told
}

/// What went wrong, if anything, with 64 levels of an expression that nests by `open` and
/// `close` (read) and with 65 (refused by depth).
fn nested_to_the_limit(db: &Database, open: &str, close: &str) -> Vec<String> {
    read_and_refused(&format!("levels of `{open}`"), [64, 65], |levels| {
        let (open, close) = (open.repeat(levels), close.repeat(levels));
        db.execute(
            &format!("SELECT id FROM t WHERE {open}id{close}"),
            &params! {},
        )
    })
}

#[test]
fn a_grouped_nearest_search_is_answered_or_refused_on_a_small_stack() {
    on_a_small_stack("grouped-nearest", |db| {
        support::run(
            db,
            "CREATE TABLE p (id INTEGER, session INTEGER, v VECTOR(2))",
        );
        support::run(
            db,
            "INSERT INTO p VALUES (1, 1, [1.0, 0.0]), (2, 1, [0.0, 1.0]), (3, 2, [0.9, 0.1]), (4, 3, [-1.0, 0.0])",
        );
        let sql = "SELECT session FROM p GROUP BY session ORDER BY MIN(v <=> [1.0, 0.0]) LIMIT 2";
        // Answered in the order of the nearest, or refused by a typed error; never a panic.
        match db.execute(sql, &params! {}) {
            Ok(answer) if answer.rows() == [[Value::Int64(1)], [Value::Int64(2)]] => vec![],
            Ok(answer) => vec![format!("the nearest sessions were {:?}", answer.rows())],
            Err(_) => vec![],
        }
    });
}

#[test]
fn parentheses_and_not_nested_to_the_limit_are_read_and_one_past_it_is_refused_on_a_small_stack() {
    on_a_small_stack("long-parentheses", |db| {
        db.run_all(&[
            "CREATE TABLE nodes (id UUID PRIMARY KEY)",
            "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT)",
            "INSERT INTO nodes VALUES ('00000000-0000-0000-0000-000000000001'),('00000000-0000-0000-0000-000000000002'),('00000000-0000-0000-0000-000000000003'),('00000000-0000-0000-0000-000000000004'),('00000000-0000-0000-0000-000000000005')",
            "INSERT INTO edges VALUES (1,'00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000001','BASED_ON'),(2,'00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000001','ABOUT'),(3,'00000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000004','SERVES'),(4,'00000000-0000-0000-0000-000000000003','00000000-0000-0000-0000-000000000005','SERVES')",
        ]);
        let graph = "WITH based AS (SELECT d_id FROM GRAPH_TABLE (edges MATCH (e)<-[:BASED_ON]-(d) WHERE e.id = '00000000-0000-0000-0000-000000000001' COLUMNS (d.id AS d_id))), about AS (SELECT d_id FROM GRAPH_TABLE (edges MATCH (e)<-[:ABOUT]-(d) WHERE e.id = '00000000-0000-0000-0000-000000000001' COLUMNS (d.id AS d_id))), served_by_based AS (SELECT i_id FROM GRAPH_TABLE (edges MATCH (d)-[:SERVES]->(i) WHERE d.id IN (SELECT d_id FROM based) COLUMNS (i.id AS i_id))), served_by_about AS (SELECT i_id FROM GRAPH_TABLE (edges MATCH (d)-[:SERVES]->(i) WHERE d.id IN (SELECT d_id FROM about) COLUMNS (i.id AS i_id))) SELECT id FROM nodes WHERE id IN (SELECT i_id FROM served_by_based) OR id IN (SELECT i_id FROM served_by_about) ORDER BY id";
        let expected: Vec<_> = [4, 5]
            .map(|n| vec![Value::Uuid(contextdb::Uuid::from_u128(n))])
            .into();
        assert_eq!(support::rows(db, graph), expected);
        let ranked = "WITH ranked_sessions AS (SELECT id, tag, name, ROW_NUMBER() OVER (PARTITION BY tag ORDER BY id DESC, name ASC) AS session_rank FROM t WHERE tag IN (1,2) AND id IS NOT NULL) SELECT id FROM ranked_sessions WHERE (tag = 1 AND session_rank <= 2) OR (tag = 2 AND session_rank <= 3) ORDER BY tag, session_rank";
        assert_eq!(support::ids(db, ranked), [1, 2]);
        let mut told = nested_to_the_limit(db, "(", ")");
        told.extend(nested_to_the_limit(db, "NOT ", ""));
        told
    });
}

#[test]
fn a_function_call_nested_to_the_limit_is_read_and_one_past_it_is_refused_on_a_small_stack() {
    on_a_small_stack("long-calls", |db| {
        nested_to_the_limit(db, "COALESCE(", ", 1)")
    });
}

#[test]
fn a_chain_of_operators_is_refused_by_depth_and_quoted_parentheses_and_ands_are_not_levels() {
    on_a_small_stack("long-chains", |db| {
        let ran = |sql: &str| db.execute(sql, &params! {});
        let mut told = Vec::new();
        // A chain of operators nests in the tree it builds, not in the text.
        let chain = format!("SELECT id FROM t WHERE id = 1{}", " + 1".repeat(200));
        if !is_refused_by_depth(ran(&chain)) {
            told.push("a chain of 200 operators was not refused by depth".to_owned());
        }
        // Parentheses in quoted text or a comment are not levels; a long run of ANDs is not
        // a chain.
        let quoted = format!(
            "SELECT '{}' /* {} */ FROM t",
            "(".repeat(200),
            "(".repeat(200)
        );
        let run = format!(
            "SELECT id FROM t WHERE id = 1{}",
            " AND id = 1".repeat(2000)
        );
        for sql in [quoted, run] {
            if let Err(error) = ran(&sql) {
                told.push(format!("{}... was refused: {error:?}", &sql[..30]));
            }
        }
        let ors = format!("SELECT id FROM t WHERE {}id = 3", "id = 9 OR ".repeat(1023));
        if !ran(&ors).is_ok_and(|result| result.rows() == [[Value::Int64(3)]]) {
            told.push("a run of 1024 ORs did not give its row".to_owned());
        }
        // SELECTs nested in one another count the same way, the outermost one as the first level.
        let selects = |levels: usize| {
            (1..levels).fold("SELECT id FROM t".to_owned(), |inner, _| {
                format!("SELECT id FROM t WHERE id IN ({inner})")
            })
        };
        told.extend(read_and_refused("nested SELECTs", [64, 65], |n| {
            ran(&selects(n))
        }));
        told
    });
}

#[test]
fn union_arms_and_with_names_in_a_long_statement_are_read_or_refused_on_a_small_stack() {
    on_a_small_stack("long-unions-and-names", |db| {
        let ran = |sql: &str| db.execute(sql, &params! {});
        let mut told = Vec::new();
        // Arms of a UNION are one list read in turn, whatever their number.
        let arms = vec!["SELECT id FROM t"; 3000].join(" UNION ALL ");
        match ran(&arms) {
            Ok(result) if result.rows().len() == 9000 => {}
            other => told.push(format!(
                "3000 UNION ALL arms of 3 rows gave {:?}",
                other.map(|result| result.rows().len())
            )),
        }
        // Names of a WITH that read the name before them nest: a few are read, and a chain
        // far past the limit is refused by depth.
        let with = |names: usize| {
            let mut text = String::from("WITH n0 AS (SELECT id FROM t)");
            for n in 1..names {
                text.push_str(&format!(", n{n} AS (SELECT id FROM n{})", n - 1));
            }
            format!("{text} SELECT id FROM n{}", names - 1)
        };
        told.extend(read_and_refused("chained WITH names", [16, 300], |n| {
            ran(&with(n))
        }));
        told
    });
}

/// A long AND is a run of conditions and no depth: a JOIN and a search answer it as a SELECT of
/// one table does. In a child, for a stack that overflows takes the whole program with it.
#[test]
fn twenty_thousand_conditions_in_a_join_and_a_search_are_answered() {
    let test = "twenty_thousand_conditions_in_a_join_and_a_search_are_answered";
    if let Some(role) = support::role() {
        if role.name == "join" {
            on_a_small_stack("ands-in-a-join", |db| {
                let ands = " AND a.id > -1".repeat(20_000);
                let sql = format!(
                    "SELECT a.id FROM t AS a JOIN t AS b ON b.id = a.id WHERE b.id = 1{ands}"
                );
                assert_eq!(support::rows(db, &sql), [[Value::Int64(1)]]);
                Vec::new()
            });
        } else {
            on_a_small_stack("ands-beside-a-search", |db| {
                support::run(db, "CREATE TABLE v (id INTEGER PRIMARY KEY, at VECTOR(2))");
                support::run(db, "INSERT INTO v (id, at) VALUES (1, [1.0, 0.0])");
                let ands = " AND id > -1".repeat(20_000);
                let sql = format!(
                    "SELECT id FROM v WHERE id > 0{ands} ORDER BY at <=> [1.0, 0.0] LIMIT 1"
                );
                assert_eq!(support::rows(db, &sql), [[Value::Int64(1)]]);
                Vec::new()
            });
        }
        return support::say(format!("answered {}", role.name));
    }
    for role in ["join", "search"] {
        let folder = support::folder(&format!("ands-{role}"));
        let mut child = support::Child::start(test, role, &folder);
        child.expect(&format!("answered {role}"));
        child.end();
    }
}

#[test]
fn an_answer_on_disk_is_the_answer_in_memory_when_sql_calls_values_of_two_types_equal() {
    // One reader holds every row in memory, the other moves them to `spill/`. TEXT that reads as
    // a UUID or a VECTOR equals it in SQL but is written apart on disk: the reader on disk gives
    // the answer the reader in memory gives, and never another answer.
    let folder = support::folder("equal-across-types");
    let db = support::open(&folder);
    let pad = |n: i64| support::letters(n, MIB / 2);
    let id = "8e3a1c52-4f7b-4d2e-9a61-0b5c7d9e2f10";
    support::run(
        &db,
        "CREATE TABLE l (id INTEGER PRIMARY KEY, n INTEGER, t TEXT)",
    );
    support::run(
        &db,
        "CREATE TABLE r (id INTEGER PRIMARY KEY, n INTEGER, u UUID, pad TEXT)",
    );
    db.execute(
        "INSERT INTO l (id, t) VALUES (1, $t)",
        &params! { "t" => id },
    )
    .unwrap();
    let uuid = contextdb::Uuid::parse_str(id).unwrap();
    for n in 1..=64_i64 {
        let row = params! { "id" => n, "u" => uuid, "pad" => pad(n) };
        db.execute("INSERT INTO r (id, u, pad) VALUES ($id, $u, $pad)", &row)
            .unwrap();
    }
    // A WITH name's column takes its first value's type, INTEGER, and holds TEXT and a VECTOR.
    support::run(
        &db,
        "CREATE TABLE g (id INTEGER PRIMARY KEY, n INTEGER, t TEXT, v VECTOR(1))",
    );
    support::run(&db, "INSERT INTO g (id, t) VALUES (1, '[1]')");
    for n in 2..=41_i64 {
        let row = params! { "id" => n, "t" => pad(n) };
        db.execute("INSERT INTO g (id, t) VALUES ($id, $t)", &row)
            .unwrap();
    }
    support::run(&db, "INSERT INTO g (id, v) VALUES (99, [1.0])");
    // TEXT and JSON, which SQL refuses to compare unless the TEXT is written in the statement.
    support::run(
        &db,
        "CREATE TABLE j (id INTEGER PRIMARY KEY, n INTEGER, d JSON, pad TEXT)",
    );
    for n in 1..=64_i64 {
        let row = params! { "id" => n, "pad" => pad(n) };
        db.execute("INSERT INTO j (id, d, pad) VALUES ($id, '1', $pad)", &row)
            .unwrap();
    }
    // Two lists of JSON values and TEXT, one of them the TEXT of `l`: in `k` the JSON comes
    // first and that TEXT last, in `m` that TEXT first and then the JSON.
    for (list, first) in [("k", false), ("m", true)] {
        let create = format!("CREATE TABLE {list} (id INTEGER PRIMARY KEY, t TEXT, d JSON)");
        support::run(&db, &create);
        let json = format!("INSERT INTO {list} (id, d) VALUES (2, '1'), (3, '2')");
        support::run(&db, &json);
        for n in [1].into_iter().chain(4..=41_i64) {
            let t = if n == if first { 1 } else { 41 } {
                id.to_owned()
            } else {
                pad(n)
            };
            let text = format!("INSERT INTO {list} (id, t) VALUES ($id, $t)");
            db.execute(&text, &params! { "id" => n, "t" => t }).unwrap();
        }
    }
    // JSON objects of 20 MiB together, and three to look for: the fifth with its members in another
    // order, the fifth but for one member inside, and the sixth.
    support::run(&db, "CREATE TABLE o (id INTEGER PRIMARY KEY, d JSON)");
    support::run(&db, "CREATE TABLE p (id INTEGER PRIMARY KEY, d JSON)");
    let json = |text: &str| Value::Json(serde_json::from_str(text).expect("JSON"));
    let object = |n: i64, k: i64| {
        let pad = pad(n);
        json(&format!(
            r#"{{"at": {{"n": {k}, "m": [null]}}, "pad": "{pad}"}}"#
        ))
    };
    let turned = format!(r#"{{"pad": "{}", "at": {{"m": [null], "n": 5}}}}"#, pad(5));
    let objects = (1..=41_i64).map(|n| ("o", n, object(n, n)));
    let looked_for = [
        ("p", 1, json(&turned)),
        ("p", 2, object(5, 6)),
        ("p", 3, object(6, 6)),
    ];
    for (table, id, d) in objects.chain(looked_for) {
        let sql = format!("INSERT INTO {table} (id, d) VALUES ($id, $d)");
        db.execute(&sql, &params! { "id" => id, "d" => d }).unwrap();
    }
    // Twenty vectors of 16 KiB and a NULL: with each row of `r` they are 20 MiB.
    support::run(
        &db,
        "CREATE TABLE w (id INTEGER PRIMARY KEY, v VECTOR(4096))",
    );
    for n in 1..=20_i64 {
        let row = params! { "id" => n, "v" => support::vector(n, 4096) };
        db.execute("INSERT INTO w (id, v) VALUES ($id, $v)", &row)
            .unwrap();
    }
    support::run(&db, "INSERT INTO w (id) VALUES (21)");
    // Two rows whose keys differ only after a NaN, which come once the groups are on disk.
    support::run(
        &db,
        "CREATE TABLE h (id INTEGER PRIMARY KEY, n INTEGER, t TEXT)",
    );
    for n in 1..=42_i64 {
        let row = params! { "id" => n, "n" => if n < 41 { Value::Int64(n) } else { Value::Null }, "t" => pad(n) };
        db.execute("INSERT INTO h (id, n, t) VALUES ($id, $n, $t)", &row)
            .unwrap();
    }
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    let on = "ON COALESCE(l.n, l.t) = COALESCE(r.n, r.u) AND r.pad <> ''";
    // What each reader gives: two numbers, or a refusal that says this.
    let both = |n| [Ok(n), Ok(n)];
    let listed = "SELECT COALESCE(w.v, $wide) FROM w JOIN r ON r.id > 0 WHERE w.id <> 7";
    let vectors = "SELECT COUNT(*), MAX(id) FROM w WHERE (id = 6 OR id = 7 OR id = 21)";
    let cases = [
        (
            format!("SELECT COUNT(*), MAX(r.id) FROM l JOIN r {on}"),
            both([64, 64]),
        ),
        (
            format!("SELECT COUNT(*), MAX(r.id) FROM l LEFT JOIN r {on}"),
            both([64, 64]),
        ),
        (
            "SELECT COUNT(*), MAX(j.id) FROM l JOIN j ON COALESCE(l.n, l.t) = COALESCE(j.n, j.d) \
             AND j.pad <> ''"
                .to_owned(),
            [Err("cannot compare TEXT with JSON"); 2],
        ),
        (
            "WITH w AS (SELECT COALESCE(n, t, v) AS k, id FROM g) \
             SELECT COUNT(*) AS c, MIN(id) AS m FROM w GROUP BY k ORDER BY c DESC, m LIMIT 1"
                .to_owned(),
            both([1, 1]),
        ),
        (
            "SELECT COUNT(*), MAX(id) FROM l WHERE t IN (SELECT COALESCE(t, d) FROM k)".to_owned(),
            [Err("cannot compare TEXT with JSON"); 2],
        ),
        // A UNION whose first SELECT gives one type and whose second may give two: held in the
        // order they came, so the equal TEXT of `k` is found before the JSON of `m`.
        (
            "SELECT COUNT(*), MAX(id) FROM l WHERE t IN \
             (SELECT t FROM k UNION ALL SELECT COALESCE(t, d) FROM m)"
                .to_owned(),
            both([1, 1]),
        ),
        // The equal TEXT before any JSON: found before a comparison is refused, on disk too.
        (
            "SELECT COUNT(*), MAX(id) FROM l WHERE t IN (SELECT COALESCE(t, d) FROM m)".to_owned(),
            both([1, 1]),
        ),
        // A vector with NaN equals none, and has its place in the order all the same.
        (
            "WITH w AS (SELECT COALESCE(n, $nan) AS k, t, id FROM h) \
             SELECT COUNT(*) AS c, MIN(id) AS m FROM w GROUP BY k, t ORDER BY c DESC, m LIMIT 1"
                .to_owned(),
            both([1, 1]),
        ),
        // The 41 values of `k` are all different, and `m` adds the one text that `k` has not.
        (
            "WITH w AS (SELECT DISTINCT COALESCE(t, d) AS c FROM k) SELECT COUNT(*), COUNT(c) FROM w"
                .to_owned(),
            both([41, 41]),
        ),
        (
            "WITH w AS (SELECT COALESCE(t, d) AS c FROM k UNION SELECT COALESCE(t, d) FROM m) \
             SELECT COUNT(*), COUNT(c) FROM w"
                .to_owned(),
            both([42, 42]),
        ),
        (
            "WITH w AS (SELECT COUNT(*) AS n FROM k GROUP BY COALESCE(t, d)) \
             SELECT COUNT(*), MAX(n) FROM w"
                .to_owned(),
            both([41, 1]),
        ),
        // Equal JSON objects are found, whatever the order of their members, and no others.
        (
            "SELECT COUNT(*), MAX(id) FROM p WHERE d IN (SELECT d FROM o)".to_owned(),
            both([2, 3]),
        ),
        // Beside a vector with NaN in the list the others are found, and row 7, which is not in
        // it, is not.
        (
            format!("{vectors} AND v NOT IN ({listed})"),
            both([1, 7]),
        ),
        // The vector with NaN of row 21 equals none, not even itself.
        (
            format!("{vectors} AND COALESCE(v, $wide) IN ({listed})"),
            both([1, 6]),
        ),
    ];
    let mut wide = vec![1.0; 4096];
    wide[4095] = f32::NAN;
    let nan = params! { "nan" => Value::Vector(vec![f32::NAN]), "wide" => Value::Vector(wide) };
    for (sql, expected) in cases {
        for (reader, expected) in readers.iter().zip(expected) {
            let answer = reader.execute(&sql, &nan);
            let answer = answer.map(|answer| answer.rows().to_vec());
            match (answer, expected) {
                (Ok(rows), Ok(n)) => assert_eq!(rows, [n.map(Value::Int64)], "{sql}"),
                (Err(e), Err(why)) => assert!(e.to_string().contains(why), "{sql}: {e}"),
                (answer, expected) => panic!("{sql}: {answer:?}, not {expected:?}"),
            }
        }
    }
    // The order over values of two types, up and down, with keys that all differ: on disk it is
    // the one in memory, and down is up read from its end.
    let ids = |reader: &contextdb::ReadSession, sql: &str| -> Vec<Vec<Value>> {
        let answer = reader.execute(sql, &nan);
        let answer = answer.unwrap_or_else(|error| panic!("{sql}: {error}"));
        answer.rows().to_vec()
    };
    for (table, key, rows) in [
        ("k", ["COALESCE(t, d)", "COALESCE(t, d) DESC"], 41),
        ("g", ["COALESCE(n, t, v)", "COALESCE(n, t, v) DESC"], 42),
        (
            "h",
            ["COALESCE(n, $nan), t", "COALESCE(n, $nan) DESC, t DESC"],
            42,
        ),
    ] {
        let [up, down] = key.map(|key| {
            let sql = format!("SELECT id FROM {table} ORDER BY {key}");
            let [in_memory, on_disk] = [0, 1].map(|at| ids(&readers[at], &sql));
            assert_eq!(
                on_disk, in_memory,
                "a sort on disk has the order of one in memory: {sql}"
            );
            assert_eq!(on_disk.len(), rows, "each row once: {sql}");
            on_disk
        });
        assert!(
            up.iter().eq(down.iter().rev()),
            "{table}: DESC is the order of ASC from its end, whatever types the key has"
        );
    }
    // Whether a vector with NaN is NOT IN a list that has one is answered on disk as in memory.
    let not_in = format!("SELECT id FROM w WHERE id = 21 AND COALESCE(v, $wide) NOT IN ({listed})");
    let [in_memory, on_disk] = [0, 1].map(|at| ids(&readers[at], &not_in));
    assert_eq!(on_disk, in_memory, "{not_in}");
    // A key that a subquery gives says nothing of its type before it runs. It is one value for
    // every row, so the key after it orders them as it does alone.
    let alone = ids(&readers[0], "SELECT id FROM r ORDER BY pad");
    assert_eq!(alone.len(), 64);
    let by_subquery = "SELECT id FROM r ORDER BY (SELECT MAX(id) FROM l), pad";
    for reader in &readers {
        assert_eq!(ids(reader, by_subquery), alone, "{by_subquery}");
    }
}

#[test]
fn an_in_list_on_disk_holds_its_last_values() {
    // 42 large texts, then the one looked for and a NULL, the last values put: a list held on
    // disk, by value or in the order they came, finds them as a list in memory does.
    let folder = support::folder("in-list-last-values");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE x (id INTEGER PRIMARY KEY, t TEXT)");
    for n in 1..=42_i64 {
        let row = params! { "id" => n, "t" => support::letters(n, MIB / 2) };
        db.execute("INSERT INTO x (id, t) VALUES ($id, $t)", &row)
            .unwrap();
    }
    support::run(
        &db,
        "INSERT INTO x (id, t) VALUES (43, 'needle'), (44, NULL)",
    );
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    let asked = [
        ("'needle' IN", Value::Bool(true)),
        ("'absent' IN", Value::Null),
        ("'needle' NOT IN", Value::Bool(false)),
        ("'absent' NOT IN", Value::Null),
    ];
    // By value from the table, and in the order they came through a COALESCE of two types.
    for list in ["SELECT t FROM x", "SELECT COALESCE(t, id) FROM x"] {
        for (test, told) in &asked {
            let sql = format!("SELECT {test} ({list})");
            for reader in &readers {
                let rows = reader.execute(&sql, &params! {}).unwrap().rows().to_vec();
                assert_eq!(rows, [[told.clone()]], "{sql}");
            }
        }
    }
}

#[test]
fn an_in_list_keeps_the_rows_and_the_refusals_of_its_order_by() {
    // A list needs no order, but an ORDER BY can leave a row out, as a NULL distance does, or
    // fail, as a division by zero does: the list is what the SELECT gives on its own.
    let folder = support::folder("in-list-order");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE a (id INTEGER PRIMARY KEY)");
    support::run(&db, "INSERT INTO a (id) VALUES (1)");
    let reader = support::open_reader(&folder, Some(16 << 20));
    let ids = |sql: &str| {
        let answers = [
            db.execute(sql, &params! {}),
            reader.execute(sql, &params! {}),
        ];
        answers.map(|answer| answer.map(|answer| answer.rows().len()))
    };
    let cut = "SELECT id FROM a ORDER BY NULL <=> [1.0]";
    assert!(matches!(ids(cut), [Ok(0), Ok(0)]), "{:?}", ids(cut));
    let within = format!("SELECT id FROM a WHERE id IN ({cut})");
    assert!(matches!(ids(&within), [Ok(0), Ok(0)]), "{:?}", ids(&within));
    let outside = format!("SELECT id FROM a WHERE id NOT IN ({cut})");
    assert!(
        matches!(ids(&outside), [Ok(1), Ok(1)]),
        "{:?}",
        ids(&outside)
    );
    // DISTINCT before an OFFSET decides which values are left: the list keeps it.
    support::run(&db, "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER)");
    support::run(&db, "INSERT INTO b VALUES (1, 1), (2, 1), (3, 2)");
    let offset = "SELECT id FROM b WHERE v IN (SELECT DISTINCT v FROM b ORDER BY v OFFSET 1)";
    assert!(matches!(ids(offset), [Ok(1), Ok(1)]), "{:?}", ids(offset));
    let failing = "SELECT id FROM a ORDER BY 1 / 0";
    for sql in [
        failing.to_owned(),
        format!("SELECT id FROM a WHERE id IN ({failing})"),
        format!("SELECT id FROM a WHERE id NOT IN ({failing})"),
    ] {
        let both = ids(&sql);
        assert!(
            both.iter()
                .all(|answer| matches!(answer, Err(Error::DivisionByZero))),
            "{sql}: {both:?}"
        );
    }
}

#[test]
fn an_in_subquery_preserves_order_and_distinct_across_ram_and_spill() {
    let folder = support::folder("in-order-distinct-spill");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE mixed (id INTEGER PRIMARY KEY, t TEXT, j JSON)",
    );
    // Row 1 is JSON; rows 2..=41 are large non-matching TEXT (to force spill at 16 MiB);
    // row 42 is matching TEXT. Under ORDER BY id DESC, row 42 is visited first so IN/NOT IN
    // short-circuit before ever touching row 1's JSON.
    support::run(
        &db,
        "INSERT INTO mixed (id, t, j) VALUES (1, NULL, '{\"a\":1}')",
    );
    for id in 2..=41_i64 {
        let row = params! { "id" => id, "t" => support::letters(id, MIB / 2) };
        db.execute("INSERT INTO mixed (id, t, j) VALUES ($id, $t, NULL)", &row)
            .unwrap();
    }
    support::run(
        &db,
        "INSERT INTO mixed (id, t, j) VALUES (42, 'match', NULL)",
    );

    support::run(
        &db,
        "CREATE TABLE tv (id INTEGER PRIMARY KEY, t TEXT, v VECTOR(1))",
    );
    support::run(&db, "INSERT INTO tv (id, t, v) VALUES (1, '[1]', NULL)");
    support::run(&db, "INSERT INTO tv (id, t, v) VALUES (2, NULL, [1.0])");

    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    let cases = [
        (
            "SELECT 'match' IN (SELECT COALESCE(t, j) FROM mixed ORDER BY id DESC)",
            Value::Bool(true),
        ),
        (
            "SELECT 'match' NOT IN (SELECT COALESCE(t, j) FROM mixed ORDER BY id DESC)",
            Value::Bool(false),
        ),
    ];
    // DISTINCT retains the vector as well as the text. Only the vector matches '[1.0]'.
    let distinct = "SELECT DISTINCT COALESCE(t, v) FROM tv";
    // Padding forces the IN list to spill for the smaller reader.
    let padded = format!("{distinct} UNION ALL SELECT t FROM mixed WHERE id BETWEEN 2 AND 41");
    let probes = [distinct, &padded].map(|rows| {
        [
            format!("SELECT '[1.0]' IN ({rows})"),
            format!("SELECT '[1.0]' NOT IN ({rows})"),
        ]
    });
    let probes = probes.iter().flat_map(|[yes, no]| {
        [
            (yes.as_str(), Value::Bool(true)),
            (no.as_str(), Value::Bool(false)),
        ]
    });
    for (sql, expected) in cases.into_iter().chain(probes) {
        for reader in &readers {
            let direct = reader.execute(sql, &params! {}).unwrap().rows().to_vec();
            assert_eq!(direct, [[expected.clone()]], "direct: {sql}");
            let mut cursor = reader.open_cursor(sql, &params! {}).unwrap();
            let page = cursor
                .fetch(std::num::NonZeroUsize::new(10))
                .unwrap()
                .rows()
                .to_vec();
            assert_eq!(page, [[expected.clone()]], "cursor: {sql}");
        }
    }
    // A fallible projected expression makes ORDER BY observable even when the result type is
    // single and the sort key is infallible: row 2 (division by zero) must fail before row 1
    // (integer overflow).
    support::run(
        &db,
        "CREATE TABLE r_err (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER)",
    );
    support::run(&db, "INSERT INTO r_err VALUES (1, 1, 1), (2, 0, 0)");
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    for sql in [
        "SELECT (9223372036854775807 + x) / y FROM r_err ORDER BY id DESC",
        "SELECT 0 IN (SELECT (9223372036854775807 + x) / y FROM r_err ORDER BY id DESC)",
        "SELECT 0 NOT IN (SELECT (9223372036854775807 + x) / y FROM r_err ORDER BY id DESC)",
        "SELECT id FROM r_err WHERE (9223372036854775807 + x) / y > 0 ORDER BY id DESC",
        "SELECT 0 IN (SELECT id FROM r_err WHERE (9223372036854775807 + x) / y > 0 ORDER BY id DESC)",
        "SELECT 0 NOT IN (SELECT id FROM r_err WHERE (9223372036854775807 + x) / y > 0 ORDER BY id DESC)",
    ] {
        for reader in &readers {
            let err = reader.execute(sql, &params! {}).unwrap_err();
            assert!(
                err.to_string().contains("division by zero"),
                "{sql}: expected division by zero, got {err}"
            );
        }
    }
    // Streaming DELETE ... IN under an ample finite disk limit (1 TiB) must still spill early
    // and keep peak memory flat between 100 rows and 10,000 rows rather than growing linearly.
    let delete_peak = |rows: i64| -> u64 {
        let mut opts = contextdb::DatabaseOpenOptions::default();
        opts.memory_limit = contextdb::MemoryLimit::Bytes(64 << 20);
        opts.disk_limit = Some(contextdb::DiskLimit::Bytes(1 << 40));
        let stream_dir = support::folder(&format!("delete-in-finite-1tb-{rows}"));
        let sdb = support::open_with(&stream_dir, opts).unwrap();
        support::run(&sdb, "CREATE TABLE dt (id INTEGER PRIMARY KEY, body TEXT)");
        support::run(&sdb, "CREATE TABLE dp (id INTEGER PRIMARY KEY)");
        let tx = sdb.transaction().unwrap();
        for id in 0..=rows {
            tx.execute(
                "INSERT INTO dt VALUES ($id, 'row')",
                &params! { "id" => id },
            )
            .unwrap();
            tx.execute("INSERT INTO dp VALUES ($id)", &params! { "id" => id })
                .unwrap();
        }
        tx.commit().unwrap();
        let res = sdb
            .execute(
                "DELETE FROM dt WHERE id > 0 AND id IN (SELECT id FROM dp)",
                &params! {},
            )
            .unwrap();
        assert_eq!(res.rows_affected(), rows as u64);
        let peak = res.peak_bytes().unwrap_or(0);
        support::close(sdb);
        peak
    };
    let (p100, p10k) = (delete_peak(100), delete_peak(10_000));
    assert!(
        p10k.saturating_sub(p100) <= (4 << 20),
        "DELETE IN under 1 TiB disk limit must stay bounded as rows grow 100x (100={p100}, 10k={p10k})"
    );
}

#[test]
fn a_join_does_not_evaluate_fallible_keys_before_on() {
    let folder = support::folder("join-fallible-key");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE l (id INTEGER PRIMARY KEY)");
    support::run(&db, "CREATE TABLE l_empty (id INTEGER PRIMARY KEY)");
    support::run(&db, "CREATE TABLE r (id INTEGER PRIMARY KEY, pad TEXT)");
    support::run(&db, "INSERT INTO l VALUES (1)");
    // Row id=1 would divide by zero in 1 / (r.id - 1); large padding forces right-side spill
    // under the 16 MiB reader.
    for id in 1..=40_i64 {
        let row = params! { "id" => id, "pad" => support::letters(id, MIB / 2) };
        db.execute("INSERT INTO r (id, pad) VALUES ($id, $pad)", &row)
            .unwrap();
    }
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    for sql in [
        "SELECT l.id, r.id FROM l JOIN r ON r.id <> 1 AND l.id = 1 / (r.id - 1)",
        "SELECT l.id, r.id FROM l LEFT JOIN r ON r.id <> 1 AND l.id = 1 / (r.id - 1)",
    ] {
        for reader in &readers {
            let rows = reader.execute(sql, &params! {}).unwrap().rows().to_vec();
            assert_eq!(rows, [[Value::Int64(1), Value::Int64(2)]], "{sql}");
        }
    }
    // Empty left side: ON never runs, so an unguarded fallible expression on r must not raise.
    let empty_sql = "SELECT l_empty.id, r.id FROM l_empty JOIN r ON l_empty.id = 1 / (r.id - 1)";
    for reader in &readers {
        let rows = reader
            .execute(empty_sql, &params! {})
            .unwrap()
            .rows()
            .to_vec();
        assert!(rows.is_empty(), "{empty_sql}: {rows:?}");
    }
    // An infallible equality later in ON must not skip a pair before an earlier fallible
    // predicate runs; reversing the predicates lets the equality short-circuit the fallible arm.
    support::run(&db, "CREATE TABLE lg (id INTEGER PRIMARY KEY, g INTEGER)");
    support::run(
        &db,
        "CREATE TABLE rg (id INTEGER PRIMARY KEY, g INTEGER, pad TEXT)",
    );
    support::run(&db, "INSERT INTO lg VALUES (1, 7)");
    for id in 1..=40_i64 {
        let row = params! { "id" => id, "g" => id + 8, "pad" => support::letters(id, MIB / 2) };
        db.execute("INSERT INTO rg (id, g, pad) VALUES ($id, $g, $pad)", &row)
            .unwrap();
    }
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    for sql in [
        "SELECT lg.id FROM lg JOIN rg ON 1 / (rg.id - 1) > 0 AND lg.g = rg.g",
        "SELECT lg.id FROM lg LEFT JOIN rg ON 1 / (rg.id - 1) > 0 AND lg.g = rg.g",
    ] {
        for reader in &readers {
            let err = reader.execute(sql, &params! {}).unwrap_err();
            assert!(
                err.to_string().contains("division by zero"),
                "{sql}: expected division by zero, got {err}"
            );
        }
    }
    for (sql, expected) in [
        (
            "SELECT lg.id FROM lg JOIN rg ON lg.g = rg.g AND 1 / (rg.id - 1) > 0",
            vec![],
        ),
        (
            "SELECT lg.id FROM lg LEFT JOIN rg ON lg.g = rg.g AND 1 / (rg.id - 1) > 0",
            vec![vec![Value::Int64(1)]],
        ),
    ] {
        for reader in &readers {
            let rows = reader.execute(sql, &params! {}).unwrap().rows().to_vec();
            assert_eq!(rows, expected, "{sql}");
        }
    }
    // Three-valued logic: when rg.g is NULL, lg.g = rg.g is UNKNOWN, so SQL AND must still
    // evaluate 1 / (rg.id - 1) > 0 and raise division by zero (for both JOIN and LEFT JOIN,
    // whether rg.g is indexed or unindexed).
    support::run(
        &db,
        "CREATE TABLE rg_null (id INTEGER PRIMARY KEY, g INTEGER, pad TEXT)",
    );
    support::run(&db, "CREATE INDEX idx_rg_null_g ON rg_null (g)");
    db.execute(
        "INSERT INTO rg_null (id, g, pad) VALUES (1, NULL, $pad)",
        &params! { "pad" => support::letters(1, MIB / 2) },
    )
    .unwrap();
    for id in 2..=40_i64 {
        let row = params! { "id" => id, "g" => id + 8, "pad" => support::letters(id, MIB / 2) };
        db.execute(
            "INSERT INTO rg_null (id, g, pad) VALUES ($id, $g, $pad)",
            &row,
        )
        .unwrap();
    }
    let readers = [
        support::open_reader(&folder, Some(256 << 20)),
        support::open_reader(&folder, Some(16 << 20)),
    ];
    for sql in [
        "SELECT lg.id FROM lg JOIN rg_null ON lg.g = rg_null.g AND 1 / (rg_null.id - 1) > 0",
        "SELECT lg.id FROM lg LEFT JOIN rg_null ON lg.g = rg_null.g AND 1 / (rg_null.id - 1) > 0",
    ] {
        for reader in &readers {
            let err = reader.execute(sql, &params! {}).unwrap_err();
            assert!(
                err.to_string().contains("division by zero"),
                "{sql}: expected division by zero under NULL, got {err}"
            );
        }
    }
}

#[test]
fn block_comments_nest_64_deep_and_the_next_level_is_refused() {
    let db = support::open(&support::folder("block-comment-depth"));
    let nested = |depth| {
        format!(
            "SELECT {} text {} 42",
            "/*".repeat(depth),
            "*/".repeat(depth)
        )
    };
    assert_eq!(support::int(&db, &nested(64)), 42);
    for depth in [65, 4096] {
        let error = support::refusal(&db, &nested(depth));
        assert!(
            matches!(&error, Error::NestingTooDeep { depth, most: 64 } if *depth > 64),
            "{error}"
        );
    }
    assert_eq!(support::int(&db, "SELECT 43"), 43);
}
