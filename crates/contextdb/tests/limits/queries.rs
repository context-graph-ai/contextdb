//! The memory and disk limits for the subject of `behaviour/queries.rs`.

use crate::support;
use crate::support::query_work::*;
use contextdb::{Database, DatabaseOpenOptions, Error, Value, params};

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
