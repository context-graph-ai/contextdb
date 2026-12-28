//! Counted work with a bound key: how fast a statement is, said as the number of stored rows it
//! reads. A `$name` is its own arm of the index choice, which a script, run with no parameters,
//! cannot reach; the cases a script can state are in `tests/sql/counted_work.sql`.

use crate::support;
use crate::support::counted_work::*;
use contextdb::{Database, DatabaseOpenOptions, ReadLimits, ReadSession, params};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use support::Run;

#[test]
fn a_bound_key_a_page_and_a_write_read_only_their_rows() {
    let folder = support::folder("paging-by-key");
    let db = support::open_with_rows(&folder, 1..=1000);
    for id in [1_i64, 500, 1000] {
        let found = db
            .execute(
                "SELECT id, name, tag FROM t WHERE id = $id",
                &params! { "id" => id },
            )
            .expect("look a row up by its key");
        assert_eq!(found.rows(), [support::row(id)]);
        assert_eq!(found.rows_examined(), 1, "the one row of key {id}");
    }

    // Through a reader with the default limits, beside the writer, at 1,000 rows and at 5,000.
    let page = "SELECT id, name, tag FROM t WHERE id > $last ORDER BY id LIMIT 100";
    for stored in [1000_i64, 5000] {
        if stored > 1000 {
            support::insert_together(&db, 1001..=stored);
        }
        let reader = ReadSession::open(&folder, ReadLimits::default()).expect("open for reading");
        // Every page costs a page of rows, however many pages came before it.
        for last in (0..stored).step_by(stored as usize / 10) {
            let rows = reader.execute(page, &params! { "last" => last }).unwrap();
            let wanted: Vec<_> = (last + 1..=last + 100).map(support::row).collect();
            let at = format!("the page after key {last} of {stored}");
            support::assert_same_rows(rows.rows(), &wanted, &at);
            assert_eq!(rows.rows_examined(), 100, "{at}");
        }
        // After the last row there is nothing, and finding that out reads nothing.
        let end = reader.execute(page, &params! { "last" => stored }).unwrap();
        assert!(end.rows().is_empty());
        assert_eq!(end.rows_examined(), 0);
    }
    // One stream among others: the ten before a place, whatever kinds lie beside it.
    db.run_all(&[
        "CREATE TABLE ev (id INTEGER PRIMARY KEY, kind TEXT, seq INTEGER)",
        "CREATE INDEX ev_kind_seq ON ev (kind, seq)",
    ]);
    let all: Vec<_> = (1..=300)
        .map(|n| format!("({n}, '{}', {n})", ["a", "b", "c"][n % 3]))
        .collect();
    support::run(&db, &format!("INSERT INTO ev VALUES {}", all.join(",")));
    for last in [300_i64, 150, 60] {
        let ten = "SELECT id FROM ev WHERE kind = 'a' AND seq < $last ORDER BY seq DESC LIMIT 10";
        let rows = db.execute(ten, &params! { "last" => last }).unwrap();
        assert_eq!(rows.rows_examined(), 10, "ten before {last}");
    }

    // A write is counted as a read is: an UPDATE by key reads its one row, a DELETE through the
    // index on `tag` the 500 rows of tag 3 (row n has tag n % 10), never the table.
    let updated = support::run(&db, "UPDATE t SET name = 'renamed' WHERE id = 500");
    assert_eq!(updated.rows_affected(), 1);
    assert_eq!(
        updated.rows_examined(),
        1,
        "the one row an UPDATE by key reads"
    );
    let deleted = support::run(&db, "DELETE FROM t WHERE tag = 3");
    assert_eq!(deleted.rows_affected(), 500);
    assert_eq!(
        deleted.rows_examined(),
        500,
        "the rows a DELETE reads through its index"
    );

    // The page is the first rows of the whole answer: forward, backward, over an IN list, and
    // over two arms that overlap.
    for (filter, order) in [
        ("tag > 3 OR (tag = 3 AND id > 0)", "tag, id"),
        ("tag > 3 OR (tag = 3 AND id > 0)", "tag DESC, id DESC"),
        ("tag IN (4, 5, 6)", "tag, id"),
        ("tag > 3 OR tag > 5", "tag, id"),
    ] {
        let sql = |tail: &str| format!("SELECT id FROM t WHERE {filter} ORDER BY {order}{tail}");
        let whole = support::rows(&db, &sql(""));
        assert_eq!(
            support::rows(&db, &sql(" LIMIT 100")),
            whole[..100],
            "{filter} by {order}"
        );
    }

    // A page ordered by a non-unique column and the key reads a page as well.
    let by_tag =
        "SELECT id FROM t WHERE tag > 3 OR (tag = 3 AND id > 0) ORDER BY tag, id LIMIT 100";
    assert_eq!(support::run(&db, by_tag).rows_examined(), 100, "tag page");
    support::run(&db, "CREATE TABLE s (id TEXT PRIMARY KEY, tag INTEGER)");
    support::run(&db, "CREATE INDEX s_tag ON s (tag)");
    let rows: Vec<_> = (0..300).map(|n| format!("('k{n:03}', 1)")).collect();
    support::run(&db, &format!("INSERT INTO s VALUES {}", rows.join(",")));
    let next = "SELECT id FROM s WHERE tag = 1 AND id > 'k150' ORDER BY id LIMIT 10";
    assert_eq!(support::run(&db, next).rows_examined(), 10, "text-key page");
}

/// A 512-row append, from a cold cache, after `few` stored rows and after `many`: the bytes of
/// the file it reads grow by less than a pass over the rows stored between the two reads. No test
/// owns the cost of a commit as a table grows, so this is a test of its own.
fn an_append_after(few: i64, many: i64) {
    let reads_of_an_append = |stored: i64| -> (u64, u64, usize) {
        let folder = support::folder(&format!("append-{few}-{many}-after-{stored}"));
        support::close(support::open_with_rows(&folder, 1..=stored));
        let (storage, bytes) = support::counting_bytes_read();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        let db = support::open_with(&folder, options).expect("open with a counting door");
        let found = support::run(&db, "SELECT id FROM t WHERE id = 7");
        assert_eq!(found.rows_examined(), 1, "a lookup after {stored} rows");
        let opened = bytes.load(Ordering::SeqCst);
        let reader = ReadSession::open(&folder, ReadLimits::default()).expect("open for reading");
        let used = support::memory_used(&reader);
        support::insert_together(&db, stored + 1..=stored + 512);
        (opened, bytes.load(Ordering::SeqCst) - opened, used)
    };
    // The appended keys sit above every stored key, so each check of the append walks a tree
    // from its root to one leaf, and from `few` rows to ten times as many each walk grows by a
    // level at most. A pass over the stored rows reads at least the 8-byte key of each row added
    // between the two.
    let ((open_few, at_few, used_few), (open_many, at_many, used_many)) =
        (reads_of_an_append(few), reads_of_an_append(many));
    // The open and a lookup read no more as the store grows; a reader's memory in use after its
    // open is the same at both sizes.
    assert!(open_many < open_few + (many - few) as u64 * 8, "open grows");
    assert_eq!(used_few, used_many, "reader memory after open");
    assert!(
        at_many.saturating_sub(at_few) < (many - few) as u64 * 8,
        "a 512-row append read {at_few} bytes of the file after {few} rows and {at_many} after \
         {many}: its commit reads more as the table grows, as a pass over the stored rows does"
    );
}

#[test]
fn an_append_does_not_read_the_rows_stored_before_it() {
    an_append_after(5_000, 50_000);
}

/// Left to the nightly and release runs by `.config/nextest.toml`.
#[test]
fn an_append_does_not_read_the_rows_stored_before_it_at_a_million_rows() {
    an_append_after(100_000, 1_000_000);
}

#[test]
fn statement_work_totals_include_hidden_reads_and_vector_distances() {
    let db = support::open(&support::folder("statement-work-totals"));
    db.run_all(&[
        "CREATE TABLE vm (id INTEGER PRIMARY KEY, reach TEXT SCOPE_LABEL_READ ('public', 'internal') WRITE ('public', 'internal'), v VECTOR(3))",
        "INSERT INTO vm VALUES (1, 'public', [1.0, 0.5, 0.0]), (2, 'public', [1.0, 0.0, 0.5]), (3, 'public', [0.0, 1.0, 0.0]), (100, 'internal', [1.0, 0.2, 0.0])",
    ]);
    let on = support::with_labels(&db, &["public"]);
    let mut counted = Vec::new();
    for sql in [
        "SELECT id FROM vm",
        "SELECT id FROM vm ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR EXACT LIMIT 2",
        "UPDATE vm SET reach = 'public' WHERE id = (SELECT id FROM vm ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR EXACT LIMIT 1)",
    ] {
        let before = db.work_done().unwrap();
        let answer = support::run(&on, sql);
        let after = db.work_done().unwrap();
        counted.push((
            after.rows_read - before.rows_read,
            after.vectors_compared - before.vectors_compared,
            answer.rows_examined(),
            answer.distance_evaluations(),
        ));
    }
    assert_eq!(counted[..2], [(4, 0, 3, 0), (6, 3, 5, 3)]);
    let write = (counted[2].1, counted[2].3);
    assert_eq!(write, (3, 3), "a write counts its subquery's vectors");
}

// A cold 8 MiB cache at both sizes; raising the statement's work limit leaves that cache unchanged.
fn read_fixture(
    name: &str,
    rows: i64,
    setup: &str,
    put: impl Fn(&contextdb::Transaction<'_>, i64),
) -> (
    contextdb::Database,
    Arc<AtomicU64>,
    std::path::PathBuf,
    DatabaseOpenOptions,
) {
    let folder = support::folder(&format!("work-{name}-{rows}"));
    let clock = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(clock.clone())));
    options.memory_limit = contextdb::MemoryLimit::from_mib(32);
    let db = support::open_with(&folder, options.clone()).unwrap();
    for sql in setup.split(';').filter(|sql| !sql.is_empty()) {
        support::run(&db, sql);
    }
    for first in (1..=rows).step_by(1024) {
        let tx = db.transaction().unwrap();
        for id in first..(first + 1024).min(rows + 1) {
            put(&tx, id);
        }
        tx.commit().unwrap();
    }
    support::close(db);
    let (storage, bytes) = support::counting_bytes_read();
    options.storage = Some(storage);
    // A session's limit is set at open and is that session's limit "and no more" (README).
    options.memory_limit = contextdb::MemoryLimit::from_gib(1);
    let db = support::open_with(&folder, options.clone()).unwrap();
    (db, bytes, folder, options)
}

#[test]
fn an_indexed_transaction_update_reads_in_proportion_to_its_rows() {
    // The larger store is more than twice the 8 MiB cache, so an UPDATE that went back over the
    // index entries before its place would read them from the file again.
    let reads = [4_096, 40_960].map(|rows| {
        let (db, bytes, folder, options) = read_fixture("index-place", rows,
            "CREATE TABLE resume(id INTEGER PRIMARY KEY, label TEXT NOT NULL, flag INTEGER NOT NULL);CREATE INDEX resume_label ON resume(label)",
            |tx,id| {tx.execute("INSERT INTO resume VALUES($id,$label,0)", &params!{"id"=>id,"label"=>format!("{id:016}{}",support::letters(id,221))}).unwrap();});
        let sql = "UPDATE resume SET flag = 1 WHERE label >= '0'";
        let plan = db.explain(sql).unwrap();
        assert!(plan.contains("resume_label"), "{plan}", plan = &*plan);
        let tx = db.transaction().unwrap();
        bytes.store(0, Ordering::SeqCst);
        let changed = support::run(&tx, sql);
        let read = bytes.load(Ordering::SeqCst);
        assert_eq!(changed.rows_affected(), rows as u64);
        assert_eq!(support::int(&tx,"SELECT COUNT(*) FROM resume WHERE flag = 1"),rows);
        drop(tx);
        assert_eq!(support::int(&db,"SELECT COUNT(*) FROM resume WHERE flag = 1"),0);
        support::close(db);
        let db = support::open_with(&folder, options).unwrap();
        bytes.store(0, Ordering::SeqCst);
        let purged = db.execute("PURGE FROM resume WHERE label IN (SELECT label FROM resume WHERE id <= $last)", &params!{"last"=>256 * (1 + i64::from(rows > 4_096))}).unwrap();
        let purge_read=bytes.load(Ordering::SeqCst);
        assert_eq!(purged.rows_affected(), 256 * (1 + u64::from(rows > 4_096)));
        support::close(db);
        [read,purge_read]
    });
    for (operation, factor) in [12, 3].into_iter().enumerate() {
        assert!(
            reads[0][operation] > 0 && reads[1][operation] <= factor * reads[0][operation],
            "UPDATE/PURGE bytes at 4,096/40,960 rows: {reads:?}"
        );
    }
}

#[test]
fn equal_index_values_resume_through_writes_and_a_graph_walk() {
    let (db, _, _, _) = read_fixture(
        "equal-entries",
        2050,
        "CREATE TABLE edges(id INTEGER PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT, n INTEGER) DAG('D')",
        |tx, id| {
            tx.execute(
                "INSERT INTO edges VALUES($id,$from,$to,'D',0)",
                &params! {"id"=>id,"from"=>support::context(1),"to"=>support::context(2)},
            )
            .unwrap();
        },
    );
    let pair = |r: contextdb::QueryResult| [r.rows_affected(), r.rows_examined()];
    let tx = db.transaction().unwrap();
    let values = |from| params! {"from"=>support::context(from),"to"=>support::context(1)};
    let updated = tx
        .execute(
            "UPDATE edges SET n=n+1 WHERE source_id=$from AND n=0",
            &values(1),
        )
        .unwrap();
    assert_eq!(pair(updated), [2050; 2]);
    assert_eq!(support::int(&tx, "SELECT SUM(n) FROM edges"), 2050);
    let insert = "INSERT INTO edges VALUES(2051,$from,$to,'D',0)";
    let edge = tx.execute(insert, &values(9000)).unwrap();
    assert_eq!(pair(edge), [1, 2050]);
    let removed = tx
        .execute("DELETE FROM edges WHERE source_id=$from", &values(1))
        .unwrap();
    assert_eq!(pair(removed), [2050; 2]);
    assert_eq!(support::int(&tx, "SELECT COUNT(*) FROM edges"), 1);
    drop(tx);
    support::close(db);
}

#[test]
fn membership_preserves_truth_and_in_memory_index_work() {
    let folder = support::folder("stored-membership-index");
    let db = support::open(&folder);
    let run = |sql: &str| support::run(&db, sql);
    run("CREATE TABLE source(id INTEGER PRIMARY KEY, u UUID, spelling TEXT)");
    run("CREATE TABLE target(id INTEGER PRIMARY KEY, k INTEGER, label TEXT, u UUID)");
    for ddl in [
        "CREATE INDEX by_k ON target(k DESC,id ASC)",
        "CREATE INDEX by_label ON target(label)",
        "CREATE INDEX by_u ON target(u)",
    ] {
        run(ddl);
    }
    let spelling = "550e8400-e29b-41d4-a716-446655440001";
    // A list of 32-byte values goes to a store in `spill/` once it and its three planning copies
    // hold 768 KiB, 6,144 of them, and memory runs short: 10,000 ids under 3 MiB of room are a
    // stored list, and `data` does not grow for it.
    assert_eq!(
        size_of::<contextdb::Value>(),
        32,
        "the size the stored-list count rests on"
    );
    membership_rows(
        &db,
        "source(id,spelling)",
        &format!(",'{spelling}'"),
        10_000,
    );
    run(&format!("UPDATE source SET u='{spelling}' WHERE id=0"));
    run(&format!(
        "UPDATE source SET spelling='{}' WHERE id=1",
        spelling.to_uppercase()
    ));
    let long = "x".repeat(3000);
    let mut work = None;
    for stored in [500, 5_000] {
        run("DELETE FROM target");
        let rows = (50_000..50_000 + stored)
            .map(|id| format!("({id},{id},'neighbor',NULL)"))
            .collect::<Vec<_>>()
            .join(",");
        run(&format!("INSERT INTO target VALUES {rows}"));
        let room = support::used(&db) + (3 << 20);
        db.set_memory_limit(room as u64).unwrap();
        for (condition, oracle) in [
            ("id IN(SELECT id FROM source)", "id>0 AND id<3"),
            ("k IN(SELECT id FROM source LIMIT 2) AND id>0", "id=1"),
            ("id IN(SELECT DISTINCT id FROM source LIMIT 1)", "id=0"),
            ("k IN(SELECT id*1.0 FROM source) AND id>1", "id=2"),
            ("label IN(SELECT $long FROM source)", "label=$long"),
            ("u IN(SELECT COALESCE(u,spelling) FROM source)", "u=$uuid"),
            ("id IN(SELECT id FROM source) OR id=-1", "id<3"),
            ("k>=0 AND (id IN(SELECT id FROM source) OR id=-1)", "id<3"),
        ] {
            let args = params! {"long"=>long.clone(),"uuid"=>spelling};
            let query = |sql: &str| db.execute(sql, &args).unwrap();
            query(
                "INSERT INTO target VALUES(-1,0,$long,$uuid),(1,1,$long,$uuid),(2,2,'other',NULL)",
            );
            let selected = format!("SELECT id FROM target WHERE {oracle}");
            let expected = query(&selected).rows().len();
            let data = support::data_file(&folder);
            let read = query(&format!("SELECT id FROM target WHERE {condition}"));
            assert_eq!(read.rows().len(), expected, "{condition}");
            assert_eq!(support::data_file(&folder), data, "{condition}");
            let result = query(&format!("DELETE FROM target WHERE {condition}"));
            assert_eq!(result.rows_affected(), expected as u64, "{condition}");
            if condition.contains("LIMIT 2") {
                let reads = result.rows_examined();
                assert!((1..=6).contains(&reads), "{condition}: {reads}");
                assert_eq!(*work.get_or_insert(reads), reads);
            }
            run("DELETE FROM target WHERE id<3");
        }
        db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
            .unwrap();
    }
}

/// A figure: rows examined and fetched at most. `ROWS` the answer's rows, `FREE` a statement
/// with a reason to read more (it only answers as its twin does), `CTX` the Context's size and
/// `PAIRS` two rows of every Context, which share a JSON key and so an index entry.
const ROWS: u64 = u64::MAX;

const FREE: u64 = u64::MAX - 1;

const CTX: u64 = u64::MAX - 2;

const PAIRS: u64 = u64::MAX - 3;

/// Every form of section 1 and the forms served today; braces are shortened parts (`swaps`).
const PARTS: [(&str, &str); 8] = [
    ("{f}", "SELECT id FROM {t}"),
    ("{s}", "SELECT id FROM {t} WHERE"),
    (
        "{u}",
        "SELECT a.id FROM {t} a JOIN f b ON b.id = a.id WHERE a.x = {k}",
    ),
    ("{j}", "j -> 'n' = '9007199254740993'"),
    ("{p}", "ts >= '{a}' AND ts <= '{b}'"),
    ("{q}", "ts >= '{l}' AND ts <= '{h}'"),
    ("{o}", "(s BETWEEN 10 AND 20 OR s BETWEEN 15 AND 25)"),
    ("{w}", "FROM {t} WHERE x = {k}"),
];

/// A named exception, at today's figure: a join with ORDER BY and LIMIT is not built, so it
/// reads its Context on each side. The row stays so that the day the join's order is built, this
/// figure is replaced by 20.
const JOIN_TODAY: u64 = u64::MAX - 4;

/// The whole table: today's figure for `MAX(id)`. A MAX or MIN answered from one index row, and
/// an UPDATE that gathers its keys from an index on a column it assigns, are named exceptions at
/// today's figures: no product statement sends them.
const TABLE: u64 = u64::MAX - 5;

const TWO: u64 = u64::MAX - 6;

const FORMS: [(&str, u64, u64); 42] = [
    ("SELECT id {w} ORDER BY ts DESC LIMIT 1", 1, 1),
    ("{f} ORDER BY id DESC LIMIT 10", 10, 10),
    ("SELECT MAX(s) {w}", CTX, CTX),
    ("SELECT MIN(s) {w}", CTX, CTX),
    ("SELECT MAX(id) FROM {t}", TABLE, TABLE),
    ("SELECT id {w} AND s BETWEEN 10 AND 20", 11, 11),
    ("SELECT id {w} AND {p}", 11, 11),
    ("SELECT id {w} AND s = 1 + 1", 1, 1),
    ("SELECT id {w} AND (s = 5 OR s = 7)", 2, 2),
    ("{s} (x = {k} OR x = {n}) AND {q}", ROWS, ROWS),
    ("SELECT DISTINCT st {w} LIMIT 1", 1, 1),
    ("{u} ORDER BY a.ts LIMIT 10", JOIN_TODAY, JOIN_TODAY),
    ("SELECT id {w} ORDER BY ts LIMIT 10", 10, 10),
    ("SELECT id {w} ORDER BY g DESC, id LIMIT 10", 12, 12),
    ("{s} id = 5", 1, 1),
    ("{s} id IN (3, 7, 11)", 3, 3),
    ("SELECT id {w} AND s >= {c}", 11, 11),
    ("SELECT id {w} ORDER BY s LIMIT 10", 10, 10),
    ("SELECT COUNT(*) {w}", CTX, 0),
    ("SELECT COUNT(*) {w} AND s BETWEEN 10 AND 20", 11, 0),
    ("SELECT COUNT(*) {w} AND s IN (3, 5, 7)", 3, 0),
    ("SELECT COUNT(*) FROM {t} WHERE id IN (3, 999999)", 1, 0),
    ("SELECT COUNT(*) {w} AND {o}", 16, 0),
    ("{s} (x, s) IN (({k}, 3), ({k}, 5))", 2, 2),
    ("{s} {j}", PAIRS, PAIRS),
    ("SELECT COUNT(*) FROM {t} WHERE {j}", PAIRS, PAIRS),
    ("SELECT id {w} AND s <> 5", FREE, FREE),
    ("SELECT id {w} AND s NOT IN (5, 6)", FREE, FREE),
    ("SELECT id {w} AND st LIKE 'o%'", FREE, FREE),
    ("SELECT id {w} AND s * 1 = 5", FREE, FREE),
    ("SELECT id {w} AND s = g", FREE, FREE),
    ("SELECT id {w} AND (s = 5 OR g = 7)", FREE, FREE),
    ("{s} id = 5 AND x = 0 AND st = 'closed'", 1, 1),
    ("{s} id IN (3, 7, 11) AND st = 'closed'", 3, 3),
    ("{s} x = {k}", ROWS, ROWS),
    ("{s} x = {k} AND st = 'open'", CTX, CTX),
    ("{s} x IN ({k}, {n}) AND st = 'open'", TWO, TWO),
    ("SELECT id {w} AND g = 0 ORDER BY id LIMIT 1", 1, 1),
    ("{f}", ROWS, ROWS),
    ("SELECT COUNT(*) FROM {t}", 0, 0),
    ("{u}", TWO, TWO),
    ("{u} ORDER BY b.ts", TWO, TWO),
];

fn load(db: &contextdb::Database, rows: i64, c: i64) {
    for t in ["e", "f"] {
        support::run(
            db,
            &format!(
                "CREATE TABLE {t} (id INTEGER PRIMARY KEY, x INTEGER, s INTEGER, g INTEGER, ts TIMESTAMP, st TEXT, j JSON)"
            ),
        );
    }
    for (n, ix) in ["(x, ts)", "(x, s)", "(x, g)", "((j -> 'n'))"]
        .iter()
        .enumerate()
    {
        support::run(db, &format!("CREATE INDEX e{n} ON e {ix}"));
    }
    let tx = db.transaction().unwrap();
    for id in 1..=rows {
        let seq = (id - 1) % c + 1;
        // The first two rows of each Context hold two integers above 2^53 with one key.
        let n = if seq < 3 { (1 << 53) | (seq - 1) } else { id };
        let values = params! {
            "id" => id, "x" => (id - 1) / c, "s" => seq, "g" => (seq - 1) / 2, "ts" => at(id),
            "st" => ["open", "closed"][(id % 2) as usize], "j" => format!("{{\"n\": {n}}}"),
        };
        for t in ["e", "f"] {
            let sql = format!("INSERT INTO {t} VALUES ($id, $x, $s, $g, $ts, $st, $j)");
            tx.execute(&sql, &values).unwrap();
        }
    }
    tx.commit().unwrap();
}

macro_rules! at_size {
    ($($n:ident $r:literal $c:literal)*) => {$(#[test] fn $n() { table($r, $c) })*};
}

at_size! {
    a_statement_reads_what_was_built_for_it_at_2000_rows_in_contexts_of_200 2000 200
    a_statement_reads_what_was_built_for_it_at_2000_rows_in_one_context 2000 2000
    a_statement_reads_what_was_built_for_it_at_20000_rows_in_contexts_of_200 20_000 200
    a_statement_reads_what_was_built_for_it_at_20000_rows_in_contexts_of_2000 20_000 2000
}

fn table(rows: i64, c: i64) {
    let mut over = Vec::new();
    let db = support::open(&support::folder(&format!("counted-forms-{rows}-{c}")));
    load(&db, rows, c);
    let (k, base) = (rows / c / 2, rows / c / 2 * c);
    let swaps = [
        ("{k}", k.to_string()),
        ("{n}", (k + 1).to_string()),
        ("{c}", (c - 10).to_string()),
        ("{a}", at(base + 10)),
        ("{b}", at(base + 20)),
        ("{l}", at(base + c - 4)),
        ("{h}", at(base + c + 5)),
    ];
    let fill = |sql: &str, t: &str| {
        let sql = PARTS
            .iter()
            .fold(sql.to_string(), |s, (from, to)| s.replace(from, to));
        swaps
            .iter()
            .fold(sql, |s, (from, to)| s.replace(from, to))
            .replace("{t}", t)
    };
    for (form, examined, fetched) in FORMS {
        let (sql, twin) = (fill(form, "e"), fill(form, "f"));
        let what = format!("{sql} (table {rows}, Context {c})");
        let before = db.work_done().unwrap().rows_read;
        let found = support::run(&db, &sql);
        let read = db.work_done().unwrap().rows_read - before;
        let norm = |mut r: Vec<Vec<contextdb::Value>>| {
            if !sql.contains("ORDER BY") {
                r.sort_by_key(|x| format!("{x:?}"));
            }
            r
        };
        let (got, want) = (norm(found.rows().to_vec()), norm(support::rows(&db, &twin)));
        assert_eq!(
            got, want,
            "{what}: an index may change the work, never the answer"
        );
        let answer = found.rows().len() as u64;
        let (most, from_store) = match (examined, fetched) {
            (FREE, _) => continue,
            (ROWS, _) => (answer, answer),
            (CTX, CTX) => (c as u64, c as u64),
            (CTX, f) => (c as u64, f),
            (TWO, _) => (2 * c as u64, 2 * c as u64),
            (TABLE, _) => (rows as u64, rows as u64),
            (JOIN_TODAY, _) => (2 * c as u64, 2 * c as u64),
            (PAIRS, _) => (2 * rows as u64 / c as u64, 2 * rows as u64 / c as u64),
            (e, f) => (e, f),
        };
        if found.rows_examined() > most || read > from_store {
            over.push(format!(
                "{what}: examined {} of {most}, the store fetched {read} of {from_store}",
                found.rows_examined()
            ));
        }
    }
    // A count of one Context's entries is work, charged once: a limit just above them admits it.
    let limits = ReadLimits {
        work: Some(c as u64 + 10),
        ..Default::default()
    };
    let tight = db.read_session(limits).unwrap();
    let count = format!("SELECT COUNT(*) FROM e WHERE x = {k}");
    for sql in [
        count.clone(),
        format!("WITH c AS (SELECT 1) {count}"),
        format!("SELECT ({count})"),
    ] {
        support::run(&tight, &sql);
    }
    let write = |sql: &str| {
        let tx = db.transaction().unwrap();
        let done = support::run(&tx, sql);
        (done.rows_affected(), done.rows_examined())
    };
    let set = format!("SET s = s + 100000 WHERE x = {k} AND s BETWEEN 1 AND 5");
    let update = |t: &str| write(&format!("UPDATE {t} {set}"));
    let (twin, mine) = (update("f"), update("e"));
    assert_eq!(
        mine.0, twin.0,
        "the rows an UPDATE changes do not depend on its index"
    );
    if mine.1 > c as u64 {
        over.push(format!(
            "UPDATE of 5 rows (table {rows}, Context {c}): examined {} of its Context's {c}",
            mine.1
        ));
    }
    for (keys, named) in [("= 5", 1), ("IN (3, 7, 11)", 3)] {
        let sql = |t| format!("UPDATE {t} SET st = 'open' WHERE id {keys} AND st = 'closed'");
        let (twin, mine) = (write(&sql("f")), write(&sql("e")));
        assert_eq!([mine.0, twin.0], [named; 2], "{keys} names closed rows");
        if mine.1 > named {
            over.push(format!("UPDATE {keys} (table {rows}): examined {}", mine.1));
        }
    }
    let held = support::snapshot_reader(&db);
    let gone = counted(&db, || support::run(&db, "DELETE FROM e WHERE id = 5"));
    let seen = support::run(&held, "SELECT id FROM e WHERE id = 5").rows_examined();
    assert_eq!([gone.1, gone.2, seen], [1; 3], "one row read");
    assert!(
        over.is_empty(),
        "a statement reads the rows its answer needs and the entries naming them, never its Context or its table:\n{}",
        over.join("\n")
    );
}

/// A distance bound is the search's own cut-off: answers are the exact scan's, a question unlike
/// everything stored compares no vector in full and reads no row, and `INDEXED` still refuses.
#[test]
fn a_distance_bound_cuts_the_search_and_answers_as_the_exact_scan_does() {
    let (_, db) = support::built("bound-search", 16, "INDEXING_THRESHOLD 1000", 2000);
    let (stored, unlike) = (support::gathered(7, 16), vec![-1.0_f32; 16]);
    let sql = |bound: &str, extra: &str, order: &str, mode: &str| {
        let select = "SELECT id, v <=> $q AS distance FROM docs";
        format!("{select} WHERE v <=> $q < {bound}{extra} ORDER BY {order} {mode}LIMIT 8")
    };
    let (exact, indexed) = ("(v <=> $q) + 0", "USE VECTOR INDEXED ");
    for (question, extra) in [
        (&stored, ""),
        (&stored, " AND tag < 25"),
        (&unlike, ""),
        (&unlike, " AND tag < 25"),
    ] {
        let found = support::answer(&db, &sql("0.5", extra, "distance", ""), question);
        let wanted = support::answer(&db, &sql("0.5", extra, exact, ""), question);
        assert_eq!(
            found.rows(),
            wanted.rows(),
            "{extra}: the exact scan's rows"
        );
        assert_eq!(
            found.rows().is_empty(),
            question == &unlike,
            "{extra}: rows within the bound"
        );
        if question == &unlike {
            assert!(
                found.distance_evaluations() <= 2000,
                "{extra}: {} compared",
                found.distance_evaluations()
            );
            assert_eq!(
                found.rows_examined(),
                0,
                "{extra}: a search with no row to give reads none"
            );
        }
    }
    // Under INDEXED: the bare form answers; a bound that cuts a rare condition gives the exact
    // short answer; one that cuts nothing is refused as without it.
    assert!(
        !support::answer(&db, &sql("0.5", "", "distance", indexed), &stored)
            .rows()
            .is_empty()
    );
    // Rows 7, 207, 407 and 607 share the stored vector's direction (id mod 8 = 7) and its tag.
    let rare = " AND tag = 7 AND id < 700";
    let short = support::answer(&db, &sql("0.3", rare, "distance", indexed), &stored);
    let wanted = support::answer(&db, &sql("0.3", rare, exact, ""), &stored);
    assert_eq!(
        short.rows(),
        wanted.rows(),
        "a bound that cuts gives the exact short answer"
    );
    assert!(
        !short.rows().is_empty() && short.rows().len() < 8,
        "the rare rows within the bound"
    );
    // A bound above every distance cuts nothing: the answer is the unbounded search's.
    let unbounded = format!(
        "SELECT id, v <=> $q AS distance FROM docs WHERE tag = 7 AND id < 700 ORDER BY distance {indexed}LIMIT 8"
    );
    assert_eq!(
        support::search(&db, &sql("3.0", rare, "distance", indexed), &stored)
            .expect("a bound that cuts nothing")
            .rows(),
        support::search(&db, &unbounded, &stored)
            .expect("the same search without a bound")
            .rows(),
        "a bound that cuts nothing changes no row"
    );
}

/// A filter no row can pass, said by a parameter bound to FALSE as well as by what a script can
/// write, reads nothing: no row examined, none read from the store, and a write changes none.
/// `a = 5 AND a >= 5` only looks like one and returns its rows.
#[test]
fn a_filter_no_row_can_pass_reads_nothing_by_a_parameter_as_by_its_text() {
    let folder = support::folder("filter-no-row");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER NOT NULL)",
        "CREATE INDEX t_a ON t (a)",
        "INSERT INTO t (id, a) VALUES (1, 1), (2, 3), (3, 5), (4, 7), (5, 9)",
    ]);
    // A table with no key and no index has nothing to name a row by, and still reads none.
    support::run(&db, "CREATE TABLE nopk (a INTEGER)");
    for from in (0..2000).step_by(500) {
        let rows: Vec<String> = (from..from + 500).map(|a| format!("({a})")).collect();
        support::run(
            &db,
            &format!("INSERT INTO nopk (a) VALUES {}", rows.join(", ")),
        );
    }
    let none = params! { "no" => false };
    for sql in [
        "SELECT a FROM nopk WHERE FALSE",
        "SELECT a FROM nopk WHERE $no",
        "SELECT id FROM t WHERE $no",
        "SELECT COUNT(*) FROM t WHERE $no",
        "UPDATE t SET a = a + 1 WHERE $no",
        "DELETE FROM t WHERE $no",
        "SELECT id FROM t WHERE a > 5 AND a < 3",
        "SELECT id FROM t WHERE a BETWEEN 10 AND 5",
    ] {
        let before = db.work_done().unwrap().rows_read;
        let answer = db.execute(sql, &none).expect(sql);
        let read = db.work_done().unwrap().rows_read - before;
        assert_eq!(
            (read, answer.rows_examined()),
            (0, 0),
            "{sql}: a filter no row can pass reads nothing, from the store or by the count"
        );
        assert!(
            answer
                .rows()
                .first()
                .is_none_or(|row| row[0] == contextdb::Value::Int64(0)),
            "{sql}: it answers no row, or a count of 0"
        );
    }
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM t"),
        5,
        "no write changed a row"
    );
    let only = support::rows(&db, "SELECT id FROM t WHERE a = 5 AND a >= 5");
    assert_eq!(
        only,
        [[contextdb::Value::Int64(3)]],
        "a = 5 AND a >= 5 is not a filter that passes nothing"
    );
}

#[test]
fn the_statement_record_lists_a_purge_with_the_old_rows_it_read() {
    let db = support::open_with_rows(&support::folder("record-of-a-purge"), 1..=3);
    support::run(&db, "DELETE FROM t WHERE id < 3");
    support::run(&db, "PURGE FROM t WHERE id < 3");
    assert_eq!(recorded(&db, "PURGE FROM t WHERE id < ?"), [(1, 2)]);
}

/// Up to 64 partitions are each read to their bound. For more, or beside a SELECT, all rows are
/// numbered. The answer is the same.
#[test]
fn the_first_rows_of_64_partitions_are_read_alone_and_of_65_among_all() {
    let db = support::open(&support::folder("window-partitions"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL)",
        "CREATE INDEX notes_ctx ON notes (ctx, id)",
    ]);
    insert_notes(&db, 0..=199, |id| format!("({id}, {})", id % 100));
    for (partitions, filter, read) in [
        (64, "id >= 0", 64),
        (65, "id >= 0", 200),
        (1, "id >= (SELECT 0)", 200),
    ] {
        let asked: Vec<_> = (0..partitions)
            .map(|ctx| format!("(ctx = {ctx} AND r <= 1)"))
            .collect();
        let sql = format!(
            "WITH n AS (SELECT id, ctx, ROW_NUMBER() OVER (PARTITION BY ctx ORDER BY id) AS r \
             FROM notes WHERE {filter}) SELECT id FROM n WHERE {} ORDER BY id",
            asked.join(" OR ")
        );
        let found = support::run(&db, &sql);
        let wanted: Vec<_> = (0..partitions)
            .map(|id| [contextdb::Value::Int64(id)])
            .collect();
        assert_eq!(found.rows(), wanted, "{partitions} beside {filter}");
        assert_eq!(found.rows_examined(), read, "{partitions} beside {filter}");
    }
}

#[test]
fn a_purge_counts_the_old_rows_it_read_in_the_work_done() {
    let db = support::open_with_rows(&support::folder("work-of-a-purge"), 1..=3);
    support::run(&db, "DELETE FROM t WHERE id < 3");
    let purge = || (db.execute("PURGE FROM t WHERE id < 3", &params! {})).unwrap();
    let (_, _, read) = counted(&db, purge);
    assert_eq!(read, 2);
}

/// The old rows are of every Context, so their number would tell a narrowed caller of the others'.
#[test]
fn a_narrowed_purge_does_not_tell_its_caller_of_the_old_rows_it_read() {
    let db = support::open(&support::folder("work-of-a-narrowed-purge"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID)",
    );
    let row = params! { "ctx" => support::context(1) };
    db.execute("INSERT INTO notes VALUES (1, $ctx)", &row)
        .unwrap();
    support::run(&db, "DELETE FROM notes");
    let purged = support::run(&support::in_contexts(&db, &[1]), "PURGE FROM notes");
    assert_eq!(purged.rows_examined(), 0);
}

/// A composite key, a unique column and an upsert read the rows they name. Row 507: a 5, b 7.
#[test]
fn a_composite_key_a_unique_column_and_an_upsert_read_only_the_rows_they_name() {
    let db = support::open(&support::folder("counted-keys"));
    let make = "CREATE TABLE p (a INT, b INT, v INT UNIQUE, PRIMARY KEY (a, b))";
    support::run(&db, make);
    let row = |n: i64| format!("({}, {}, {n})", n / 100, n % 100);
    let all: Vec<_> = (0..2000).map(row).collect();
    support::run(&db, &format!("INSERT INTO p VALUES {}", all.join(",")));
    // The longest matched prefix is read.
    support::run(&db, "CREATE INDEX p_a ON p (a)");
    for (sql, answer, work) in [
        ("SELECT v FROM p WHERE a = 5 AND b = 7", 1, 1),
        ("SELECT v FROM p WHERE a = 5", 100, 100),
        ("SELECT a FROM p WHERE v = 507", 1, 1),
        ("SELECT b FROM p WHERE a = 5 AND v = 507", 1, 1),
        ("SELECT COUNT(*) FROM p", 1, 0),
    ] {
        let got = counted(&db, || support::run(&db, sql));
        assert_eq!(got, (answer, work, work), "{sql}: the rows its key names");
    }
    // With a key of its own, two IN lists and an equality read the rows they match, by the index (a, b, v) and not (a).
    db.run_all(&[
        "CREATE TABLE q (id INT PRIMARY KEY, a INT, b INT, v INT, u INT UNIQUE)",
        "CREATE INDEX q_abv ON q (a, b, v)",
        "CREATE INDEX q_a ON q (a)",
    ]);
    let rows: Vec<_> = (0..1000)
        .map(|n| format!("({n}, {}, {}, {}, {n})", n / 100, n % 10, n / 10 % 10))
        .collect();
    support::run(&db, &format!("INSERT INTO q VALUES {}", rows.join(",")));
    let sql = "SELECT id FROM q WHERE a IN (5, 6) AND b IN (7, 8) AND v = 0";
    assert_eq!(
        counted(&db, || support::run(&db, sql)),
        (4, 4, 4),
        "only the matching rows"
    );
    // A UNIQUE rule given one value, by `=` or by each joined row, is read before an index that
    // fixes more columns (q_abv: 10 rows for each a and b).
    let one = "SELECT id FROM q WHERE a = 5 AND b = 7 AND u = 517";
    let on = "q y ON y.a = x.a AND y.b = x.b AND y.u = x.u WHERE x.a = 5 AND x.b = 7";
    for (sql, rows, work) in [
        (one.to_owned(), 1, 1),
        (format!("SELECT y.id FROM q x JOIN {on}"), 10, 20),
    ] {
        let got = counted(&db, || support::run(&db, &sql));
        assert_eq!(got, (rows, work, work), "{sql}");
    }
    let tx = db.transaction().unwrap();
    let up = "INSERT INTO p VALUES (99, 1, 99999) ON CONFLICT (a, b) DO UPDATE SET v = 99999";
    for examined in [0, 1] {
        let read = support::run(&tx, up).rows_examined();
        assert_eq!(read, examined, "an upsert reads its key's row");
    }
}

/// A walk backward from one node reads the edges into it and no other (`query/graph.rs:431-560`).
#[test]
fn a_graph_walk_reads_the_edges_into_its_node_and_no_others() {
    let db = support::open(&support::folder("counted-graph"));
    let make =
        "CREATE TABLE edges (id INT PRIMARY KEY, source_id UUID, target_id UUID, edge_type TEXT)";
    support::run(&db, make);
    let uuid = |n: u64| format!("'{}'", contextdb::Uuid::from_u128(n as u128));
    let edge = |id: u64, to, kind| format!("({id}, {}, {}, '{kind}')", uuid(id + 9999), uuid(to));
    // 500 edges into nodes 100 to 599; node 1 has 30 BASED_ON and 10 ABOUT edges into it.
    let noise = (1..=500).map(|i| edge(i, 99 + i, "BASED_ON"));
    let mine = (0..40).map(|j| edge(3000 + j, 1, ["BASED_ON", "ABOUT"][j as usize / 30]));
    let all: Vec<_> = noise.chain(mine).collect();
    support::run(&db, &format!("INSERT INTO edges VALUES {}", all.join(",")));
    for (node, answer, most) in [(1, 30, 40), (2, 0, 0)] {
        let (walk, at) = ("edges MATCH (e)<-[:BASED_ON]-(d) WHERE e.id", uuid(node));
        let sql = format!("SELECT d_id FROM GRAPH_TABLE({walk} = {at} COLUMNS (d.id AS d_id))");
        let (len, examined, _) = counted(&db, || support::run(&db, &sql));
        assert_eq!(
            (len, examined <= most),
            (answer, true),
            "node {node}: {examined}"
        );
    }
}

#[test]
fn a_filtered_search_under_the_default_read_limits_works_in_proportion_to_the_contexts_it_names() {
    let folder = support::folder("filtered-work");
    let db = support::open(&folder);
    support::declare_docs(&db, 16, "PARTITION_KEY (ctx)");
    for c in 0..8_i64 {
        let (ctx, ids) = (format!("c{c}"), c * 1250 + 1..=(c + 1) * 1250);
        support::load_docs(&db, ids, &ctx, |n| support::gathered(n, 16));
    }
    support::index_all(&db);
    let session = ReadSession::open(&folder, ReadLimits::default()).unwrap();
    let query = support::gathered(60_000, 16);
    let work = |filter: &str, mode: &str| {
        let sql = support::by_mode(Some(filter), mode, 10);
        support::answer(&session, &sql, &query)
    };
    let (one, two) = (work("ctx = 'c0'", "INDEXED"), work("ctx = 'c1'", "INDEXED"));
    let both = work("ctx IN ('c0', 'c1')", "INDEXED");
    let alone = one.rows_examined() + two.rows_examined();
    assert!(
        both.rows_examined() <= alone,
        "two Contexts keep one top ten, so cost no more than the two alone"
    );
    let every = "ctx IN ('c0','c1','c2','c3','c4','c5','c6','c7')";
    let exact = work(every, "EXACT");
    assert_eq!(work(every, "INDEXED").rows(), exact.rows(), "eight");
    assert_eq!(work("ctx = 'c0'", "EXACT").rows(), one.rows(), "one");
}

#[test]
fn inserting_edges_from_one_node_reads_none_of_the_stored_edges() {
    const INSERT: &str = "INSERT INTO edges VALUES ($id, $from, $to, 'E')";
    let reads_of_new_edges = |stored: i64| -> u64 {
        let db = support::open(&support::folder(&format!("edges-from-one-{stored}")));
        let create = "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, edge_type TEXT NOT NULL)";
        support::run(&db, create);
        let put = |ids: std::ops::RangeInclusive<i64>| {
            let tx = db.transaction().unwrap();
            for id in ids {
                let args = params! { "id" => id, "from" => support::context(1), "to" => support::context(id as u128 + 1) };
                tx.execute(INSERT, &args).unwrap();
            }
            tx.commit().unwrap();
            db.work_done().unwrap().rows_read
        };
        let base = put(1..=stored);
        put(stored + 1..=stored + 50) - base
    };
    let (few, many) = (reads_of_new_edges(1_000), reads_of_new_edges(10_000));
    assert!(many < few + 50, "50 new edges read {few} rows, then {many}");
}

/// A check of a store with a word index reads a large text that is still pending once, as it does
/// without the index: whether it is NULL is all the index asks of it.
#[test]
fn verify_reads_a_large_text_that_is_pending_in_a_word_index_once() {
    const TEXT: usize = 8 << 20;
    let read = ["", "CREATE INDEX notes_words ON notes USING words (body)"].map(|index| {
        let folder = support::folder("verify-a-large-text");
        let db = support::open(&folder);
        support::run(
            &db,
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        );
        if !index.is_empty() {
            support::run(&db, index);
        }
        let note = params! { "body" => support::letters(1, TEXT) };
        db.execute("INSERT INTO notes VALUES (1, $body)", &note)
            .expect("save the note");
        support::close(db);
        let (storage, bytes) = support::counting_bytes_read();
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.storage = Some(storage);
        // Too small for the storage library to keep the text in its cache.
        options.memory_limit = contextdb::MemoryLimit::Bytes(32 << 20);
        options.hold_background_work();
        let db = support::open_with(&folder, options).expect("open the store");
        let before = bytes.load(Ordering::SeqCst);
        db.verify().expect("a sound store");
        bytes.load(Ordering::SeqCst) - before
    });
    assert!(
        read[0] >= TEXT as u64,
        "the text is read from the file: {read:?}"
    );
    assert!(
        read[1] < read[0] + TEXT as u64 / 2,
        "the index makes verify read the text again: {read:?}"
    );
}

/// What a word index keeps of a note is 3 bytes for each of its words, 2 for its Context, a
/// number of 4 bytes and its key, and a changed note is marked in its own block, whatever the
/// number of notes. A store without a word index keeps none of its records.
#[test]
fn a_word_index_costs_a_fixed_count_of_bytes_a_note() {
    let read = [4_096, 12_288].map(|notes: usize| {
        let folder = support::folder("bytes-of-a-word-index");
        let kept = || -> usize { support::word_records(&folder).values().map(Vec::len).sum() };
        let db = support::open(&folder);
        support::run(
            &db,
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        );
        let tx = db.transaction().unwrap();
        for id in 1..=notes as i64 {
            let own = support::letters(id, 100);
            let body = format!("refund printer invoice {own}");
            let note = params! { "id" => id, "body" => body };
            tx.execute("INSERT INTO notes VALUES ($id, $body)", &note)
                .unwrap();
        }
        tx.commit().unwrap();
        support::close(db);
        assert_eq!(kept(), 0, "without a word index there is no record of one");
        let db = support::open(&folder);
        support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
        support::close(db);
        // A key of a whole number is at most 16 bytes; 64 a block are for the block itself.
        let least = notes * (4 * 3 + 2 + 4);
        let most = least + notes * 16 + notes / 4_096 * 64;
        assert!(
            (least..=most).contains(&kept()),
            "{least} to {most}: {}",
            kept()
        );
        let (storage, bytes) = support::counting_bytes_read();
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.storage = Some(storage);
        options.hold_background_work();
        let db = support::open_with(&folder, options).expect("open the store");
        let before = bytes.load(Ordering::SeqCst);
        support::run(&db, "UPDATE notes SET body = 'paid' WHERE id = 77");
        bytes.load(Ordering::SeqCst) - before
    });
    // The 8,192 further notes have over 800,000 bytes of words; a deeper tree adds a few pages.
    assert!(
        read[1] < read[0] + (256 << 10),
        "one changed note reads more in a larger table: {read:?}"
    );
}

/// A text of 100 different words out of 2,000, each word in one note of twenty.
fn a_hundred_words(id: i64) -> String {
    let words = (0..100).map(|at| format!("word{}", (id + 20 * at) % 2_000));
    words.collect::<Vec<_>>().join(" ")
}

/// The most that is written for the words of so many notes in blocks, of which so many are new: 3 bytes
/// for a word of a note, and 18 for each of the 2,000 words a block names; for a new note its number
/// and its key, each leading to the other in 27 bytes. A page of a tree is at least half full.
fn most_bytes_of_words(notes: i64, new: i64) -> u64 {
    let blocks = 1 + notes / 4_096;
    2 * (notes * 100 * 3 + blocks * 2_000 * 18 + new * 2 * 27) as u64
}

/// What 500 saved notes, a commit each, write to the data file more than without the word index.
#[test]
fn a_saved_note_writes_its_wait_and_a_share_of_its_block_whatever_the_number_of_notes() {
    let written = [0, 2].map(|blocks| {
        // The last block is half full, as it is on average.
        let first = blocks * 4_096 + 2_048;
        let [without, with] = [false, true].map(|indexed| {
            let (door, [_, written]) = support::counting_bytes();
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(door);
            let folder = support::folder("bytes-of-a-saved-note");
            let db = support::open_with(&folder, options).expect("open the store");
            let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)";
            support::run(&db, table);
            insert_notes(&db, 1..=first, |id| {
                format!("({id}, '{}')", a_hundred_words(id))
            });
            if indexed {
                support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
            }
            let save = |id| {
                let before = written.load(Ordering::SeqCst);
                insert_notes(&db, id..=id, |id| {
                    format!("({id}, '{}')", a_hundred_words(id))
                });
                written.load(Ordering::SeqCst) - before
            };
            let mut saves: Vec<u64> = (first + 1..=first + 500).map(save).collect();
            saves.sort_unstable();
            [saves[250], saves.iter().sum()]
        });
        let [wait, all] = [0, 1].map(|at| with[at].saturating_sub(without[at]));
        // A waiting note is one entry in a tree of its own: a leaf, the root, and one page to spare.
        assert!(
            wait <= 3 * 4_096,
            "a note that waits writes {wait} bytes for it, {blocks} full blocks beside"
        );
        // Of 500 notes 250 at a time go into the last block, whose words are written whole.
        let taken_in = all.saturating_sub(500 * wait);
        let most = 2 * most_bytes_of_words(2_048 + 500, 250);
        assert!(
            taken_in <= most,
            "to take 500 notes into a block {taken_in} bytes are written, of at most {most}, \
             {blocks} full blocks beside"
        );
        all
    });
    // The words of a full block are not written again. A twentieth is for how the pages fall.
    assert!(
        written[1] <= written[0] + written[0] / 20,
        "500 saved notes write as much beside two full blocks as beside none: {written:?}"
    );
}

/// The larger table does not fit into the memory for pages, so a text read twice comes twice from
/// the file.
#[test]
fn a_word_index_is_built_with_each_text_read_once_and_the_words_written_once() {
    for notes in [1_024, 4_096] {
        let folder = support::folder("work-of-a-word-index");
        let db = support::open(&folder);
        support::run(
            &db,
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        );
        insert_notes(&db, 1..=notes, |id| {
            let mut fixed = support::Fixed::seeded(id);
            let marks = (0..4_000).map(|_| char::from(b'(' + fixed.below(8) as u8));
            format!(
                "({id}, '{} {}')",
                a_hundred_words(id),
                marks.collect::<String>()
            )
        });
        support::close(db);
        let whole = std::fs::metadata(folder.join("data"))
            .expect("the data file")
            .len();
        let (door, [read, written]) = support::counting_bytes();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(door);
        options.memory_limit = contextdb::MemoryLimit::Bytes(24 << 20);
        let db = support::open_with(&folder, options).expect("open the store");
        let before = [&read, &written].map(|bytes| bytes.load(Ordering::SeqCst));
        support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
        let read = read.load(Ordering::SeqCst) - before[0];
        let written = written.load(Ordering::SeqCst) - before[1];
        let words = most_bytes_of_words(notes, notes);
        // The file is the texts and little else. The words are read back where a block goes on.
        assert!(
            read <= whole + 2 * words,
            "{notes} notes: {read} bytes read, the whole file has {whole} and the words {words}"
        );
        assert!(
            written <= words,
            "{notes} notes: {written} bytes written for words of at most {words}"
        );
    }
}

/// Of 1,000 notes 3 hold "gate" and 500 "refund", and a ticket has 10. Behind each statement: how
/// many rows it gives, and how many it reads. The word index is not asked beside a condition that
/// names only a few rows: to read them costs less.
#[test]
fn a_statement_reads_the_rows_with_the_words_or_the_fewer_that_another_condition_names() {
    let db = support::open(&support::folder("counted-words"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT)",
        "CREATE INDEX notes_ticket ON notes (ticket)",
        "CREATE TABLE sites (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO sites VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
    ]);
    insert_notes(&db, 1..=1000, |n| {
        let body = ["refund", "invoice"][n as usize % 2];
        let gate = if n % 400 == 100 { "gate" } else { "" };
        format!("({n}, {}, '{body} {gate}')", n / 10)
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    // The right side of the join is read once for the 4 sites: 4 + 3.
    let asked = "\
SELECT id FROM notes WHERE body @@ 'gate' | 3 | 3
SELECT id FROM notes WHERE body @@ $words | 3 | 3
SELECT id FROM notes WHERE body @@ 'nowhere' | 0 | 0
SELECT id FROM notes WHERE ticket = 7 AND body @@ 'refund' | 5 | 10
SELECT id FROM notes WHERE ticket > 79 AND body @@ 'refund' | 101 | 101
SELECT id FROM notes WHERE ticket = 50 AND body @@ 'gate' | 1 | 10
SELECT id FROM notes WHERE ticket > 50 AND body @@ 'gate' | 1 | 3
SELECT id FROM notes WHERE id IN (100, 101) AND body @@ 'refund' | 1 | 2
SELECT id FROM notes WHERE body @@ 'gate' OR body @@ 'nowhere' | 3 | 1000
SELECT s.id, n.id FROM sites s JOIN notes n ON n.body <> s.name WHERE n.body @@ 'gate' | 12 | 7";
    for line in asked.lines() {
        let sql = line.split(" | ").next().unwrap();
        let found = db.execute(sql, &params! { "words" => "gate" }).expect(sql);
        let told = format!("{sql} | {} | {}", found.rows().len(), found.rows_examined());
        assert_eq!(told, line, "the rows given | the rows read");
    }
    let changed = support::run(&db, "UPDATE notes SET ticket = 0 WHERE body @@ 'gate'");
    assert_eq!(changed.rows_affected(), 3, "an UPDATE of the rows with it");
    assert_eq!(changed.rows_examined(), 3, "an UPDATE reads no other row");
}

/// However many rows have a word, no other row is read for it: a page still has its row, and a
/// DELETE takes them all and no other.
#[test]
fn past_50_000_rows_with_a_word_only_those_are_read_and_a_delete_takes_them_all() {
    let folder = support::folder("counted-many-words");
    let db = support::open(&folder);
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, at INTEGER)";
    support::run(&db, table);
    support::run(&db, "CREATE INDEX notes_at ON notes (at)");
    let save = |ids: std::ops::RangeInclusive<i64>| {
        let tx = db.transaction().unwrap();
        for id in ids {
            let body = match id {
                777 => "invoice",
                50_002 => "refund late",
                _ => "refund",
            };
            let note = params! { "id" => id, "body" => body, "at" => id - 20_000 };
            tx.execute("INSERT INTO notes VALUES ($id, $body, $at)", &note)
                .unwrap();
        }
        tx.commit().unwrap();
    };
    save(1..=50_001);
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    let refunds = || {
        let count = support::run(&db, "SELECT COUNT(*) FROM notes WHERE body @@ 'refund'");
        format!("{:?}, read {}", count.rows()[0][0], count.rows_examined())
    };
    assert_eq!(refunds(), "Int64(50000), read 50000", "all but one row");
    // One row more, and not yet in a block.
    save(50_002..=50_002);
    assert_eq!(refunds(), "Int64(50001), read 50001", "again all but one");
    support::close(db);
    let measured = |sql: &str| {
        let (db, bytes) = open_counting(&folder);
        let before = bytes.load(Ordering::SeqCst);
        let answer = support::run(&db, sql);
        (answer, bytes.load(Ordering::SeqCst) - before)
    };
    let (_, all) = measured("SELECT COUNT(*) FROM notes WHERE body LIKE '%refund%'");
    // Behind each statement: its first row, and the most rows it reads, one of them to see that
    // there are more. The first 20,000 rows are outside the range.
    for (rest, first, most) in [
        ("LIMIT 10", 1, 11),
        ("ORDER BY id LIMIT 10", 1, 11),
        ("ORDER BY id DESC LIMIT 10", 50_002, 11),
        ("AND at > 0 LIMIT 10", 20_001, 11),
        ("AND at > 0 ORDER BY at DESC LIMIT 10", 50_002, 11),
    ] {
        let sql = format!("SELECT id FROM notes WHERE body @@ 'refund' {rest}");
        let (page, read) = measured(&sql);
        assert_eq!(page.rows()[0], [contextdb::Value::Int64(first)], "{sql}");
        let rows = page.rows_examined();
        assert!(rows <= most, "{sql} reads {rows} rows, for a page of 10");
        assert!(
            read < all / 2,
            "{sql} reads {read} bytes, every row is {all}"
        );
    }
    let (_, read) = measured("SELECT COUNT(*) FROM notes WHERE body @@ 'refund'");
    assert!(
        read < all / 2,
        "a count reads {read} bytes, every row is {all}"
    );
    let db = support::open(&folder);
    let last = "SELECT id FROM notes WHERE body LIKE '%late' ORDER BY best_match(body <@> 'refund') LIMIT 1";
    let found = support::ids(&db, last);
    assert_eq!(found, [50_002], "a page has the row that fits least of all");
    let deleted = support::run(&db, "DELETE FROM notes WHERE body @@ 'refund'");
    assert_eq!(deleted.rows_affected(), 50_001, "all rows with the word");
    let left = support::ids(&db, "SELECT id FROM notes");
    assert_eq!(left, [777], "the row without the word stays");
}

fn open_counting(folder: &std::path::Path) -> (Database, Arc<AtomicU64>) {
    let (storage, bytes) = support::counting_bytes_read();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    options.hold_background_work();
    let db = support::open_with(folder, options).expect("open the store");
    (db, bytes)
}

/// A word index has the words of the rows in its blocks, so none of their texts is read again: not to
/// count them, and not for a row that another index names and that does not have the word.
#[test]
fn a_count_by_a_word_reads_only_the_texts_that_are_not_in_a_block_yet() {
    const TEXT: usize = 8_000;
    let folder = support::folder("bytes-of-a-count-by-words");
    let db = support::open(&folder);
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT, at UUID CONTEXT_ID)";
    support::run(&db, table);
    support::run(&db, "CREATE INDEX notes_ticket ON notes (ticket)");
    // Tickets below 200 have the word in 20 notes, the others in every note.
    let save = |ids: std::ops::Range<i64>| {
        let tx = db.transaction().unwrap();
        for id in ids {
            let word = if id < 200 && id % 10 != 0 {
                "gate"
            } else {
                "refund"
            };
            let body = format!("{word} {}", support::letters(id, TEXT));
            let at = support::context(1 + id as u128 % 2);
            let note = params! { "id" => id, "body" => body, "at" => at };
            tx.execute("INSERT INTO notes VALUES ($id, $id, $body, $at)", &note)
                .unwrap();
        }
        tx.commit().unwrap();
    };
    save(0..600);
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    save(600..604);
    support::close(db);
    // The count for everybody and for a reader of one Context, and how many texts may be read: the 4
    // outside the blocks, and those of rows with the word that a range names. A range names fewer
    // rows than have the word, or more, and each condition fails for rows that have the other.
    for (filter, counts, texts) in [
        ("body @@ 'refund'", [424, 202], 4),
        ("ticket < 200 AND body @@ 'refund'", [20, 0], 24),
        ("ticket >= 50 AND body @@ 'refund'", [419, 202], 604),
        ("ticket >= 210 AND body @@ 'refund'", [394, 197], 604),
    ] {
        for (narrowed, count) in [false, true].into_iter().zip(counts) {
            let (db, bytes) = open_counting(&folder);
            let reader = support::in_contexts(&db, &[2]);
            let before = bytes.load(Ordering::SeqCst);
            let sql = format!("SELECT COUNT(*) FROM notes WHERE {filter}");
            let found = match narrowed {
                false => support::ids(&db, &sql),
                true => support::ids(&reader, &sql),
            };
            let read = bytes.load(Ordering::SeqCst) - before;
            assert_eq!(found, [count], "{sql}, one Context: {narrowed}");
            // Beside the texts: the records of the index, and rows without their texts.
            let most = ((texts + 40) * TEXT) as u64;
            assert!(
                read < most,
                "{sql}, one Context: {narrowed}, read {read} of at most {most}"
            );
        }
    }
}

/// A few rows are read and asked for the word, and nothing of the word index, whether many rows or
/// few have the word.
#[test]
fn a_word_beside_a_condition_that_names_a_few_rows_reads_nothing_of_the_word_index() {
    let folder = support::folder("counted-few-beside-a-word");
    let db = support::open(&folder);
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT)";
    support::run(&db, table);
    support::run(&db, "CREATE INDEX notes_ticket ON notes (ticket)");
    insert_notes(&db, 1..=10_000, |n| {
        let gate = if n % 1_000 == 7 { "gate" } else { "" };
        format!("({n}, {}, 'refund {gate}')", n % 2_000)
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    support::close(db);
    for word in ["refund", "gate"] {
        let [with, without] = [format!("@@ '{word}'"), format!("LIKE '%{word}%'")].map(|asked| {
            let (db, bytes) = open_counting(&folder);
            let before = bytes.load(Ordering::SeqCst);
            let sql = format!("SELECT id FROM notes WHERE ticket = 7 AND body {asked}");
            let found = support::ids(&db, &sql);
            assert_eq!(found, [7, 2_007, 4_007, 6_007, 8_007], "{sql}");
            bytes.load(Ordering::SeqCst) - before
        });
        assert_eq!(
            with, without,
            "{word}: as many bytes read as without the word index"
        );
    }
}

#[test]
fn a_join_that_reaches_many_rows_reads_only_those_with_the_word() {
    let db = support::open(&support::folder("counted-join-words"));
    db.run_all(&[
        "CREATE TABLE tickets (id INTEGER PRIMARY KEY)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT)",
        "CREATE INDEX notes_ticket ON notes (ticket)",
    ]);
    let tickets = Vec::from_iter((0..400).map(|id| format!("({id})"))).join(", ");
    support::run(&db, &format!("INSERT INTO tickets VALUES {tickets}"));
    // A ticket has five notes, and those of ticket 390 have the word.
    insert_notes(&db, 0..=1_999, |n| {
        let word = if n % 400 == 390 { "gate" } else { "refund" };
        format!("({n}, {}, '{word}')", n % 400)
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    let mut wrong = Vec::new();
    for (on, wanted) in [
        ("n.ticket = t.id", &[390, 790, 1_190, 1_590, 1_990][..]),
        ("n.id = t.id", &[390]),
    ] {
        let sql = format!(
            "SELECT n.id FROM tickets t JOIN notes n ON {on} WHERE n.body @@ 'gate' ORDER BY n.id"
        );
        assert_eq!(support::ids(&db, &sql), wanted, "{sql}");
        // The tickets, a hundred notes with the rest of the ticket the hundredth is of, and then
        // only the notes with the word.
        let most = 400 + 100 + 5 + 5;
        let read = support::run(&db, &sql).rows_examined();
        if read > most {
            wrong.push(format!("{read} of at most {most} rows read: {sql}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "past a hundred notes, none that the word index knows to lack the word:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn a_join_that_reaches_a_few_rows_reads_nothing_of_the_word_index() {
    let folder = support::folder("counted-few-joined-beside-a-word");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE tickets (id INTEGER PRIMARY KEY)",
        "INSERT INTO tickets VALUES (7), (8), (9)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT)",
        "CREATE INDEX notes_ticket ON notes (ticket)",
    ]);
    insert_notes(&db, 1..=10_000, |n| {
        let gate = if n % 1_000 == 7 { "gate" } else { "" };
        format!("({n}, {}, 'refund {gate}')", n % 2_000)
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    support::close(db);
    let [with, without] = ["@@ 'gate'", "LIKE '%gate%'"].map(|asked| {
        let (db, bytes) = open_counting(&folder);
        let before = bytes.load(Ordering::SeqCst);
        let sql = format!(
            "SELECT n.id FROM tickets t JOIN notes n ON n.ticket = t.id WHERE n.body {asked}"
        );
        let found = support::ids(&db, &sql);
        assert_eq!(found, [7, 2_007, 4_007, 6_007, 8_007], "{sql}");
        bytes.load(Ordering::SeqCst) - before
    });
    assert_eq!(
        with, without,
        "as many bytes read as without the word index"
    );
}

#[test]
fn the_first_rows_of_a_partition_with_a_word_are_found_without_reading_those_that_lack_it() {
    let read = first_two_of_a_partition("counted-partition-words").rows_examined();
    assert!(
        read <= 100 + 3,
        "past a hundred notes only those with the word are read, and not {read}"
    );
}

/// Beside `ORDER BY v <=> $q LIMIT 5` few rows with the word are read by their keys. When they are
/// many the nearest rows are asked for the word, and no more are read when twice as many have it.
#[test]
fn a_word_beside_the_nearest_rows_reads_the_few_rows_with_it_or_the_nearest() {
    let db = support::open(&support::folder("counted-words-nearest"));
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, v VECTOR(2))";
    support::run(&db, table);
    let row = |n: i64| {
        let gate = if n % 200 == 0 { "gate" } else { "" };
        // The angle to the question grows with the number of the row.
        let (y, x) = (n as f32 / 5000.0).sin_cos();
        format!("({n}, 'refund {gate}', [{x}, {y}])")
    };
    insert_notes(&db, 1..=2000, row);
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    let nearest = |filter: &str| {
        support::index_all(&db);
        let sql = format!("SELECT id FROM notes {filter} ORDER BY v <=> [1.0, 0.0] LIMIT 5");
        let found = support::run(&db, &sql);
        (found.rows().to_vec(), found.rows_examined())
    };
    let named = nearest("WHERE id IN (200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800, 2000)");
    let few = nearest("WHERE body @@ 'gate'");
    assert_eq!(few, named, "10 rows have it: as if named by their keys");
    let many = nearest("WHERE body @@ 'refund'");
    assert_eq!(many, nearest(""), "all have it: as without the word");
    insert_notes(&db, 2001..=4000, row);
    let more = nearest("WHERE body @@ 'refund'");
    assert_eq!(more, many, "twice as many have it: no more are read");
}

#[test]
fn an_order_by_clues_or_by_nearness_reads_the_rows_that_can_still_come_onto_the_page() {
    // What is read, the most rows or nothing for the same in 3,000 rows and in 6,000, the first
    // values, and the statement.
    const CASES: &str = "\
a hundred by the vector and by the words||2|SELECT id FROM notes ORDER BY best_match($fit, $near) LIMIT 5
the list of the words is the order|5|50 100 200 250 350|SELECT id FROM notes ORDER BY $fit LIMIT 5
2,000 by the words that a fact can lift||3|SELECT id FROM notes ORDER BY best_match($fit, $near, n = 3) LIMIT 5
not every row for words in WHERE|2999|150|SELECT id FROM notes WHERE body @@ '4711' ORDER BY best_match($fit, $near) LIMIT 5
100, 400 and 1,600 by the words, then the 1,200 the index on n picks out|3300|3 2003|SELECT id FROM notes WHERE n = 3 AND m = 3 ORDER BY best_match($fit) LIMIT 5
the nearest, though it has no such word||1|SELECT id FROM notes ORDER BY $near, $fit LIMIT 1
500, with the one note of a person at place 301||1 2 3|WITH found AS (SELECT of, $near AS far FROM notes ORDER BY far LIMIT 500) SELECT of FROM found GROUP BY of ORDER BY MIN(far)
the span, with the one picture of a visit at place 301||1 2 3|WITH found AS (SELECT of, $near AS far FROM notes WHERE id <= 2000 ORDER BY far LIMIT 500) SELECT of FROM found GROUP BY of ORDER BY MIN(far)";
    let db = support::open(&support::folder("counted-best-match"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, of INTEGER, body TEXT, n INTEGER, m INTEGER, \
         v VECTOR(2))",
        "CREATE INDEX notes_words ON notes USING words (body)",
        "CREATE INDEX notes_n ON notes (n)",
    ]);
    // Each note is a little farther from [1, 0] than the one before it. The texts are of fifty
    // lengths, and longer from 3,001 on.
    let row = |id: i64| {
        let more = " x".repeat((id % 50 + id / 3_001 * 50) as usize);
        let code = if id % 150 == 0 && id <= 3_000 {
            " 4711"
        } else {
            ""
        };
        let (word, v) = (
            if id == 1 { "printer" } else { "refund" },
            id as f64 / 1000.0,
        );
        let of = 1 + i64::from(id > 300) + i64::from(id > 301);
        let (n, m) = (id % 5, id % 2_000);
        format!("({id}, {of}, '{word}{more}{code}', {n}, {m}, [1.0, {v:?}])")
    };
    let [fewer, more] = [1..=3_000, 3_001..=6_000].map(|ids| {
        let rows = ids.map(row).collect::<Vec<_>>().join(", ");
        support::run(&db, &format!("INSERT INTO notes VALUES {rows}"));
        let read = |case: &str| {
            let (first, sql) = case.rsplit_once('|').unwrap();
            let sql = sql
                .replace("$fit", "body <@> 'refund'")
                .replace("$near", "v <=> [1.0, 0.0]");
            let first = first.rsplit('|').next().unwrap().split(' ');
            let first: Vec<i64> = first.map(|id| id.parse().unwrap()).collect();
            assert!(support::ids(&db, &sql).starts_with(&first), "{case}");
            support::run(&db, &sql).rows_examined()
        };
        CASES.lines().map(read).collect::<Vec<_>>()
    });
    for ((case, fewer), more) in CASES.lines().zip(fewer).zip(more) {
        match case.split('|').nth(1).unwrap().parse() {
            Ok(most) => assert!(fewer.max(more) <= most, "read {fewer}, then {more}: {case}"),
            Err(_) => assert_eq!(fewer, more, "read in 3,000 rows and in 6,000: {case}"),
        }
    }
}

#[test]
fn a_page_of_50_000_by_words_reads_only_the_one_row_that_has_them() {
    let db = support::open(&support::folder("counted-long-page-by-words"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    tx.execute("INSERT INTO notes VALUES (0, 'refund')", &params! {})
        .unwrap();
    for id in 1..=50_000 {
        tx.execute(
            "INSERT INTO notes VALUES ($id, NULL)",
            &params! { "id" => id },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    let sql = "SELECT id FROM notes ORDER BY body <@> 'refund' LIMIT 50000";
    let page = support::run(&db, sql);
    assert_eq!(page.rows(), [[contextdb::Value::Int64(0)]]);
    assert_eq!(
        page.rows_examined(),
        1,
        "of all rows only the one with the word can come onto the page"
    );
}

/// Of 1,000 notes 50 are of the word alone and fit it best. A key is long, so the bytes tell whose
/// keys were read.
#[test]
fn a_page_by_words_does_not_read_the_key_of_every_row_with_the_word() {
    const KEY: usize = 1_000;
    let folder = support::folder("bytes-of-a-page-by-words");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)");
    insert_notes(&db, 0..=999, |n| {
        let more = if n % 100 < 5 { "" } else { " of a late order" };
        format!("('{n:0KEY$}', 'refund{more}')")
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    support::close(db);
    let (db, bytes) = open_counting(&folder);
    let before = bytes.load(Ordering::SeqCst);
    let sql = "SELECT id FROM notes ORDER BY body <@> 'refund' LIMIT 5";
    let page = support::run(&db, sql);
    let read = bytes.load(Ordering::SeqCst) - before;
    let best = (0..5).map(|n| vec![contextdb::Value::Text(format!("{n:0KEY$}"))]);
    assert_eq!(page.rows(), best.collect::<Vec<_>>());
    let worse = 950 * KEY as u64;
    assert!(
        read < worse,
        "the keys of the 950 rows that fit worse are {worse} bytes, so not each is among {read} read"
    );
}

#[test]
fn a_page_by_words_beside_a_condition_that_cannot_fail_does_not_read_every_row() {
    let db = support::open(&support::folder("counted-page-beside-a-condition"));
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, author TEXT, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    // The texts are of fifty lengths, and the shortest fit best.
    insert_notes(&db, 1..=3_000, |id| {
        let author = ["alice", "bob"][id as usize % 2];
        format!(
            "({id}, '{author}', 'refund{}')",
            " x".repeat(id as usize % 50)
        )
    });
    let mut wrong = Vec::new();
    for condition in [
        "author IN ('alice', 'bob')",
        "id BETWEEN 1 AND 3000",
        "body LIKE 'refund%'",
    ] {
        for order in ["body <@> 'refund'", "best_match(body <@> 'refund')"] {
            let sql = format!("SELECT id FROM notes WHERE {condition} ORDER BY {order} LIMIT 5");
            assert_eq!(support::ids(&db, &sql), [50, 100, 150, 200, 250], "{sql}");
            let read = support::run(&db, &sql).rows_examined();
            if read >= 3_000 {
                wrong.push(format!("{read}: {sql}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "only what can still come onto the page is read of the 3,000 rows:\n{}",
        wrong.join("\n")
    );
}
