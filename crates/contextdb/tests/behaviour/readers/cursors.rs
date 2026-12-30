//! Cursors: the pages of one put together are the answer of the statement, and each page answers
//! from the moment the cursor was opened.
use crate::support;
use contextdb::{Value, params};
use support::Run;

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
