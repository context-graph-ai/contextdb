//! The memory and disk limits for the subject of `behaviour/readers/cursors.rs`.

use crate::support;
use contextdb::{Value, params};
use std::num::NonZeroUsize;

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
