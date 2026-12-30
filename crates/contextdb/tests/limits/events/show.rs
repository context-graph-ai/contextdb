//! The memory and disk limits for the subject of `behaviour/events/show.rs`.

use crate::support;
use crate::support::show_events::*;
use contextdb::{Error, ReadSession, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

#[test]
fn a_cursor_pages_through_events_whose_whole_answer_is_past_memory() {
    let db = support::open(&support::folder("show-events-past-memory"));
    // Each CREATE TABLE saves its statement, 512 KiB long, in its event: 16 of them come to
    // some 8 MiB once read, past the 5 MiB a reader of 16 MiB has left once it is open.
    let note = "x".repeat(512 << 10);
    for _ in 0..16 {
        support::run(
            &db,
            &format!("CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT DEFAULT '{note}')"),
        );
        support::run(&db, "DROP TABLE big");
    }
    let session = db
        .read_session(support::reader_options(Some(16 << 20)).limits)
        .unwrap();
    let sql = "SHOW EVENTS LIMIT 5000";
    let whole = session.execute(sql, &params! {});
    assert!(
        matches!(whole, Err(Error::MemoryLimitExceeded { .. })),
        "the whole answer is past memory: {:?}",
        whole.map(|result| result.rows().len())
    );
    // Page by page, every event once, newest first: none repeated and none skipped, each of
    // the 32 commits its schema event and its summary, the summary first.
    let pages = paged(&session, sql, 4);
    assert_eq!(pages.len(), 64);
    for (n, pair) in pages.chunks(2).enumerate() {
        let commit = pair[0].commit();
        assert_eq!(
            pair[1].commit(),
            commit,
            "commit {n}: its two events together"
        );
        assert_eq!([pair[0].index(), pair[1].index()], [1, 0], "commit {n}");
    }
    let commits: Vec<_> = pages.iter().step_by(2).map(|id| id.commit()).collect();
    assert!(
        commits.windows(2).all(|two| two[0] > two[1]),
        "newest first: {commits:?}"
    );
}

#[test]
fn a_condition_on_the_header_never_unpacks_the_body_of_an_event_it_rejects() {
    // A CREATE TABLE whose statement, nearly 1 MiB of one letter, its saved event keeps packed,
    // under a reader whose limit leaves 64 KiB beyond what the open sets aside: unpacked, the
    // body is past the limit. A condition on the header alone passes it over without unpacking
    // it; a condition that reads the body, or a row that prints it, is refused for memory. A
    // row is charged once as the answer keeps it, so 2 MiB beyond the open is room for it.
    let folder = support::folder("show-events-header-first");
    let db = support::open(&folder);
    let note = "x".repeat((1 << 20) - 1024);
    let create = format!("CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT DEFAULT '{note}')");
    support::run(&db, &create);
    support::run(&db, "DROP TABLE big");
    support::close(db);
    let limit = support::opening::opening_charge(&folder, None) + (64 << 10);
    let reader = ReadSession::open_with_options(&folder, support::reader_options(Some(limit)))
        .expect("open the store for reading under the limit");
    let commits = reader
        .execute("SHOW EVENTS WHERE type = 'commit' LIMIT 10", &params! {})
        .expect("the header alone passes over the large body");
    assert_eq!(
        commits.rows().len(),
        2,
        "the CREATE TABLE's and the DROP TABLE's"
    );
    let mut cursor = reader
        .open_cursor("SHOW EVENTS WHERE index = 1", &params! {})
        .unwrap();
    assert_eq!(
        cursor.fetch(None).unwrap().rows().len(),
        2,
        "in a cursor too"
    );
    for refused in [
        "SHOW EVENTS WHERE type = 'schema.create' LIMIT 1",
        "SHOW EVENTS WHERE body->>'rows' = '0' LIMIT 10",
    ] {
        let error = reader.execute(refused, &params! {}).map(drop);
        assert!(
            matches!(error, Err(Error::MemoryLimitExceeded { .. })),
            "{refused}: {error:?}"
        );
    }
    let limit = support::opening::opening_charge(&folder, None) + (2 << 20);
    let reader = ReadSession::open_with_options(&folder, support::reader_options(Some(limit)))
        .expect("open the store for reading under 2 MiB more");
    let created = reader.execute("SHOW EVENTS WHERE type = 'schema.create'", &params! {});
    assert_eq!(
        created.map(|answer| answer.rows().len()).ok(),
        Some(1),
        "the row of some 1 MiB is charged once as the answer keeps it"
    );
}

#[test]
fn show_events_counts_the_longest_type_name() {
    let path = support::folder("event-name");
    let now = Arc::new(AtomicU64::new(100));
    let mut options = support::clock_options(Arc::new(support::At(now.clone())));
    options.schedule("advance", |_| {
        Err(Error::Raised {
            message: "cannot run".into(),
        })
    });
    let db = support::open_with(&path, options).unwrap();
    support::run(
        &db,
        "CREATE SCHEDULE beat EVERY 10 SECONDS EXECUTE CALLBACK advance SUSPEND_AFTER_FAILURES 1",
    );
    now.store(110, SeqCst);
    db.finish_background_work().unwrap();
    let read = support::open_reader(&path, None);
    let suspended = support::rows(&read, "SHOW EVENTS WHERE type = 'schedule.suspended'");
    assert_eq!(suspended.len(), 1);
    let row = &suspended[0];
    let header = size_of::<Vec<Value>>()
        + row.len() * size_of::<Value>()
        + row
            .iter()
            .filter_map(|cell| match cell {
                Value::Text(text) => Some(text.len()),
                _ => None,
            })
            .sum::<usize>();

    // Reject every header, so the peak includes no body. Leave one byte too little
    // and check that the request which was refused covers all the text we saw.
    let sql = "SHOW EVENTS WHERE type = 'absent'";
    let peak = support::run(&read, sql).peak_bytes().unwrap() as usize;
    let limit = support::opening::reader_charge(&path, None) + peak - 1;
    let tight = support::open_reader(&path, Some(limit));
    drop(tight.table_names().unwrap());
    let error = support::refusal(&tight, sql);
    assert!(
        matches!(error, Error::MemoryLimitExceeded { operation:"event",requested_bytes,available_bytes,.. }
        if requested_bytes >= header as u64 && requested_bytes == available_bytes + 1),
        "{error:?}, header needs {header} bytes"
    );
}
