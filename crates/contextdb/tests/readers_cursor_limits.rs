//! Extends readers_limits.rs and readers_progress.rs; isolated until the cursor API exists.
#[path = "support/readmem.rs"]
mod readmem;
mod support;
use contextdb::{Database, DatabaseOpenOptions, Error, ReadLimits, ReadSession, params};
use std::num::NonZeroUsize;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, SystemTime};
use support::{Bytes, Millis, Observer};
#[test]
fn a_cursor_holds_one_reader_file_until_it_ends() {
    let folder = support::folder("cursor-limits");
    let (db, now) = readmem::clocked(&folder, 3);
    support::run(&db, "UPDATE t SET name = 'row-00000003' WHERE id = 3");
    let bytes = Arc::new(Bytes::default());
    let measured = db
        .read_session_with_progress(ReadLimits::default(), bytes.clone())
        .unwrap();
    let last = "SELECT name FROM t WHERE id = 3";
    let wanted = support::rows(&measured, last);
    let charge = *bytes.0.lock().unwrap();
    macro_rules! cases {
        ($base:expr; $($field:ident: $cap:expr),*) => {
            [$( (stringify!($field), ReadLimits { $field: $cap, ..$base.clone() }) ),*]
        };
    }
    for file in [false, true] {
        for over in [0, 1] {
            let base = ReadLimits {
                cursor_page_rows: 1,
                ..ReadLimits::default()
            };
            let seven = Some(Duration::from_millis(7));
            for (field, mut limits) in cases! { base;
                result_bytes: Some(charge - over), cursor_page_bytes: charge - over,
                work: Some(2 - over), statement_timeout: seven, cursor_idle: seven, cursor_lifetime: seven
            }
            .into_iter()
            .chain([("cancel", base)])
            {
                now.store(0, SeqCst);
                limits.cursor_page_rows += u64::from(field == "cursor_page_bytes" && over == 0);
                let observer = Observer::new(now.clone(), 0, false);
                let mut options = support::reader_options(None);
                options.limits = limits.clone();
                options.clock = Some(observer.clone());
                let read = if file {
                    ReadSession::open_with_options(&folder, options)
                } else {
                    db.read_session_with_progress(limits, observer.clone())
                };
                let session = Arc::new(read.unwrap());
                *observer.session.lock().unwrap() = Arc::downgrade(&session);
                let invoice = (field == "cursor_page_bytes").then(|| {
                    let empty = "SELECT name FROM t WHERE id = 0";
                    // The record's line for the form opened below is added once, here.
                    drop(
                        session
                            .open_cursor("SELECT name FROM t WHERE id <> 2", &params! {})
                            .unwrap(),
                    );
                    drop(session.open_cursor(empty, &params! {}).unwrap());
                    let _row = session.execute(last, &params! {}).unwrap();
                    support::memory_used(session.as_ref())
                });
                let sql = "SELECT name FROM t WHERE id <> 2";
                let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
                assert_eq!(support::listing(&folder.join("readers")).len(), 1);
                // The first page is the first fetch; the limits below are met by the second.
                drop(cursor.fetch(None).unwrap());
                let ticking = field == "statement_timeout" && (!file || over == 1);
                observer
                    .advance
                    .store(if ticking { 7 + over } else { 0 }, SeqCst);
                observer
                    .cancel
                    .store(field == "cancel" && over == 1, SeqCst);
                if field == "cursor_idle" || field == "cursor_lifetime" {
                    now.store(7 + over, SeqCst);
                }
                let page = cursor.fetch(None);
                observer.cancel.store(false, SeqCst);
                observer.advance.store(0, SeqCst);
                if over == 1 {
                    let canceled = field == "statement_timeout" || field == "cancel";
                    match page.unwrap_err() {
                        Error::ReadLimitExceeded { option, .. } if !canceled => {
                            assert_eq!(option.rust_name(), format!("ReadLimits::{field}"))
                        }
                        Error::StatementTimeout if canceled && field == "statement_timeout" => {}
                        Error::QueryCanceled if canceled && field == "cancel" => {}
                        other => panic!("{field}: {other}"),
                    }
                    assert!(support::listing(&folder.join("readers")).is_empty());
                } else {
                    let page = page.unwrap();
                    assert_eq!(page.rows(), wanted);
                    assert_eq!(cursor.has_more(), field != "cursor_page_bytes");
                    if let Some(invoice) = invoice {
                        assert_eq!(support::memory_used(session.as_ref()), invoice);
                    }
                }
                assert_eq!(support::int(session.as_ref(), "SELECT COUNT(*) FROM t"), 3);
            }
        }
    }
}

#[test]
fn a_cursor_nobody_fetches_again_lets_go_of_its_commit_at_its_limit_or_a_purge() {
    const TEST: &str =
        "a_cursor_nobody_fetches_again_lets_go_of_its_commit_at_its_limit_or_a_purge";
    if let Some(role) = support::role() {
        // A writer that does not wait: refused while a reader holds the store, opened once free.
        let mut options = DatabaseOpenOptions::default();
        options.deadline = Some(SystemTime::UNIX_EPOCH);
        let said = match Database::open_with_options(&role.folder, options) {
            Ok(db) => (support::close(db), "opened").1,
            Err(Error::HeldByReaders { .. }) => "held by readers",
            Err(other) => panic!("{other:?}"),
        };
        return support::say(said);
    }
    let folder = support::folder("cursor-lapse");
    let (db, now) = readmem::clocked(&folder, 3);
    let held = || {
        support::run(&db, "UPDATE t SET tag = tag + 1");
        support::listing(&folder.join("readers")).len()
    };
    let open = |limits: ReadLimits| {
        let mut options = support::reader_options(None);
        options.limits = ReadLimits {
            cursor_page_rows: 1,
            ..limits
        };
        options.clock = Some(Arc::new(Millis(now.clone())));
        let session = ReadSession::open_with_options(&folder, options).unwrap();
        let mut cursor = session
            .open_cursor("SELECT name FROM t", &params! {})
            .unwrap();
        cursor.fetch(None).unwrap();
        (session, cursor)
    };
    for field in ["cursor_idle_ms", "cursor_lifetime_ms"] {
        let mut limits = ReadLimits::default();
        *[&mut limits.cursor_idle, &mut limits.cursor_lifetime][(field.len() > 14) as usize] =
            Some(Duration::from_millis(7));
        now.store(0, SeqCst);
        let (_session, mut cursor) = open(limits);
        let at_deadline = (now.store(7, SeqCst), held()).1;
        let past = (now.store(8, SeqCst), held()).1;
        let kept = (at_deadline, past);
        assert_eq!(
            kept,
            (1, 0),
            "{field}: held at its deadline, let go a ms later"
        );
        let refused = cursor.fetch(None).unwrap_err();
        assert!(
            matches!(&refused, Error::ReadLimitExceeded { option, .. } if option.rust_name() == format!("ReadLimits::{}", field.trim_end_matches("_ms"))),
            "{field}: {refused:?}"
        );
        finished(&mut cursor, field);
    }
    let (a, mut before) = open(ReadLimits::default());
    support::run(&db, "PURGE FROM t WHERE id = 1");
    let (b, mut after) = open(ReadLimits::default());
    let left = support::listing(&folder.join("readers")).len();
    assert_eq!(left, 1, "a purge frees only the earlier cursor");
    let erased = format!("{:?}", before.fetch(None).unwrap_err());
    assert_eq!(erased, "AuthoritativeErasure");
    after.fetch(None).unwrap();
    drop((a, b, before, after));
    // Two cursors of one frozen session hold its moment each on their own: one lapsing and the
    // session going let go of neither the other nor the moment's rows, and a purge cuts the
    // survivor off.
    support::insert(&db, 4..=6);
    now.store(0, SeqCst);
    let mut options = support::reader_options(None);
    options.limits.cursor_page_rows = 1;
    options.limits.cursor_idle = Some(Duration::from_millis(7));
    options.clock = Some(Arc::new(Millis(now.clone())));
    let frozen = ReadSession::open_with_options(&folder, options).unwrap();
    let frozen = frozen.into_one_moment().unwrap();
    let all = "SELECT id, name FROM t ORDER BY id";
    let wanted = support::rows(&frozen, all);
    // Opened after a commit past the frozen one, they still read the frozen moment.
    support::run(&db, "UPDATE t SET name = 'moved'");
    let open = || frozen.open_cursor(all, &params! {}).unwrap();
    let (mut lapsing, mut survivor) = (open(), open());
    // Each cursor's file names the commit its session's does: the storage library's own
    // number of the frozen read, by which the writer knows which pages it may reuse, and not
    // the store's transaction number, which the writer's maintenance commits do not advance.
    let named: Vec<String> = support::listing(&folder.join("readers"))
        .iter()
        .map(|file| std::fs::read_to_string(folder.join("readers").join(file)).unwrap())
        .map(|body| body.split(' ').next().unwrap_or_default().to_owned())
        .collect();
    let logical = frozen.committed_watermark().unwrap().get().to_string();
    assert!(
        named.len() == 3 && named.iter().all(|commit| *commit == named[0]),
        "the session and its two cursors name one commit: {named:?}"
    );
    assert_ne!(
        named[0], logical,
        "the frozen commit's two numbers differ here, after the maintenance commits above, so \
         a file naming the transaction number would be told apart"
    );
    support::run(&db, "DELETE FROM t WHERE id = 4");
    support::cycle(&db);
    now.store(5, SeqCst);
    let mut read = survivor.fetch(None).unwrap().rows().to_vec();
    now.store(8, SeqCst);
    assert_eq!(
        held(),
        2,
        "the survivor and the session hold the moment; the lapsed is let go"
    );
    drop(frozen);
    let lapsed = lapsing.fetch(None).unwrap_err();
    assert!(matches!(
        lapsed,
        Error::ReadLimitExceeded {
            option: contextdb::OpenOption::CursorIdle,
            ..
        }
    ));
    finished(&mut lapsing, "the lapsed cursor");
    read.extend(survivor.fetch(None).unwrap().rows().to_vec());
    assert_eq!(
        read,
        wanted[..2],
        "the survivor reads the frozen moment's rows"
    );
    assert_eq!(support::listing(&folder.join("readers")).len(), 1);
    support::run(&db, "PURGE FROM t WHERE id = 5");
    let erased = format!("{:?}", survivor.fetch(None).unwrap_err());
    assert_eq!(erased, "AuthoritativeErasure");
    finished(&mut survivor, "the erased cursor");
    // In a read-only folder the store's lock held shared protects a moment, with no file: a
    // cursor keeps it past its session, and lets it go when it finishes, though still kept.
    support::close(db);
    let readers = folder.join("readers");
    let mode = |mode| std::fs::set_permissions(&readers, PermissionsExt::from_mode(mode));
    mode(0o555).unwrap();
    let frozen = ReadSession::open(&folder, ReadLimits::default()).unwrap();
    let frozen = frozen.into_one_moment().unwrap();
    let wanted = support::rows(&frozen, all);
    let mut cursor = frozen.open_cursor(all, &params! {}).unwrap();
    drop(frozen);
    let mut read = cursor.fetch(NonZeroUsize::new(1)).unwrap().rows().to_vec();
    assert!(
        support::listing(&readers).is_empty(),
        "no reader file is left"
    );
    let writer = || support::Child::start(TEST, "writer", &folder).end();
    assert_eq!(
        writer(),
        ["held by readers"],
        "the lock is held while the cursor reads"
    );
    while cursor.has_more() {
        read.extend(cursor.fetch(None).unwrap().rows().to_vec());
    }
    assert_eq!(read, wanted);
    assert_eq!(writer(), ["opened"], "a finished cursor holds nothing");
    finished(&mut cursor, "the read-only cursor");
    mode(0o755).unwrap();
}

/// A finished cursor answers every later fetch, an oversized one included, with an empty page.
fn finished(cursor: &mut contextdb::Cursor, what: &str) {
    for rows in [None, NonZeroUsize::new(usize::MAX)] {
        let page = cursor.fetch(rows).unwrap();
        assert!(page.rows().is_empty() && !cursor.has_more(), "{what}");
    }
}

#[test]
fn an_implicit_page_stops_at_the_result_byte_limit() {
    let folder = support::folder("implicit-page-bytes");
    let (db, _) = readmem::clocked(&folder, 3);
    let bytes = Arc::new(Bytes::default());
    let measured = db
        .read_session_with_progress(ReadLimits::default(), bytes.clone())
        .unwrap();
    let expected = support::rows(&measured, "SELECT id FROM t ORDER BY id");
    assert_eq!(expected.len(), 3);
    support::rows(&measured, "SELECT id FROM t WHERE id = 1");
    let one = *bytes.0.lock().unwrap();
    let session = db
        .read_session(ReadLimits {
            result_bytes: Some(one),
            ..Default::default()
        })
        .unwrap();
    let mut cursor = session
        .open_cursor("SELECT id FROM t ORDER BY id", &params! {})
        .unwrap();
    for row in &expected {
        assert_eq!(
            cursor.fetch(None).unwrap().rows(),
            std::slice::from_ref(row)
        );
    }
}

#[test]
fn a_cursor_does_not_age_by_the_time_of_day() {
    let folder = support::folder("cursor-time-of-day");
    let (_db, clock, mut cursor) = support::first_page(&folder);
    clock.wall.store(3_600_000, SeqCst);
    assert_eq!(cursor.fetch(None).unwrap().rows(), [support::row(2)]);
    clock.wall.store(0, SeqCst);
    clock.elapsed.store(300_001, SeqCst);
    let error = cursor.fetch(None).unwrap_err();
    assert!(
        matches!(
            error,
            Error::ReadLimitExceeded {
                option: contextdb::OpenOption::CursorIdle,
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn the_writer_releases_a_cursors_file_by_elapsed_time() {
    let folder = support::folder("cursor-writer-clock");
    let (db, clock, mut cursor) = support::first_page(&folder);
    let held = || {
        support::run(&db, "UPDATE t SET tag = tag + 1");
        support::listing(&folder.join("readers")).len()
    };
    clock.wall.store(3_600_000, SeqCst);
    assert_eq!(held(), 1);
    assert_eq!(cursor.fetch(None).unwrap().rows(), [support::row(2)]);
    clock.wall.store(0, SeqCst);
    clock.elapsed.store(300_001, SeqCst);
    assert_eq!(held(), 0);
}
