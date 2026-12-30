//! The right answers and refusals for the subject of `limits/readers/session_limits.rs`.

use crate::support;
use contextdb::{Error, ReadLimits, ReadSession, Value, params};
use std::sync::Arc;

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
