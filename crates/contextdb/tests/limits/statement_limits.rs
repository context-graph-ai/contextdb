//! The memory and disk limits for the subject of `operation_counts/counted_work.rs`.

use crate::support;
use crate::support::counted_work::*;
use contextdb::params;

/// The writer sets how many forms a store keeps, for the sessions other programs open too.
#[test]
fn a_read_session_keeps_more_forms_again_when_the_writer_takes_its_limit_back() {
    let folder = support::folder("statement-record-limit-back");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, tag INTEGER)");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 1");
    let session = support::open_reader(&folder, None);
    let kept = || {
        for columns in ["id", "tag", "id, tag"] {
            support::run(&session, &format!("SELECT {columns} FROM t"));
        }
        let lines = support::rows(&session, "SHOW STATEMENT_STATISTICS");
        lines
            .iter()
            .filter(|line| format!("{line:?}").contains("FROM t"))
            .count()
    };
    assert_eq!(kept(), 1, "the writer said to keep one form");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT DEFAULT");
    assert_eq!(
        kept(),
        3,
        "the writer took that back, and each form has its line"
    );
    // A cursor asks first each time: what `execute` finds after it is what the cursor left.
    let paged = |sql: &str| {
        let mut cursor = session.open_cursor(sql, &params! {}).unwrap();
        cursor.fetch(None).unwrap().rows().to_vec()
    };
    let counted = || {
        let lines = paged("SHOW STATEMENT_STATISTICS").len();
        (
            lines,
            support::rows(&session, "SHOW STATEMENT_STATISTICS").len(),
        )
    };
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 1");
    assert_eq!(
        counted(),
        (1, 1),
        "the writer said to keep one form: lines by a cursor and by execute"
    );
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT DEFAULT");
    support::run(&session, "RESET STATEMENT_STATISTICS");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT 1");
    support::run(&session, "SELECT id FROM t");
    support::run(&db, "SET STATEMENT_STATISTICS_LIMIT DEFAULT");
    paged("SELECT tag FROM t");
    paged("SELECT id, tag FROM t");
    assert_eq!(
        counted(),
        (3, 3),
        "a form read by a cursor has its line too once the writer took the limit back"
    );
}

/// A count out of the word index is of rows read, as one row by row is.
#[test]
fn a_count_by_a_word_is_refused_past_the_work_that_a_reader_allows() {
    let db = support::open(&support::folder("work-of-a-count-by-words"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    insert_notes(&db, 1..=400, |id| {
        format!("({id}, '{}')", if id <= 300 { "refund" } else { "gate" })
    });
    support::run(&db, "CREATE INDEX by_words ON notes USING words (body)");
    let count = |work| {
        let limits = contextdb::ReadLimits {
            work: Some(work),
            ..Default::default()
        };
        let session = db.read_session(limits).unwrap();
        let sql = "SELECT COUNT(*) FROM notes WHERE body @@ 'refund'";
        session
            .execute(sql, &params! {})
            .map(|count| count.rows()[0][0].clone())
    };
    assert_eq!(
        count(300).unwrap(),
        contextdb::Value::Int64(300),
        "300 rows are allowed"
    );
    let refused = count(299);
    assert!(
        matches!(refused, Err(contextdb::Error::ReadLimitExceeded { .. })),
        "one row more than the reader allows: {refused:?}"
    );
}
