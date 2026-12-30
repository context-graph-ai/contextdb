//! The operations counted for the subject of `behaviour/explain.rs`.

use crate::support;
use crate::support::explain::*;
use contextdb::params;
use support::Run;

#[test]
fn explaining_a_word_search_reads_no_text() {
    const LENGTH: usize = 256 << 10;
    let folder = support::folder("explain-word-search");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let values = params! { "body" => support::letters(1, LENGTH) };
    db.execute("INSERT INTO notes VALUES (1, 'refund', $body)", &values)
        .unwrap();
    support::close(db);
    let (storage, bytes) = support::counting_bytes_read();
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.storage = Some(storage);
    let db = support::open_with(&folder, options).unwrap();
    for sql in [
        "SELECT id FROM notes WHERE body @@ 'refund'",
        "SELECT id, body <@> 'refund' AS fit FROM notes ORDER BY body <@> 'refund' LIMIT 5",
        "WITH told AS (SELECT id, body FROM notes) SELECT id FROM told WHERE body <@> 'refund' < 0",
    ] {
        bytes.store(0, std::sync::atomic::Ordering::SeqCst);
        assert!(!explained(&db, sql).is_empty(), "{sql}\nis explained");
        let read = bytes.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            read < LENGTH as u64,
            "{sql}\nis explained without the one text of {LENGTH} bytes, and read {read}"
        );
    }
    let refused = db.explain("SELECT body <@> title FROM notes").map(drop);
    assert_eq!(
        refused.map_err(|error| error.name()),
        Err("FitWordsNotFixed"),
        "what the statement is refused as, its EXPLAIN says"
    );
}
