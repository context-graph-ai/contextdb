//! The operations counted for the subject of `behaviour/updates.rs`.

use crate::support;
use crate::support::updates::*;
use contextdb::{DatabaseOpenOptions, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use support::{Call, Kind};

#[test]
fn an_update_of_another_column_leaves_a_large_value_where_it_is() {
    // A text and a JSON value that do not shrink, so each is stored in as many bytes as it has.
    const LEN: usize = 2 * MIB;
    let folder = support::folder("update-leaves-large-values");
    let written = Arc::new(AtomicU64::new(0));
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(support::storage({
        let written = written.clone();
        move |call| {
            if let Call::Write(_, bytes) = call {
                written.fetch_add(bytes.len() as u64, Ordering::SeqCst);
            }
        }
    }));
    let db = support::open_with(&folder, options).expect("open the store");
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT, meta JSON)",
    );
    support::run(&db, "CREATE INDEX docs_title ON docs (title)");
    let body = |id: i64| support::large_text(Kind::Scattered, id, LEN);
    let meta = |id: i64| support::large_json(false, id, LEN);
    // Made once: the values of documents 1 to 4, and those assigned to document 4 later.
    let docs: Vec<_> = (1..=4).map(|id| (body(id), meta(id))).collect();
    let (body_40, meta_41) = (body(40), meta(41));
    for (id, (body, meta)) in (1_i64..).zip(&docs) {
        db.execute(
            "INSERT INTO docs (id, title, body, meta) VALUES ($id, $title, $body, $meta)",
            &params! { "id" => id, "title" => format!("title-{id}"), "body" => body.clone(), "meta" => meta.clone() },
        )
        .expect("insert a document");
    }
    // The bytes the data file is written while `change` runs.
    let written_by = |change: &dyn Fn()| {
        let before = written.load(Ordering::SeqCst);
        change();
        written.load(Ordering::SeqCst) - before
    };
    let assert_doc = |id: i64, title: &str| {
        let found = db
            .execute(
                "SELECT title, body, meta FROM docs WHERE id = $id",
                &params! { "id" => id },
            )
            .expect("read a document");
        let [row] = found.rows() else {
            panic!("document {id} came back as {} rows", found.rows().len());
        };
        let (body, meta) = &docs[id as usize - 1];
        assert_eq!(row[0], support::text(title), "the title of document {id}");
        support::assert_text_is(&row[1], body, &format!("the body of document {id}"));
        support::assert_json_is(&row[2], meta, &format!("the meta of document {id}"));
    };

    // The door sees a rewrite: assigning the large value of row 4 writes at least its bytes.
    let rewritten = written_by(&|| {
        db.execute(
            "UPDATE docs SET body = $body WHERE id = 4",
            &params! { "body" => body_40.clone() },
        )
        .expect("assign the large value");
    });
    assert!(
        rewritten >= LEN as u64,
        "assigning a text of {LEN} bytes wrote {rewritten} bytes"
    );

    // Assigning another column writes less than one of the row's two large values holds,
    // whether the row is found by its key, by an index or by reading the table, alone or in a
    // transaction with other statements.
    let by_key = written_by(&|| {
        support::run(&db, "UPDATE docs SET title = 'by key' WHERE id = 1");
    });
    assert!(
        by_key < LEN as u64,
        "an UPDATE of the title wrote {by_key} bytes beside two values of {LEN} bytes"
    );
    assert_doc(1, "by key");

    let by_index = written_by(&|| {
        support::run(
            &db,
            "UPDATE docs SET title = 'by index' WHERE title = 'title-2'",
        );
    });
    assert!(by_index < LEN as u64, "found by an index: {by_index} bytes");
    assert_doc(2, "by index");

    let every_row = written_by(&|| {
        let tx = db.transaction().expect("begin");
        let changed = support::run(&tx, "UPDATE docs SET title = 'all' WHERE id <= 3");
        assert_eq!(changed.rows_affected(), 3);
        support::run(
            &tx,
            "UPDATE docs SET title = 'all again' WHERE title = 'all'",
        );
        tx.commit().expect("commit");
    });
    assert!(
        every_row < LEN as u64,
        "two UPDATEs of the titles of three rows wrote {every_row} bytes"
    );
    for id in 1..=3 {
        assert_doc(id, "all again");
    }

    // An UPDATE that assigns one large value leaves the other.
    let one_of_two = written_by(&|| {
        db.execute(
            "UPDATE docs SET meta = $meta WHERE id = 4",
            &params! { "meta" => meta_41.clone() },
        )
        .expect("assign the JSON value");
    });
    assert!(
        (LEN as u64..rewritten + LEN as u64 / 2).contains(&one_of_two),
        "assigning one of two values of {LEN} bytes wrote {one_of_two} bytes, and assigning \
         the other alone wrote {rewritten}"
    );
    let other = support::rows(&db, "SELECT body, meta FROM docs WHERE id = 4");
    support::assert_text_is(&other[0][0], &body_40, "the body of document 4");
    support::assert_json_is(&other[0][1], &meta_41, "the meta of document 4");

    // The values are where they were after reopening too.
    support::close(db);
    let db = support::open(&folder);
    let titles = support::rows(&db, "SELECT title FROM docs WHERE id <= 3 ORDER BY id");
    assert_eq!(titles, vec![[support::text("all again")]; 3]);
    let found = support::rows(&db, "SELECT body FROM docs WHERE id = 2");
    support::assert_text_is(&found[0][0], &docs[1].0, "the body of document 2, reopened");
}

#[test]
fn paging_one_stream_by_its_two_column_key_reads_a_page_however_long_the_stream_is() {
    let db = support::open(&support::folder("paging-a-stream"));
    support::run(
        &db,
        "CREATE TABLE stream_events (stream TEXT NOT NULL, ordinal INTEGER NOT NULL, body TEXT, \
         PRIMARY KEY (stream, ordinal))",
    );
    // Adds the events `from..=to` to a stream.
    let append = |stream: &str, from: i64, to: i64| {
        let tx = db.transaction().expect("begin");
        for ordinal in from..=to {
            tx.execute(
                "INSERT INTO stream_events (stream, ordinal, body) VALUES ($stream, $ordinal, $body)",
                &params! { "stream" => stream, "ordinal" => ordinal, "body" => format!("{stream}-{ordinal}") },
            )
            .expect("insert an event");
        }
        tx.commit().expect("commit");
    };
    // The page of at most ten events of stream `b` after `committed`.
    let page = |committed: i64| {
        db.execute(
            "SELECT ordinal, body FROM stream_events WHERE stream = $stream AND ordinal > $committed \
             ORDER BY ordinal ASC LIMIT 10",
            &params! { "stream" => "b", "committed" => committed },
        )
        .expect("read a page of the stream")
    };
    let events = |ordinals: std::ops::RangeInclusive<i64>| -> Vec<Vec<Value>> {
        ordinals
            .map(|ordinal| vec![Value::Int64(ordinal), Value::Text(format!("b-{ordinal}"))])
            .collect()
    };
    // Streams on either side of `b` in key order, each with ordinals the pages ask for.
    append("a", 1, 4000);
    append("c", 1, 4000);

    // A thousand events, of which twenty are still to be read: the page is the first ten of
    // them and costs ten rows.
    append("b", 1, 1000);
    let first = page(980);
    support::assert_same_rows(first.rows(), &events(981..=990), "the page after 980");
    assert_eq!(first.rows_examined(), 10);

    // Two thousand more, read up to twenty before the end again: the same ten rows of work.
    append("b", 1001, 3000);
    let second = page(2980);
    support::assert_same_rows(second.rows(), &events(2981..=2990), "the page after 2980");
    assert_eq!(second.rows_examined(), first.rows_examined());

    // A tail shorter than the page ends at the stream's end, not in the next stream.
    let tail = page(2995);
    support::assert_same_rows(tail.rows(), &events(2996..=3000), "the tail of the stream");
    assert_eq!(tail.rows_examined(), 5);
    let end = page(3000);
    assert!(end.rows().is_empty());
    assert_eq!(end.rows_examined(), 0);
}
