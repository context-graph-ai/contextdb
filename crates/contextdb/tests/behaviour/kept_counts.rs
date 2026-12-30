//! A table keeps the counts it declares with `MAINTAIN COUNT`. Whatever is written, the count is
//! the number of rows the same filter returns. That a count reads no row is held in
//! `operation_counts/kept_counts.rs`.

use crate::support;
use crate::support::kept_counts::*;
use contextdb::{Database, Error, Value, params};
use support::Run;

const MIB: usize = 1 << 20;

/// The declaration of `groups`: an index on `tag`, and no kept count.
fn declare_groups(db: &Database) {
    support::run(
        db,
        "CREATE TABLE groups (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL)",
    );
    support::run(db, "CREATE INDEX groups_tag ON groups (tag)");
}

#[test]
fn a_new_set_of_counts_on_a_table_with_rows_is_installed_whole_or_not_at_all() {
    const ROWS: i64 = 10_000;
    let folder = support::folder("kept-counts-installed");
    // The page cache is sized when the store is opened, so the limit of the second half is
    // set on a store that was opened under a larger one.
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes((256 * MIB) as u64);
    let db = support::open_with(&folder, options).expect("open the store under a limit");
    declare_groups(&db);
    // Every row is a group of its own, so the new counts are as many as the rows.
    for from in (0..ROWS).step_by(1000) {
        let values: Vec<String> = (from..from + 1000).map(|n| format!("({n}, {n})")).collect();
        support::run(
            &db,
            &format!("INSERT INTO groups (id, tag) VALUES {}", values.join(", ")),
        );
    }
    let declaration = || {
        let declared = db.declaration("groups");
        declared
            .expect("the declaration of groups")
            .as_str()
            .to_owned()
    };
    let declared = declaration();
    // Before the counts are installed a count reads the entries it counts; once installed it is
    // one stored number and reads none.
    let count_of = |tag: i64, kept: bool| {
        let count = support::run(
            &db,
            &format!("SELECT COUNT(*) FROM groups WHERE tag = {tag}"),
        );
        let value = match count.rows() {
            [row] => row[0].clone(),
            rows => panic!("a count came back as {} rows", rows.len()),
        };
        let entries = match value {
            Value::Int64(n) => n as u64,
            ref other => panic!("a count is a number, not {other:?}"),
        };
        assert_eq!(
            count.rows_examined(),
            if kept { 0 } else { entries },
            "the count of tag {tag} reads {}",
            if kept {
                "no entry: the number is stored"
            } else {
                "the entries it counts"
            }
        );
        value
    };

    // With 64 KiB to spare, the 10,000 new counts do not fit: the statement is the memory
    // limit's refusal, the declaration is the one the table had, and its counts still answer.
    let limit = support::used(&db) + support::limit_work_bytes() + (64 << 10);
    db.set_memory_limit(limit as u64).expect("set the limit");
    match support::refusal(&db, "ALTER TABLE groups SET MAINTAIN COUNT (tag)") {
        Error::MemoryLimitExceeded { limit_bytes, .. } => assert_eq!(limit_bytes, limit as u64),
        other => panic!("counts that do not fit the limit were refused as {other:?}"),
    }
    assert_eq!(declaration(), declared);
    assert_eq!(count_of(7, false), Value::Int64(1));
    assert_eq!(count_of(ROWS, false), Value::Int64(0));

    // With room, the same statement installs the counts, and they are right at once.
    db.set_memory_limit((256 * MIB) as u64)
        .expect("lift the limit");
    support::run(&db, "ALTER TABLE groups SET MAINTAIN COUNT (tag)");
    let installed = declaration();
    assert!(
        installed.contains("MAINTAIN COUNT (tag)"),
        "the declaration does not say MAINTAIN COUNT (tag):\n{installed}"
    );
    support::run(&db, "UPDATE groups SET tag = 7 WHERE id < 10");
    assert_eq!(count_of(7, true), Value::Int64(10));
    assert_eq!(count_of(3, true), Value::Int64(0));
    assert_eq!(count_of(ROWS - 1, true), Value::Int64(1));

    // Taking the counts away leaves the same answers, now read as the entries of `groups_tag`, and the declaration it had before.
    support::run(&db, "ALTER TABLE groups SET MAINTAIN COUNT DEFAULT");
    assert_eq!(declaration(), declared);
    assert_eq!(count_of(7, false), Value::Int64(10));
    support::close(db);
    let db = support::open(&folder);
    assert_eq!(
        support::int(&db, "SELECT COUNT(*) FROM groups WHERE tag = 7"),
        10
    );
}

#[test]
fn a_count_list_that_cannot_stand_is_refused_by_name_and_declares_nothing() {
    let db = support::open(&support::folder("kept-count-refusals"));
    support::run(
        &db,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER NOT NULL, \
         c INTEGER NOT NULL, UNIQUE (b, c))",
    );
    support::run(&db, "CREATE INDEX t_by_b ON t (b)");
    let declared = db.declaration("t").expect("the declaration of t");
    let reason_of = |sql: &str| match support::refusal(&db, sql) {
        error @ (Error::CountListTwice { .. }
        | Error::CountColumnTwice { .. }
        | Error::CountListNotIndexed { .. }
        | Error::CountListIsUnique { .. }) => error.to_string(),
        other => panic!("{sql}\nwas refused as {other:?}"),
    };
    let says = |reason: &str, words: &[&str]| {
        for word in words {
            assert!(
                reason.contains(word),
                "the refusal does not say `{word}`: {reason}"
            );
        }
    };

    // No index begins with the list: the refusal names the list and the indexes it looked at,
    // the engine's own among them.
    let reason = reason_of("ALTER TABLE t SET MAINTAIN COUNT (a)");
    says(&reason, &["(a)", "t_by_b", "__pk_id"]);
    let reason = reason_of("ALTER TABLE t SET MAINTAIN COUNT (b), (c, b)");
    says(&reason, &["(c, b)", "t_by_b"]);
    // A key or a UNIQUE rule already holds the list to one row at most.
    for list in ["(id)", "(b, c)"] {
        let reason = reason_of(&format!("ALTER TABLE t SET MAINTAIN COUNT {list}"));
        says(&reason, &[list]);
    }
    // The same list twice, and one column twice in a list.
    let reason = reason_of("ALTER TABLE t SET MAINTAIN COUNT (b), (b)");
    says(&reason, &["(b)"]);
    let reason = reason_of("ALTER TABLE t SET MAINTAIN COUNT (b, b)");
    says(&reason, &["b"]);
    // A column the table does not have.
    match support::refusal(&db, "ALTER TABLE t SET MAINTAIN COUNT (b, nope)") {
        Error::ColumnNotFound { table, column } => {
            assert_eq!((table.as_str(), column.as_str()), ("t", "nope"));
        }
        other => panic!("a count over a column that is not there was refused as {other:?}"),
    }
    assert_eq!(
        db.declaration("t").expect("the declaration of t").as_str(),
        declared.as_str()
    );
}

/// Asserts that every count of `notes` equals the number of rows its filter returns: each
/// `ctx`, and each `ctx` with no tag, with the tag `long` and with the tag `s`.
fn note_counts_agree(db: &Database, long: &str, when: &str) {
    let tags = [
        ("", None),
        (" AND tag IS NULL", None),
        (" AND tag = $tag", Some(long)),
        (" AND tag = $tag", Some("s")),
    ];
    for ctx in 1..=3_i64 {
        for (filter, tag) in tags {
            let given = tag.map_or(params! {}, |tag| params! { "tag" => tag });
            let when = format!("{when}, tag of {} bytes", tag.map_or(0, str::len));
            count_of_rows(
                db,
                ("notes", &format!("ctx = {ctx}{filter}")),
                &given,
                &when,
            );
        }
    }
}

#[test]
fn a_count_over_a_null_and_over_a_value_past_1024_bytes_stays_equal_to_the_rows() {
    let db = support::open(&support::folder("kept-count-null-and-long"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ctx INTEGER NOT NULL, tag TEXT)",
    );
    support::run(&db, "CREATE INDEX notes_ctx_tag ON notes (ctx, tag)");
    support::run(
        &db,
        "ALTER TABLE notes SET MAINTAIN COUNT (ctx), (ctx, tag)",
    );
    let long = support::letters(7, 1500);
    // Note `n` is in ctx 1 or 2 and has no tag, the long tag or a short one.
    let insert = |n: i64, tag: Value| {
        db.execute(
            "INSERT INTO notes (id, ctx, tag) VALUES ($id, $ctx, $tag)",
            &params! { "id" => n, "ctx" => n % 2 + 1, "tag" => tag },
        )
    };
    for n in 1..=12_i64 {
        let tag = match n % 3 {
            0 => Value::Null,
            1 => Value::Text(long.clone()),
            _ => Value::Text("s".to_owned()),
        };
        insert(n, tag).expect("insert a note");
    }
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 12);
    assert_eq!(
        support::int(
            &db,
            "SELECT COUNT(*) FROM notes WHERE ctx = 1 AND tag IS NULL"
        ),
        2,
        "notes 6 and 12"
    );
    let of_long = db
        .execute(
            "SELECT COUNT(*) FROM notes WHERE ctx = 2 AND tag = $tag",
            &params! { "tag" => long.as_str() },
        )
        .expect("the count of the long tag");
    assert_eq!(of_long.rows(), [[Value::Int64(2)]], "notes 1 and 7");
    note_counts_agree(&db, &long, "after the inserts");

    // One note of each kind goes, then every note of ctx 1 that has no tag.
    support::run(&db, "DELETE FROM notes WHERE id <= 3");
    note_counts_agree(&db, &long, "after deleting notes 1 to 3");
    support::run(&db, "DELETE FROM notes WHERE ctx = 1 AND tag IS NULL");
    note_counts_agree(&db, &long, "after deleting the notes of ctx 1 with no tag");
    db.execute(
        "DELETE FROM notes WHERE tag = $tag",
        &params! { "tag" => long.as_str() },
    )
    .expect("delete the notes with the long tag");
    note_counts_agree(&db, &long, "after deleting the notes with the long tag");
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 4);

    // A count's values identify a group and are kept whole: a tag past the limit is refused
    // by name, and counts nothing.
    match insert(13, Value::Text(support::letters(8, 3000))) {
        Err(Error::KeyTooLong {
            table,
            key,
            bytes,
            limit,
        }) => {
            assert_eq!(table, "notes");
            assert!(
                key.contains("tag"),
                "the count that refused is named: {key}"
            );
            assert!(bytes > limit, "{bytes} bytes against a limit of {limit}");
        }
        other => panic!("a tag of 3,000 bytes in a kept count: {other:?}"),
    }
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM notes"), 4);
    note_counts_agree(&db, &long, "after the refused insert");
}

#[test]
fn create_index_on_a_table_that_keeps_all_prefixes_fills_the_new_count_from_its_rows() {
    let db = support::open(&support::folder("kept-count-new-index"));
    support::run(
        &db,
        "CREATE TABLE every (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, UNIQUE (a, b, id)) \
         MAINTAIN COUNT ALL PREFIXES",
    );
    support::run(
        &db,
        "INSERT INTO every (id, a, b) VALUES (1, 1, 7), (2, 2, 7), (3, 3, 7), (4, 1, 8)",
    );
    // The index gives the table a new beginning, `b`, and so a new count, over rows that
    // are already there.
    support::run(&db, "CREATE INDEX every_b ON every (b)");
    for (b, rows) in [(7, 3), (8, 1), (9, 0)] {
        let count = support::run(&db, &format!("SELECT COUNT(*) FROM every WHERE b = {b}"));
        assert_eq!(count.rows(), [[Value::Int64(rows)]], "rows of b = {b}");
        assert_eq!(count.rows_examined(), 0, "rows read to count b = {b}");
    }
}

#[test]
fn each_count_stays_the_count_of_its_own_column_after_an_alter_table() {
    let db = support::open(&support::folder("kept-counts-after-alter"));
    db.run_all(&[
        "CREATE TABLE notes (ctx INTEGER, id INTEGER, kind INTEGER, body TEXT, PRIMARY KEY (ctx, id))",
        "CREATE INDEX notes_words ON notes USING words (body)",
        "CREATE INDEX notes_kind ON notes (kind)",
        "ALTER TABLE notes SET MAINTAIN COUNT (kind), (ctx)",
        "INSERT INTO notes VALUES (1, 1, 2, 'a'), (1, 2, 2, 'b'), (1, 3, 2, 'c'), (2, 4, 1, 'd')",
    ]);
    for change in [
        "ALTER TABLE notes ADD COLUMN told TEXT",
        "INSERT INTO notes (ctx, id, kind) VALUES (2, 5, 2)",
        "ALTER TABLE notes RENAME COLUMN told TO said",
    ] {
        support::run(&db, change);
        for filter in ["kind = 1", "kind = 2", "ctx = 1", "ctx = 2"] {
            let (count, _) = count_of_rows(&db, ("notes", filter), &params! {}, change);
            assert_eq!(
                count.rows_examined(),
                0,
                "{change}: {filter} is one kept number"
            );
        }
    }
}

/// Asserts that every count of `marks` with its day and kind given is one kept number equal to
/// the rows its filter returns, and that a count with only the day given, for which no count is
/// kept, equals the rows of that day: the sum of its groups.
fn group_counts_agree(on: &impl Run, when: &str) {
    for day in 5..=7 {
        for kind in ["a", "ab", "abc", "abcd"] {
            let filter = format!("day = {day} AND kind = '{kind}'");
            let (count, _) = count_of_rows(on, ("marks", &filter), &params! {}, when);
            assert_eq!(
                count.rows_examined(),
                0,
                "{when}: {filter} is one kept number"
            );
        }
        count_of_rows(on, ("marks", &format!("day = {day}")), &params! {}, when);
    }
}

#[test]
fn a_count_with_every_column_given_is_its_own_group_and_never_one_its_text_begins() {
    let db = support::open(&support::folder("kept-count-one-group"));
    support::run(
        &db,
        "CREATE TABLE marks (id INTEGER PRIMARY KEY, day INTEGER NOT NULL, kind TEXT NOT NULL)",
    );
    support::run(&db, "CREATE INDEX marks_day_kind ON marks (day DESC, kind)");
    support::run(&db, "ALTER TABLE marks SET MAINTAIN COUNT (day DESC, kind)");
    support::run(
        &db,
        "INSERT INTO marks (id, day, kind) \
         VALUES (1, 5, 'ab'), (2, 5, 'ab'), (3, 5, 'abc'), (4, 6, 'ab'), (5, 6, 'abcd')",
    );
    for (filter, rows) in [
        // No row has kind `a`, the beginning of every other kind: it counts none of theirs.
        ("day = 5 AND kind = 'a'", 0),
        // Rows 1 and 2, and not row 3, whose kind begins with theirs.
        ("day = 5 AND kind = 'ab'", 2),
        ("day = 5 AND kind = 'abc'", 1),
        ("day = 6 AND kind = 'abc'", 0),
        ("day = 5", 3),
    ] {
        let sql = format!("SELECT COUNT(*) FROM marks WHERE {filter}");
        assert_eq!(support::int(&db, &sql), rows, "{sql}");
    }
    group_counts_agree(&db, "committed");

    // Staged inserts and deletes in the groups counted, one group emptied and one row moved.
    let tx = db.transaction().expect("begin");
    tx.run_all(&[
        "INSERT INTO marks (id, day, kind) VALUES (6, 5, 'a'), (7, 5, 'abc'), (8, 7, 'ab')",
        "DELETE FROM marks WHERE id IN (1, 5)",
        "UPDATE marks SET kind = 'abc' WHERE id = 4",
    ]);
    for (filter, rows) in [
        ("day = 5 AND kind = 'a'", 1),
        ("day = 5 AND kind = 'ab'", 1),
        ("day = 5 AND kind = 'abc'", 2),
        ("day = 6 AND kind = 'abcd'", 0),
        ("day = 6 AND kind = 'abc'", 1),
    ] {
        let sql = format!("SELECT COUNT(*) FROM marks WHERE {filter}");
        assert_eq!(support::int(&tx, &sql), rows, "{sql}, staged");
    }
    group_counts_agree(&tx, "inside a transaction with staged writes");
    tx.commit().expect("commit");
    group_counts_agree(&db, "after the commit");
}
