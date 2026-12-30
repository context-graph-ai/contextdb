//! Refusals: each one comes as its kind with the fields that say what was refused, and leaves
//! the store as it was.

use crate::support;
use contextdb::serde_json::json;
use contextdb::{ColumnType, Error, Value, params};

#[test]
fn a_parse_refusal_names_the_offending_text_the_same_for_a_writer_and_a_reader() {
    let folder = support::folder("parse-refusal");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let reader = support::open_reader(&folder, None);

    for (sql, offending) in [
        ("SELEKT id FROM t", "SELEKT"),
        ("SELECT id FRUM t", "FRUM"),
        (
            "CREATE TABLE r (a INT) RETAIN 1 DAYS SYNC SAFE PUSH ONLY",
            "SYNC PUSH ONLY",
        ),
        (
            "CREATE TABLE r (a INT) RETAIN 1 DAYS SYNC SAFE TWO WAY",
            "SYNC TWO WAY",
        ),
    ] {
        let from_writer = match support::refusal(&db, sql) {
            error @ (Error::UnexpectedWord { .. } | Error::RetainNamesDirection { .. }) => {
                error.to_string()
            }
            other => panic!("{sql}\nwas refused by the writer as {other:?}"),
        };
        let from_reader = match support::refusal(&reader, sql) {
            error @ (Error::UnexpectedWord { .. } | Error::RetainNamesDirection { .. }) => {
                error.to_string()
            }
            other => panic!("{sql}\nwas refused by the reader as {other:?}"),
        };
        assert!(
            from_writer.contains(offending),
            "{sql}\nwas refused without naming {offending}: {from_writer}"
        );
        assert_eq!(
            from_writer, from_reader,
            "{sql}\nis refused in different words by a reader"
        );
    }
    // Replaced compaction controls explain themselves by name in one sentence.
    for (setting, value) in [("MAX_SWEEPS", "4"), ("NO_SUCH_SETTING", "1")] {
        let sql = format!("SET STORAGE_COMPACTION {setting} {value}");
        let error = support::refusal(&db, &sql);
        if !matches!(
            error,
            Error::MaxSweepsNotSupported | Error::NotSupported { .. }
        ) {
            panic!("{setting} needs its named replacement explanation");
        };
        let text = error.to_string();
        assert!(text.contains(setting), "{text}");
        assert_eq!(text.split_terminator('.').count(), 1, "{text}");
        assert!(!text.contains('\n'), "{text}");
        assert_eq!(support::refusal(&reader, &sql), error);
    }
    assert_eq!(support::names(&db), ["t"]);
    support::assert_rows_are(&db, 1..=3);
}

#[test]
fn text_that_is_not_json_is_refused_in_a_json_column() {
    let folder = support::folder("not-json");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, doc JSON, shape VECTOR(3))",
    );
    support::run(&db, r#"INSERT INTO docs (id, doc) VALUES (1, '{"k": 1}')"#);
    let not_json = "{ this is not json";

    let refusals = [
        // On the way in, written into the statement and bound.
        db.execute(
            &format!("INSERT INTO docs (id, doc) VALUES (2, '{not_json}')"),
            &params! {},
        ),
        db.execute(
            "INSERT INTO docs (id, doc) VALUES ($id, $doc)",
            &params! { "id" => 2_i64, "doc" => not_json },
        ),
        // In a change to a stored row.
        db.execute(
            &format!("UPDATE docs SET doc = '{not_json}' WHERE id = 1"),
            &params! {},
        ),
    ];
    for refusal in refusals {
        match refusal {
            Err(Error::ColumnTypeMismatch { table, column, .. }) => {
                assert_eq!((table.as_str(), column.as_str()), ("docs", "doc"));
            }
            other => panic!("text that is not JSON got {other:?} in a JSON column"),
        }
    }
    // The one row is there and holds what it held.
    assert_eq!(support::int(&db, "SELECT COUNT(*) FROM docs"), 1);
    assert_eq!(
        support::rows(&db, "SELECT id, doc FROM docs ORDER BY id"),
        [[Value::Int64(1), Value::Json(json!({ "k": 1 }))]]
    );

    // Neither a JSON nor a VECTOR column takes an index. The refusal says which column and of
    // what type, and the type is one a caller can name.
    let declared = db
        .declaration("docs")
        .expect("the declaration of a declared table");
    for (column, column_type) in [("doc", ColumnType::Json), ("shape", ColumnType::Vector(3))] {
        match support::refusal(
            &db,
            &format!("CREATE INDEX docs_{column} ON docs ({column})"),
        ) {
            Error::ColumnNotIndexable {
                table,
                column: refused,
                column_type: of_type,
            } => {
                assert_eq!((table.as_str(), refused.as_str()), ("docs", column));
                assert_eq!(of_type, column_type);
            }
            other => panic!("an index over the {column} column was refused as {other:?}"),
        }
    }
    assert_eq!(
        db.declaration("docs").expect("the declaration").as_str(),
        declared.as_str()
    );
}

#[test]
fn a_read_session_refuses_a_statement_that_writes() {
    let folder = support::folder("reader-refuses-writes");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    // The store keeps a declared memory limit, so declaring one is a write as well.
    let limit = 512 << 20;
    db.set_memory_limit(limit as u64).expect("declare a limit");
    let reader = support::open_reader(&folder, None);

    for sql in [
        "INSERT INTO t (id, name, tag) VALUES (4, 'row-0000004', 4)",
        "CREATE TABLE made (id INTEGER PRIMARY KEY)",
        "SET MEMORY_LIMIT 2G",
        "SET MEMORY_LIMIT UNLIMITED",
        "SET MAINTENANCE_POLL_INTERVAL 2 SECONDS",
        "SET DISK_LIMIT 16M",
        "SET STORAGE_COMPACTION START_RATIO 0.2",
        "SET STORAGE_COMPACTION STOP_RATIO 0.01",
        "SET UNINDEXED_VECTOR_LIMIT 400",
    ] {
        let refusal = support::refusal(&reader, sql);
        assert!(
            matches!(refusal, Error::ReadOnlySession),
            "{sql}\nwas refused as {refusal:?}"
        );
    }
    // The session still reads, and the writer sees nothing changed.
    support::assert_rows_are(&reader, 1..=3);
    assert_eq!(support::names(&db), ["t"]);
    support::assert_rows_are(&db, 1..=3);
    // The limit the store keeps is the one the writer declared, now and after reopening.
    assert_eq!(support::limit_bytes(&db), limit);
    support::close(db);
    assert_eq!(support::limit_bytes(&support::open(&folder)), limit);
}

#[test]
fn a_word_index_that_cannot_be_is_refused_with_what_to_write_and_declares_nothing() {
    let db = support::open(&support::folder("refused-word-index"));
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT, at TIMESTAMP, \
         doc JSON)",
        "CREATE INDEX body_words ON notes USING words (body) WITH (language = 'english')",
    ] {
        support::run(&db, sql);
    }
    let declared = support::printed(&db, "notes");
    let mut said = String::new();
    for (index, name, says) in [
        (
            "refused ON notes USING words (title, body)",
            "WordIndexColumnInvalid",
            "a word index is over one column, not 2; write one index for each TEXT column",
        ),
        (
            "refused ON notes USING words (body)",
            "WordIndexColumnInvalid",
            "body has a word index already, body_words; write one index for each TEXT column",
        ),
        // The statement a second time is refused for its name, as any index is.
        (
            "body_words ON notes USING words (body) WITH (language = 'english')",
            "DuplicateIndex",
            "duplicate index: notes.body_words",
        ),
        (
            "refused ON notes USING words (at)",
            "ColumnNotIndexable",
            "column not indexable: notes.at has type TIMESTAMP",
        ),
        // Only names of columns stand in the brackets, and a language only behind USING words.
        (
            "refused ON notes USING words (title DESC)",
            "UnexpectedWord",
            "at or near 'DESC)'",
        ),
        (
            "refused ON notes USING words ((doc -> 'k'))",
            "UnexpectedWord",
            "at or near '(doc'",
        ),
        (
            "refused ON notes (title) WITH (language = 'english')",
            "UnexpectedWord",
            "at or near 'WITH'",
        ),
        (
            "refused ON notes USING words (title) WITH (language = 'klingon')",
            "InvalidValue",
            "invalid value for language: 'klingon'; give ",
        ),
    ] {
        let error = support::refusal(&db, &format!("CREATE INDEX {index}"));
        let text = error.to_string();
        assert_eq!(error.name(), name, "{index}: {text}");
        assert!(text.contains(says), "{index} says `{says}`: {text}");
        assert_eq!(
            support::printed(&db, "notes"),
            declared,
            "{index} declares nothing"
        );
        said = text;
    }
    // What the last refusal tells a user to write is taken, in capitals too, and printed small.
    for (written, language) in [
        ("arabic", "arabic"),
        ("English", "english"),
        ("yiddish", "yiddish"),
    ] {
        assert!(said.contains(language), "it offers {language}: {said}");
        let index =
            |name| format!("INDEX offered ON notes USING words (title) WITH (language = '{name}')");
        support::run(&db, &format!("CREATE {}", index(written)));
        let text = support::printed(&db, "notes");
        assert!(
            text.contains(&index(language)),
            "'{written}' is '{language}':\n{text}"
        );
        support::run(&db, "DROP INDEX offered ON notes");
    }
    // A word index holds no column's values, so nothing that needs an index by value takes it.
    let policy = "ALTER TABLE notes ADD COLUMN w VECTOR(2) RANK_POLICY (JOIN results ON code, \
                  FORMULA 'coalesce({score}, 1.0)', SORT_KEY by_score)";
    support::run(
        &db,
        "CREATE TABLE results (id INTEGER PRIMARY KEY, code TEXT, score REAL)",
    );
    support::run(&db, "CREATE INDEX code_words ON results USING words (code)");
    for (sql, name) in [
        (
            "ALTER TABLE notes SET MAINTAIN COUNT (body)",
            "CountListNotIndexed",
        ),
        (policy, "RankPolicyNotIndexed"),
    ] {
        let error = support::refusal(&db, sql);
        assert_eq!(error.name(), name, "{sql}: {error}");
    }
    // Nor does a policy that reads the index by value beside it keep a word index from its drop.
    support::run(&db, "CREATE INDEX by_code ON results (code)");
    support::run(&db, policy);
    support::run(&db, "DROP INDEX code_words ON results");
}

/// Asserts the kind of a refusal and what it says, among it what to write: `Kind | words | words`.
#[track_caller]
fn refused_as(db: &contextdb::Database, sql: &str, says: &str) {
    let error = support::refusal(db, sql);
    let (text, mut says) = (error.to_string(), says.split(" | "));
    assert_eq!(Some(error.name()), says.next(), "{sql}: {text}");
    for words in says {
        assert!(
            text.contains(words),
            "{sql}\ntells the user `{words}`: {text}"
        );
    }
}

#[test]
fn a_best_match_that_cannot_be_is_refused_with_what_to_write_on_an_empty_table_too() {
    let db = support::open(&support::folder("refused-best-match"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, topic TEXT, fit REAL, v VECTOR(2), w VECTOR(2), ok BOOLEAN)",
    );
    // Under each kind, with what it says, the statements; `!` is a best_match that can be.
    let refused = "\
- BestMatchArgumentsInvalid | best_match(body <@> 'words', embedding <=> $vector)
SELECT id FROM notes ORDER BY best_match(v <=> [1.0, 0.0], fit)
SELECT id FROM notes ORDER BY best_match()
SELECT id FROM notes ORDER BY best_match(ok)
SELECT id FROM notes ORDER BY best_match(v <=> w)
SELECT ! FROM notes ORDER BY best_match(w <=> [1.0, 0.0])
- FunctionMisplaced | best_match | WITH
SELECT id FROM notes WHERE ! < 1
SELECT n.id FROM notes n JOIN (SELECT id AS i FROM notes) m ON ! < 1
SELECT COUNT(*) FROM notes GROUP BY !
SELECT topic FROM notes GROUP BY topic HAVING ! < 1
SELECT v, ! FROM notes GROUP BY v
SELECT ROW_NUMBER() OVER (ORDER BY id), ! FROM notes
SELECT MIN(!) FROM notes
SELECT id FROM notes ORDER BY 1 - !
SELECT id FROM notes ORDER BY best_match(v <=> [1.0, 0.0], ! < 1)
- FunctionMisplaced
SELECT id FROM notes ORDER BY best_match(v <=> [1.0, 0.0], ROW_NUMBER() OVER (ORDER BY id) > 0)
SELECT id FROM notes ORDER BY best_match(v <=> [1.0, 0.0], COUNT(*) > 0)
- NotSupportedInWrite | best_match in an UPDATE, DELETE or PURGE is not supported in this version of the library
UPDATE notes SET fit = !
DELETE FROM notes WHERE ! < 1
PURGE FROM notes WHERE ! < 1
- NotAVectorSearch | AUTO | EXACT
SELECT id FROM notes ORDER BY ! USE VECTOR INDEXED LIMIT 1
- VectorIndexDimensionMismatch | notes.v | expected 2, got 3
SELECT id FROM notes ORDER BY best_match(v <=> [1.0, 0.0, 0.0])";
    let row = "INSERT INTO notes VALUES (1, 'a', 0.5, [1.0, 0.0], [0.0, 1.0], TRUE)";
    for before in ["SELECT id FROM notes", row] {
        support::run(&db, before);
        let mut says = "";
        for line in refused.lines() {
            match line.strip_prefix("- ") {
                Some(kind) => says = kind,
                None => refused_as(
                    &db,
                    &line.replace('!', "best_match(v <=> [1.0, 0.0])"),
                    says,
                ),
            }
        }
    }
}

#[test]
fn a_word_search_that_cannot_be_is_refused_with_what_to_write_on_an_empty_table_too() {
    let db = support::open(&support::folder("refused-word-searches"));
    for sql in [
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, body TEXT, fit REAL, v VECTOR(2), at TIMESTAMP)",
        "CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english')",
        "CREATE TABLE listy (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX listy_words ON listy USING words (body) WITH (language = 'polish')",
        "CREATE TABLE mails (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX mails_words ON mails USING words (body) WITH (language = 'english')",
    ] {
        support::run(&db, sql);
    }
    // A statement; the kind it is refused as; what the refusal says, among it what to write.
    let refused = "\
SELECT body <@> title FROM notes
FitWordsNotFixed | the words of <@> are a text in quotes or a $name, the same for the whole statement | body <@> 'words' | body <@> $words
SELECT id FROM notes ORDER BY body <@> plainto_tsquery('refund')
FitWordsNotFixed | the words of <@> are a text in quotes or a $name, the same for the whole statement | body <@> 'words' | body <@> $words
SELECT id FROM notes ORDER BY title <@> 'refund'
NoSingleWordIndex | <@> needs one word index on notes.title | CREATE INDEX notes_title_words ON notes USING words (title)
SELECT body <@> 'refund' FROM (SELECT body FROM notes UNION ALL SELECT body FROM mails) every_text
NoSingleWordIndex | <@> needs one word index | SELECT of the UNION
SELECT body <@> 'refund' FROM (SELECT body FROM notes UNION ALL SELECT body FROM listy) every_text
NoSingleWordIndex | <@> needs one word index | SELECT of the UNION
SELECT body @@ 'refund' FROM (SELECT body FROM notes UNION ALL SELECT body FROM listy) every_text
UnionLanguagesDiffer | the SELECTs of this UNION read body in different languages; write the condition in each SELECT
SELECT body @@ 'refund' FROM (SELECT body FROM notes UNION ALL SELECT title FROM notes) every_text
UnionLanguagesDiffer | the SELECTs of this UNION read body in different languages; write the condition in each SELECT
SELECT id FROM notes WHERE body MATCH 'refund'
MatchNotSupported | MATCH is not supported in this version of the library | body @@ 'words'
SELECT id FROM notes WHERE to_tsvector(body) @@ 'refund'
FunctionNotSupported | to_tsvector | body @@ 'words'
SELECT id FROM notes WHERE body @@ to_tsquery('refund')
FunctionNotSupported | to_tsquery | body @@ 'words'
SELECT id FROM notes WHERE body @@ websearch_to_tsquery('refund or printer')
FunctionNotSupported | websearch_to_tsquery | write body @@ 'words' for all the words, ORDER BY body <@> 'words' LIMIT 10 for the best with any of them, or body @@ phraseto_tsquery('words') for words side by side
SELECT id FROM notes WHERE body @@ phraseto_tsquery('english', 'order 4711')
TakesOnlyWords | phraseto_tsquery takes only the words | write body @@ phraseto_tsquery('words'): the language is set once, by CREATE INDEX name ON table USING words (column) WITH (LANGUAGE = 'english')
SELECT id FROM notes WHERE body @@ PlainTo_TsQuery('english', 'refund')
TakesOnlyWords | plainto_tsquery takes only the words | write body @@ plainto_tsquery('words'): the language is set once, by CREATE INDEX name ON table USING words (column) WITH (LANGUAGE = 'english')
SELECT id FROM notes WHERE body @@ plainto_tsquery()
TakesOnlyWords | plainto_tsquery takes only the words | write body @@ plainto_tsquery('words'): the language is set once, by CREATE INDEX name ON table USING words (column) WITH (LANGUAGE = 'english')
SELECT plainto_tsquery('refund') FROM notes
FunctionNotSupported | plainto_tsquery | body @@ 'words'
SELECT phraseto_tsquery('english', 'refund') FROM notes
FunctionNotSupported | phraseto_tsquery | body @@ 'words'
SELECT id FROM notes ORDER BY ts_rank(body, 'refund') DESC
FunctionNotSupported | ts_rank | write ORDER BY body <@> 'words' without DESC: less is better
SELECT id FROM notes ORDER BY ts_rank_cd(body, 'refund') DESC
FunctionNotSupported | ts_rank_cd | write ORDER BY body <@> 'words' without DESC: less is better
UPDATE notes SET fit = body <@> 'refund'
NotSupportedInWrite | <@> in an UPDATE, DELETE or PURGE is not supported in this version of the library
DELETE FROM notes WHERE body <@> 'refund' < 0
NotSupportedInWrite | <@> in an UPDATE, DELETE or PURGE is not supported in this version of the library
PURGE FROM notes WHERE v <=> [1.0, 0.0] < 0.5
NotSupportedInWrite | <=> in an UPDATE, DELETE or PURGE is not supported in this version of the library";
    let refused: Vec<&str> = refused.lines().collect();
    for rows in [0, 1] {
        if rows == 1 {
            let row =
                "INSERT INTO notes VALUES (1, 'refund', 'the refund', 0.5, [1.0, 0.0], NOW())";
            support::run(&db, row);
        }
        for pair in refused.chunks(2) {
            refused_as(&db, pair[0], pair[1]);
        }
    }
    let near = params! { "near" => vec![1.0, f32::INFINITY] };
    for limit in ["", " LIMIT 1"] {
        let sql = format!("SELECT id FROM notes ORDER BY body <@> 'nowhere', v <=> $near{limit}");
        let answer = db.execute(&sql, &near);
        assert!(
            matches!(answer, Err(Error::VectorNotFinite)),
            "{sql}\nis refused for its vector, also when no row has the word: {answer:?}"
        );
    }
    // What `-` does not take `<->` does not take either. The help is one for all of them.
    for asked in [
        "v - [1.0, 0.0]",
        "v <-> [1.0, 0.0]",
        "at - '2026-01-01'",
        "body + 1",
    ] {
        let error = support::refusal(&db, &format!("SELECT {asked} FROM notes"));
        assert_eq!(error.name(), "ArithmeticNeedsNumbers", "{asked}: {error}");
        for says in ["<=>", "<->", "$name"] {
            assert!(
                error.to_string().contains(says),
                "{asked}: vectors are compared with <=>, and times with <->, which takes a time \
                 bound to a $name: {error}"
            );
        }
    }
    assert_eq!(
        support::rows(&db, "SELECT fit FROM notes"),
        [[Value::Float64(0.5)]],
        "a refused write leaves the row as it was"
    );
    support::run(
        &db,
        "CREATE TABLE \"My Notes\" (id INTEGER PRIMARY KEY, \"The Body\" TEXT)",
    );
    for sql in [
        "SELECT \"The Body\" <@> 'refund' FROM \"My Notes\"",
        "SELECT n.title <@> 'refund' FROM notes n",
    ] {
        let text = support::refusal(&db, sql).to_string();
        let advice = text.find("CREATE INDEX").map(|from| &text[from..]);
        let advice = advice.and_then(|advice| advice.split_inclusive(')').next());
        support::run(&db, advice.expect("the index to create"));
        support::run(&db, sql); // panics when the index advised is not the one it needs
    }
    let of_no_column = "SELECT coalesce(body, 'x') <@> 'refund' FROM notes";
    let text = support::refusal(&db, of_no_column).to_string();
    assert!(
        !text.contains("CREATE INDEX"),
        "no index is of an expression, so none is advised: {text}"
    );
}

#[test]
fn a_with_name_that_nothing_reads_is_refused_for_a_column_that_is_not_there() {
    let db = support::open(&support::folder("refused-with-name-unread"));
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    for unread in ["SELECT topic FROM notes", "SELECT body FROM q"] {
        let names = format!("q AS (SELECT id FROM notes), unread AS ({unread})");
        let sql = format!("WITH {names} SELECT id FROM q");
        refused_as(&db, &sql, "ColumnNotFound");
    }
}

#[test]
fn a_function_whose_statement_every_run_would_refuse_is_not_declared() {
    let db = support::open(&support::folder("refused-function"));
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, status TEXT NOT NULL) \
                 STATE MACHINE (status: active -> [replaced]) \
                 PROPAGATE ON STATE replaced EXCLUDE VECTOR";
    support::run(&db, table);
    let asked = "WITH q AS (SELECT id, body FROM notes) SELECT id FROM q \
                 WHERE body @@ ''login'' AND id NOT IN (SELECT id FROM q WHERE id > 99)";
    refused_as(&db, &asked.replace("''", "'"), "StatesExcludedFromSearch");
    let declared = db.execute(&format!("CREATE FUNCTION find AS '{asked}'"), &params! {});
    assert_eq!(
        declared.map(drop).map_err(|error| error.name()),
        Err("StatesExcludedFromSearch"),
        "the function is refused as its statement is"
    );
}

#[test]
fn a_text_column_is_refused_beside_a_time_before_a_row_is_read() {
    let db = support::open(&support::folder("refused-nearness-to-a-text-column"));
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, told TEXT, at TIMESTAMP)";
    support::run(&db, table);
    // The table is empty: what reads a row first refuses nothing.
    for apart in ["at <-> told", "told <-> at"] {
        let answer = db.execute(&format!("SELECT {apart} FROM notes"), &params! {});
        let refused = answer.map(drop).map_err(|error| error.name());
        assert_eq!(
            refused,
            Err("ArithmeticNeedsNumbers"),
            "{apart}: only a quoted or a bound text is read as a time"
        );
    }
}

#[test]
fn a_text_that_is_no_time_is_refused_beside_a_time_before_a_row_is_read() {
    let db = support::open(&support::folder("refused-nearness-to-no-time"));
    let table = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, at TIMESTAMP)";
    support::run(&db, table);
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    // The table is empty: what reads a row first refuses nothing.
    let soon = params! { "then" => "soon" };
    let refused = |sql: &str| {
        let answer = db.execute(sql, &soon).map(drop);
        answer.map_err(|error| error.name())
    };
    let mut wrong = Vec::new();
    for then in ["'soon'", "$then"] {
        let behind = refused(&format!("SELECT id FROM notes WHERE at > {then}"));
        assert_eq!(behind, Err("ColumnTypeMismatch"), "at > {then}");
        for sql in [
            format!("SELECT at <-> {then} FROM notes"),
            format!("SELECT {then} <-> at FROM notes"),
            format!("SELECT id FROM notes WHERE at <-> {then} < 60"),
            format!("SELECT id FROM notes ORDER BY at <-> {then}"),
            format!("SELECT id FROM notes ORDER BY best_match(body <@> 'a', at <-> {then})"),
        ] {
            let found = refused(&sql);
            if found != behind {
                wrong.push(format!("{found:?}: {sql}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "each is refused as behind `>`:\n{}",
        wrong.join("\n")
    );
}
