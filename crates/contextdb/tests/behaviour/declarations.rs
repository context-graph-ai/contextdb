//! Declarations: every table and index text of a program built on this library is accepted, is
//! printed back with every clause its author wrote and no other, and the printed text declares
//! the same table again, in an empty store and after the store is closed and opened. And what a
//! declaration refuses: by its kind, saying why, and declaring nothing.

use crate::support;
use contextdb::{Database, Error, ReadLimits, ReadSession};
use std::collections::{BTreeMap, BTreeSet};
use support::{printed, words};

/// The declarations of a program built on this library, as that program writes them.
const CONSUMER_SCHEMA: &str = include_str!("../fixtures/consumer_schema.sql");

/// The statements of a text. A statement ends with `;` at the end of a line; a line that begins
/// with `--` between two statements is a comment.
fn statements(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut statement = String::new();
    for line in text.lines() {
        if statement.is_empty() && (line.trim().is_empty() || line.starts_with("--")) {
            continue;
        }
        statement.push_str(line);
        statement.push('\n');
        if let Some(whole) = statement.trim_end().strip_suffix(';') {
            found.push(whole.to_owned());
            statement.clear();
        }
    }
    assert!(statement.is_empty(), "a statement with no `;`: {statement}");
    found
}

/// The fixture's statements: the ones a single store takes in the order written, and the
/// second texts for tables among them.
fn consumer_schema() -> (Vec<String>, Vec<String>) {
    let (first, second) = CONSUMER_SCHEMA
        .split_once("\n-- Second texts")
        .expect("the fixture's second part");
    // What is left of the line that begins the second part is the rest of its comment.
    let (_, second) = second.split_once('\n').expect("the second texts");
    (statements(first), statements(second))
}

/// A name as the fixture writes one: its letters up to the first character that is none.
fn name(text: &str) -> String {
    text.chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect()
}

/// The table a `CREATE TABLE name (...)` or a `CREATE INDEX name ON table (...)` of the fixture
/// is for, and whether the statement is the table's own.
fn table_of(sql: &str) -> (String, bool) {
    if let Some(rest) = sql.strip_prefix("CREATE TABLE ") {
        return (name(rest), true);
    }
    let (_, rest) = sql
        .split_once(" ON ")
        .unwrap_or_else(|| panic!("neither a CREATE TABLE nor a CREATE INDEX: {sql}"));
    (name(rest), false)
}

/// The tables a statement of the fixture references, its own left out.
fn referenced(sql: &str) -> BTreeSet<String> {
    let own = table_of(sql).0;
    let parents = sql.split("REFERENCES ").skip(1).map(name);
    parents.filter(|parent| *parent != own).collect()
}

/// Asserts that the text a table is printed back as says everything its author wrote and
/// nothing else. `written` is the table's `CREATE TABLE` and each `CREATE INDEX` on it.
fn assert_prints_what_was_written(written: &[&str], printed: &str, table: &str) {
    let written_words: Vec<String> = written.iter().flat_map(|sql| words(sql)).collect();
    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
    for word in &written_words {
        *counts.entry(word.clone()).or_default() += 1;
    }
    for word in words(printed) {
        *counts.entry(word).or_default() -= 1;
    }
    // The limit on partitions is printed for every column with a PARTITION_KEY, whether or not
    // its author wrote one: 256 when none was written.
    let count = |word: &str| written_words.iter().filter(|w| *w == word).count() as i64;
    let defaulted = count("partition_key") - count("max_partitions");
    for word in ["max_partitions", "256"] {
        *counts.entry(word.to_owned()).or_default() += defaulted;
    }
    let lost: Vec<&String> = counts
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(w, _)| w)
        .collect();
    let added: Vec<&String> = counts
        .iter()
        .filter(|(_, n)| **n < 0)
        .map(|(w, _)| w)
        .collect();
    assert!(
        lost.is_empty() && added.is_empty(),
        "the declaration of {table} is printed back without {lost:?} and with {added:?}, which \
         its author did not write.\nwritten:\n{}\nprinted:\n{printed}",
        written.join(";\n")
    );
}

/// Declares statements that must be accepted.
fn declare<S: AsRef<str>>(db: &Database, statements: impl IntoIterator<Item = S>) {
    for sql in statements {
        support::run(db, sql.as_ref());
    }
}

/// The statements for each table, the table's own first, with the tables in the order they
/// were declared.
fn by_table(statements: &[String]) -> Vec<(String, Vec<&str>)> {
    let mut tables: Vec<(String, Vec<&str>)> = Vec::new();
    for sql in statements {
        let (table, own) = table_of(sql);
        if own {
            tables.push((table, vec![sql.as_str()]));
        } else {
            let of_table = tables.iter_mut().find(|(name, _)| *name == table);
            let (_, texts) = of_table.unwrap_or_else(|| panic!("an index before its table: {sql}"));
            texts.push(sql.as_str());
        }
    }
    tables
}

/// The tables' names, in the order they were declared.
fn names_in_order<'a>(tables: &'a [(String, Vec<&str>)]) -> Vec<&'a str> {
    tables.iter().map(|(table, _)| table.as_str()).collect()
}

/// Declares `written` in a fresh store and asserts, of every table: that it is printed back
/// with what was written and nothing else; that what was printed, declared in an empty store,
/// is printed the same; and that it is printed the same after the store is closed and opened,
/// by the writer and by a reader. Gives back the printed texts by table.
fn assert_declared_and_printed_back(test: &str, written: &[String]) -> BTreeMap<String, String> {
    let folder = support::folder(test);
    let db = support::open(&folder);
    declare(&db, written);
    let tables = by_table(written);
    let mut names = names_in_order(&tables);
    names.sort_unstable();
    assert_eq!(support::names(&db), names, "the tables of the store");

    let mut texts = BTreeMap::new();
    for (table, written) in &tables {
        let text = printed(&db, table);
        assert_prints_what_was_written(written, &text, table);
        texts.insert(table.clone(), text);
    }

    support::assert_roundtrips(test, &db, &names_in_order(&tables));

    let db = support::reopen(db, &folder);
    let reader = ReadSession::open(&folder, ReadLimits::default())
        .expect("the consumer catalog fits the default stand-alone reader");
    for (table, text) in &texts {
        assert_eq!(&printed(&db, table), text, "{table} after close and open");
        let read = reader.declaration(table).expect("a reader's declaration");
        assert_eq!(
            read.as_str(),
            text.as_str(),
            "{table} as a reader prints it"
        );
    }
    texts
}

#[test]
fn every_declaration_of_a_consumer_is_accepted_and_printed_back_as_written() {
    let (first, second) = consumer_schema();
    let own = |statements: &[String]| statements.iter().filter(|sql| table_of(sql).1).count();
    // The fixture holds 93 table texts, 6 of them second texts, and 25 index texts.
    assert_eq!((own(&first), first.len() - own(&first)), (87, 25));
    assert_eq!((own(&second), second.len()), (6, 6));
    let texts = assert_declared_and_printed_back("consumer-schema", &first);
    // These declarations occupy 61,474 stored schema bytes (the performance fixture too).
    // The helper reads every declaration in a stand-alone session at the default limit.
    assert_eq!(texts.len(), 87);
}

#[test]
fn a_second_text_for_a_consumers_table_is_accepted_in_a_store_of_its_own() {
    let (first, second) = consumer_schema();
    for (number, sql) in second.iter().enumerate() {
        // The tables the text references, and the ones those reference, as first declared.
        let mut wanted = referenced(sql);
        loop {
            let before = wanted.len();
            for parent in &first {
                let (table, own) = table_of(parent);
                if own && wanted.contains(&table) {
                    wanted.extend(referenced(parent));
                }
            }
            if wanted.len() == before {
                break;
            }
        }
        let mut store: Vec<String> = first
            .iter()
            .filter(|parent| {
                let (table, own) = table_of(parent);
                own && wanted.contains(&table)
            })
            .cloned()
            .collect();
        store.push(sql.clone());
        let test = format!("consumer-schema-second-{number}");
        let texts = assert_declared_and_printed_back(&test, &store);
        assert!(texts.contains_key(&table_of(sql).0));
    }
}

/// Every clause a table and an index may declare that the consumer's schema does not hold, and
/// some it does, each on a table that says little else.
const EVERY_CLAUSE: &[&str] = &[
    "CREATE TABLE contexts (id UUID PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
    "CREATE TABLE acl_grants (id UUID PRIMARY KEY, issuer TEXT, subject TEXT, \
     acl_id UUID)",
    "CREATE TABLE projects (id UUID PRIMARY KEY, \
     context_id UUID CONTEXT_ID NOT NULL REFERENCES contexts(id), \
     context_name TEXT REFERENCES contexts(name), name TEXT NOT NULL IMMUTABLE, \
     scope TEXT SCOPE_LABEL ('public', 'internal'), \
     acl_id UUID ACL REFERENCES acl_grants(acl_id), made_at TXID, \
     doc JSON NOT NULL DEFAULT '{}', tags JSON DEFAULT '[]', note TEXT DEFAULT '', \
     open BOOLEAN NOT NULL DEFAULT true, shut BOOLEAN DEFAULT false, UNIQUE (context_id, id)) \
     RETAIN 48 HOURS SYNC SAFE HISTORY ALL SYNC TWO WAY SYNC CONFLICT KEEP FIRST",
    "CREATE INDEX projects_by_name ON projects (name DESC, id)",
    "CREATE INDEX projects_by_kind ON projects ((doc -> 'kind'))",
    "CREATE INDEX projects_by_owner ON projects ((doc -> 'owner' -> 'name'))",
    "CREATE INDEX projects_words ON projects USING words (note) WITH (language = 'english')",
    "CREATE INDEX projects_name_words ON projects USING words (name)",
    "CREATE TABLE memos (id INTEGER PRIMARY KEY, \
     scope TEXT SCOPE_LABEL_READ ('reader', 'writer') WRITE ('writer'), body TEXT) \
     SYNC PULL ONLY SYNC CONFLICT KEEP LATEST HISTORY CURRENT ONLY RETAIN 90 SECONDS",
    "CREATE TABLE plans (id UUID PRIMARY KEY, name TEXT NOT NULL)",
    "CREATE TABLE steps (id UUID PRIMARY KEY, description TEXT NOT NULL, status TEXT NOT NULL, \
     confidence REAL, created_at TIMESTAMP DEFAULT NOW(), \
     plan_id UUID REFERENCES plans(id) ON STATE archived PROPAGATE SET invalidated, \
     tenant TEXT NOT NULL, embedding VECTOR(4) PARTITION_KEY (tenant) SEARCH_MODE INDEXED) \
     STATE MACHINE (status: active -> [invalidated, superseded]) \
     PROPAGATE ON EDGE CITES INCOMING STATE invalidated SET invalidated \
     PROPAGATE ON STATE invalidated EXCLUDE VECTOR \
     PROPAGATE ON STATE superseded EXCLUDE VECTOR",
    "CREATE TABLE reviews (id UUID PRIMARY KEY, status TEXT NOT NULL, \
     plan_id UUID REFERENCES plans(id) ON STATE archived PROPAGATE SET stale MAX DEPTH 2 \
     ABORT ON FAILURE) STATE MACHINE (status: open -> [stale], stale -> [closed]) \
     PROPAGATE ON EDGE CITES OUTGOING STATE stale SET stale MAX DEPTH 3 ABORT ON FAILURE \
     PROPAGATE ON EDGE BLOCKS BOTH STATE stale SET stale",
    "CREATE TABLE tasks (id UUID PRIMARY KEY, context_id UUID NOT NULL, \
     project_id UUID NOT NULL, \
     FOREIGN KEY (context_id, project_id) REFERENCES projects(context_id, id))",
    "CREATE TABLE cited (id UUID PRIMARY KEY, plan_id UUID REFERENCES plans(id), \
     FOREIGN KEY (plan_id) REFERENCES reviews(id))",
    "CREATE TABLE task_results (id UUID PRIMARY KEY, task_id UUID NOT NULL, \
     success BOOLEAN NOT NULL)",
    "CREATE INDEX task_results_task_id_idx ON task_results (task_id)",
    "CREATE TABLE ranked (id UUID PRIMARY KEY, description TEXT NOT NULL, confidence REAL, \
     embedding VECTOR(4) RANK_POLICY (JOIN task_results ON task_id, \
     FORMULA 'coalesce({confidence}, 1.0) * coalesce({success}, 1.0)', \
     SORT_KEY effective_confidence))",
    "CREATE TABLE defaults (id INTEGER PRIMARY KEY, a TEXT DEFAULT NULL, b REAL DEFAULT 0.0, \
     c INTEGER DEFAULT -1, d REAL DEFAULT -2.5, e TEXT DEFAULT 'it''s', f BOOLEAN DEFAULT TRUE)",
    "CREATE TABLE made_ids (id UUID PRIMARY KEY DEFAULT uuidv7(), name TEXT DEFAULT uuidv7())",
    "CREATE TABLE one_key (a INTEGER, b TEXT, PRIMARY KEY (a))",
    "CREATE TABLE two_keys (a INTEGER NOT NULL, b TEXT NOT NULL, c TEXT, PRIMARY KEY (b, a))",
    "CREATE TABLE no_key (line TEXT NOT NULL) SYNC OFF",
    "CREATE TABLE links (id UUID PRIMARY KEY, source_id UUID NOT NULL, target_id UUID NOT NULL, \
     edge_type TEXT NOT NULL) DAG('DEPENDS_ON', 'BASED_ON')",
    "CREATE TABLE counted (id UUID PRIMARY KEY, context_id UUID NOT NULL, \
     connector_id TEXT NOT NULL, UNIQUE (context_id, id), \
     UNIQUE (context_id, connector_id, id)) \
     MAINTAIN COUNT (context_id), (context_id, connector_id)",
    "CREATE TABLE counted_all (id INTEGER PRIMARY KEY, kind TEXT, UNIQUE (kind, id)) \
     MAINTAIN COUNT ALL PREFIXES",
    "CREATE TABLE counted_none (id INTEGER PRIMARY KEY, kind TEXT) MAINTAIN COUNT NONE",
    "CREATE TABLE delivered (id INTEGER PRIMARY KEY) SYNC PUSH ONLY SYNC CONFLICT KEEP FIRST \
     IMMUTABLE DELIVERY MANIFEST OVER delivered_parts, delivered_marks \
     EDGE DISCARD AFTER OUTCOME",
    "CREATE TABLE discard_never (id INTEGER PRIMARY KEY) SYNC PUSH ONLY \
     SYNC CONFLICT KEEP FIRST IMMUTABLE DELIVERY MANIFEST OVER discard_parts EDGE DISCARD NEVER",
    "CREATE TABLE discard_always (id INTEGER PRIMARY KEY) SYNC PUSH ONLY \
     SYNC CONFLICT KEEP FIRST IMMUTABLE EDGE DISCARD ALWAYS",
    "CREATE TABLE kept_minutes (id INTEGER PRIMARY KEY) RETAIN 30 MINUTES",
    "CREATE TABLE kept_days (id INTEGER PRIMARY KEY) RETAIN 7 DAYS SYNC OFF",
    "CREATE TABLE current_local (id TEXT PRIMARY KEY, state TEXT NOT NULL) \
     RETAIN 2 DAYS HISTORY CURRENT ONLY SYNC OFF",
    "CREATE TABLE order_a (id INTEGER PRIMARY KEY, body TEXT) \
     IMMUTABLE SYNC OFF SYNC CONFLICT KEEP FIRST MAINTAIN COUNT NONE",
    "CREATE TABLE order_b (id INTEGER PRIMARY KEY, body TEXT) \
     MAINTAIN COUNT NONE SYNC CONFLICT KEEP FIRST SYNC OFF IMMUTABLE",
    "CREATE TABLE \"Mixed Case\" (\"Id\" INTEGER PRIMARY KEY, \"two words\" TEXT)",
    "CREATE TABLE Folded (Id INTEGER PRIMARY KEY, Name TEXT)",
    "CREATE INDEX Folded_By_Name ON Folded (Name)",
];

#[test]
fn every_clause_a_table_may_declare_is_printed_back_and_declares_the_same_table_again() {
    // The fixture's reader of names knows plain lower-case names, so the two tables that are
    // written in other letters are declared here under the names they are stored by.
    let statements: Vec<String> = EVERY_CLAUSE
        .iter()
        .map(|sql| {
            sql.replace("\"Mixed Case\"", "mixed_case")
                .replace("Folded_By_Name ON Folded", "folded_by_name ON folded")
                .replace("TABLE Folded", "TABLE folded")
        })
        .collect();
    let texts = assert_declared_and_printed_back("every-clause", &statements);

    // Options written in two orders are printed in one.
    assert_eq!(
        texts["order_a"].replace("order_a", "order"),
        texts["order_b"].replace("order_b", "order")
    );
    // A default is printed as its value, in the engine's spelling.
    let projects = &texts["projects"];
    for default in [
        "doc JSON NOT NULL DEFAULT '{}'",
        "tags JSON DEFAULT '[]'",
        "note TEXT DEFAULT ''",
        "open BOOLEAN NOT NULL DEFAULT TRUE",
        "shut BOOLEAN DEFAULT FALSE",
    ] {
        assert!(projects.contains(default), "no `{default}` in:\n{projects}");
    }
    let made = &texts["made_ids"];
    assert!(
        made.contains("id UUID PRIMARY KEY DEFAULT uuidv7()"),
        "a user who prints his table reads the default he wrote:\n{made}"
    );
    // How long rows are kept is printed in the unit its author wrote.
    assert!(projects.contains("RETAIN 48 HOURS SYNC SAFE"), "{projects}");
    assert!(
        texts["memos"].contains("RETAIN 90 SECONDS"),
        "{}",
        texts["memos"]
    );
    // A VECTOR column's clauses come in one order, the limit on partitions with its number
    // though its author wrote none.
    let steps = &texts["steps"];
    let clauses =
        "embedding VECTOR(4) PARTITION_KEY (tenant) MAX_PARTITIONS 256 SEARCH_MODE INDEXED";
    assert!(steps.contains(clauses), "no `{clauses}` in:\n{steps}");
    // A table that declares none of these says none of them, whatever the table beside it
    // declares.
    assert_eq!(
        texts["plans"],
        "CREATE TABLE plans (\n  id UUID PRIMARY KEY,\n  name TEXT NOT NULL\n);\n"
    );
    // The engine's own indexes are never printed: the ones behind a key, a UNIQUE rule and a
    // reference, and the two of a table of edges.
    for (table, text) in &texts {
        assert!(
            !text.contains("__"),
            "{table} prints an index of the engine:\n{text}"
        );
    }
}

#[test]
fn a_name_without_quotes_is_stored_in_lower_case_and_a_quoted_name_as_written() {
    let folder = support::folder("declared-names");
    let db = support::open(&folder);
    let sql = "CREATE TABLE keyless (body TEXT) RETAIN 7 DAYS SYNC SAFE";
    assert!(matches!(
        support::refusal(&db, sql),
        Error::SyncSafeWithoutKey { .. }
    ));
    assert!(db.table_meta("keyless").is_err());
    declare(&db, EVERY_CLAUSE.iter().rev().take(3).rev());
    assert_eq!(support::names(&db), ["Mixed Case", "folded"]);
    assert_eq!(
        printed(&db, "folded"),
        "CREATE TABLE folded (\n  id INTEGER PRIMARY KEY,\n  name TEXT\n);\n\
         CREATE INDEX folded_by_name ON folded (name);\n"
    );
    assert_eq!(
        printed(&db, "Mixed Case"),
        "CREATE TABLE \"Mixed Case\" (\n  \"Id\" INTEGER PRIMARY KEY,\n  \"two words\" TEXT\n);\n"
    );
    // The printed texts declare the same two tables in an empty store.
    support::assert_roundtrips("declared-names", &db, &["Mixed Case", "folded"]);
    // The table is found by its stored name alone.
    for missing in ["Folded", "FOLDED", "mixed case"] {
        assert!(
            matches!(db.declaration(missing), Err(Error::TableNotFound { name }) if name == missing),
            "{missing}"
        );
    }
    // Every spelling without quotes is the one table, and a refusal names it as it is stored.
    match support::refusal(&db, "CREATE TABLE FOLDED (id INTEGER PRIMARY KEY)") {
        Error::TableExists { table } => assert_eq!(table, "folded"),
        other => panic!("a second declaration of folded was refused as {other:?}"),
    }
    match support::refusal(&db, "SELECT Nope FROM Folded") {
        Error::ColumnNotFound { table, column } => {
            assert_eq!((table.as_str(), column.as_str()), ("folded", "nope"));
        }
        other => panic!("a column folded does not have was refused as {other:?}"),
    }
    let error = support::refusal(&db, "CREATE INDEX FOLDED_BY_NAME ON folded (id)");
    let words = "duplicate index: folded.folded_by_name; drop it first, or choose another name";
    assert_eq!(error.to_string(), words);
    match error {
        Error::DuplicateIndex { table, index } => {
            assert_eq!(
                (table.as_str(), index.as_str()),
                ("folded", "folded_by_name")
            );
        }
        other => panic!("a second index of the name was refused as {other:?}"),
    }
    let long = "n".repeat(63);
    support::run(
        &db,
        &format!("CREATE TABLE {long} (id INTEGER PRIMARY KEY)"),
    );
    for name in 'a'..='z' {
        support::run(&db, &format!("CREATE INDEX {name} ON {long} (id)"));
    }
    let before = support::used(&db);
    let declaration = db.declaration(&long).unwrap();
    assert_eq!(declaration.matches(&long).count(), 27);
    assert_eq!(support::used(&db) - before, declaration.capacity());
}

#[test]
fn a_store_of_earlier_declarations_is_printed_as_it_was() {
    let folder = support::folder("earlier-declarations");
    let db = support::open(&folder);
    declare(
        &db,
        [
            "CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, \
             title TEXT NOT NULL DEFAULT 'it''s', body TEXT DEFAULT NULL, \
             stars INTEGER DEFAULT 3, slug TEXT UNIQUE, \
             \"made at\" TIMESTAMP NOT NULL DEFAULT NOW(), score REAL DEFAULT -2.0, \
             kept BOOLEAN DEFAULT TRUE, tenant TEXT NOT NULL, \
             embedding VECTOR(384) PARTITION_KEY (tenant) SEARCH_MODE EXACT, \
             plain VECTOR(3), UNIQUE (title, stars))",
            "CREATE INDEX by_stars ON notes (stars DESC, \"made at\" ASC)",
            "CREATE INDEX by_body ON notes (body)",
            // A taken name with IF NOT EXISTS declares nothing.
            "CREATE TABLE IF NOT EXISTS notes (id UUID PRIMARY KEY)",
        ],
    );
    let text = "\
CREATE TABLE notes (
  id INTEGER PRIMARY KEY,
  title TEXT NOT NULL DEFAULT 'it''s',
  body TEXT DEFAULT NULL,
  stars INTEGER DEFAULT 3,
  slug TEXT UNIQUE,
  \"made at\" TIMESTAMP NOT NULL DEFAULT NOW(),
  score REAL DEFAULT -2.0,
  kept BOOLEAN DEFAULT TRUE,
  tenant TEXT NOT NULL,
  embedding VECTOR(384) PARTITION_KEY (tenant) MAX_PARTITIONS 256 SEARCH_MODE EXACT,
  plain VECTOR(3),
  UNIQUE (title, stars)
);
CREATE INDEX by_stars ON notes (stars DESC, \"made at\");
CREATE INDEX by_body ON notes (body);
";
    assert_eq!(printed(&db, "notes"), text);
    let db = support::reopen(db, &folder);
    assert_eq!(printed(&db, "notes"), text, "after close and open");
}

#[test]
fn a_rank_policy_finds_the_column_it_joins_by_one_rule_or_is_refused() {
    let folder = support::folder("rank-policy-join");
    let db = support::open(&folder);
    declare(
        &db,
        [
            "CREATE TABLE results (id UUID PRIMARY KEY, score REAL, label TEXT, task_id UUID, j JSON, v VECTOR(2))",
            "CREATE INDEX results_by_task ON results (task_id)",
            "CREATE TABLE categories (id UUID PRIMARY KEY, score REAL)",
            "CREATE TABLE movies (id UUID PRIMARY KEY, score REAL)",
            "CREATE TABLE ies (id UUID PRIMARY KEY, score REAL)",
        ],
    );
    let policy = |join: &str, formula: &str| {
        format!(
            "embedding VECTOR(4) RANK_POLICY (JOIN {join}, FORMULA '{formula}', SORT_KEY by_score)"
        )
    };
    let by_key = policy("results ON id", "coalesce({score}, 1.0)");
    let by_category = policy("categories ON id", "coalesce({score}, 1.0)");

    // Joined by the joined table's key: the anchor's column named for the joined table, in the
    // singular or as it is; then the anchor's column of the same name. Joined by another
    // column: the anchor's column of the same name. The column found is the one the policy
    // reads, so it is the one that may not be dropped; the column beside it may.
    for (table, join, anchor) in [
        ("singular", "results ON id", "result_id"),
        ("categorized", "categories ON id", "category_id"),
        ("screenings", "movies ON id", "movie_id"),
        ("short_name", "ies ON id", "ie_id"),
        ("whole", "results ON id", "results_id"),
        ("named", "results ON task_id", "task_id"),
    ] {
        let other = match anchor {
            "category_id" => "categorie_id",
            "ie_id" => "y_id",
            _ => "other",
        };
        let rank = policy(join, "coalesce({score}, 1.0)");
        let columns = format!("id UUID PRIMARY KEY, {anchor} UUID, {other} UUID, {rank}");
        let create = format!("CREATE TABLE {table} ({columns})");
        let (name, meta) = Database::declared_table(&create).unwrap();
        assert_eq!(name, table);
        assert_eq!(meta.vectors.len(), 1);
        support::run(&db, &create);
        match support::refusal(&db, &format!("ALTER TABLE {table} DROP COLUMN {anchor}")) {
            Error::DropBlockedByRankPolicy {
                table: of,
                column,
                policy,
                index,
            } => {
                // The policy is named by its sort key and the vector column that declares it,
                // so the user can find where it goes away: with that column or table.
                assert_eq!(of, table);
                assert_eq!(column, anchor);
                assert_eq!(policy, "by_score");
                assert_eq!(index.to_string(), format!("{table}.embedding"));
            }
            other => panic!("dropping {table}.{anchor} was refused as {other:?}"),
        }
        support::run(&db, &format!("ALTER TABLE {table} DROP COLUMN {other}"));
    }

    // An `id` on both sides of the join is ambiguous in a formula, in a pair of tables whose
    // ids are numbers.
    support::run(&db, "CREATE TABLE counted (id INTEGER PRIMARY KEY, n REAL)");
    let sql = format!(
        "CREATE TABLE ambiguous (id INTEGER PRIMARY KEY, counted_id INTEGER, {})",
        policy("counted ON id", "{id} * 2.0")
    );
    assert!(
        matches!(
            support::refusal(&db, &sql),
            Error::RankPolicyColumnUnclear { .. }
        ),
        "{sql}\nnames an `id` that both tables have"
    );

    // What cannot stand is refused as the policy's own kind, naming the VECTOR column, and
    // declares nothing.
    let tables = support::names(&db);
    let refused = [
        // Two columns the first rule finds.
        format!("id UUID PRIMARY KEY, result_id UUID, results_id UUID, {by_key}"),
        format!("id UUID PRIMARY KEY, category_id UUID, categories_id UUID, {by_category}"),
    ];
    let formulas = [
        // A table, and a column, that are not there; a column no index leads with.
        ("nowhere ON id", "1.0"),
        ("results ON nope", "1.0"),
        ("results ON label", "1.0"),
        // A formula over a column that is no number, over one that is not there, and one that
        // does not read.
        ("results ON id", "coalesce({label}, 1.0)"),
        ("results ON id", "coalesce({nope}, 1.0)"),
        ("results ON id", "coalesce({score}, "),
        // A formula outside the documented grammar (`{column}`, `{vector_score}`, numbers,
        // `+`, `*`, parentheses, `coalesce(expr, literal)`): subtraction, division, a function
        // call, a name without braces; a trailing operator; a brace never closed; a dotted
        // reference; a column as the second value of `coalesce`; a minus sign; two values and
        // no operator; a subquery.
        ("results ON id", "{score} - 1.0"),
        ("results ON id", "{score} / 2.0"),
        ("results ON id", "{score} * NOW()"),
        ("results ON id", "{score} * score"),
        ("results ON id", "({score} + )"),
        ("results ON id", "{score + {score}"),
        ("results ON id", "{results.score}"),
        ("results ON id", "coalesce({score}, {score})"),
        ("results ON id", "{score} {score}"),
        ("results ON id", "{score} * (SELECT 1)"),
        ("results ON id", "min({score}, 1.0)"),
        ("results ON id", "max({score}, 1.0)"),
        ("results ON id", "clamp({score}, 0.0, 1.0)"),
        ("results ON id", "{score} * decay({score})"),
        ("results ON id", "CASE WHEN {score} > 1 THEN 1 ELSE 0 END"),
        ("results ON id", "{j}"),
        ("results ON id", "{v}"),
    ];
    let refused = refused.into_iter().chain(
        formulas.map(|(join, formula)| format!("id UUID PRIMARY KEY, {}", policy(join, formula))),
    );
    for columns in refused {
        let sql = format!("CREATE TABLE ranked ({columns})");
        let error = support::refusal(&db, &sql);
        let reason = error.message();
        match error {
            Error::RankPolicyTableNotFound { index, .. }
            | Error::RankPolicyColumnNotFound { index, .. }
            | Error::RankPolicyNotIndexed { index, .. }
            | Error::RankPolicyJoinUnclear { index, .. }
            | Error::RankPolicyFormula { index, .. }
            | Error::RankPolicyColumnUnclear { index, .. }
            | Error::RankPolicyColumnNotNumeric { index, .. } => {
                assert_eq!(
                    (index.table.as_str(), index.column.as_str()),
                    ("ranked", "embedding")
                );
                assert!(!reason.is_empty(), "{sql}");
            }
            other => panic!("{sql}\nwas refused as {other:?}"),
        }
        assert_eq!(support::names(&db), tables, "after {sql}");
    }

    // Formulas that stand: `{vector_score}` beside `*` and a joined column; `coalesce` is a
    // function, so a column that is named coalesce is not read by the policy and may be dropped;
    // a column read through parentheses and `coalesce` is still read; capitals, a whole number
    // and a number with an exponent (README: `5e2` is a number) are read.
    support::run(&db, "CREATE TABLE lone (id UUID PRIMARY KEY, score REAL)");
    for (table, columns, join, formula) in [
        (
            "scored",
            "result_id UUID, coalesce REAL",
            "results",
            "coalesce({score}, 1.0)",
        ),
        (
            "nested",
            "lone_id UUID",
            "lone",
            "({vector_score} + 1) * coalesce({score}, 0.5)",
        ),
        ("capitals", "lone_id UUID", "lone", "COALESCE({score}, 1)"),
        ("exponent", "lone_id UUID", "lone", "{score} * 1e1"),
    ] {
        let sql = format!(
            "CREATE TABLE {table} (id UUID PRIMARY KEY, {columns}, {})",
            policy(&format!("{join} ON id"), formula)
        );
        support::run(&db, &sql);
        assert!(
            printed(&db, table).contains(formula),
            "{table} prints its formula as written"
        );
        if table == "nested" {
            // Read through the parentheses and the `coalesce`, so `score` may not be dropped
            // from the table it is joined from.
            match support::refusal(&db, "ALTER TABLE lone DROP COLUMN score") {
                Error::DropBlockedByRankPolicy { table, column, .. } => {
                    assert_eq!((table.as_str(), column.as_str()), ("lone", "score"));
                }
                other => panic!("dropping lone.score was refused as {other:?}"),
            }
        }
    }
    support::run(&db, "ALTER TABLE scored DROP COLUMN coalesce");
}

#[test]
fn a_retain_unit_without_its_s_is_saved_as_the_same_unit() {
    let db = support::open(&support::folder("retain-unit"));
    for unit in ["SECOND", "MINUTE", "HOUR", "DAY"] {
        let table = format!("by_{unit}").to_lowercase();
        let create = format!("CREATE TABLE {table} (id INT PRIMARY KEY) RETAIN 1 {unit}");
        support::run(&db, &create);
        let expected = format!("RETAIN 1 {unit}S");
        let saved = db.declaration(&table).unwrap();
        assert!(saved.contains(&expected), "{saved}");
        support::run(&db, &format!("ALTER TABLE {table} SET RETAIN 2 {unit}S"));
        support::run(&db, &format!("ALTER TABLE {table} SET RETAIN 1 {unit}"));
        assert_eq!(db.declaration(&table).unwrap().as_str(), saved.as_str());
    }
}
