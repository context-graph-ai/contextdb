//! Who may see and write a row. A handle narrowed to Contexts, to scope labels or to a principal
//! reads the rows it may and no others, and changes none it may not see. A row it may not see is
//! not there for it, also when it names the row by its key: no answer, count, search, plan or
//! refusal tells of it. A row it writes outside its reach is refused.

mod support;

use std::collections::HashMap;

use contextdb::{Database, Error, Principal, ScopedDatabase, Uuid, Value, params};

use support::{GRANTS, Run, acl, agent, context, context_set, grant, human, ids, in_contexts};
use support::{label_set, named, with_labels};

include!("visibility/grants_and_contexts.rs");

include!("visibility/hidden_rows.rs");

// ---- one world under each rule, and what is done to the rows it hides ----

type Sections = HashMap<String, Vec<String>>;

/// The steps done to rows a handle may not see, by the sections of the world that do them.
const STEPS: [&str; 6] = [
    "hidden rows added",
    "seal",
    "build",
    "hidden rows changed",
    "hidden rows taken away",
    "build",
];

/// The sections of `tests/fixtures/narrowed.sql` under this rule: each a list of statements,
/// with `{reach}`, `{own}` and `{hid}` put in.
fn world(gate: Gate) -> Sections {
    let literal = |seen| match gate.reach(seen) {
        Value::Uuid(id) => format!("'{id}'"),
        Value::Text(text) => format!("'{text}'"),
        other => unreachable!("{other:?}"),
    };
    let (mut sections, mut at) = (Sections::new(), "");
    for line in include_str!("fixtures/narrowed.sql").lines().chain([
        "## world",
        "DELETE FROM vo WHERE id >= 100",
        "INSERT INTO vo VALUES (3, {own}, [0.0, 0.0, 1.0])",
        "CREATE INDEX vo_reach ON vo (reach)",
        "## reads",
        "SELECT id FROM vo WHERE id >= 100 ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR AUTO LIMIT 2",
        "SELECT id FROM vo WHERE id >= 100 ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR INDEXED LIMIT 2",
        "SELECT id FROM vo WHERE reach > {own} ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR AUTO LIMIT 2",
        "SELECT id FROM vo WHERE reach > {own} ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR INDEXED LIMIT 2",
        "SELECT id FROM vo WHERE id IN (1, 100) ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 2",
        "SELECT id FROM vo WHERE reach = {own} ORDER BY v <=> [1.0, 0.0, 0.0] LIMIT 3",
        "## hidden rows added",
        "INSERT INTO vo VALUES (100, {hid}, [1.0, 0.0, 0.0]), (101, {hid}, [1.0, 0.0, 0.0]), (102, {hid}, [1.0, 0.0, 0.0])",
    ]) {
        if let Some(name) = line.strip_prefix("## ") {
            at = name;
        } else if !line.starts_with('#') {
            let sql = line
                .replace("{reach}", gate.column())
                .replace("{own}", &literal(true));
            let sql = sql.replace("{hid}", &literal(false));
            sections.entry(at.to_owned()).or_default().push(sql);
        }
    }
    sections
}

/// Everything a handle is told by the world's reads, asked plainly and through EXPLAIN, and by
/// its writes, each rolled back. `leaks` gets every EXPLAIN that holds one of `words.1`.
fn told(
    on: &ScopedDatabase,
    world: &Sections,
    words: &[Vec<String>; 2],
    leaks: &mut Vec<String>,
) -> Vec<String> {
    let empty = support::ids(on, "SELECT id FROM vo ORDER BY id").is_empty();
    let mut told = Vec::new();
    let session = on.read_session(Default::default()).unwrap();
    assert_eq!(
        support::run(&session, "SHOW MEMORY_LIMIT").peak_bytes(),
        None
    );
    for sql in ["SHOW VECTOR_INDEXES", "SHOW VECTOR_PARTITIONS"] {
        let r = session.execute(sql, &params! {});
        assert!(matches!(r, Err(Error::AdminRequired { .. })), "{r:?}");
    }
    for sql in &world["reads"] {
        let plan = on.explain(sql);
        assert!(
            plan.is_ok() || sql.contains("INDEXED"),
            "{sql} is explained"
        );
        let text = match plan {
            Ok(text) => text.to_string(),
            Err(refusal) => said(Err(refusal), sql, &words[0], leaks),
        };
        assert!(!text.is_empty(), "{sql} is told something");
        for word in words[1].iter().filter(|word| text.contains(*word)) {
            leaks.push(format!("{sql}\nis explained with `{word}`:\n{text}"));
        }
        let result = on.execute(sql, &params! {});
        let refusal = match &result {
            Err(error @ Error::VectorIndexedNarrowed { .. }) => vec![
                format!("refusal: {}", error.message()),
                "help: use EXACT or AUTO".to_string(),
            ],
            _ => Vec::new(),
        };
        let lines: Vec<_> = text
            .lines()
            .map(str::trim)
            .filter(|s| s.starts_with("refusal:") || s.starts_with("help:"))
            .collect();
        assert_eq!(lines, refusal.as_slice(), "{sql}\n{text}");
        told.push(format!("{sql}\n{text}"));
        if sql.contains("FROM vo ")
            && (sql.contains("WHERE id IN (1, 100)") || sql.contains("WHERE reach ="))
        {
            let rows = result.as_ref().unwrap().rows();
            let keys = vec![vec![Value::Int64(1)]; usize::from(!empty)];
            if sql.contains("WHERE id IN") {
                assert_eq!(rows, keys);
            } else {
                assert_eq!(rows.len(), if empty { 0 } else { 3 });
            }
        }
        let answer = said(result, sql, &words[0], leaks);
        told.push(format!("{sql}\n{answer}"));
    }
    for sql in &world["writes"] {
        let tx = on.transaction().expect("begin");
        let answer = said(tx.execute(sql, &params! {}), sql, &words[0], leaks);
        told.push(format!("{sql}\n{answer}"));
        tx.rollback();
    }
    told
}

/// The `Debug` of a result, or a refusal's `Debug` and words. `leaks` gets a refusal that holds
/// a digit (no name in the world has one: it is a key, a count or an id) or one of `hidden`.
fn said(
    answer: contextdb::Result<contextdb::QueryResult>,
    sql: &str,
    hidden: &[String],
    leaks: &mut Vec<String>,
) -> String {
    let refusal = match answer {
        Ok(result) => return format!("{result:?}"),
        Err(refusal) => refusal,
    };
    let words = format!("{refusal:?} {refusal}");
    if words.contains(|c: char| c.is_ascii_digit()) || hidden.iter().any(|w| words.contains(w)) {
        leaks.push(format!(
            "{sql}\nwas refused with a digit or a hidden word: {words}"
        ));
    }
    words
}

#[test]
fn a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see() {
    let (mut leaks, mut moved) = (Vec::new(), Vec::new());
    for gate in Gate::ALL {
        let world = world(gate);
        let db = support::open(&support::folder(&format!("narrowed-world-{gate:?}")));
        if let Gate::Grant = gate {
            support::run(&db, GRANTS);
            grant(&db, 1, "agent", "report-reader", acl(1));
            grant(&db, 2, "human", "someone-else", acl(2));
        }
        world["world"]
            .iter()
            .for_each(|sql| drop(support::run(&db, sql)));
        let _ = support::cycle(&db);
        // The rule's handle, and for Contexts one given none as well.
        let mut handles = vec![gate.handle(&db)];
        handles.extend(matches!(gate, Gate::Context).then(|| in_contexts(&db, &[])));
        let id = match gate.reach(false) {
            Value::Uuid(id) => id.to_string(),
            Value::Text(label) => label,
            other => unreachable!("{other:?}"),
        };
        // A refusal names no hidden value. An EXPLAIN says no key, route or index-dependent refusal, no hidden
        // id, and neither the 140 rows of `vd` there are nor the 137 the handle may not see.
        let refusal = ["secret", "shut", "internal", "someone-else", &id];
        let explain = ["key:", "route:", "_cost:", &id, "140", "137"];
        let words = [
            refusal.map(String::from).to_vec(),
            explain.map(String::from).to_vec(),
        ];
        for table in ["vm", "vd", "vo"] {
            let sql = format!(
                "SELECT id FROM {table} ORDER BY v <=> [1.0, 0.0, 0.0] USE VECTOR INDEXED LIMIT 2"
            );
            let answer = gate.handle(&db).execute(&sql, &params! {});
            if table == "vo" && matches!(gate, Gate::Context) {
                assert_eq!(ids(&gate.handle(&db), &sql), [1, 2]);
            } else if !format!("{answer:?}").starts_with("Err(VectorIndexedNarrowed") {
                leaks.push(format!(
                    "{gate:?}, {table}: expected VectorIndexedNarrowed, got {answer:?}"
                ));
            }
        }
        let before: Vec<_> = handles
            .iter()
            .map(|on| told(on, &world, &words, &mut leaks))
            .collect();
        for step in STEPS {
            match step {
                "seal" => drop(support::cycle(&db)),
                "build" => drop(support::maintenance(&db)),
                _ => world[step]
                    .iter()
                    .for_each(|sql| drop(support::run(&db, sql))),
            }
            for (on, before) in handles.iter().zip(&before) {
                let now = told(on, &world, &words, &mut Vec::new());
                let pairs = before.iter().zip(now).filter(|(was, now)| *was != now);
                moved.extend(
                    pairs.map(|(was, now)| format!("{gate:?} after {step}:\n{was}\n{now}")),
                );
            }
        }
        // Hidden rows fill both partitions: a third key is refused alike, naming nothing hidden.
        let limit = &world["limit"][0];
        let full = |on: &dyn Run| on.run(limit, &params! {}).unwrap_err();
        let (narrowed, plain) = (full(&handles[0]), full(&db));
        assert!(matches!(
            narrowed,
            Error::VectorPartitionLimitExceeded { .. }
        ));
        assert_eq!(format!("{narrowed:?}"), format!("{plain:?}"));
        assert!(!format!("{narrowed:?}").contains(&id), "{gate:?}");
        let empty = in_contexts(&db, &[])
            .read_session(contextdb::ReadLimits::default())
            .unwrap();
        let shown = ["SHOW VECTOR_INDEXES", "SHOW VECTOR_PARTITIONS"]
            .map(|sql| empty.execute(sql, &params! {}));
        assert!(
            shown
                .iter()
                .all(|result| matches!(result, Err(Error::AdminRequired { .. })))
        );
        for on in &handles {
            for sql in ["SELECT id FROM vm", "SHOW MEMORY_LIMIT"] {
                let answer = on.execute(sql, &params! {}).expect("narrowed statement");
                assert_eq!(answer.peak_bytes(), None, "{gate:?}: {sql}");
                if sql == "SHOW MEMORY_LIMIT" {
                    let limit = Value::Int64(support::limit_bytes(&db) as i64);
                    assert_eq!(answer.rows()[0][0], limit);
                }
            }
        }
    }
    assert!(
        leaks.is_empty() && moved.is_empty(),
        "told of rows it may not see:\n\n{}\n\nchanged by what was done to them:\n\n{}",
        leaks.join("\n\n"),
        moved.join("\n\n")
    );
}

include!("visibility/labels_and_writes.rs");

include!("visibility/bounds_and_query_forms.rs");

include!("visibility/never_written.rs");
