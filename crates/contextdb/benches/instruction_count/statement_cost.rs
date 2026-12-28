//! Runs one statement of a fixed list, so that the processor instructions it takes can be counted
//! before and after a change. `scripts/statement-cost.sh` does the counting and refuses a rise of
//! more than 2%; the `instruction-count` job of ci.yml runs it.
//!
//! - `statement_cost build <folder>` makes the stores the statements run on.
//! - `statement_cost <statement> <folder> <n>` opens its store and runs the statement `n` times.
//!   A run of 0 times is what the opening costs.
//!
//! It prints nothing and reads no clock.

#[path = "../support/mod.rs"]
pub mod support;

use std::path::Path;

use contextdb::{CloseError, Database, DatabaseOpenOptions, Uuid, params};
use support::Fallible;
use support::events::{CHANGE_NOTE, INSERT_NOTE, connect, note, notes, route};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

struct ExpiryClock;

impl contextdb::Clock for ExpiryClock {
    fn now(&self) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(100)
    }
}

fn statement_options(fixed_clock: bool) -> DatabaseOpenOptions {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    options.clock = fixed_clock.then_some(std::sync::Arc::new(ExpiryClock));
    options
}

/// A fixed consumer store, built outside the instruction counter.
fn statement_store(folder: &Path) -> Fallible<()> {
    support::must_be_empty(folder);
    let db = Database::open(folder)?;
    let fixture = include_str!("../../tests/fixtures/consumer_schema.sql");
    for sql in fixture
        .split("\n-- Second texts")
        .next()
        .unwrap()
        .lines()
        .filter(|s| s.starts_with("CREATE "))
    {
        db.execute(sql, &params! {})?;
    }
    for c in 1..=2_u128 {
        let values = params! { "c" => Uuid::from_u128(c), "name" => format!("context-{c}"), "at" => contextdb::Value::TxId(db.committed_watermark()?) };
        db.execute(
            "INSERT INTO contexts (id, name, created_at) VALUES ($c, $name, $at)",
            &values,
        )?;
        db.execute("INSERT INTO events (id, context_id, connector_id, adapter_version, anchor_declaration_version, source_instance_ref, session_ref, source_event_key, source_position, seq, content_hash, anchor_count, anchor_set_hash, author, kind, render_role, coverage) VALUES ($c, $c, 'camera', '1', '1', 'source', 'session', 'event', '{}', 1, 'hash', 1, 'hash', 'author', 'text', 'user', 'whole')", &values)?;
    }
    db.execute("INSERT INTO embedding_spaces (embedding_space_id, dimension, metric, created_at) VALUES ('fixed', 768, 'cosine', $at)", &params! { "at" => contextdb::Value::TxId(db.committed_watermark()?) })?;
    for c in 1..=2_u128 {
        db.execute("INSERT INTO event_search_generations (id, context_id, interpretation_snapshot, interpretation_snapshot_sha256, event_count, ordered_source_set_sha256, renderer_id, renderer_version, renderer_profile, embedding_space_id, encoding_profile, state, started_at, last_attempt_token) VALUES ($g, $c, '{}', 'hash', 20000, 'hash', 'fixed', '1', '{}', 'fixed', 'fixed', 'ready', $at, $g)", &params! { "c" => Uuid::from_u128(c), "g" => Uuid::from_u128(100 + c), "at" => contextdb::Value::TxId(db.committed_watermark()?) })?;
    }
    for start in (0..20_000_u128).step_by(500) {
        let tx = db.transaction()?;
        for n in start..start + 500 {
            let c = Uuid::from_u128(1 + n % 2);
            let values = params! { "id" => Uuid::from_u128(1000 + n), "c" => c, "v" => format!("command-{n}"), "n" => n as i64 };
            tx.execute("INSERT INTO event_anchors (id, context_id, event_id, correlation_scope_hash, declaration_version, connector_id, source_instance_ref, session_ref, render_role, key, value, identity_value, original_value) VALUES ($id, $c, $c, 'hash', '1', 'camera', 'source', 'session', 'user', 'command', $v, $v, '{\"payload\":{\"active\":true,\"rank\":42}}')", &values)?;
            // Keep 100 current rows in the searched pair so ten hit reads remain visible.
            let pair = if n < 100 { 1 } else { 2 };
            let vector = if n < 4000 {
                contextdb::Value::Vector(
                    (0..768).map(|at| ((n + at) % 127) as f32 / 127.0).collect(),
                )
            } else {
                contextdb::Value::Null
            };
            tx.execute("INSERT INTO event_search_passages (id, context_id, generation_id, connector_id, session_ref, source_instance_ref, passage_ordinal, first_event_sequence, last_event_sequence, rendered_text, content_sha256, vector_text, dimension, is_current, created_at) VALUES ($id, $c, $g, 'camera', 'session', 'source', $n, $n, $n, 'text', 'hash', $q, 768, TRUE, $at)", &params! { "id" => Uuid::from_u128(1000+n), "c" => Uuid::from_u128(pair), "g" => Uuid::from_u128(100 + pair), "n" => n as i64, "q" => vector, "at" => contextdb::Value::TxId(tx.id()) })?;
        }
        tx.commit()?;
    }
    db.execute("ALTER TABLE event_search_passages SET MAINTAIN COUNT (context_id, generation_id, is_current)", &params! {})?;
    db.close().map_err(CloseError::into_error)?;
    for name in ["insert_one", "event_delivered", "update_by_key"] {
        let db = Database::open_with_options(folder.join(name), statement_options(true))?;
        notes(&db, -10_000..0)?;
        if name == "event_delivered" {
            route(&db, 1)?;
        }
        db.finish_background_work()?;
        db.close().map_err(CloseError::into_error)?;
    }
    let db =
        Database::open_with_options(folder.join("insert_with_trigger"), statement_options(true))?;
    for sql in [
        "CREATE TABLE passages (id INTEGER PRIMARY KEY, body TEXT, embedding VECTOR(768))",
        "CREATE TABLE written (id INTEGER PRIMARY KEY)",
        "CREATE FUNCTION record AS 'INSERT INTO written VALUES ($passages.id)'",
        "CREATE TRIGGER recorded AFTER INSERT ON passages FOR EACH ROW EXECUTE FUNCTION record()",
    ] {
        db.execute(sql, &params! {})?;
    }
    db.finish_background_work()?;
    db.close().map_err(CloseError::into_error)?;
    for (name, rows) in [
        ("vector_purge_small", 2_048),
        ("vector_purge_large", 4_096),
        ("parent_expiry_small", 512),
        ("parent_expiry_large", 1024),
    ] {
        let parent = name.starts_with("parent");
        let db = Database::open_with_options(folder.join(name), statement_options(parent))?;
        let source = [
            "CREATE TABLE removed(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES removed(id), due TIMESTAMP EXPIRES) RETAIN 1 SECONDS\nINSERT INTO removed VALUES($id,NULL,'1970-01-01T00:00:00.001Z')",
            "CREATE TABLE removed(id INTEGER PRIMARY KEY, v VECTOR(1) INDEXING_THRESHOLD 1000000000)\nINSERT INTO removed VALUES($id,[1.0])",
        ][usize::from(!parent)];
        let (ddl, insert) = source.split_once('\n').unwrap();
        db.execute(ddl, &params! {})?;
        let end = rows + i64::from(!parent);
        for first in (0..end).step_by(1024) {
            let tx = db.transaction()?;
            for id in first..(first + 1024).min(end) {
                tx.execute(insert, &params! {"id"=>id})?;
            }
            tx.commit()?;
        }
        if !parent {
            support::maintenance(&db)?;
        }
        db.close().map_err(CloseError::into_error)?;
    }
    let db = Database::open_with_options(folder.join("tickets"), statement_options(false))?;
    tickets(&db)?;
    db.close().map_err(CloseError::into_error)?;
    Ok(())
}

/// Support tickets with a word index: 1,000 in its blocks and the last 60, too few for a commit
/// to put them there, still waiting. One in 8 is about the printer and one in 15 about a paper jam.
fn tickets(db: &Database) -> Fallible<()> {
    const THINGS: [&str; 8] = [
        "printer",
        "badge reader",
        "laptop",
        "projector",
        "door lock",
        "monitor",
        "phone",
        "coffee machine",
    ];
    const FAULTS: [&str; 15] = [
        "paper jam",
        "will not start",
        "is very slow",
        "shows an error",
        "lost the network",
        "makes a loud noise",
        "keeps restarting",
        "has a broken cable",
        "needs a new battery",
        "asks for a password",
        "screen stays black",
        "was moved",
        "is out of toner",
        "gets too hot",
        "does not respond",
    ];
    db.execute(
        "CREATE TABLE tickets (id INTEGER PRIMARY KEY, body TEXT NOT NULL, embedding VECTOR(16))",
        &params! {},
    )?;
    db.execute(
        "CREATE INDEX tickets_words ON tickets USING WORDS (body) WITH (language = 'english')",
        &params! {},
    )?;
    let ids: Vec<i64> = (0..1_060).collect();
    for commit in ids.chunks(500) {
        let tx = db.transaction()?;
        for &id in commit {
            let at = id as usize;
            let body = format!("{}: {}, floor {}", THINGS[at % 8], FAULTS[at % 15], id % 7);
            let embedding: Vec<f32> = (0..16)
                .map(|of| ((id * 31 + of * of) % 127) as f32 / 127.0)
                .collect();
            tx.execute(
                "INSERT INTO tickets VALUES ($id, $body, $embedding)",
                &params! { "id" => id, "body" => body, "embedding" => embedding },
            )?;
        }
        tx.commit()?;
    }
    support::maintenance(db)?;
    Ok(())
}

/// Open once: a destructive workload runs zero or once, other statements zero or 200 times.
fn statements(which: &str, folder: &Path, count: usize) -> Fallible<()> {
    let removal = which.starts_with("vector_purge") || which.starts_with("parent_expiry");
    let writes = matches!(
        which,
        "insert_one" | "event_delivered" | "insert_with_trigger" | "update_by_key"
    );
    let by_words = matches!(which, "word_find" | "best_match_page");
    let folder = folder.join(if removal || writes {
        which
    } else if by_words {
        "tickets"
    } else {
        "."
    });
    // Under a fixed clock no job comes due by time in the middle of a count.
    let fixed_clock = writes || which.starts_with("parent_expiry");
    let db = Database::open_with_options(folder, statement_options(fixed_clock))?;
    let narrowed = db.scoped_with_constraints(
        Some([contextdb::ContextId(Uuid::from_u128(1))].into()),
        None,
        None,
    );
    let mut values = params! { "c" => Uuid::from_u128(1), "g" => Uuid::from_u128(101), "v" => "command-100", "query" => vec![0.5_f32; 768] };
    let sql = match which {
        "vector_purge_small" | "vector_purge_large" => "PURGE FROM removed WHERE id>0",
        "parent_expiry_small" | "parent_expiry_large" => {
            let expected = if which == "parent_expiry_small" {
                512
            } else {
                1024
            };
            for _ in 0..count {
                assert_eq!(db.finish_background_work()?.expired_rows, Some(expected));
            }
            return Ok(());
        }
        "insert_one" | "event_delivered" => {
            let delivered = which == "event_delivered";
            if delivered {
                connect(&db, 0, || ())?;
                // The first run of every job, which an open asks for, is in a run of 0 too.
                db.finish_background_work()?;
            }
            // Every row is a commit of its own, so ids from here on are new in each run.
            let first = db.committed_watermark()?.get() as i64;
            for id in first..first + count as i64 {
                db.execute(INSERT_NOTE, &note(id))?;
                if delivered {
                    assert_eq!(db.finish_background_work()?.delivered, Some(1));
                }
            }
            return Ok(());
        }
        "update_by_key" => {
            for id in -10_000..count as i64 - 10_000 {
                db.execute(CHANGE_NOTE, &params! { "id" => id })?;
            }
            return Ok(());
        }
        "insert_with_trigger" => {
            let tx = db.transaction()?;
            for id in 0..count as i64 {
                let values = params! { "id" => id, "body" => "x".repeat(512), "embedding" => vec![0.5_f32; 768] };
                tx.execute(
                    "INSERT INTO passages VALUES ($id, $body, $embedding)",
                    &values,
                )?;
            }
            return Ok(tx.commit()?);
        }
        "keyed_find" | "narrowed_find" => {
            "SELECT id FROM event_anchors WHERE context_id=$c AND key='command' AND value=$v"
        }
        "kept_count" => {
            "SELECT COUNT(*) FROM event_search_passages WHERE context_id=$c AND generation_id=$g AND is_current=TRUE"
        }
        "json_filter" => {
            r#"SELECT id FROM event_anchors WHERE id < '00000000-0000-0000-0000-00000000044c' AND original_value -> 'payload' = '{"active":true,"rank":42}'"#
        }
        "search_find" => {
            "SELECT id, context_id, generation_id, vector_text <=> $query AS distance FROM event_search_passages WHERE context_id=$c AND generation_id=$g AND is_current=TRUE ORDER BY distance USE VECTOR EXACT LIMIT 10"
        }
        "word_find" => "SELECT id, body FROM tickets WHERE body @@ 'printer jam'",
        "best_match_page" => {
            values = params! { "text" => "badge printer jam", "question" => vec![0.5_f32; 16] };
            "SELECT id, body FROM tickets ORDER BY best_match(body <@> $text, embedding <=> $question) LIMIT 5"
        }
        _ => support::usage("statement_cost build <folder> | <statement> <folder> <n>"),
    };
    let narrow = which == "narrowed_find";
    for _ in 0..count {
        let answer = if narrow {
            narrowed.execute(sql, &values)
        } else {
            db.execute(sql, &values)
        };
        std::hint::black_box(answer?);
    }
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        ["build", folder] => statement_store(Path::new(folder)),
        [which, folder, count] => statements(which, Path::new(folder), count.parse()?),
        _ => support::usage("statement_cost build <folder> | <statement> <folder> <n>"),
    }
}
