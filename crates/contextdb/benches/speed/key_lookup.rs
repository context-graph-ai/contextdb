//! Measures finding the rows that hold an exact text, such as a command.
//!
//! `key_lookup <corpus folder> <folder>`: every file of the folder read as a session
//! whose lines are JSON, as Context Graph's connector reads one: each tool call of a message
//! is an event, with a `command` anchor for its `input.command`, a `file` anchor for its file
//! path and a `working_directory` anchor for its line's `cwd`, all in one Context, 500 events
//! and their anchors to a commit. The size beside the bytes put in, the index entries as the
//! store holds them, and the exact-match read for 100 commands, 50 of them longer than an
//! entry holds whole, five rounds. It prints nothing of a session but counts, sizes and
//! times.
//!
//! "Held" is the bytes of the values put in: a UUID 16, a number or TXID 8, a flag 1, a text or
//! JSON its bytes, a vector four a number.

#[path = "support/consumer.rs"]
pub mod consumer;
#[path = "../support/mod.rs"]
pub mod support;

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use consumer::{PER_COMMIT, declared_store, insert, reads};
use contextdb::serde_json::{self, Value as Json};
use contextdb::{DatabaseOpenOptions, Uuid, Value, params};
use support::{
    Fallible, READER_LIMIT, Values, bytes_on_disk, line, mebibytes, percentile, ratio, seconds,
    session, setting, timed, times,
};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

/// An anchor as the connector makes one: its key and its value.
fn anchors_of(line: &Json) -> Vec<Vec<(&'static str, String)>> {
    let cwd = line["cwd"].as_str();
    let blocks = line["message"]["content"].as_array().into_iter().flatten();
    let calls = blocks.filter(|block| block["type"] == "tool_use");
    calls
        .map(|call| {
            let input = &call["input"];
            let file = ["file_path", "path", "notebook_path"]
                .iter()
                .find_map(|field| input[*field].as_str());
            [
                ("command", input["command"].as_str()),
                ("file", file),
                ("working_directory", cwd),
            ]
            .into_iter()
            .filter_map(|(key, value)| Some((key, value?.to_owned())))
            .collect()
        })
        .collect()
}

fn anchors(corpus: &Path, folder: &Path) -> Fallible<()> {
    let store = folder.join("anchors");
    let db = declared_store(&store, DatabaseOpenOptions::default())?;
    let context = Uuid::from_u128(1);
    let mut names: Vec<_> = std::fs::read_dir(corpus)?.collect::<Result<Vec<_>, _>>()?;
    names.sort_by_key(|entry| entry.file_name());
    let (mut events, mut rows, mut commands) = (0_u128, 0_u64, Vec::new());
    let (held_bytes, load) = timed(|| -> Fallible<u64> {
        let mut tx = db.transaction()?;
        let row =
            params! { "id" => context, "name" => "sessions", "created_at" => Value::TxId(tx.id()) };
        let mut held_bytes = insert(&tx, "contexts", &row)?;
        for entry in &names {
            let session = entry.file_name().to_string_lossy().into_owned();
            let mut seq = 0_i64;
            for text in BufReader::new(File::open(entry.path())?).lines() {
                let Ok(json) = serde_json::from_str::<Json>(&text?) else {
                    continue;
                };
                for anchors in anchors_of(&json) {
                    events += 1;
                    seq += 1;
                    let event = Uuid::from_u128(1 << 64 | events);
                    let mut row = params! {
                        "id" => event, "context_id" => context, "connector_id" => "claude-code",
                        "adapter_version" => "1", "anchor_declaration_version" => "anc1",
                        "source_instance_ref" => session.as_str(), "session_ref" => session.as_str(),
                        "source_event_key" => seq.to_string(), "source_position" => Json::Object(Default::default()),
                        "seq" => seq, "content_hash" => "", "anchor_count" => anchors.len() as i64,
                        "anchor_set_hash" => "", "author" => "assistant", "kind" => "tool_call",
                        "render_role" => "tool", "coverage" => "full",
                    };
                    held_bytes += insert(&tx, "events", &row)?;
                    for (key, value) in anchors {
                        rows += 1;
                        let identity = serde_json::to_string(&value)?;
                        row = params! {
                            "id" => Uuid::from_u128(2 << 64 | u128::from(rows)), "context_id" => context,
                            "event_id" => event, "correlation_scope_hash" => session.as_str(),
                            "declaration_version" => "anc1", "connector_id" => "claude-code",
                            "source_instance_ref" => session.as_str(), "session_ref" => session.as_str(),
                            "render_role" => "tool", "key" => key, "value" => value.as_str(),
                            "identity_value" => identity, "original_value" => Json::String(value.clone()),
                        };
                        held_bytes += insert(&tx, "event_anchors", &row)?;
                        if key == "command" {
                            commands.push(value);
                        }
                    }
                    if events % PER_COMMIT as u128 == 0 {
                        std::mem::replace(&mut tx, db.transaction()?).commit()?;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(held_bytes)
    });
    let held_bytes = held_bytes?;
    db.close()?;
    let bytes = bytes_on_disk(&store)?;
    let name = |what: &str| format!("anchors_{}_{what}", commands.len());
    line(&name("load"), seconds(load), "s");
    line(&name("rows"), rows, "rows");
    line(&name("events"), events, "rows");
    line(&name("store_size"), mebibytes(bytes), "MiB");
    line(&name("size_over_held"), ratio(bytes, held_bytes), "x");

    // 100 commands, evenly spread through the distinct ones: 50 longer than the 876 bytes the
    // exact index keeps whole, and 50 not.
    let distinct: BTreeSet<&String> = commands.iter().collect();
    let (long, short): (Vec<&String>, Vec<&String>) =
        distinct.into_iter().partition(|c| c.len() > 876);
    let spread = |of: &[&String]| {
        (0..50)
            .map(|n| of[n * of.len() / 50].clone())
            .collect::<Vec<_>>()
    };
    let asked: Vec<Values> = [spread(&long), spread(&short)]
        .concat()
        .into_iter()
        .map(|value| params! { "c" => context, "v" => value })
        .collect();
    let reader = session(&store, READER_LIMIT)?;
    let exact =
        "SELECT id FROM event_anchors WHERE context_id = $c AND key = 'command' AND value = $v";
    let asked = reads(&|values| reader.execute(exact, values), &asked)?;
    setting("anchor_exact", READER_LIMIT);
    times("anchor_exact", &asked);
    line(
        "anchor_exact_rows_examined_p95",
        percentile(&asked.examined, 0.95),
        "rows",
    );
    line(
        "anchor_exact_rows_returned_p95",
        percentile(&asked.evaluations, 0.95),
        "rows",
    );
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [corpus, folder] => anchors(Path::new(corpus), support::create(Path::new(folder))?),
        _ => support::usage("key_lookup <corpus folder> <folder>"),
    }
}
