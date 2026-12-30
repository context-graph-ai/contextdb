//! Searches the passages in Context Graph's own tables, by its own statements.
//!
//! `vector_search declared <dump folder> <answers folder> <folder>`: a dump of search passages,
//! loaded into `event_search_passages` with the `contexts` and `event_search_generations`
//! rows it refers to, 500 passages to a commit, then every maintenance cycle. A column the
//! dump does not hold is written short: the connector's name, a session named by the pair,
//! the place in the dump as ordinal and sequences, an empty text, the id's digits as the
//! content's digest. Then Context Graph's find, as its branch writes it, in a read session
//! under 1 GiB (`declared_find_<scope>_...`, five rounds after 5 untimed searches, and its
//! ten beside the recorded ones); a count by an index range and by a kept count; three
//! flips of `is_current` over the passages of the dump's pair of index 1, with the bytes the
//! storage door wrote; and the DELETE of that pair's passages under 64 MiB.
//!
//! "Held" is the bytes of the values put in: a UUID 16, a number or TXID 8, a flag 1, a text or
//! JSON its bytes, a vector four a number.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufReader, Read};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use contextdb::serde_json::{self, Value as Json};
use contextdb::{Database, DatabaseOpenOptions, StorageBackend, Uuid, Value, params};

use crate::consumer::{PER_COMMIT, ROUNDS, declared_store, insert, read_lines, reads};
use crate::dump::{DIMENSIONS, Passage, floats, read_dump};
use crate::support::{
    self, AUTO, Asked, Fallible, READER_LIMIT, ask, bytes_on_disk, line, mebibytes, milliseconds,
    percentile, ratio, seconds, session, setting, timed,
};

/// Of the recorded answers in a file, how many questions have the same ten ids as `asked`.
fn same_ten(asked: &Asked, recorded: &Path) -> Fallible<usize> {
    let mut same = 0;
    for text in std::fs::read_to_string(recorded)?.lines() {
        let recorded: Json = serde_json::from_str(text)?;
        let (Some(question), Some(ids)) = (recorded["q"].as_u64(), recorded["ids"].as_array())
        else {
            continue; // the summary line
        };
        let ids: BTreeSet<u128> = ids
            .iter()
            .filter_map(|id| id.as_str()?.parse::<Uuid>().ok())
            .map(|id| id.as_u128())
            .collect();
        let ours = asked
            .answers
            .get(question as usize)
            .ok_or("a question out of range")?;
        same += usize::from(ours.iter().map(|row| row.0).collect::<BTreeSet<_>>() == ids);
    }
    Ok(same)
}

/// The storage door of a data file that counts the bytes written through it.
#[derive(Debug)]
struct Written(File, Arc<AtomicU64>);

impl StorageBackend for Written {
    fn len(&self) -> std::io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.0.read_exact_at(out, offset)
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.0.sync_data()
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.1.fetch_add(data.len() as u64, Ordering::Relaxed);
        self.0.write_all_at(data, offset)
    }
}

pub fn declared(dump_folder: &Path, answers: &Path, folder: &Path) -> Fallible<()> {
    let dump = read_dump(dump_folder)?;
    let store = folder.join("declared");
    let db = declared_store(&store, DatabaseOpenOptions::default())?;
    let prefix = format!("declared_{}_", dump.passages.len());
    let name = |what: &str| format!("{prefix}{what}");
    let (held_bytes, load) = timed(|| -> Fallible<u64> {
        let tx = db.transaction()?;
        let space = params! { "embedding_space_id" => "space", "dimension" => DIMENSIONS as i64, "metric" => "cosine", "created_at" => Value::TxId(tx.id()) };
        let mut held_bytes = insert(&tx, "embedding_spaces", &space)?;
        for (n, context) in dump.contexts.iter().enumerate() {
            let row = params! { "id" => *context, "name" => format!("context {n}"), "created_at" => Value::TxId(tx.id()) };
            held_bytes += insert(&tx, "contexts", &row)?;
        }
        for (context, generation, _) in &dump.pairs {
            let mut row = params! {
                "id" => *generation, "context_id" => dump.contexts[*context],
                "interpretation_snapshot" => Json::Object(Default::default()), "interpretation_snapshot_sha256" => "",
                "event_count" => 0_i64, "ordered_source_set_sha256" => "", "renderer_id" => "r",
                "renderer_version" => "1", "renderer_profile" => Json::Object(Default::default()),
                "embedding_space_id" => "space", "encoding_profile" => "e", "state" => "active",
                "last_attempt_token" => Uuid::nil(),
            };
            row.insert("started_at".to_owned(), Value::TxId(tx.id()));
            held_bytes += insert(&tx, "event_search_generations", &row)?;
        }
        tx.commit()?;
        let mut vectors = BufReader::new(File::open(dump_folder.join("vectors.f32"))?);
        let mut vector = vec![0u8; 4 * DIMENSIONS];
        let mut tx = db.transaction()?;
        for (at, Passage { id, pair, flags }) in dump.passages.iter().enumerate() {
            vectors.read_exact(&mut vector)?;
            let (context, generation, _) = dump.pairs[*pair];
            let mut row = params! {
                "id" => *id, "context_id" => dump.contexts[context], "generation_id" => generation,
                "connector_id" => "claude-code", "session_ref" => format!("pair {pair}"),
                "source_instance_ref" => format!("pair {pair}"), "passage_ordinal" => at as i64,
                "first_event_sequence" => at as i64, "last_event_sequence" => at as i64,
                "rendered_text" => "", "content_sha256" => id.simple().to_string(),
                "dimension" => DIMENSIONS as i64, "is_current" => flags & 1 != 0,
                "is_searchable" => flags & 2 != 0,
            };
            row.insert("created_at".to_owned(), Value::TxId(tx.id()));
            let vector = if flags & 4 != 0 {
                Value::Vector(floats(&vector))
            } else {
                Value::Null
            };
            row.insert("vector_text".to_owned(), vector);
            held_bytes += insert(&tx, "event_search_passages", &row)?;
            if (at + 1) % PER_COMMIT == 0 {
                std::mem::replace(&mut tx, db.transaction()?).commit()?;
            }
        }
        tx.commit()?;
        support::maintenance(&db)?;
        Ok(held_bytes)
    });
    let held_bytes = held_bytes?;
    db.close()?;
    let bytes = bytes_on_disk(&store)?;
    line(&name("load"), seconds(load), "s");
    line(&name("store_size"), mebibytes(bytes), "MiB");
    line(
        &name("bytes_per_passage"),
        bytes / dump.passages.len() as u64,
        "bytes",
    );
    line(&name("size_over_held"), ratio(bytes, held_bytes), "x");

    // The find, in three scopes, under AUTO as Context Graph sends it.
    let reader = session(&store, READER_LIMIT)?;
    let every: Vec<usize> = (0..dump.contexts.len()).collect();
    for (scope, contexts) in [
        ("one", &every[..1]),
        ("several", &every[..3]),
        ("all", &every[..]),
    ] {
        let wanted: BTreeSet<usize> = contexts.iter().copied().collect();
        let mut values = params! {};
        let (mut context_names, mut generation_names) = (Vec::new(), Vec::new());
        for (n, context) in contexts.iter().enumerate() {
            values.insert(format!("c{n}"), Value::Uuid(dump.contexts[*context]));
            context_names.push(format!("$c{n}"));
        }
        for (n, (_, generation, _)) in dump
            .pairs
            .iter()
            .filter(|(context, _, _)| wanted.contains(context))
            .enumerate()
        {
            values.insert(format!("g{n}"), Value::Uuid(*generation));
            generation_names.push(format!("$g{n}"));
        }
        let sql = format!(
            "SELECT id, vector_text <=> $q AS distance FROM event_search_passages \
             WHERE context_id IN ({}) AND generation_id IN ({}) AND is_current = TRUE \
             AND is_searchable = TRUE ORDER BY distance",
            context_names.join(", "),
            generation_names.join(", ")
        );
        let find = |tail: &str, question: &[f32]| {
            let mut values = values.clone();
            values.insert("q".to_owned(), Value::Vector(question.to_vec()));
            (format!("{sql}{tail}"), values)
        };
        let asked = ask(&reader, &find, &[AUTO], &dump.questions, ROUNDS)?.remove(0);
        let find_name = format!("declared_find_{scope}");
        setting(&find_name, READER_LIMIT);
        read_lines(&find_name, &asked);
        let same = same_ten(&asked, &answers.join(format!("engine-{scope}.jsonl")))?;
        line(&format!("declared_same_ten_{scope}"), same, "of_100");
    }

    // Counts of one pair's current passages: by the index range, then by a kept count.
    let (context, generation, _) = dump.pairs[1];
    let pair = params! { "c" => dump.contexts[context], "g" => generation };
    let count = "SELECT COUNT(*) FROM event_search_passages WHERE context_id = $c AND generation_id = $g AND is_current = TRUE";
    let asked = reads(
        &|values| reader.execute(count, values),
        &vec![pair.clone(); 100],
    )?;
    read_lines("declared_count_context", &asked);
    drop(reader);
    let db = Database::open(&store)?;
    db.execute("ALTER TABLE event_search_passages SET MAINTAIN COUNT (context_id, generation_id, is_current)", &params! {})?;
    let asked = reads(
        &|values| db.execute(count, values),
        &vec![pair.clone(); 100],
    )?;
    read_lines("kept_count_context", &asked);
    db.close()?;

    // Three flips of the pair's current flag, through a door that counts the bytes written.
    let before = bytes_on_disk(&store)?;
    let written = Arc::new(AtomicU64::new(0));
    let counter = written.clone();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(Arc::new(move |file| {
        Ok(Box::new(Written(file, counter.clone())) as Box<dyn StorageBackend>)
    }));
    let db = Database::open_with_options(&store, options)?;
    let flip = "UPDATE event_search_passages SET is_current = $to WHERE context_id = $c AND generation_id = $g";
    let (mut spent, mut changed) = (Vec::new(), 0);
    written.store(0, Ordering::Relaxed);
    for to in [false, true, false] {
        let mut values = pair.clone();
        values.insert("to".to_owned(), Value::Bool(to));
        let (found, time) = timed(|| db.execute(flip, &values));
        changed = found?.rows_affected();
        spent.push(time);
    }
    let flips = written.load(Ordering::Relaxed);
    db.close()?;
    let flip_name = format!("flip_current_{changed}");
    line(&flip_name, milliseconds(percentile(&spent, 0.5)), "ms");
    line(
        &format!("{flip_name}_bytes_written"),
        mebibytes(flips / 3),
        "MiB",
    );
    line(
        &format!("{flip_name}_store_size_before"),
        mebibytes(before),
        "MiB",
    );
    line(
        &format!("{flip_name}_store_size_after_3_flips"),
        mebibytes(bytes_on_disk(&store)?),
        "MiB",
    );

    // The pair's passages deleted under 64 MiB.
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::from_mib(64);
    let db = Database::open_with_options(&store, options)?;
    support::take_peak_allocated();
    let deleted = db
        .execute(
            "DELETE FROM event_search_passages WHERE context_id = $c AND generation_id = $g",
            &pair,
        )?
        .rows_affected();
    line(
        &format!("delete_generation_{deleted}_peak_allocated"),
        mebibytes(support::take_peak_allocated()),
        "MiB",
    );
    db.close()?;
    Ok(())
}
