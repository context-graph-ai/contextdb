//! A dump of real search passages: read from its folder, loaded into a store and searched by
//! one statement.
//!
//! The dump folder holds `rows.bin` (36 bytes for each passage, numbers low byte first: a row
//! number `u64`, the passage's id, the index `u32` of its Context, the index `u32` of its
//! (Context, generation) pair, and flags `u32`: 1 current, 2 searchable, 4 has a vector),
//! `vectors.f32` (768 `f32` for each passage, in the same order), `contexts.txt` (`index uuid
//! name` on each line), `pairs.txt` (`index context-index generation-uuid active`) and
//! `queries.f32` (768 `f32` for each question). The answers folder holds `engine-one.jsonl`,
//! `engine-several.jsonl` and `engine-all.jsonl`: on each line the ten answers recorded for one
//! question, `{"q": n, "ids": [...], "scores": [...]}`, a score being one minus the distance,
//! rounded to 32 bits. The folder must be missing or empty; each store is a folder inside it.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use contextdb::{Database, DatabaseOpenOptions, Uuid, Value, params};

use crate::support::{Fallible, Values};

pub const DIMENSIONS: usize = 768;

pub const PER_COMMIT: usize = 500;

pub struct Passage {
    pub id: Uuid,
    pub pair: usize,
    pub flags: u32,
}

/// A dump: its passages without their vectors, and what it says beside them.
pub struct Dump {
    pub folder: PathBuf,
    /// Each Context's id, by index.
    pub contexts: Vec<Uuid>,
    /// Each pair's Context index, generation, and whether it is the Context's active one.
    pub pairs: Vec<(usize, Uuid, bool)>,
    /// The question vectors.
    pub questions: Vec<Vec<f32>>,
    pub passages: Vec<Passage>,
}

pub fn floats(bytes: &[u8]) -> Vec<f32> {
    let four = bytes.chunks_exact(4);
    four.map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        .collect()
}

pub fn read_dump(folder: &Path) -> Fallible<Dump> {
    let mut contexts = Vec::new();
    for text in std::fs::read_to_string(folder.join("contexts.txt"))?.lines() {
        contexts.push(text.split(' ').nth(1).ok_or("contexts.txt")?.parse()?);
    }
    let mut pairs = Vec::new();
    for text in std::fs::read_to_string(folder.join("pairs.txt"))?.lines() {
        let fields: Vec<&str> = text.split(' ').collect();
        let [_, context, generation, active] = fields.as_slice() else {
            return Err("pairs.txt".into());
        };
        pairs.push((context.parse()?, generation.parse()?, *active == "1"));
    }
    let questions = floats(&std::fs::read(folder.join("queries.f32"))?);
    let questions = questions.chunks_exact(DIMENSIONS).map(<[f32]>::to_vec);
    let mut passages = Vec::new();
    for record in std::fs::read(folder.join("rows.bin"))?.chunks_exact(36) {
        let number = |at: usize| {
            u32::from_le_bytes([record[at], record[at + 1], record[at + 2], record[at + 3]])
        };
        passages.push(Passage {
            id: Uuid::from_slice(&record[8..24])?,
            pair: number(28) as usize,
            flags: number(32),
        });
    }
    Ok(Dump {
        folder: folder.to_owned(),
        contexts,
        pairs,
        questions: questions.collect(),
        passages,
    })
}

impl Dump {
    /// The Context and generation of a pair.
    pub fn pair(&self, pair: usize) -> (Uuid, Uuid) {
        (self.contexts[self.pairs[pair].0], self.pairs[pair].1)
    }

    /// The active pairs of these Contexts, each once, in the order of their ids.
    pub fn active(&self, contexts: &[usize]) -> Vec<(Uuid, Uuid)> {
        let active = self.pairs.iter().filter(|pair| pair.2);
        let wanted = active.filter(|pair| contexts.contains(&pair.0));
        let pairs: BTreeSet<(Uuid, Uuid)> =
            wanted.map(|pair| (self.contexts[pair.0], pair.1)).collect();
        pairs.into_iter().collect()
    }

    /// As many as `count` of these passages that have a vector, evenly spread, each with its
    /// id as a number and its vector.
    pub fn stored(&self, places: &[usize], count: usize) -> Fallible<Vec<(u128, Vec<f32>)>> {
        let with = places.iter().copied();
        let with: Vec<usize> = with
            .filter(|at| self.passages[*at].flags & 4 != 0)
            .collect();
        let count = count.min(with.len());
        let mut vectors = File::open(self.folder.join("vectors.f32"))?;
        let mut bytes = vec![0u8; 4 * DIMENSIONS];
        let mut stored = Vec::with_capacity(count);
        for at in (0..count).map(|i| with[i * with.len() / count]) {
            vectors.seek(SeekFrom::Start((at * 4 * DIMENSIONS) as u64))?;
            vectors.read_exact(&mut bytes)?;
            stored.push((self.passages[at].id.as_u128(), floats(&bytes)));
        }
        Ok(stored)
    }
}

/// Opens a new store with Context Graph's table, its vector column declared `with` this
/// quantization clause and with these clauses after `SEARCH_MODE AUTO`.
pub fn create(store: &Path, with: &str, clauses: &str) -> Fallible<Database> {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    let db = Database::open_with_options(store, options)?;
    db.execute(
        &format!(
            "CREATE TABLE event_search_passages (
               id UUID PRIMARY KEY,
               context_id UUID NOT NULL,
               generation_id UUID NOT NULL,
               vector_text VECTOR(768){with} PARTITION_KEY (context_id, generation_id)
                 MAX_PARTITIONS 4096 SEARCH_MODE AUTO{clauses},
               is_current BOOLEAN NOT NULL,
               is_searchable BOOLEAN NOT NULL DEFAULT true
             )"
        ),
        &params! {},
    )?;
    // Context Graph's own index for its search statement's filter, as its schema declares it.
    db.execute(
        "CREATE INDEX event_search_passages_active_idx ON event_search_passages \
         (context_id, generation_id, is_current, is_searchable)",
        &params! {},
    )?;
    Ok(db)
}

/// Inserts these passages of the dump, given by their places in rising order. Returns the
/// bytes held.
pub fn load(db: &Database, dump: &Dump, places: &[usize]) -> Fallible<u64> {
    load_salted(db, dump, places, 0)
}

/// [`load`] with every id's bits flipped by `salt`, so that the same passages go in again as
/// new rows.
pub fn load_salted(db: &Database, dump: &Dump, places: &[usize], salt: u128) -> Fallible<u64> {
    let mut vectors = BufReader::new(File::open(dump.folder.join("vectors.f32"))?);
    let mut vector = vec![0u8; 4 * DIMENSIONS];
    let (mut held, mut next) = (0, 0);
    let mut tx = db.transaction()?;
    for (count, at) in places.iter().enumerate() {
        vectors.seek_relative(((at - next) * 4 * DIMENSIONS) as i64)?;
        vectors.read_exact(&mut vector)?;
        next = at + 1;
        let passage = &dump.passages[*at];
        let (context, generation) = dump.pair(passage.pair);
        let has_vector = passage.flags & 4 != 0;
        let embedding = if has_vector {
            Value::Vector(floats(&vector))
        } else {
            Value::Null
        };
        held += 3 * 16 + 2 + if has_vector { 4 * DIMENSIONS as u64 } else { 0 };
        tx.execute(
            "INSERT INTO event_search_passages \
             (id, context_id, generation_id, vector_text, is_current, is_searchable) \
             VALUES ($id, $context, $generation, $vector, $current, $searchable)",
            &params! {
                "id" => Uuid::from_u128(passage.id.as_u128() ^ salt),
                "context" => context,
                "generation" => generation,
                "vector" => embedding,
                "current" => passage.flags & 1 != 0,
                "searchable" => passage.flags & 2 != 0,
            },
        )?;
        if (count + 1) % PER_COMMIT == 0 {
            std::mem::replace(&mut tx, db.transaction()?).commit()?;
        }
    }
    tx.commit()?;
    Ok(held)
}

/// Context Graph's search statement for these pairs, with its values: `tail` is what follows
/// `ORDER BY distance`, and `among`, when it holds any, adds the condition that the passage's
/// id lies in one of these ranges, at or after a range's first id and before its second.
pub fn statement(
    pairs: &[(Uuid, Uuid)],
    among: &[(Uuid, Uuid)],
    tail: &str,
    question: &[f32],
) -> (String, Values) {
    let mut values = params! {
        "query" => question.to_vec(), "is_current" => true, "is_searchable" => true,
    };
    let mut names = Vec::new();
    for (i, (context, generation)) in pairs.iter().enumerate() {
        values.insert(format!("search_context_{i}"), Value::Uuid(*context));
        values.insert(format!("search_generation_{i}"), Value::Uuid(*generation));
        names.push(format!("($search_context_{i}, $search_generation_{i})"));
    }
    let filter = if names.len() == 1 {
        "context_id = $search_context_0 AND generation_id = $search_generation_0".to_owned()
    } else {
        format!("(context_id, generation_id) IN ({})", names.join(", "))
    };
    let mut ranges = Vec::new();
    for (i, (from, before)) in among.iter().enumerate() {
        values.insert(format!("id_from_{i}"), Value::Uuid(*from));
        values.insert(format!("id_before_{i}"), Value::Uuid(*before));
        ranges.push(format!("(id >= $id_from_{i} AND id < $id_before_{i})"));
    }
    let condition = if ranges.is_empty() {
        String::new()
    } else {
        format!(" AND ({})", ranges.join(" OR "))
    };
    let sql = format!(
        "SELECT id, context_id, generation_id, vector_text <=> $query AS distance \
         FROM event_search_passages WHERE {filter} \
         AND is_current = $is_current AND is_searchable = $is_searchable{condition} \
         ORDER BY distance{tail}"
    );
    (sql, values)
}
