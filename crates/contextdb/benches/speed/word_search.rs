//! Measures searches by words and by meaning over notes, through SQL alone. Prints one number per
//! line as `name value unit`.
//!
//! - `word_search make <data> <count> <store>`: a new store of `count` notes, 1,000 to a commit, then
//!   every maintenance cycle. It has no word index. With `by_context` after it the vectors lie in
//!   one partition for each Context.
//! - `word_search index <store> <new store>`: a copy of the store with a word index on `body`: the time
//!   and the memory of `CREATE INDEX`, and the size with and without the index.
//! - `word_search ask <data> <store> <case>..`: each case of [`cases`] for 100 questions, or 10 times
//!   when it names no value, one at a time, in a read session under the default limits but for the
//!   time: 5 untimed, then up to three rounds, no new one after 20 s. A round ends after 60 s and
//!   30 questions, and `_asked` says how many it reached. Of the rounds the slowest median, 95th
//!   and most count. `_allocated` is the most that one statement held beside what the session held
//!   before it, and `_session_allocated` the most that the session held with it.
//! - `word_search pages <data> <store> <threads> <case>..`: the page of each question as a user asks
//!   it, the same with `USE VECTOR EXACT`, and the same with a condition that could fail, for
//!   which every row is read; how many pages hold the same rows in the same order.
//! - `word_search save|thousand|pending|purge|update|change <data> <store> <scratch>`: writes to a copy
//!   of the store that is made anew in the scratch folder: 5,000 notes with a commit each and
//!   2,000 without a vector; 20 commits of 1,000; the search by words with no note pending and
//!   with 249; 50 PURGEs of a note; an UPDATE by `@@` for 100 rare words and for 20 common ones;
//!   500 UPDATEs and 500 DELETEs by key. `size_after` is the size of the copy at the end.
//!
//! The data folder holds `texts.txt` and `questions.txt`, each text ended by a NUL byte but the
//! last, and `texts.f32` and `questions.f32`, 384 numbers each. A note's vector is that of its text
//! written twice with a little noise; with more notes than texts the texts come again. This
//! program measures. It never passes or fails, and no test reads what it prints.

// Public, so that what this program does not use of what the programs share is not read as
// unused.
#[path = "../support/mod.rs"]
pub mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use contextdb::{
    ContextId, Database, DatabaseOpenOptions, ReadLimits, ReadSession, ReadSessionOptions,
    StorageBackend, Uuid, Value, params,
};
use support::{
    Fallible, UNTIMED, Values, bytes_on_disk, line, mebibytes, milliseconds, must_be_empty,
    peak_resident_bytes, percentile, seconds, take_peak_allocated, timed,
};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

const HALF: usize = 384;
const CONTEXTS: u128 = 64;
const AUTHORS: usize = 200;
const PER_COMMIT: usize = 1000;
const QUESTIONS: usize = 100;
/// 1 January 2026 in milliseconds, and the time between two notes of a million.
const FROM: i64 = 1_767_225_600_000;
const APART: i64 = 30_000;

const TABLE: &str = "CREATE TABLE notes (id UUID PRIMARY KEY, context_id UUID CONTEXT_ID NOT NULL, \
     place INTEGER, author TEXT, body TEXT, approved BOOLEAN, created_at TIMESTAMP, \
     embedding VECTOR(768))";
const INSERT: &str = "INSERT INTO notes (id, context_id, place, author, body, approved, created_at, embedding) \
     VALUES ($id, $context, $place, $author, $body, $approved, $at, $v)";

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn uuid(&mut self) -> Uuid {
        Uuid::from_u128(u128::from(self.next()) << 64 | u128::from(self.next()))
    }
    /// A vector of 384 numbers written twice, each with noise.
    fn vector(&mut self, half: &[f32], noise: f32) -> Vec<f32> {
        let scale = noise * (12.0 / 768.0_f32).sqrt();
        half.iter()
            .chain(half)
            .map(|x| {
                let unit = (self.next() >> 40) as f32 / (1 << 24) as f32 - 0.5;
                x / 2_f32.sqrt() + scale * unit
            })
            .collect()
    }
}

struct Data {
    texts: Vec<String>,
    vectors: Vec<f32>,
    questions: Vec<String>,
    asked: Vec<f32>,
}

impl Data {
    fn read(folder: &Path) -> Fallible<Self> {
        let texts = |name: &str| -> Fallible<Vec<String>> {
            let all = std::fs::read_to_string(folder.join(name))?;
            Ok(all.split('\0').map(str::to_owned).collect())
        };
        let floats = |name: &str| -> Fallible<Vec<f32>> {
            let bytes = std::fs::read(folder.join(name))?;
            let (fours, _) = bytes.as_chunks::<4>();
            Ok(fours.iter().map(|four| f32::from_le_bytes(*four)).collect())
        };
        Ok(Self {
            texts: texts("texts.txt")?,
            vectors: floats("texts.f32")?,
            questions: texts("questions.txt")?,
            asked: floats("questions.f32")?,
        })
    }

    /// The values of the note at a place; notes past the loaded ones are new.
    fn note(&self, place: usize, id: Uuid, random: &mut Random) -> Values {
        let at = place % self.texts.len();
        params! {
            "id" => id,
            "context" => Uuid::from_u128(1 + id.as_u128() % CONTEXTS),
            "place" => place as i64,
            "author" => format!("person {}", id.as_u128() / CONTEXTS % AUTHORS as u128),
            "body" => self.texts[at].as_str(),
            "approved" => place.is_multiple_of(3),
            "at" => Value::Timestamp(FROM + APART * place as i64),
            "v" => random.vector(&self.vectors[at * HALF..][..HALF], 0.3),
        }
    }

    /// 100 words that a share of the first `notes` texts hold, spread over all such words. All
    /// words that begin with the same five letters count together, so that a rare word is no form
    /// of a common one.
    fn words(&self, notes: usize, held_by: impl Fn(usize, usize) -> bool) -> Vec<String> {
        let texts = &self.texts[..notes.min(self.texts.len())];
        let (mut holds, mut begins) = (BTreeMap::<String, usize>::new(), BTreeMap::new());
        for text in texts {
            let text = text.to_ascii_lowercase();
            let words = text.split(|c: char| !c.is_alphanumeric());
            for word in words
                .filter(|w| {
                    (5..=12).contains(&w.len()) && w.bytes().all(|b| b.is_ascii_lowercase())
                })
                .collect::<BTreeSet<_>>()
            {
                *holds.entry(word.to_owned()).or_default() += 1;
                *begins.entry(word[..5].to_owned()).or_insert(0) += 1;
            }
        }
        let found: Vec<_> = holds
            .into_iter()
            .filter(|(word, with)| {
                held_by(*with, texts.len()) && held_by(begins[&word[..5]], texts.len())
            })
            .map(|(word, _)| word)
            .collect();
        (0..QUESTIONS)
            .map(|n| found[n * found.len() / QUESTIONS].clone())
            .collect()
    }
}

/// A word that 2 to 5 texts hold; one that a hundredth to a thirtieth hold; one that a tenth do.
fn rare(texts: usize, _: usize) -> bool {
    (2..=5).contains(&texts)
}
fn common(texts: usize, all: usize) -> bool {
    texts * 100 >= all && texts * 30 <= all
}
fn everywhere(texts: usize, all: usize) -> bool {
    texts * 10 >= all
}

// ---------------------------------------------------------------------------------------------
// What is asked

/// A statement a user asks. `{mode}` is where `USE VECTOR` stands, `{all}` where the condition
/// that could fail does.
struct Case {
    name: &'static str,
    sql: &'static str,
    word: Option<fn(usize, usize) -> bool>,
    /// Whether the reader has half the Contexts.
    half: bool,
}

/// The cases, by name.
fn cases() -> Vec<Case> {
    let case = |name, sql| Case {
        name,
        sql,
        word: None,
        half: false,
    };
    let word = |name, sql, held_by| Case {
        word: Some(held_by),
        ..case(name, sql)
    };
    const PAGE: &str = "SELECT id, body FROM notes {all} \
         ORDER BY best_match(body <@> $text, embedding <=> $q) {mode} LIMIT 10";
    const COUNT: &str = "SELECT COUNT(*) FROM notes WHERE (body @@ $word {all})";
    const ROWS: &str =
        "SELECT id, body FROM notes WHERE (body @@ $word {all}) ORDER BY created_at DESC LIMIT 10";
    const LATER: &str = "SELECT id, body FROM notes WHERE body @@ $word AND created_at >= $half \
         ORDER BY created_at DESC LIMIT 10";
    const PHRASE: &str = "SELECT id, body FROM notes \
         WHERE body @@ phraseto_tsquery('would there') ORDER BY created_at DESC LIMIT 10";
    const WITHIN: &str = "SELECT id, body FROM notes WHERE (body @@ $word {all}) ORDER BY embedding <=> $q {mode} LIMIT 10";
    const WHO: &str = "WITH found AS (SELECT author, embedding <=> $q AS distance FROM notes \
         ORDER BY distance LIMIT 500) \
         SELECT author, MIN(distance) AS nearest FROM found GROUP BY author ORDER BY nearest";
    const WHO_OF_THOUSAND: &str = "WITH found AS (SELECT author, embedding <=> $q AS distance FROM notes \
         ORDER BY distance LIMIT 1000) \
         SELECT author, MIN(distance) AS nearest FROM found GROUP BY author ORDER BY nearest";
    vec![
        // By words, and by words and meaning.
        case("page", PAGE),
        case(
            "page_exact",
            "SELECT id, body FROM notes \
             ORDER BY best_match(body <@> $text, embedding <=> $q) USE VECTOR EXACT LIMIT 10",
        ),
        Case {
            half: true,
            ..case("page_half", PAGE)
        },
        case(
            "page_fact_nearness",
            "SELECT id, body FROM notes {all} ORDER BY best_match(body <@> $text, embedding <=> $q, \
             approved, created_at <-> $now) {mode} LIMIT 10",
        ),
        case(
            "page_two_vectors",
            "SELECT id, body FROM notes {all} ORDER BY best_match(body <@> $text, embedding <=> $q, \
             embedding <=> $r) {mode} LIMIT 10",
        ),
        case(
            "words",
            "SELECT id, body FROM notes {all} ORDER BY body <@> $text LIMIT 10",
        ),
        case(
            "page_two_texts_two_vectors_fact",
            "SELECT id, body FROM notes {all} ORDER BY best_match(body <@> $text, body <@> $other, \
             embedding <=> $q, embedding <=> $r, approved) {mode} LIMIT 10",
        ),
        case(
            "page_past_hundred",
            "SELECT id, body FROM notes {all} \
             ORDER BY best_match(body <@> $text, embedding <=> $q) {mode} LIMIT 100 OFFSET 500",
        ),
        case(
            "page_of_author",
            "SELECT id, body FROM notes WHERE author = $author {all} \
             ORDER BY best_match(body <@> $text, embedding <=> $q) {mode} LIMIT 10",
        ),
        word(
            "page_one_word_then_time",
            "SELECT id, body FROM notes {all} ORDER BY best_match(body <@> $word), created_at LIMIT 5",
            everywhere,
        ),
        case(
            "page_every_row",
            "SELECT id, body FROM notes WHERE place + 1 > 0 \
             ORDER BY best_match(body <@> $text, embedding <=> $q) LIMIT 10",
        ),
        word("rare_count", COUNT, rare),
        word("rare_rows", ROWS, rare),
        word("common_count", COUNT, common),
        word("common_rows", ROWS, common),
        word("everywhere_count", COUNT, everywhere),
        word("everywhere_rows", ROWS, everywhere),
        case(
            "the_count",
            "SELECT COUNT(*) FROM notes WHERE body @@ 'the'",
        ),
        case(
            "the_rows",
            "SELECT id, body FROM notes WHERE body @@ 'the' ORDER BY created_at DESC LIMIT 10",
        ),
        word(
            "later_count",
            "SELECT COUNT(*) FROM notes WHERE body @@ $word AND created_at >= $half",
            everywhere,
        ),
        word("later_rows", LATER, everywhere),
        case("phrase_rows", PHRASE),
        word("rare_within", WITHIN, rare),
        word("common_within", WITHIN, common),
        // Without words: these run on a store without the word index too.
        case(
            "nearest",
            "SELECT id, body FROM notes ORDER BY embedding <=> $q {mode} LIMIT 5",
        ),
        Case {
            half: true,
            ..case(
                "nearest_half",
                "SELECT id, body FROM notes ORDER BY embedding <=> $q {mode} LIMIT 5",
            )
        },
        case(
            "nearest_hundred",
            "SELECT id, body FROM notes ORDER BY embedding <=> $q {mode} LIMIT 100",
        ),
        case(
            "nearest_exact",
            "SELECT id, body FROM notes ORDER BY embedding <=> $q USE VECTOR EXACT LIMIT 5",
        ),
        case(
            "nearest_then_time",
            "SELECT id, body FROM notes ORDER BY embedding <=> $q, created_at LIMIT 10",
        ),
        case("who_else", WHO),
        case("who_else_of_thousand", WHO_OF_THOUSAND),
        case("by_key", "SELECT id, body FROM notes WHERE id = $id"),
        case("scan", "SELECT COUNT(*) FROM notes WHERE approved"),
        word(
            "like_count",
            "SELECT COUNT(*) FROM notes WHERE body LIKE $like",
            everywhere,
        ),
        word(
            "like_rows",
            "SELECT id, body FROM notes WHERE body LIKE $like ORDER BY created_at DESC LIMIT 10",
            everywhere,
        ),
        case(
            "newest",
            "SELECT id, body FROM notes ORDER BY created_at DESC LIMIT 10",
        ),
        case(
            "group",
            "SELECT author, COUNT(*) FROM notes GROUP BY author ORDER BY author",
        ),
    ]
}

impl Case {
    fn session(&self, store: &Path) -> Fallible<ReadSession> {
        let mut options = ReadSessionOptions::default();
        options.limits.statement_timeout = None;
        options.contexts = self.half.then(|| {
            let half = (1..=CONTEXTS).step_by(2);
            half.map(|n| ContextId::new(Uuid::from_u128(n))).collect()
        });
        Ok(ReadSession::open_with_options(store, options)?)
    }

    /// The statement in one of its forms.
    fn text(&self, mode: &str, every_row: bool) -> String {
        let all = if !every_row {
            ""
        } else if self.sql.contains("WHERE (body") {
            "OR place + 1 < 0"
        } else if self.sql.contains("WHERE") {
            "AND place + 1 > 0"
        } else {
            "WHERE place + 1 > 0"
        };
        self.sql.replace("{mode}", mode).replace("{all}", all)
    }

    /// The values of each of the 100 questions; only those the statement names.
    fn values(&self, data: &Data, notes: usize) -> Vec<Values> {
        let step = data.questions.len() / QUESTIONS;
        let words = self.word.map(|held_by| data.words(notes, held_by));
        let ids = ids(notes);
        // A statement without a value is the same each time.
        let times = if self.sql.contains('$') {
            QUESTIONS
        } else {
            10
        };
        (0..times)
            .map(|n| {
                let of = |n: usize| &data.asked[n % data.questions.len() * HALF..][..HALF];
                let mut values = params! {
                    "text" => data.questions[n * step].as_str(),
                    "other" => data.questions[n * step + 1].as_str(),
                    "author" => format!("person {n}"),
                    "q" => Random(7).vector(of(n * step), 0.0),
                    "r" => Random(7).vector(of(n * step + 77), 0.0),
                    "id" => ids[n * notes / QUESTIONS],
                    "half" => Value::Timestamp(FROM + APART * (notes / 2) as i64),
                    "now" => Value::Timestamp(FROM + APART * notes as i64),
                };
                if let Some(words) = &words {
                    values.insert("word".to_owned(), words[n].as_str().into());
                    values.insert("like".to_owned(), format!("%{}%", words[n]).into());
                }
                values.retain(|name, _| {
                    let name = format!("${name}");
                    let mut after = self.sql.split(&name).skip(1);
                    after.any(|rest| !rest.starts_with(|c: char| c.is_ascii_alphanumeric()))
                });
                values
            })
            .collect()
    }
}

/// The keys of the first notes.
fn ids(notes: usize) -> Vec<Uuid> {
    let mut random = Random(88_172_645_463_325_252);
    (0..notes).map(|_| random.uuid()).collect()
}

fn chosen(names: &[String]) -> Fallible<Vec<Case>> {
    let mut all = cases();
    let mut found = Vec::new();
    for name in names {
        let at = all.iter().position(|case| case.name == name);
        found.push(all.remove(at.ok_or_else(|| format!("no case {name}, or named twice"))?));
    }
    Ok(found)
}

fn notes_in(store: &Path) -> Fallible<usize> {
    let limits = ReadLimits {
        statement_timeout: None,
        ..Default::default()
    };
    let found =
        ReadSession::open(store, limits)?.execute("SELECT COUNT(*) FROM notes", &params! {})?;
    match found.rows()[0][0] {
        Value::Int64(count) => Ok(count as usize),
        _ => Err("COUNT(*) gave no INTEGER".into()),
    }
}

fn ask(data: &Path, store: &Path, names: &[String]) -> Fallible<()> {
    let data = Data::read(data)?;
    let notes = notes_in(store)?;
    for case in chosen(names)? {
        let (sql, asked) = (case.text("", false), case.values(&data, notes));
        take_peak_allocated();
        let without = take_peak_allocated();
        let (session, mut with) = (case.session(store)?, 0);
        let mut warming = Duration::ZERO;
        for values in asked.iter().take(UNTIMED) {
            if warming < Duration::from_secs(5) {
                let (found, time) = timed(|| session.execute(&sql, values));
                found?;
                warming += time;
            }
        }
        let (mut middle, mut late, mut most) = (Vec::new(), Vec::new(), Vec::new());
        let (mut held, mut examined, mut rows) = (0, Vec::new(), Vec::new());
        let mut spent = Duration::ZERO;
        while middle.len() < 3 && (middle.is_empty() || spent < Duration::from_secs(20)) {
            let mut times = Vec::new();
            for values in &asked {
                if times.len() >= 30 && times.iter().sum::<Duration>() > Duration::from_secs(60) {
                    break;
                }
                take_peak_allocated();
                let before = take_peak_allocated();
                let (found, time) = timed(|| session.execute(&sql, values));
                let found = found?;
                let peak = take_peak_allocated();
                held = held.max(peak - before);
                with = with.max(peak - without);
                examined.push(found.rows_examined());
                rows.push(match found.rows().first().map(|row| &row[0]) {
                    Some(Value::Int64(count)) => *count as u64,
                    _ => found.rows().len() as u64,
                });
                times.push(time);
            }
            spent += times.iter().sum::<Duration>();
            line(&format!("{}_asked", case.name), times.len(), "of_100");
            middle.push(percentile(&times, 0.5));
            late.push(percentile(&times, 0.95));
            most.push(percentile(&times, 1.0));
        }
        let name = |what: &str| format!("{}_{what}", case.name);
        for (what, rounds) in [("p50", &middle), ("p95", &late), ("most", &most)] {
            line(&name(what), milliseconds(percentile(rounds, 1.0)), "ms");
        }
        line(
            &name("allocated"),
            format!("{:.1}", held as f64 / 1024.0),
            "KiB",
        );
        line(&name("session_allocated"), mebibytes(with), "MiB");
        line(
            &name("rows_examined_p50"),
            percentile(&examined, 0.5),
            "rows",
        );
        line(&name("answer_p50"), percentile(&rows, 0.5), "rows_or_count");
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The same page, whichever way it is found

/// The first value of each row of a page, for each form of a statement.
type Pages = Vec<Vec<String>>;

fn pages(data: &Path, store: &Path, threads: usize, names: &[String]) -> Fallible<()> {
    let data = Data::read(data)?;
    let notes = notes_in(store)?;
    for case in chosen(names)? {
        let asked = case.values(&data, notes);
        // `<@>` alone has no vector, so no mode either.
        let exact = if case.sql.contains("{mode}") {
            "USE VECTOR EXACT"
        } else {
            ""
        };
        let forms = [
            ("as_asked", case.text("", false)),
            ("exact", case.text(exact, false)),
            ("every_row", case.text(exact, true)),
        ];
        let session = case.session(store)?;
        for (form, sql) in &forms {
            let lines = session.execute(&format!("EXPLAIN {sql}"), &asked[0])?;
            let texts = lines.rows().iter().map(|row| match &row[0] {
                Value::Text(text) => text.trim().to_owned(),
                _ => String::new(),
            });
            let texts: Vec<_> = texts.collect();
            println!("# {} {form}: {}", case.name, texts.join(" | "));
        }
        let next = AtomicUsize::new(0);
        let found = std::thread::scope(|scope| {
            let ask = || -> Result<Vec<(usize, Pages)>, String> {
                let session = case.session(store).map_err(|e| e.to_string())?;
                let mut found = Vec::new();
                loop {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    let Some(values) = asked.get(n) else {
                        return Ok(found);
                    };
                    let mut three = Vec::new();
                    for (_, sql) in &forms {
                        let page = session.execute(sql, values).map_err(|e| e.to_string())?;
                        let first = |row: &Vec<Value>| format!("{:?}", row[0]);
                        three.push(page.rows().iter().map(first).collect());
                    }
                    found.push((n, three));
                }
            };
            let workers: Vec<_> = (0..threads).map(|_| scope.spawn(ask)).collect();
            let mut all = Vec::new();
            for worker in workers {
                all.extend(worker.join().map_err(|_| "a thread stopped")??);
            }
            Ok::<_, String>(all)
        })?;
        for (at, form) in ["as_asked", "exact"].iter().enumerate() {
            let mut same = 0;
            for (n, three) in &found {
                let (page, whole) = (&three[at], &three[2]);
                if page == whole {
                    same += 1;
                    continue;
                }
                let missing = whole.iter().filter(|id| !page.contains(id)).count();
                let from = page.iter().zip(whole).take_while(|(a, b)| a == b).count() + 1;
                println!(
                    "# {} {form}: question {n} differs from place {from} on, {missing} rows missing",
                    case.name
                );
            }
            line(
                &format!("{}_{form}_same_pages", case.name),
                same,
                &format!("of_{}", found.len()),
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Stores

fn make(data: &Path, count: usize, store: &Path, by_context: bool) -> Fallible<()> {
    must_be_empty(store);
    let data = Data::read(data)?;
    let db = Database::open(store)?;
    let key = "VECTOR(768) PARTITION_KEY (context_id)";
    let table = if by_context {
        TABLE.replace("VECTOR(768)", key)
    } else {
        TABLE.to_owned()
    };
    db.execute(&table, &params! {})?;
    let ids = ids(count);
    let mut random = Random(4711);
    let (loaded, load) = timed(|| -> Fallible<()> {
        for (n, part) in ids.chunks(PER_COMMIT).enumerate() {
            let tx = db.transaction()?;
            for (at, id) in part.iter().enumerate() {
                tx.execute(INSERT, &data.note(n * PER_COMMIT + at, *id, &mut random))?;
            }
            tx.commit()?;
        }
        Ok(())
    });
    loaded?;
    line("load", seconds(load), "s");
    let (cycles, time) = timed(|| support::maintenance(&db));
    cycles?;
    line("maintenance", seconds(time), "s");
    packed("store_size", db, store)
}

/// Copies the data file of a closed store into a folder, over the copy that is there, and
/// waits until it is on the drive.
fn copy(store: &Path, to: &Path) -> Fallible<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(store)? {
        let entry = entry?;
        if entry.metadata()?.is_file() {
            let new = to.join(entry.file_name());
            std::fs::copy(entry.path(), &new)?;
            File::open(new)?.sync_all()?;
        }
    }
    Ok(())
}

/// Closes a store after its free pages are given back, and prints its size.
fn packed(name: &str, db: Database, store: &Path) -> Fallible<()> {
    db.execute("VACUUM", &params! {})?;
    while db.step_background_work()?.work_remaining == Some(true) {}
    db.close()?;
    line(name, mebibytes(bytes_on_disk(store)?), "MiB");
    Ok(())
}

fn index(store: &Path, new: &Path) -> Fallible<()> {
    must_be_empty(new);
    copy(store, new)?;
    let db = Database::open(new)?;
    line("size_without_index", mebibytes(bytes_on_disk(new)?), "MiB");
    take_peak_allocated();
    let sql = "CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english')";
    let (created, time) = timed(|| db.execute(sql, &params! {}));
    created?;
    line("create_index", seconds(time), "s");
    line(
        "create_index_peak_allocated",
        mebibytes(take_peak_allocated()),
        "MiB",
    );
    line(
        "create_index_peak_resident",
        mebibytes(peak_resident_bytes().unwrap_or(0)),
        "MiB",
    );
    while db.step_background_work()?.work_remaining == Some(true) {}
    packed("size_with_index", db, new)
}

// ---------------------------------------------------------------------------------------------
// Writes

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

/// Runs a statement for each of these values, each in its own commit, and prints the times and
/// the bytes written for a row it changed.
fn each(
    db: &Database,
    written: &AtomicU64,
    name: &str,
    sql: &str,
    all: impl Iterator<Item = Values>,
) -> Fallible<Vec<Duration>> {
    let (mut times, mut changed) = (Vec::new(), 0);
    let before = written.load(Ordering::Relaxed);
    take_peak_allocated();
    let held = take_peak_allocated();
    for values in all {
        let (done, time) = timed(|| db.execute(sql, &values));
        changed += done?.rows_affected();
        times.push(time);
    }
    let bytes = written.load(Ordering::Relaxed) - before;
    let named = |what: &str| format!("{name}_{what}");
    for (what, share) in [("p50", 0.5), ("p95", 0.95), ("most", 1.0)] {
        line(&named(what), milliseconds(percentile(&times, share)), "ms");
    }
    line(&named("rows"), changed, "rows");
    line(&named("written_a_row"), bytes / changed.max(1), "bytes");
    line(
        &named("allocated"),
        mebibytes(take_peak_allocated() - held),
        "MiB",
    );
    Ok(times)
}

fn write(what: &str, data: &Path, store: &Path, scratch: &Path) -> Fallible<()> {
    let data = Data::read(data)?;
    let notes = notes_in(store)?;
    copy(store, scratch)?;
    let written = Arc::new(AtomicU64::new(0));
    let counter = written.clone();
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(Arc::new(move |file| {
        Ok(Box::new(Written(file, counter.clone())) as Box<dyn StorageBackend>)
    }));
    let db = Database::open_with_options(scratch, options)?;
    let mut random = Random(815);
    let there = |from: usize, count: usize| {
        let ids = ids(notes);
        (0..count).map(move |n| params! { "id" => ids[(from + n * 7919) % notes] })
    };
    match what {
        "save" => {
            let new = (0..5000).map(|n| {
                let id = random.uuid();
                data.note(notes + n, id, &mut random)
            });
            let times = each(&db, &written, "save", INSERT, new)?;
            // One commit of each 250 takes the pending notes into the index: the slowest.
            let slowest: Vec<_> = times
                .chunks(250)
                .map(|part| percentile(part, 1.0))
                .collect();
            line(
                "save_slowest_of_250_p50",
                milliseconds(percentile(&slowest, 0.5)),
                "ms",
            );
            let places: Vec<_> = times
                .chunks(250)
                .map(|part| part.iter().position(|time| *time == percentile(part, 1.0)))
                .collect();
            println!("# save: places of the slowest of each 250: {places:?}");
            // Notes that have no vector yet.
            let new = (5000..7000).map(|n| {
                let id = random.uuid();
                let mut note = data.note(notes + n, id, &mut random);
                note.insert("v".to_owned(), Value::Null);
                note
            });
            each(&db, &written, "save_no_vector", INSERT, new)?;
        }
        "thousand" => {
            let (mut times, before) = (Vec::new(), written.load(Ordering::Relaxed));
            for part in 0..20 {
                let rows: Vec<_> = (0..1000)
                    .map(|n| {
                        let id = random.uuid();
                        data.note(notes + part * 1000 + n, id, &mut random)
                    })
                    .collect();
                let (done, time) = timed(|| -> Fallible<()> {
                    let tx = db.transaction()?;
                    for row in &rows {
                        tx.execute(INSERT, row)?;
                    }
                    Ok(tx.commit()?)
                });
                done?;
                times.push(time);
            }
            let bytes = written.load(Ordering::Relaxed) - before;
            line("thousand_p50", milliseconds(percentile(&times, 0.5)), "ms");
            line("thousand_most", milliseconds(percentile(&times, 1.0)), "ms");
            line("thousand_written_a_note", bytes / 20_000, "bytes");
        }
        "pending" => {
            let asked = cases().into_iter().find(|case| case.name == "words");
            let asked = asked.ok_or("no case words")?;
            let (sql, values) = (asked.text("", false), asked.values(&data, notes));
            for (name, waiting) in [("words_none_pending", 0), ("words_249_pending", 249)] {
                for n in 0..waiting {
                    let id = random.uuid();
                    db.execute(INSERT, &data.note(notes + n, id, &mut random))?;
                }
                for values in &values {
                    db.execute(&sql, values)?;
                }
                each(&db, &written, name, &sql, values.iter().cloned())?;
            }
        }
        "purge" => {
            each(
                &db,
                &written,
                "purge",
                "PURGE FROM notes WHERE id = $id",
                there(1, 50),
            )?;
        }
        "update" => {
            let sql = "UPDATE notes SET approved = NOT approved WHERE body @@ $word";
            let by = |word: String| params! { "word" => word };
            let words = data.words(notes, rare).into_iter().map(by);
            each(&db, &written, "update_rare", sql, words)?;
            let words = data.words(notes, common).into_iter().step_by(5).map(by);
            each(&db, &written, "update_common", sql, words)?;
        }
        "change" => {
            let sql = "UPDATE notes SET approved = NOT approved WHERE id = $id";
            each(&db, &written, "update_by_key", sql, there(2, 500))?;
            let sql = "DELETE FROM notes WHERE id = $id";
            each(&db, &written, "delete_by_key", sql, there(3, 500))?;
        }
        _ => return Err(format!("no write {what}").into()),
    }
    db.close()?;
    line("size_after", mebibytes(bytes_on_disk(scratch)?), "MiB");
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments: Vec<String> = support::arguments();
    let given: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match given[..] {
        ["make", data, count, store] => make(data.as_ref(), count.parse()?, store.as_ref(), false),
        ["make", data, count, store, "by_context"] => {
            make(data.as_ref(), count.parse()?, store.as_ref(), true)
        }
        ["index", store, new] => index(store.as_ref(), new.as_ref()),
        ["ask", data, store, ..] => ask(data.as_ref(), store.as_ref(), &arguments[3..]),
        ["pages", data, store, threads, ..] => pages(
            data.as_ref(),
            store.as_ref(),
            threads.parse()?,
            &arguments[4..],
        ),
        [what, data, store, scratch] => {
            write(what, data.as_ref(), store.as_ref(), scratch.as_ref())
        }
        _ => Err("see the head of crates/contextdb/benches/speed/word_search.rs".into()),
    }
}
