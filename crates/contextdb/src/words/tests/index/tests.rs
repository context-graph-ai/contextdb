//! A note's life in a word index: declared and written by SQL, then read record by record beneath
//! it and compared with what `each_strength` says of each text, and searched and compared with a
//! cutting of every text; and stores whose records disagree, written through the store itself.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::discriminant;
use std::ops::Bound::Unbounded;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use super::super::search::{Fit, VisibleIndex};
use super::super::text::{contains, each_strength, fit, strengths};
use super::super::write::{NO_CONTEXT, erase, for_each_departed_key};
use super::{TEXTS_LOADED, asked, go_on};
use crate::memory::{Lease, Quota};
use crate::policy::search::{WORD_BLOCK_ROWS, WORD_PENDING_ROWS};
use crate::schema::{Catalog, Table};
use crate::store::WordRecord::{self, Block, Departed, KeyOf, NumberOf, Word};
use crate::store::tests::{WORD_RECORDS_MET, commit_staged, fresh_folder, key};
use crate::store::{ChangeSet, Key, Read, ReadStore};
use crate::types::{
    Ceiling, ContextId, Error, Language, Result, Uuid, Value, WordIndex, WordSearch,
};
use crate::{Database, DatabaseOpenOptions, Transaction, params};

const INDEX: &str =
    "CREATE INDEX body_words ON notes USING words (body) WITH (language = 'english')";

type Words = BTreeMap<String, u8>;

fn open(folder: &Path) -> Database {
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work();
    Database::open_with_options(folder, options).expect("open the store")
}

/// A new store with this table `notes` and nothing in it.
fn notes(name: &str, columns: &str) -> (PathBuf, Database) {
    let folder = fresh_folder(&format!("words-{name}"));
    let db = open(&folder);
    run(&db, &format!("CREATE TABLE notes ({columns}, body TEXT)"));
    (folder, db)
}

fn run(db: &Database, sql: &str) {
    let given = params! { "one" => context(1), "two" => context(2) };
    db.execute(sql, &given)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn context(n: u128) -> Uuid {
    Uuid::from_u128(0xC0_0000 + n)
}

fn note(id: i64) -> Key {
    key(&[Value::Int64(id)])
}

fn index_of(table: &Table) -> WordIndex {
    let mut found = table.meta.columns.iter().map(|column| column.word_search);
    found
        .find_map(|search| match search {
            WordSearch::Indexed(index) => Some(index),
            _ => None,
        })
        .expect("the word index of the table")
}

fn number(value: &[u8]) -> u32 {
    u32::from_le_bytes(
        value
            .try_into()
            .expect("a number of 4 bytes, low byte first"),
    )
}

/// The records of one word index.
#[derive(Debug, Default, PartialEq)]
struct Held {
    /// By block, which of the Contexts of `context` its record names.
    contexts: BTreeMap<u32, BTreeSet<Uuid>>,
    pending: BTreeSet<Key>,
    numbers: BTreeMap<Key, u32>,
    /// By number, those of departed rows too: the key, and the words with their strengths.
    keys: BTreeMap<u32, Key>,
    words: BTreeMap<u32, Words>,
    departed: BTreeSet<Key>,
}

fn held(folder: &Path) -> Held {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = ReadStore::open(folder, &quota, None, None).expect("open for reading");
    let view = store.view().expect("a view");
    let catalog = Catalog::load(&view, &quota).expect("the tables");
    let table = catalog.table("notes").expect("the table");
    let index = index_of(table).index;
    let mut held = Held::default();
    let entries = view.index(index, Unbounded, Unbounded, false);
    for entry in entries.expect("the entries") {
        held.pending.insert(entry.expect("an entry").1);
    }
    let mut walk = |from: WordRecord<'_>| {
        view.words(from, &mut |record, value| {
            if discriminant(&record) != discriminant(&from) {
                return Ok(false);
            }
            match (from, record) {
                (_, Block(of, at)) if of == index => {
                    let named = |id: &Uuid| value.windows(16).any(|part| part == id.as_bytes());
                    let named = (0..=3).map(context).filter(named).collect();
                    held.contexts.insert(at, named);
                }
                (_, KeyOf(of, at)) if of == index => {
                    held.keys.insert(at, Key::from_bytes(value));
                }
                (_, NumberOf(of, key)) if of == index => {
                    held.numbers.insert(key.clone(), number(value));
                }
                (Word(_, block, _), Word(of, at, word)) if (of, at) == (index, block) => {
                    // For each row 2 bytes of its place in the block and its strength.
                    for row in value.chunks(3) {
                        let place = u32::from(u16::from_le_bytes([row[0], row[1]]));
                        let words = held.words.entry(block * WORD_BLOCK_ROWS + place);
                        let twice = words.or_default().insert(word.to_string(), row[2]);
                        assert_eq!(twice, None, "'{word}' has a row once");
                    }
                }
                _ => return Ok(false),
            }
            Ok(true)
        })
        .expect("the records of the index");
    };
    let none = Key::from_bytes(&[]);
    // The newest block stands first.
    for from in [
        Block(index, u32::MAX),
        KeyOf(index, 0),
        NumberOf(index, &none),
    ] {
        walk(from);
    }
    // More blocks than any test here fills: a block that has gone may have left words.
    for block in 0..32 {
        walk(Word(index, block, ""));
    }
    for_each_departed_key(&view, table, &mut |key| {
        held.departed.insert(key.clone());
        Ok(())
    })
    .expect("the departed rows");
    held
}

/// The words of a text and how strongly it holds each, cut once however often it is asked for.
fn words_of(text: &str) -> Rc<Words> {
    thread_local!(static CUT: RefCell<HashMap<String, Rc<Words>>> = RefCell::default());
    let cut = |known: &RefCell<HashMap<String, Rc<Words>>>| {
        let mut known = known.borrow_mut();
        if let Some(words) = known.get(text) {
            return words.clone();
        }
        let mut words = Words::new();
        let quota = Quota::for_request(Ceiling::Unlimited);
        let mut lease = quota.lease(0, "a test").expect("a lease");
        let mut each = |word: &str, strength| {
            words.insert(word.to_string(), strength);
            Ok(())
        };
        let english = Language::named("english");
        each_strength(text, english, &go_on, &mut lease, &mut each).expect("the words of a text");
        known
            .entry(text.to_string())
            .or_insert(Rc::new(words))
            .clone()
    };
    CUT.with(cut)
}

/// Asserts that the store verifies, and what `compare` does.
fn check(folder: &Path, db: &Database, when: &str) -> Held {
    db.verify()
        .unwrap_or_else(|error| panic!("{when}: verify finds damage in a sound store: {error}"));
    compare(folder, db, when)
}

/// Asserts that the index says of each row what its text says.
fn compare(folder: &Path, db: &Database, when: &str) -> Held {
    let held = held(folder);
    let table = db.table_meta("notes").expect("the table");
    let ctx = table.columns.iter().find(|column| column.name == "ctx");
    let ctx = ctx.map_or("NULL", |_| "ctx");
    let sql = format!("SELECT id, body, {ctx} FROM notes WHERE body IS NOT NULL");
    let rows = db.execute(&sql, &HashMap::new()).expect("the notes");
    let mut texts = BTreeMap::new();
    for row in rows.rows() {
        let [Value::Int64(id), Value::Text(body), ctx] = &row[..] else {
            panic!("a note: {row:?}");
        };
        texts.insert(note(*id), (body, ctx));
    }
    let mut contexts: BTreeMap<u32, BTreeSet<Uuid>> = BTreeMap::new();
    for (key, number) in &held.numbers {
        let text = texts.remove(key);
        let (text, ctx) =
            text.unwrap_or_else(|| panic!("{when}: {key:?} is in a block without a text"));
        let own = contexts.entry(number / WORD_BLOCK_ROWS).or_default();
        if let Value::Uuid(ctx) = ctx {
            own.insert(*ctx);
        }
        let words = held.words.get(number).cloned().unwrap_or_default();
        assert_eq!(
            words,
            *words_of(text),
            "{when}: the words of {key:?} and no other"
        );
        assert_eq!(
            held.keys.get(number),
            Some(key),
            "{when}: a number leads to its row"
        );
    }
    assert!(
        held.contexts.keys().eq(contexts.keys()),
        "{when}: a block has a record while rows stand in it, and no longer"
    );
    for (block, own) in &contexts {
        let named = &held.contexts[block];
        assert!(
            named == own,
            "{when}: block {block} names {named:?}, its living rows are of {own:?}"
        );
    }
    let mut numbers = held.words.keys();
    let lost = numbers.find(|number| !held.keys.contains_key(number));
    assert_eq!(
        lost, None,
        "{when}: words stay under a number without a key"
    );
    assert!(
        texts.keys().eq(&held.pending),
        "{when}: a note that is in no block is pending, and nothing else is"
    );
    assert!(
        (held.pending.len() as u64) < WORD_PENDING_ROWS,
        "{when}: a commit that finds {WORD_PENDING_ROWS} pending puts them into blocks"
    );
    let mut blocks: BTreeMap<u32, (usize, usize)> = BTreeMap::new();
    let mut departed = BTreeSet::new();
    for (number, key) in &held.keys {
        let (gone, all) = blocks.entry(number / WORD_BLOCK_ROWS).or_default();
        *all += 1;
        if held.numbers.get(key) != Some(number) {
            *gone += 1;
            departed.insert(key.clone());
        }
    }
    assert_eq!(
        held.departed, departed,
        "{when}: a number no row has now is marked as departed"
    );
    let most = blocks.iter().find(|(_, (gone, all))| 4 * gone >= 3 * all);
    assert_eq!(
        most, None,
        "{when}: a block (gone, all) gives its rows back before nearly all are gone"
    );
    held
}

#[test]
fn verify_finds_each_record_of_a_word_index_that_disagrees_with_its_rows() {
    // Note 4 is deleted, the three others are of Context 1. Only the first store is sound.
    let cases = [
        "nothing but the departed note",
        "a word is missing from the block",
        "a word too many",
        "the block is missing",
        "the block names another Context",
        "a number leads to another note's key",
        "a note leads to another note's number",
        "a note has no number and is not pending",
        "a note in a block is pending in place of the one that waits",
        "the departed note has words and no key, so no PURGE finds them",
        "the last row of a word has lost a byte",
    ];
    for (case, what) in cases.into_iter().enumerate() {
        let (folder, db) = notes("damaged", "id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID");
        run(
            &db,
            "INSERT INTO notes VALUES (1, $one, 'alpha common'), (2, $one, 'beta common'), \
             (3, $one, 'gamma common'), (4, $one, 'gone common')",
        );
        run(&db, INDEX);
        run(&db, "DELETE FROM notes WHERE id = 4");
        run(&db, "INSERT INTO notes VALUES (5, $one, 'late common')");
        db.close().expect("close");
        let keys = held(&folder).keys;
        let departed = keys.iter().find(|(_, key)| **key == note(4));
        let (departed, _) = departed.expect("the number the departed note had");
        commit_staged(&folder, |changes| {
            let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
            let catalog = Catalog::load(changes.base(), &quota).expect("the tables");
            let table = catalog.table("notes").expect("the table");
            let index = index_of(table).index;
            let of = |record: WordRecord<'_>| {
                let mut value = Vec::new();
                let mut first = |found: WordRecord<'_>, bytes: &[u8]| {
                    assert_eq!(found, record, "the record is there");
                    value = bytes.to_vec();
                    Ok(false)
                };
                changes.base().words(record, &mut first).expect("a record");
                value
            };
            let (one, two) = (note(1), note(2));
            let word = |word| Word(index, 0, word);
            let (record, value) = match case {
                0 | 8 => (word("alpha"), Some(of(word("alpha")))),
                1 => (word("alpha"), None),
                2 => (word("extra"), Some(of(word("alpha")))),
                3 => (Block(index, 0), None),
                4 => {
                    let mut block = of(Block(index, 0));
                    let mut parts = block.windows(16);
                    let at = parts.position(|part| part == context(1).as_bytes());
                    let at = at.expect("the Context, once");
                    block[at..at + 16].copy_from_slice(context(2).as_bytes());
                    (Block(index, 0), Some(block))
                }
                5 => {
                    let number = number(&of(NumberOf(index, &one)));
                    (KeyOf(index, number), Some(two.as_bytes().to_vec()))
                }
                6 => (NumberOf(index, &one), Some(of(NumberOf(index, &two)))),
                9 => (KeyOf(index, *departed), None),
                10 => {
                    let mut rows = of(word("common"));
                    rows.pop();
                    (word("common"), Some(rows))
                }
                _ => (NumberOf(index, &one), None),
            };
            if case == 8 {
                let entry = table.entry_shape(1).entry(&[]).expect("an empty entry");
                changes.put_index(index, entry, note(1)).expect("an entry");
                // As many are pending as before, so a count alone tells nothing.
                let nothing = Key::from_bytes(&[]);
                changes
                    .delete_index(index, &nothing, &note(5))
                    .expect("a removal");
            }
            changes.stage_word(record, value).expect("stage a record");
        });
        let db = open(&folder);
        let verified = db.verify().map(drop);
        let told = match &verified {
            Ok(()) => case == 0,
            Err(error) => case > 0 && matches!(error, Error::StoreCorrupted { .. }),
        };
        assert!(
            told,
            "{what}: verify tells damage and only damage: {verified:?}"
        );
        if case == 10 {
            let purged = db.execute("PURGE FROM notes WHERE id = 4", &HashMap::new());
            assert!(
                matches!(purged, Err(Error::StoreCorrupted { .. })),
                "{what}: a PURGE that saved the rest would hide the damage and lose a note: {purged:?}"
            );
        }
    }
}

#[test]
fn a_row_of_a_table_without_a_declared_key_is_known_by_its_number_too() {
    let (folder, db) = notes("keyless", "n INTEGER");
    run(
        &db,
        "INSERT INTO notes VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    );
    run(&db, INDEX);
    run(&db, "DELETE FROM notes WHERE n = 2");
    db.verify().expect("verify works out the key of every row");
    let held = held(&folder);
    let found = (held.numbers.len(), held.departed.len());
    assert_eq!(
        found,
        (2, 1),
        "two rows stand in the block, one has departed"
    );
}

#[test]
fn the_second_of_two_writers_goes_on_from_the_block_of_the_first_until_that_block_goes() {
    let (folder, db) = notes("two-writers", "id INTEGER PRIMARY KEY");
    run(&db, INDEX);
    let save = |ids: std::ops::RangeInclusive<i64>| {
        let tx = db.transaction().expect("begin");
        for id in ids {
            let sql = format!("INSERT INTO notes VALUES ({id}, 'a refund')");
            tx.execute(&sql, &HashMap::new()).expect("save a note");
        }
        tx
    };
    save(1..=249).commit().expect("commit 249 notes");
    assert_eq!(
        check(&folder, &db, "249 notes").pending.len(),
        249,
        "none is in a block yet"
    );
    let writers = [save(250..=250), save(251..=251)];
    for tx in writers {
        tx.commit().expect("commit");
    }
    let held = check(&folder, &db, "both writers");
    assert_eq!(
        held.numbers.len(),
        250,
        "the first finds 250 pending and fills the block"
    );
    assert!(
        held.pending.iter().eq([&note(251)]),
        "the second finds its own alone"
    );
    run(&db, "DELETE FROM notes WHERE id <= 125");
    let held = check(&folder, &db, "half the block is deleted");
    assert_eq!(
        (held.pending.len(), held.keys.len()),
        (126, 0),
        "the last block goes whole and gives 125 notes back"
    );
    save(1..=124).commit().expect("commit 124 notes");
    let held = check(&folder, &db, "250 pending again");
    assert!(
        held.keys.keys().copied().eq(0..250),
        "without a block the next notes go into block 0, and no numbers are used up"
    );
}

/// `note`, a few words that many texts have, and one that no other text has.
fn text(draw: &mut impl FnMut(u64) -> u64, id: i64) -> String {
    let words = "refund refunded Refunding printer ERR-0042 err-7777 well-known don't café Straße \
                 the ab_12 42 -- LONGa LONGb";
    let words: Vec<&str> = words.split(' ').collect();
    let mut text = String::from("note ");
    for _ in 0..draw(5) {
        text += words[draw(words.len() as u64) as usize];
        text.push(' ');
    }
    // One text in twenty has no word at all.
    match draw(20) {
        0 => "-- !".into(),
        _ => text.replace("LONG", &"q".repeat(200)) + &format!("only{id}x{}", draw(1_000_000)),
    }
}

/// Several words, one of no text, one of every text with words, a code, its piece, a phrase, a long
/// word and no word.
const QUESTIONS: &str = "the refunded printer|kowalski|note|ERR-0042|err|\
                         \"well-known printer\"|LONGa|?!";

/// Of each text, for each question: whether it holds all words, and how strongly each.
type Cut = HashMap<String, Vec<(bool, Vec<u8>)>>;

type Sees<'a> = &'a dyn Fn(Option<ContextId>) -> bool;

/// Opens the word index as a search inside this transaction does.
fn search(
    tx: &Transaction<'_>,
    (sees, passed): (Sees<'_>, &dyn Fn(u64) -> Result<()>),
    quota: &Quota,
    then: impl FnOnce(&VisibleIndex<'_>, &mut Lease),
) {
    let staged = tx.staged();
    let index = index_of(staged.catalog.table("notes").expect("the table"));
    let mut held = quota.lease(0, "a test").expect("a lease");
    let open = VisibleIndex::open(&staged.changes, index, sees, passed, &mut held);
    then(&open.expect("open the index"), &mut held);
}

/// Asserts that the index gives a reader of everything and one of one Context what cutting every
/// text gives. A pending note is left to whoever searches, who reads its text.
fn check_search(tx: &Transaction<'_>, cut: &mut Cut, when: &str) {
    let english = Language::named("english");
    let questions = QUESTIONS.replace("LONG", &"q".repeat(200));
    let questions: Vec<_> = questions
        .split('|')
        .map(|words| (words, asked(words, english)))
        .collect();
    let sql = "SELECT id, ctx, body FROM notes WHERE body IS NOT NULL";
    let rows = tx.execute(sql, &HashMap::new()).expect("the notes");
    let mut notes = BTreeMap::new();
    for row in rows.rows() {
        let [Value::Int64(id), ctx, Value::Text(body)] = &row[..] else {
            panic!("a note: {row:?}");
        };
        cut.entry(body.to_string()).or_insert_with(|| {
            let of = questions.iter().map(|(_, question)| {
                let mut held = Vec::new();
                strengths(body, english, question, &mut held, &go_on).expect("strengths");
                let all = contains(body, english, question, false, &go_on);
                (all.expect("an answer"), held)
            });
            of.collect()
        });
        notes.insert(note(*id), (ctx, body));
    }
    for (at, (words, _)) in questions.iter().enumerate() {
        let sql = "SELECT id FROM notes WHERE body @@ $words ORDER BY id";
        let found = tx.execute(sql, &params! { "words" => *words });
        let found = found.expect("the notes with all the words");
        let with_all = notes.iter().filter(|(_, (_, body))| cut[&***body][at].0);
        let same = found.rows().iter().map(|row| key(row));
        assert!(
            same.eq(with_all.map(|(key, _)| key.clone())),
            "{when}: all with {words}"
        );
    }
    let (mut most, open) = (WORD_PENDING_ROWS as usize, tx.staged());
    let index = index_of(open.catalog.table("notes").expect("the table"));
    let mut changed = |_: &Key| {
        most += 1;
        Ok(true)
    };
    let walked = open.changes.staged(index.table, &mut changed);
    walked.expect("the rows it has changed");
    let one = |ctx| ctx == Some(ContextId::new(context(1)));
    let quota = Quota::for_request(Ceiling::Unlimited);
    for (all, sees) in [(true, &(|_| true) as Sees<'_>), (false, &one)] {
        search(tx, (sees, &go_on), &quota, |index, held| {
            let few = index.pending.len() < most;
            assert!(few, "{when}: only new and changed notes are pending");
            let mut seen: Vec<_> = notes.iter().collect();
            seen.retain(|(key, _)| !index.pending.contains(key));
            seen.retain(|(_, (ctx, _))| all || **ctx == Value::Uuid(context(1)));
            let seen: Vec<_> = seen
                .iter()
                .map(|(key, (_, body))| (*key, &cut[&***body]))
                .collect();
            for (at, (words, question)) in questions.iter().enumerate() {
                let what = format!("{when}, everything: {all}, {words}");
                let words = question.words.len();
                let rarity: Vec<f64> = (0..words).map(|word| (word as f64 + 2.0).ln()).collect();
                let mut fits = BTreeMap::new();
                let mut counts = vec![0; words];
                for (key, cut) in &seen {
                    let (_, strengths) = &cut[at];
                    let each = counts.iter_mut().zip(strengths);
                    each.for_each(|(count, strength)| *count += u64::from(*strength > 0));
                    let fit = fit(&rarity, strengths);
                    fits.extend(fit.map(|fit| (Key::clone(key), fit.to_bits())));
                }
                let counted = index.count(question).expect("the counts");
                let counts = (seen.len() as u64, counts);
                assert_eq!(counted, counts, "{what}: all in blocks, and by word");
                let mut found = BTreeMap::new();
                let mut each = |given: &mut [Fit]| {
                    for (fit, number) in given {
                        let twice = found.insert(index.key(*number)?, fit.to_bits());
                        assert_eq!(twice, None, "{what}: a note is given once");
                    }
                    Ok(())
                };
                let end = index.fits_by_block(question, &rarity, held, &mut each);
                end.expect("the fits");
                assert!(found == fits, "{what}: to the last bit the fit of the text");
            }
        });
    }
}

/// A store with the notes 0 to `last` in blocks: the first of Context 1, the others of Context 2.
fn many(name: &str, last: i64) -> Database {
    let (_, db) = notes(name, "id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID");
    let row = |id| match id {
        0 => "(0, $one, 'rare note')".into(),
        1 => "(1, $two, 'rare note')".into(),
        _ => format!("({id}, $two, 'note')"),
    };
    let rows: Vec<String> = (0..=last).map(row).collect();
    for rows in rows.chunks(1_000) {
        run(
            &db,
            &format!("INSERT INTO notes VALUES {}", rows.join(", ")),
        );
    }
    run(&db, INDEX);
    db
}

#[test]
fn a_search_holds_one_block_at_a_time_and_nothing_after_it() {
    let peaks = [1, 3].map(|blocks| {
        let db = many("full-blocks", i64::from(blocks * WORD_BLOCK_ROWS) - 1);
        let tx = db.transaction().expect("begin");
        let quota = Quota::for_request(Ceiling::Unlimited);
        search(&tx, (&|_| true, &go_on), &quota, |index, held| {
            let (before, mut given) = (held.bytes(), 0);
            let mut each = |fits: &mut [Fit]| {
                given += fits.len() as u32;
                Ok(())
            };
            let end = index.fits_by_block(&asked("note", None), &[1.0], held, &mut each);
            end.expect("the fits");
            assert_eq!(
                given,
                blocks * WORD_BLOCK_ROWS,
                "every note has the word, and is given once"
            );
            assert_eq!(held.bytes(), before, "nothing is kept after the call");
        });
        quota.peak_bytes()
    });
    assert!(peaks[0] > 0, "a block's fits are charged: {peaks:?}");
    let one = peaks[1] < 2 * peaks[0];
    assert!(one, "two blocks at once are twice as much: {peaks:?}");
}

#[test]
fn a_search_tells_of_each_record_it_asks_for_and_a_cancel_stops_it_there() {
    let (_, db) = notes("cancel", "id INTEGER PRIMARY KEY");
    let two = "INSERT INTO notes VALUES (1, 'a paper jam'), (2, 'a paper jam')";
    run(&db, two);
    run(&db, INDEX);
    let tx = db.transaction().expect("begin");
    let (told, stop) = (Cell::new(0), Cell::new(u64::MAX));
    let passed = |_| match told.replace(told.get() + 1) + 1 < stop.get() {
        true => Ok(()),
        false => Err(Error::QueryCanceled),
    };
    let quota = Quota::for_request(Ceiling::Unlimited);
    let open = tx.staged();
    search(&tx, (&|_| true, &passed), &quota, |index, held| {
        // The notes with all the words: a key is read for each, after all that a count asks for.
        for (words, keys) in [("a paper jam", 2), ("nobody wrote these five words", 0)] {
            let question = asked(words, None);
            let count = question.words.len();
            let (mut counted, least) = (0, 1 + count as u64);
            for call in ["fits_by_block", "count", "rows_with_all"] {
                let mut run_until = |record| {
                    told.set(0);
                    stop.set(record);
                    match call {
                        "rows_with_all" => {
                            let found = index.rows_with_all(&question, held);
                            found
                                .and_then(|mut found| found.keys(&open.changes, &passed))
                                .map(drop)
                        }
                        "count" => index.count(&question).map(drop),
                        _ => {
                            index.fits_by_block(&question, &vec![1.0; count], held, &mut |_| Ok(()))
                        }
                    }
                };
                run_until(u64::MAX).expect(call);
                let all = told.get();
                let records = if call == "rows_with_all" {
                    counted + keys
                } else {
                    least
                };
                counted = if call == "count" { all } else { 0 };
                let what = format!("{call} of '{words}'");
                assert!(
                    all >= records,
                    "{what} asks for {records} records, there or not, and tells of {all}"
                );
                for record in 1..=all {
                    let canceled = matches!(run_until(record), Err(Error::QueryCanceled));
                    let ended = canceled && told.get() == record;
                    assert!(ended, "{what} ends at {record} of {all}");
                }
            }
        }
    });
    drop(open);
    let sql = "DELETE FROM notes WHERE id = 1";
    tx.execute(sql, &HashMap::new()).expect("delete a note");
    let bytes = Cell::new(0);
    let passed = |read| {
        bytes.set(bytes.get() + read);
        Ok(())
    };
    let index = index_of(tx.staged().catalog.table("notes").expect("the table")).index;
    let number = NumberOf(index, &note(1)).key().as_bytes().len() as u64 + 4;
    search(&tx, (&|_| true, &passed), &quota, |_, _| ());
    assert!(
        bytes.get() >= note(1).as_bytes().len() as u64 + number,
        "opening reads the key of the deleted note and the record of its number, {number} bytes, \
         and tells of {}",
        bytes.get()
    );
}

#[test]
fn the_last_number_of_all_is_searched_and_a_block_beyond_it_is_damage() {
    let last = u32::MAX / WORD_BLOCK_ROWS;
    for (block, sound) in [(last, true), (last + 1, false)] {
        let (folder, db) = notes("last-number", "id INTEGER PRIMARY KEY");
        run(&db, "INSERT INTO notes VALUES (1, 'first')");
        run(&db, INDEX);
        db.close().expect("close");
        commit_staged(&folder, |changes| {
            let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
            let catalog = Catalog::load(changes.base(), &quota).expect("the tables");
            let index = index_of(catalog.table("notes").expect("the table")).index;
            // A full block without a Context, in which the row at the last place has the word.
            let mut rows = 0_u16.to_le_bytes().to_vec();
            rows.extend([NO_CONTEXT.to_le_bytes(); WORD_BLOCK_ROWS as usize].as_flattened());
            let [low, high] = (WORD_BLOCK_ROWS as u16 - 1).to_le_bytes();
            for (record, value) in [
                (Block(index, block), rows),
                (Word(index, block, "last"), vec![low, high, 1]),
                (KeyOf(index, u32::MAX), note(2).as_bytes().to_vec()),
            ] {
                changes.stage_word(record, Some(value)).expect("stage");
            }
        });
        let db = open(&folder);
        let tx = db.transaction().expect("begin");
        let quota = Quota::for_request(Ceiling::Unlimited);
        search(&tx, (&|_| true, &go_on), &quota, |index, held| {
            let (question, mut numbers) = (asked("last", None), Vec::new());
            let found = index.rows_with_all(&question, held);
            let mut each = |fits: &mut [Fit]| {
                numbers.extend(fits.iter().map(|fit| fit.1));
                Ok(())
            };
            let fits = index.fits_by_block(&question, &[1.0], held, &mut each);
            if sound {
                let keys = found.expect("the rows").keys(&tx.staged().changes, &go_on);
                let keys = keys.expect("the keys");
                assert_eq!(keys, [note(2)], "the last row has the word");
                fits.expect("the fits");
                assert_eq!(numbers, [u32::MAX], "the last row fits, by its number");
            } else {
                let damage = |error| matches!(error, Some(Error::StoreCorrupted { .. }));
                assert!(
                    damage(found.err()) && damage(fits.err()),
                    "no row can have a number of block {block}"
                );
            }
        });
    }
}

#[test]
fn verify_finds_a_departed_number_without_its_record_and_a_record_of_none() {
    // Note 4 is deleted and had the number 3; note 1 has the number 0.
    for case in 0..5 {
        let (folder, db) = notes("departed-records", "id INTEGER PRIMARY KEY");
        run(
            &db,
            "INSERT INTO notes VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
        );
        run(&db, INDEX);
        run(&db, "DELETE FROM notes WHERE id = 4");
        db.close().expect("close");
        commit_staged(&folder, |changes| {
            let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
            let catalog = Catalog::load(changes.base(), &quota).expect("the tables");
            let index = index_of(catalog.table("notes").expect("the table")).index;
            let (one, four) = (note(1), note(4));
            let (record, value) = match case {
                // As it is.
                0 => (Departed(index, &four, 3), Some(Vec::new())),
                1 => (Departed(index, &four, 3), None),
                2 => (Departed(index, &four, 3), Some(vec![0])),
                // Of a row that has not departed, and of a number that is not the note's.
                3 => (Departed(index, &one, 0), Some(Vec::new())),
                _ => (Departed(index, &four, 2), Some(Vec::new())),
            };
            changes.stage_word(record, value).expect("stage a record");
        });
        let verified = open(&folder).verify().map(drop);
        let damage = matches!(verified, Err(Error::StoreCorrupted { .. }));
        assert!(
            if case == 0 { verified.is_ok() } else { damage },
            "case {case}: {verified:?}"
        );
    }
}

#[test]
fn a_purge_of_one_note_goes_once_through_the_words_of_its_block_and_of_no_other() {
    let met = [1, 2].map(|blocks| {
        let (_, db) = notes("purge-of-one", "id INTEGER PRIMARY KEY");
        let tx = db.transaction().expect("begin");
        for id in 0..blocks * i64::from(WORD_BLOCK_ROWS) {
            let body = format!("INSERT INTO notes VALUES ({id}, 'note{id} of a refund')");
            tx.execute(&body, &HashMap::new()).expect("save a note");
        }
        tx.commit().expect("commit the notes");
        run(&db, INDEX);
        // In each block stand the words that one note had before.
        let tx = db.transaction().expect("begin");
        for block in 0..blocks {
            let id = block * i64::from(WORD_BLOCK_ROWS);
            let sql = format!("UPDATE notes SET body = 'paid' WHERE id = {id}");
            tx.execute(&sql, &HashMap::new()).expect("change a note");
        }
        tx.commit().expect("commit the changes");
        WORD_RECORDS_MET.set(0);
        run(&db, "PURGE FROM notes WHERE id = 7");
        WORD_RECORDS_MET.get()
    });
    // Its block has a word for each note and three that all have; a tenth is for all else it reads.
    // The second block has a word of its own for each note.
    let once = u64::from(WORD_BLOCK_ROWS) + 3;
    assert!(
        met[0] > 0 && met.iter().all(|met| *met < once + once / 10),
        "a PURGE reads each of the {once} words of its note's block once at most, and none of another \
         block: {met:?}"
    );
}

/// Each note has 20 words out of 2,000, so every block has them all. The texts of three blocks are
/// more than are cut in one go.
#[test]
fn a_word_index_is_built_with_each_text_loaded_once_and_no_block_gone_through_again() {
    const WORDS: u64 = 2_000;
    let text = |id: i64| {
        let words = (0..20).map(|at| format!("word{}", (id + 100 * at) % WORDS as i64));
        words.collect::<Vec<_>>().join(" ") + &" -".repeat(1_000)
    };
    let met = [1, 3].map(|blocks| {
        let (folder, db) = notes("build-of-blocks", "id INTEGER PRIMARY KEY");
        let count = blocks * u64::from(WORD_BLOCK_ROWS);
        let tx = db.transaction().expect("begin");
        for id in 0..count as i64 {
            let given = params! { "id" => id, "body" => text(id) };
            tx.execute("INSERT INTO notes VALUES ($id, $body)", &given)
                .expect("save a note");
        }
        tx.commit().expect("commit the notes");
        WORD_RECORDS_MET.set(0);
        TEXTS_LOADED.set(0);
        run(&db, INDEX);
        let (met, loaded) = (WORD_RECORDS_MET.get(), TEXTS_LOADED.get());
        assert!(
            (1..=count).contains(&loaded),
            "to put {count} texts into the index {loaded} are loaded"
        );
        db.close().expect("close");
        let held = held(&folder);
        let each = |(number, words): (&u32, &Words)| {
            let of = |word: &String| (number / WORD_BLOCK_ROWS, word.clone());
            words.keys().map(of).collect::<Vec<_>>()
        };
        let kept = held
            .words
            .iter()
            .flat_map(each)
            .collect::<BTreeSet<_>>()
            .len() as u64;
        assert!(
            kept <= blocks * WORDS,
            "{blocks} blocks have a record for each of {WORDS} words at most, not {kept}"
        );
        met
    });
    // The words of a block are read again only while it is filled. Half a block's words are for where
    // the texts that are cut in one go end.
    assert!(
        met[1] <= 3 * met[0].max(WORDS) + WORDS / 2,
        "three blocks read three times the records of one, and none of a full block: {met:?}"
    );
}

#[test]
fn a_purge_of_more_numbers_than_are_gathered_at_once_takes_each_out() {
    // A number is 4 bytes; numbers of 2 MiB and more are not gathered at once.
    const NUMBERS: u32 = (2 << 20) / 4 + 3 * WORD_BLOCK_ROWS;
    const KEYS: u32 = 3_001;
    let (folder, db) = notes("many-numbers", "id INTEGER PRIMARY KEY");
    run(&db, INDEX);
    db.close().expect("close");
    commit_staged(&folder, |changes| {
        let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
        let catalog = Catalog::load(changes.base(), &quota).expect("the tables");
        let table = catalog.table("notes").expect("the table");
        let index = index_of(table).index;
        let blocks = NUMBERS.div_ceil(WORD_BLOCK_ROWS);
        let stage = |changes: &mut ChangeSet, record: WordRecord<'_>, value| {
            changes.stage_word(record, Some(value)).expect("stage");
        };
        // The numbers of a key lie in blocks all over the index.
        for number in 0..NUMBERS {
            let key = note(i64::from(number % KEYS));
            stage(changes, Departed(index, &key, number), Vec::new());
            stage(changes, KeyOf(index, number), key.as_bytes().to_vec());
        }
        let every: Vec<u8> = (0..WORD_BLOCK_ROWS as u16)
            .flat_map(|place| [place.to_le_bytes()[0], place.to_le_bytes()[1], 1])
            .collect();
        for block in 0..blocks {
            stage(changes, Word(index, block, "gone"), every.clone());
        }
        // The last key is not of this PURGE.
        for key in 0..KEYS - 1 {
            let key = note(i64::from(key));
            changes.note(b'N', table.id, &key).expect("take a key");
        }
        erase(changes, table, &quota).expect("erase");
        changes.end_statement();
        let mut left = [0; 3];
        let none = Key::from_bytes(&[]);
        for from in [Departed(index, &none, 0), KeyOf(index, 0)] {
            let mut each = |record: WordRecord<'_>, _: &[u8]| {
                let (at, number) = match record {
                    Departed(_, _, number) => (0, number),
                    KeyOf(_, number) => (1, number),
                    _ => return Ok(false),
                };
                assert_eq!(number % KEYS, KEYS - 1, "of a key that is not taken");
                left[at] += 1;
                Ok(true)
            };
            changes.words(from, &mut each).expect("the records left");
        }
        for block in 0..blocks {
            let mut each = |_: WordRecord<'_>, rows: &[u8]| {
                for row in rows.chunks(3) {
                    let place = u32::from(u16::from_le_bytes([row[0], row[1]]));
                    let number = block * WORD_BLOCK_ROWS + place;
                    let past = number >= NUMBERS;
                    assert!(past || number % KEYS == KEYS - 1, "{number} is erased");
                    left[2] += u32::from(!past);
                }
                Ok(true)
            };
            let word = Word(index, block, "");
            changes.words(word, &mut each).expect("the words left");
        }
        assert_eq!(left, [NUMBERS / KEYS; 3], "all of the key that stays");
    });
}

#[test]
fn a_long_life_leaves_in_the_index_the_words_of_the_living_notes_and_no_others() {
    long_life("life", 500);
}

#[test]
fn a_long_life_of_more_notes_than_a_block_has_leaves_the_words_of_the_living_notes_alone() {
    long_life("life-of-many", i64::from(WORD_BLOCK_ROWS) + 104);
}

/// Every kind of write once, in an order that a seed gives, to a table that starts with `first`
/// notes. After each the index is what the notes say.
fn long_life(name: &str, first: i64) {
    let many = first > i64::from(WORD_BLOCK_ROWS);
    const SEED: u64 = 0x5EED_0042;
    println!("seed {SEED:#x}");
    let mut state = SEED;
    let mut draw = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) % below
    };
    let columns = "id INTEGER PRIMARY KEY, ctx UUID CONTEXT_ID, n INTEGER DEFAULT 0, v VECTOR(2), \
                   pad TEXT DEFAULT 'PAD'";
    let (folder, mut db) = notes(name, &columns.replace("PAD", &"-".repeat(600)));
    run(&db, INDEX);
    let mut before = check(&folder, &db, "an empty table");
    let mut cut = Cut::new();
    let mut steps: Vec<u64> = (0..18).collect();
    for at in (1..steps.len()).rev() {
        steps.swap(at, draw(at as u64 + 1) as usize);
    }
    // The most come first, for the other steps to have notes to change.
    steps.sort_by_key(|step| *step != 4);
    for (at, step) in steps.into_iter().enumerate() {
        let used = || -> BTreeSet<Key> {
            let used = db.execute("SELECT id FROM notes", &HashMap::new());
            let used = used.expect("the keys");
            used.rows().iter().map(|row| key(row)).collect()
        };
        let from = match step {
            4 => 1,
            // The last hundred.
            12 => {
                let used = used();
                let mut ids = (1..).filter(|id| used.contains(&note(*id)));
                ids.nth(used.len() - 100).expect("a note")
            }
            _ => 1 + draw(first as u64) as i64,
        };
        let far = if step == 12 { 3 } else { draw(4) };
        let to = from + [0, 40, 400, 1_000][far as usize];
        let span = format!("WHERE id BETWEEN {from} AND {to}");
        let when = format!("seed {SEED:#x}, step {step}, {span}");
        let change = match step {
            0..=4 => {
                let rows = [1, 249, 250, 251, first as usize];
                // Keys of deleted notes are used again.
                let used = used();
                let free = (from..).filter(|id| !used.contains(&note(*id)));
                let tx = db.transaction().expect("begin");
                for id in free.take(rows[step as usize]) {
                    let v = match id % 2 {
                        0 => Value::Vector(vec![id as f32, 1.0]),
                        _ => Value::Null,
                    };
                    let ctx = match id % 4 {
                        3 => Value::Null,
                        n => Value::Uuid(context(n as u128)),
                    };
                    tx.execute(
                            "INSERT INTO notes (id, ctx, v, body) VALUES ($id, $ctx, $v, $body)",
                            &params! { "id" => id, "ctx" => ctx, "v" => v, "body" => text(&mut draw, id) },
                        )
                        .expect("save a note");
                }
                if !many {
                    check_search(&tx, &mut cut, &format!("{when}, not committed"));
                }
                tx.commit().expect("commit the notes");
                String::new()
            }
            // A part ends at 1 MiB, and 2,000 rows of 600 bytes are more.
            5 => {
                let half = first / 2;
                format!("UPDATE notes SET body = 'note: refund them all' WHERE id > {half}")
            }
            6 => format!("UPDATE notes SET body = 'note: the printer' {span}"),
            7 => format!("UPDATE notes SET ctx = $two {span}"),
            8 => format!("UPDATE notes SET body = NULL {span}"),
            9 | 10 => format!("DELETE FROM notes {span}"),
            11 => format!("PURGE FROM notes {span}"),
            // Of the first block and of the last in one statement.
            12 => format!("PURGE FROM notes {span} OR id < 20"),
            13 => format!("UPDATE notes SET n = n + 1 {span}"),
            14 => {
                let tx = db.transaction().expect("begin");
                for sql in [
                    &format!("DELETE FROM notes {span}"),
                    "INSERT INTO notes (id, body) VALUES (9999, 'a first note')",
                    "UPDATE notes SET body = 'a second note' WHERE id = 9999",
                    "DELETE FROM notes WHERE id < 20",
                    "INSERT INTO notes (id, ctx, body) VALUES (5, $one, 'note: a refund')",
                    "UPDATE notes SET body = 'note: the printer' WHERE id BETWEEN 900 AND 1000",
                    "UPDATE notes SET ctx = $one WHERE id BETWEEN 1000 AND 1100",
                    "UPDATE notes SET n = n + 1 WHERE id BETWEEN 1100 AND 1200",
                ] {
                    let given = params! { "one" => context(1) };
                    tx.execute(sql, &given).expect("a step of it");
                }
                check_search(&tx, &mut cut, &format!("{when}, not committed"));
                if many {
                    tx.commit().expect("commit");
                }
                String::new()
            }
            15 => {
                db.close().expect("close");
                db = open(&folder);
                String::new()
            }
            16 => {
                run(&db, "DROP INDEX body_words ON notes");
                db.verify()
                    .expect("a store that still clears a dropped index is sound");
                INDEX.into()
            }
            _ => {
                run(&db, "ALTER TABLE notes DROP COLUMN ctx");
                let bare = compare(&folder, &db, &format!("{when}, dropped"));
                assert!(
                    bare.pending.is_empty() && bare.contexts.values().all(BTreeSet::is_empty),
                    "{when}: without the column no block names a Context"
                );
                let column = "ctx UUID CONTEXT_ID DEFAULT";
                format!("ALTER TABLE notes ADD COLUMN {column} '{}'", context(3))
            }
        };
        if !change.is_empty() {
            run(&db, &change);
        }
        // To verify many notes takes most of the time: here after the last step.
        let after = match many {
            false => check(&folder, &db, &when),
            true => compare(&folder, &db, &when),
        };
        // Of many notes every sixth state of the index, each of which `compare` finds right.
        if !many || at % 6 == 5 {
            check_search(&db.transaction().expect("begin"), &mut cut, &when);
        }
        match step {
            0..=4 => assert!(
                after.keys.iter().take(before.keys.len()).eq(&before.keys),
                "{when}: where no note departs, each number stays and new ones are higher"
            ),
            11 | 12 => {
                let purged = |key: &&Key| {
                    (note(from)..=note(to)).contains(key) || step == 12 && **key < note(20)
                };
                let mut gone = after.departed.iter().filter(purged);
                assert_eq!(gone.next(), None, "{when}: of a purged note no key stays");
            }
            13 | 15 => assert_eq!(after, before, "{when}: the index stays as it was"),
            14 if !many => assert_eq!(after, before, "{when}: rolled back"),
            16 => assert!(
                after.pending.is_empty(),
                "{when}: every note is put into a block"
            ),
            17 => {
                let default = BTreeSet::from([context(3)]);
                assert!(
                    after.pending.is_empty() && after.contexts.values().all(|c| *c == default),
                    "{when}: every note is put into a block again, under the default Context"
                );
            }
            _ => (),
        }
        before = after;
    }
    let copy = folder.join("copy");
    db.export_snapshot(&copy).expect("export");
    assert_eq!(
        compare(&copy, &open(&copy), "the copy"),
        before,
        "an export has the whole index"
    );
    db.finish_background_work()
        .expect("clear the dropped indexes");
    assert_eq!(
        check(&folder, &db, "cleared"),
        before,
        "clearing takes nothing of the living one"
    );
}
