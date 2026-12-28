//! The life of a note in a word index: it waits, goes into a block with others, and departs.

use std::ops::Bound::Unbounded;

use super::text::{Gathered, each_strength, most_word_bytes};
use crate::memory::{Lease, Quota};
use crate::policy::search::{WORD_BLOCK_ROWS, WORD_PENDING_ROWS, WORD_TEXT_BYTES};
use crate::schema::{Catalog, Table};
use crate::store::WordRecord::{self, Block, Departed, KeyOf, NumberOf, Word};
use crate::store::{ChangeSet, Entry, IndexId, KEY_LIMIT, Key, Read, Row, digest, kept};
use crate::types::{ContextId, Damage, Error, Result, Value, WordIndex, WordSearch};

/// In a `Block` record, the place of a row that has departed, and of one without a Context.
pub(super) const DEPARTED: u16 = u16::MAX;
pub(super) const NO_CONTEXT: u16 = u16::MAX - 1;
/// The most memory one `BlockRows` takes.
pub(super) const BLOCK_BYTES: u64 = WORD_BLOCK_ROWS as u64 * (16 + 2);
/// The most bytes held at once of words on their way into a block or out of one, and of the numbers
/// of rows that go out.
const GATHERED_BYTES: u64 = 2 << 20;

/// A row on its way into a block: its key, its Context and its text.
pub(crate) type Note = (Key, Option<ContextId>, String);

/// What a `Block` record says: the Contexts once each, and for the row at each place which one it
/// has, `NO_CONTEXT` or `DEPARTED`.
#[derive(Default)]
pub(super) struct BlockRows {
    pub(super) contexts: Vec<[u8; 16]>,
    pub(super) rows: Vec<u16>,
}

/// The rows that hold the word of a `Word` record: the place of each in the block, and how strongly
/// it holds the word. `None` for a record that is damaged.
pub(super) fn holders(value: &[u8]) -> Option<impl Iterator<Item = (u16, u8)> + Clone> {
    let (rows, odd) = value.as_chunks::<3>();
    let holder = |[low, high, strength]: &[u8; 3]| (u16::from_le_bytes([*low, *high]), *strength);
    odd.is_empty().then(|| rows.iter().map(holder))
}

/// One of the `holders`, as the record has it.
fn encode_holder((place, strength): (u16, u8)) -> [u8; 3] {
    let [low, high] = place.to_le_bytes();
    [low, high, strength]
}

/// The number of the first row of a block. `None` past the last block that has numbers.
pub(super) fn first_number(block: u32) -> Option<u32> {
    block.checked_mul(WORD_BLOCK_ROWS)
}

/// The place of a row in its block.
fn place(number: u32) -> usize {
    (number % WORD_BLOCK_ROWS) as usize
}

impl BlockRows {
    fn read(read: &dyn Read, index: IndexId, block: u32) -> Result<BlockRows> {
        let found = kept(read, &Block(index, block).key(), BlockRows::decode)?;
        found.flatten().ok_or_else(|| read.damaged(Damage::Record))
    }

    pub(super) fn decode(value: &[u8]) -> Option<BlockRows> {
        let (count, rest) = value.split_first_chunk()?;
        let count = usize::from(u16::from_le_bytes(*count));
        let (contexts, rows) = rest.split_at_checked(16 * count)?;
        let (rows, odd) = rows.as_chunks::<2>();
        let rows: Vec<u16> = rows.iter().map(|row| u16::from_le_bytes(*row)).collect();
        let known = |row: &u16| *row >= NO_CONTEXT || usize::from(*row) < count;
        let sound = odd.is_empty() && rows.len() <= WORD_BLOCK_ROWS as usize;
        (sound && rows.iter().all(known)).then(|| BlockRows {
            contexts: contexts.as_chunks().0.to_vec(),
            rows,
        })
    }

    /// The record. A Context that no living row has any more is left out.
    fn encode(&self) -> Vec<u8> {
        let (mut contexts, mut places) = (Vec::new(), vec![None; self.contexts.len()]);
        let mut rows = Vec::new();
        for row in &self.rows {
            let row = self.contexts.get(usize::from(*row)).map_or(*row, |id| {
                *places[usize::from(*row)].get_or_insert_with(|| {
                    contexts.push(*id);
                    (contexts.len() - 1) as u16
                })
            });
            rows.extend(row.to_le_bytes());
        }
        let count = (contexts.len() as u16).to_le_bytes();
        [&count, contexts.as_flattened(), &rows].concat()
    }

    fn push(&mut self, context: Option<ContextId>) {
        let row = context.map_or(NO_CONTEXT, |ContextId(id)| {
            let id = id.into_bytes();
            let known = self.contexts.iter().position(|known| *known == id);
            known.unwrap_or_else(|| {
                self.contexts.push(id);
                self.contexts.len() - 1
            }) as u16
        });
        self.rows.push(row);
    }

    fn row(&self, number: u32) -> Option<u16> {
        self.rows.get(place(number)).copied()
    }

    fn departed(&self) -> usize {
        self.rows.iter().filter(|row| **row == DEPARTED).count()
    }
}

/// Adds the rows of each word to the word's record, behind those of lower places.
fn put_words(
    changes: &mut ChangeSet,
    (index, block): (IndexId, u32),
    gathered: &mut Gathered<(u16, u8)>,
) -> Result<()> {
    gathered.each_different(|word, same| {
        let record = Word(index, block, word);
        let before = kept(&*changes, &record.key(), <[u8]>::to_vec)?;
        let mut rows = before.unwrap_or_default();
        rows.extend(same.iter().flat_map(|(_, holder)| encode_holder(*holder)));
        changes.stage_word(record, Some(rows))
    })
}

/// The word indexes of a table, each with the column it is over.
pub(crate) fn indexes(table: &Table) -> impl Iterator<Item = (usize, WordIndex)> {
    let columns = table.meta.columns.iter().enumerate();
    columns.filter_map(|(at, column)| match column.word_search {
        WordSearch::Indexed(index) => Some((at, index)),
        _ => None,
    })
}

/// Brings the word indexes in step with the rows this write changed. The departed rows are marked
/// first, or a deleted row would be pending again; then half-empty blocks give their rows back, and
/// only then the pending ones are counted, those among them.
pub(crate) fn stage_records(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<()> {
    let tables = changes.changed_tables();
    let tables = tables.filter_map(|changed| catalog.by_id(changed.id));
    let all = tables.flat_map(|table| indexes(table).map(move |(at, index)| (table, at, index)));
    for (table, column, index) in all.collect::<Vec<_>>() {
        let id = index.index;
        if changes.staged_entries(id).next().is_none() {
            continue;
        }
        let mut held = quota.lease(2 * BLOCK_BYTES, "word index")?;
        mark_departed(changes, index, &mut held)?;
        if pending_rows(&*changes, id)? < WORD_PENDING_ROWS {
            continue;
        }
        loop {
            let mut held = held.split(0);
            let rows = pending(changes, table, column, id, &mut held)?;
            if rows.is_empty() {
                break;
            }
            write_blocks(changes, index, &rows, &|_| Ok(()), &mut held)?;
            for (key, ..) in &rows {
                changes.delete_index(id, &Key::from_bytes(&[]), key)?;
            }
        }
    }
    Ok(())
}

/// The rows that wait for a block, counted up to as many as make one.
fn pending_rows(read: &dyn Read, index: IndexId) -> Result<u64> {
    let mut waiting = read.index(index, Unbounded, Unbounded, false)?;
    let mut counted = waiting.by_ref().take(WORD_PENDING_ROWS as usize);
    counted.try_fold(0, |count, entry| entry.map(|_| count + 1))
}

/// Whether a save that adds `rows` rows to the word index builds a block of it.
pub(crate) fn will_build_block(read: &dyn Read, index: IndexId, rows: u64) -> Result<bool> {
    Ok(pending_rows(read, index)? + rows >= WORD_PENDING_ROWS)
}

/// Marks the number that each changed or deleted row had as departed. A block of which half has
/// now departed gives the others back.
fn mark_departed(changes: &mut ChangeSet, index: WordIndex, held: &mut Lease) -> Result<()> {
    let id = index.index;
    let mut keys = held.split(0);
    let mut departed = Vec::new();
    for key in changes.staged_entries(id) {
        if let Some(number) = number_of(&*changes, id, key)? {
            keys.grow(key.as_bytes().len() as u64)?;
            keys.reserve(&mut departed)?;
            departed.push((number, key.clone()));
        }
    }
    departed.sort_unstable_by_key(|(number, _)| *number);
    let block_of = |(number, _): &(u32, Key)| number / WORD_BLOCK_ROWS;
    for gone in departed.chunk_by(|one, other| block_of(one) == block_of(other)) {
        let block = block_of(&gone[0]);
        let mut all = BlockRows::read(&*changes, id, block)?;
        for (number, key) in gone {
            let row = all.rows.get_mut(place(*number));
            *row.ok_or_else(|| changes.damaged(Damage::Record))? = DEPARTED;
            changes.stage_word(NumberOf(id, key), None)?;
            changes.stage_word(Departed(id, key, *number), Some(Vec::new()))?;
        }
        if 2 * all.departed() < all.rows.len() {
            changes.stage_word(Block(id, block), Some(all.encode()))?;
        } else {
            return_to_pending(changes, id, (block, &all), held)?;
        }
    }
    Ok(())
}

/// Makes the living rows of a block pending again and takes the block away whole. Its numbers may
/// be given again, for nothing names them any more.
fn return_to_pending(
    changes: &mut ChangeSet,
    id: IndexId,
    (block, all): (u32, &BlockRows),
    held: &mut Lease,
) -> Result<()> {
    let mut held = held.split(0);
    let mut keys = Vec::new();
    each_key(&*changes, id, block, &mut |number, key| {
        held.grow(key.as_bytes().len() as u64)?;
        held.reserve(&mut keys)?;
        keys.push((number, key.clone()));
        Ok(())
    })?;
    for (number, key) in keys {
        changes.stage_word(KeyOf(id, number), None)?;
        if all.row(number) == Some(DEPARTED) {
            changes.stage_word(Departed(id, &key, number), None)?;
        } else {
            changes.stage_word(NumberOf(id, &key), None)?;
            let (entry, cut) = (Key::from_bytes(&[]), None);
            changes.put_index(id, Entry { key: entry, cut }, key)?;
        }
    }
    take_from_words(changes, id, block, &|_| true, &mut held)?;
    changes.stage_word(Block(id, block), None)
}

/// Gives the rows numbers and puts their words into the last block and new ones. Of rows that were
/// pending the entries are left to the caller. `passed` is told the bytes of text gone through.
pub(crate) fn write_blocks(
    changes: &mut ChangeSet,
    index: WordIndex,
    rows: &[Note],
    passed: &dyn Fn(u64) -> Result<()>,
    held: &mut Lease,
) -> Result<()> {
    let id = index.index;
    let mut held = held.split(0);
    held.grow(BLOCK_BYTES)?;
    let mut gathered = Gathered::new(held.split(0));
    let (mut block, mut all) = last_block(&*changes, id, u32::MAX)?.unwrap_or_default();
    for (key, context, text) in rows {
        if all.rows.len() == WORD_BLOCK_ROWS as usize {
            put_words(changes, (id, block), &mut gathered)?;
            changes.stage_word(Block(id, block), Some(all.encode()))?;
            (block, all) = (block + 1, BlockRows::default());
        }
        let place = all.rows.len() as u16;
        let first = first_number(block).ok_or(Error::WordRowNumbersUsedUp)?;
        let number = first + u32::from(place);
        // What is worked out from the text while its words are found.
        let mut working = held.split(0);
        working.grow(most_word_bytes(text))?;
        let mut each = |word: &str, strength| {
            if gathered.held.bytes() > GATHERED_BYTES {
                put_words(changes, (id, block), &mut gathered)?;
            }
            gathered.push(word, (place, strength))
        };
        each_strength(text, index.language, passed, &mut working, &mut each)?;
        all.push(*context);
        changes.stage_word(KeyOf(id, number), Some(key.as_bytes().to_vec()))?;
        changes.stage_word(NumberOf(id, key), Some(number.to_le_bytes().to_vec()))?;
    }
    put_words(changes, (id, block), &mut gathered)?;
    changes.stage_word(Block(id, block), Some(all.encode()))
}

/// Adds a row to those that go into blocks together. Answers whether they go now: they are as many
/// as go into one block, or their texts have as many bytes as are held at once.
pub(crate) fn add_to_batch(rows: &mut Vec<Note>, row: Note, held: &mut Lease) -> Result<bool> {
    held.grow((row.0.as_bytes().len() + row.2.len()) as u64)?;
    held.reserve(rows)?;
    rows.push(row);
    Ok(rows.len() == WORD_BLOCK_ROWS as usize || held.bytes() >= WORD_TEXT_BYTES)
}

/// The first pending rows of an index, as many as go into blocks together.
fn pending(
    read: &dyn Read,
    table: &Table,
    column: usize,
    index: IndexId,
    held: &mut Lease,
) -> Result<Vec<Note>> {
    let (mut rows, mut cover) = (Vec::new(), held.peak_lease());
    for entry in read.index(index, Unbounded, Unbounded, false)? {
        let (_, key, _) = entry?;
        let row = read.row(table.id, &key, &mut cover)?;
        let mut loaded = held.split(0);
        let note = row.map(|row| text_and_context(read, table, column, &row, &mut loaded));
        let note = note.transpose()?.flatten();
        let (text, context) = note.ok_or_else(|| read.damaged(Damage::Record))?;
        if add_to_batch(&mut rows, (key, context, text), held)? {
            break;
        }
    }
    Ok(rows)
}

/// The text of a row and its Context, `None` for a NULL.
pub(crate) fn text_and_context(
    read: &dyn Read,
    table: &Table,
    column: usize,
    row: &Row,
    loaded: &mut Lease,
) -> Result<Option<(String, Option<ContextId>)>> {
    #[cfg(test)]
    super::tests::TEXTS_LOADED.with(|loaded| loaded.set(loaded.get() + 1));
    let Value::Text(text) = table.value(row, column, read, loaded)? else {
        return Ok(None);
    };
    let context = table.rules.context_column;
    let context = context.map(|at| table.value(row, at, read, loaded));
    Ok(Some(match context.transpose()? {
        Some(Value::Uuid(id)) => (text, Some(ContextId(id))),
        _ => (text, None),
    }))
}

/// What `decode` makes of the value of a record, `None` when it is not there. A value it makes
/// nothing of is damaged. `passed` hears of the record before it is looked for, so a search for many
/// that are not there can be stopped too, and then of the value.
pub(super) fn find<T>(
    read: &dyn Read,
    record: WordRecord<'_>,
    passed: &dyn Fn(u64) -> Result<()>,
    mut decode: impl FnMut(&[u8]) -> Option<T>,
) -> Result<Option<T>> {
    let key = record.key();
    passed(key.as_bytes().len() as u64)?;
    let found = kept(read, &key, |value| {
        passed(value.len() as u64)?;
        decode(value).ok_or_else(|| read.damaged(Damage::Record))
    })?;
    found.transpose()
}

/// The number a row has now, `None` while it is in no block.
pub(crate) fn number_of(read: &dyn Read, index: IndexId, key: &Key) -> Result<Option<u32>> {
    find(read, NumberOf(index, key), &|_| Ok(()), decode_number)
}

/// The number that a `NumberOf` record says.
pub(super) fn decode_number(value: &[u8]) -> Option<u32> {
    value.try_into().ok().map(u32::from_le_bytes)
}

/// The last block up to `most`.
fn last_block(read: &dyn Read, index: IndexId, most: u32) -> Result<Option<(u32, BlockRows)>> {
    let mut found = None;
    read.words(Block(index, most), &mut |record, value| {
        if let Block(_, block) = record {
            let all = BlockRows::decode(value);
            found = Some((block, all.ok_or_else(|| read.damaged(Damage::Record))?));
        }
        Ok(false)
    })?;
    Ok(found)
}

/// Calls `each` with every number of a block that has a key, and the key.
fn each_key(
    read: &dyn Read,
    index: IndexId,
    block: u32,
    each: &mut dyn FnMut(u32, &Key) -> Result<()>,
) -> Result<()> {
    let first = first_number(block).ok_or_else(|| read.damaged(Damage::Record))?;
    read.words(KeyOf(index, first), &mut |record, key| match record {
        KeyOf(_, number) if number / WORD_BLOCK_ROWS == block => {
            each(number, &Key::from_bytes(key)).map(|()| true)
        }
        _ => Ok(false),
    })
}

/// Takes the rows at the places that are `gone` out of the words of a block. A word that no row is
/// left with goes whole.
fn take_from_words(
    changes: &mut ChangeSet,
    index: IndexId,
    block: u32,
    gone: &dyn Fn(u16) -> bool,
    held: &mut Lease,
) -> Result<()> {
    let mut from = Some(String::new());
    while let Some(first) = from.take() {
        let (mut held, mut cut) = (held.split(0), Vec::new());
        changes.words(Word(index, block, &first), &mut |record, value| {
            let Word(_, _, word) = record else {
                return Ok(false);
            };
            if held.bytes() > GATHERED_BYTES {
                from = Some(word.to_owned());
                return Ok(false);
            }
            let rows = holders(value).ok_or_else(|| changes.damaged(Damage::Record))?;
            if rows.clone().any(|(place, _)| gone(place)) {
                let left = rows.filter(|(place, _)| !gone(*place));
                let left: Vec<u8> = left.flat_map(encode_holder).collect();
                held.grow((word.len() + left.len()) as u64)?;
                held.reserve(&mut cut)?;
                cut.push((word.to_owned(), left));
            }
            Ok(true)
        })?;
        for (word, left) in cut {
            let left = (!left.is_empty()).then_some(left);
            changes.stage_word(Word(index, block, &word), left)?;
        }
    }
    Ok(())
}

/// Calls `each` once with every key that has a `Departed` record.
pub(crate) fn for_each_departed_key(
    read: &dyn Read,
    table: &Table,
    each: &mut dyn FnMut(&Key) -> Result<()>,
) -> Result<()> {
    for (_, WordIndex { index, .. }) in indexes(table) {
        let mut last = None;
        read.words(
            Departed(index, &Key::from_bytes(&[]), 0),
            &mut |record, _| {
                if let Departed(_, key, _) = record
                    && last.as_ref() != Some(key)
                {
                    each(last.insert(key.clone()))?;
                }
                Ok(true)
            },
        )?;
    }
    Ok(())
}

/// Takes the words and the keys of the rows of a `PURGE` out of their blocks. They are marked as
/// departed by now, and the number a row has now is never taken.
pub(crate) fn erase(changes: &mut ChangeSet, table: &Table, quota: &Quota) -> Result<()> {
    let mut held = quota.lease(2 * KEY_LIMIT as u64, "purge words")?;
    for (_, WordIndex { index, .. }) in indexes(table) {
        let mut next = changes.erased_from(table.id, &Key::from_bytes(&[]), quota)?;
        while next.is_some() {
            let (mut held, mut gone) = (held.split(0), Vec::new());
            while held.bytes() <= GATHERED_BYTES
                && let Some(key) = &next
            {
                let known = gone.len();
                changes.words(Departed(index, key, 0), &mut |record, _| match record {
                    Departed(_, of, number) if of == key => {
                        held.reserve(&mut gone)?;
                        gone.push(number);
                        Ok(held.bytes() <= GATHERED_BYTES)
                    }
                    _ => Ok(false),
                })?;
                for &number in &gone[known..] {
                    changes.stage_word(Departed(index, key, number), None)?;
                }
                // Of a key that has more numbers the others are met when these are gone.
                if held.bytes() <= GATHERED_BYTES {
                    let past = Key::from_bytes(&[key.as_bytes(), &[0]].concat());
                    next = changes.erased_from(table.id, &past, quota)?;
                }
            }
            gone.sort_unstable();
            let block_of = |number: &u32| number / WORD_BLOCK_ROWS;
            for gone in gone.chunk_by(|one, other| block_of(one) == block_of(other)) {
                for &number in gone {
                    changes.stage_word(KeyOf(index, number), None)?;
                }
                let gone_at = |at| gone.binary_search_by_key(&usize::from(at), |n| place(*n));
                let block = block_of(&gone[0]);
                take_from_words(changes, index, block, &|at| gone_at(at).is_ok(), &mut held)?;
            }
        }
    }
    Ok(())
}

/// Checks one block against its rows. Of each living row it says exactly the words of its text and
/// its Context, and its number and its key lead to each other. The place of a departed row is only
/// looked at for its form: its words may stand there until a `PURGE`, or until half the block has
/// departed, and as long its key and the `Departed` record by which the `PURGE` finds them.
pub(crate) fn verify_block(
    read: &dyn Read,
    table: &Table,
    (column, index): (usize, WordIndex),
    block: u32,
    held: &mut Lease,
    damage: &dyn Fn() -> Error,
) -> Result<()> {
    let id = index.index;
    let mut held = held.split(0);
    held.grow(BLOCK_BYTES + 16 * u64::from(WORD_BLOCK_ROWS))?;
    let all = BlockRows::read(read, id, block)?;
    // The words of a row in one number, whatever their order: the block has them word by word.
    let sum_of = |word: &str, strength: u8| {
        u128::from_be_bytes(digest(word)).wrapping_mul(u128::from(strength) + 1)
    };
    let mut block_sums = vec![0_u128; all.rows.len()];
    read.words(Word(id, block, ""), &mut |record, value| {
        let (Word(_, _, word), Some(rows)) = (record, holders(value)) else {
            return Err(damage());
        };
        let mut before = None;
        for (place, strength) in rows {
            let row = block_sums.get_mut(usize::from(place));
            let row = row.filter(|_| before < Some(place)).ok_or_else(damage)?;
            *row = row.wrapping_add(sum_of(word, strength));
            before = Some(place);
        }
        Ok(true)
    })?;
    let (mut living, mut cover) = (0, held.peak_lease());
    each_key(read, id, block, &mut |number, key| {
        let row = all.row(number).ok_or_else(damage)?;
        if (number_of(read, id, key)? == Some(number)) != (row != DEPARTED) {
            return Err(damage());
        }
        let block_sum = std::mem::take(&mut block_sums[place(number)]);
        if row == DEPARTED {
            let known = kept(read, &Departed(id, key, number).key(), <[u8]>::is_empty)?;
            return (known == Some(true)).then_some(()).ok_or_else(damage);
        }
        living += 1;
        let stored = read.row(table.id, key, &mut cover)?.ok_or_else(damage)?;
        let mut loaded = held.split(0);
        let note = text_and_context(read, table, column, &stored, &mut loaded)?;
        let (text, context) = note.ok_or_else(damage)?;
        loaded.grow(most_word_bytes(&text))?;
        let mut text_sum = 0_u128;
        let mut each = |word: &str, strength| {
            text_sum = text_sum.wrapping_add(sum_of(word, strength));
            Ok(())
        };
        each_strength(&text, index.language, &|_| Ok(()), &mut loaded, &mut each)?;
        let in_block = all.contexts.get(usize::from(row));
        let context = context.map(|ContextId(id)| id.into_bytes());
        let same = text_sum == block_sum && context.as_ref() == in_block;
        same.then_some(()).ok_or_else(damage)
    })?;
    let keyless = block_sums.iter().any(|sum| *sum != 0);
    let whole = living + all.departed() == all.rows.len();
    (whole && !keyless).then_some(()).ok_or_else(damage)
}
