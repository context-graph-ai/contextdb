//! Reading a word index, one block after the other. From one call to the next only the keys of the
//! pending rows are held, and the numbers of those among them that are in a block.

use std::collections::BTreeSet;
use std::ops::Bound::Unbounded;

use super::text::{Question, fit};
use super::write::{BLOCK_BYTES, BlockRows, DEPARTED, decode_number, find, first_number, holders};
use crate::memory::{Lease, node};
use crate::policy::search::WORD_BLOCK_ROWS;
use crate::store::WordRecord::{Block, KeyOf, NumberOf, Word};
use crate::store::{IndexId, Key, Read, WordRecord};
use crate::types::{ContextId, Damage, Result, Uuid, WordIndex};

/// How well a row in a block fits, and its number.
pub(crate) type Fit = (f64, u32);

/// One bit for each row of a block.
type Bits = [u64; WORD_BLOCK_ROWS as usize / 64];

/// The rows that have all the words of a question.
pub(crate) struct Found {
    index: IndexId,
    /// The blocks with such rows and which rows those are, the newest first.
    blocks: Vec<(u32, Bits)>,
    /// How many rows that is.
    pub(crate) in_blocks: u64,
    /// The pending rows, whose texts have still to be asked.
    pub(crate) pending: BTreeSet<Key>,
    /// Pays for all this and for the keys that are asked for.
    held: Lease,
}

/// A word index as one reader may use it.
pub(crate) struct VisibleIndex<'a> {
    read: &'a dyn Read,
    index: WordIndex,
    /// Whether the reader sees a row of this Context.
    sees_context: &'a dyn Fn(Option<ContextId>) -> bool,
    /// Told the bytes of each record that is asked for and of what it says, and can stop the search.
    passed: &'a dyn Fn(u64) -> Result<()>,
    /// The index's pending entries, and every row this transaction has changed.
    pub(crate) pending: BTreeSet<Key>,
    /// The block numbers of those rows.
    departed: BTreeSet<u32>,
}

impl<'a> VisibleIndex<'a> {
    /// `held` is charged for the pending keys, for the departed numbers and for the rows of one
    /// block, so it has to live as long as the index.
    pub(crate) fn open(
        read: &'a dyn Read,
        index: WordIndex,
        sees_context: &'a dyn Fn(Option<ContextId>) -> bool,
        passed: &'a dyn Fn(u64) -> Result<()>,
        held: &mut Lease,
    ) -> Result<VisibleIndex<'a>> {
        // Two bytes more a row: whether the reader sees it, and whether its Context.
        held.grow(BLOCK_BYTES + 2 * u64::from(WORD_BLOCK_ROWS))?;
        let (mut pending, mut departed) = (BTreeSet::new(), BTreeSet::new());
        let mut add_pending = |key: Key, held: &mut Lease| {
            let bytes = key.as_bytes().len() as u64;
            passed(bytes)?;
            held.grow(node::<Key>() + bytes)?;
            pending.insert(key);
            Ok(true)
        };
        for entry in read.index(index.index, Unbounded, Unbounded, false)? {
            add_pending(entry?.1, held)?;
        }
        read.staged(index.table, &mut |key| {
            if let Some(number) = find(read, NumberOf(index.index, key), passed, decode_number)? {
                held.grow(node::<u32>())?;
                departed.insert(number);
            }
            add_pending(key.clone(), held)
        })?;
        Ok(VisibleIndex {
            read,
            index,
            sees_context,
            passed,
            pending,
            departed,
        })
    }

    /// The rows with all the words that the reader sees, and the pending ones all.
    pub(crate) fn rows_with_all(&self, question: &Question, held: &mut Lease) -> Result<Found> {
        // No row has all the words of a question without one.
        let wanted = question.words.len().max(1);
        let mut working = held.split(0);
        working.grow(u64::from(WORD_BLOCK_ROWS) * size_of::<usize>() as u64)?;
        let mut found = Found {
            index: self.index.index,
            blocks: Vec::new(),
            in_blocks: 0,
            pending: self.pending.clone(),
            held: held.split(0),
        };
        let bytes = |key: &Key| node::<Key>() + key.as_bytes().len() as u64;
        found.held.grow(self.pending.iter().map(bytes).sum())?;
        self.each_block(&mut |first, seen| {
            let mut words = vec![0; seen.len()];
            self.each_holder(first, seen, question, |_, place, _| words[place] += 1)?;
            let mut rows = [0; _];
            for place in (0..seen.len()).filter(|at| words[*at] == wanted && seen[*at]) {
                rows[place / 64] |= 1 << (place % 64);
                found.in_blocks += 1;
            }
            if rows != [0; _] {
                found.held.reserve(&mut found.blocks)?;
                found.blocks.push((first / WORD_BLOCK_ROWS, rows));
            }
            Ok(())
        })?;
        Ok(found)
    }

    /// The rows in blocks that the reader sees, and how many of them hold each word.
    pub(crate) fn count(&self, question: &Question) -> Result<(u64, Vec<u64>)> {
        let (mut rows, mut holders) = (0, vec![0; question.words.len()]);
        self.each_block(&mut |first, seen| {
            rows += seen.iter().filter(|seen| **seen).count() as u64;
            self.each_holder(first, seen, question, |word, place, _| {
                holders[word] += u64::from(seen[place]);
            })
        })?;
        Ok((rows, holders))
    }

    /// Gives of one block after the other the rows with any of the words: fit and number.
    pub(crate) fn fits_by_block(
        &self,
        question: &Question,
        rarity: &[f64],
        held: &mut Lease,
        each: &mut dyn FnMut(&mut [Fit]) -> Result<()>,
    ) -> Result<()> {
        let mut held = held.split(0);
        held.grow(u64::from(WORD_BLOCK_ROWS) * size_of::<Fit>() as u64)?;
        self.each_block(&mut |first, seen| {
            let mut fits = Vec::from_iter((0..seen.len() as u32).map(|place| (0.0, first + place)));
            self.each_holder(first, seen, question, |word, place, strength| {
                fits[place].0 += fit(&[rarity[word]], &[strength]).unwrap_or(0.0);
            })?;
            // Each word that a row holds takes its fit below 0.
            fits.retain(|(fit, number)| *fit < 0.0 && seen[(number - first) as usize]);
            if !fits.is_empty() {
                each(&mut fits)?;
            }
            Ok(())
        })
    }

    /// The key of a row in a block.
    pub(crate) fn key(&self, number: u32) -> Result<Key> {
        key(self.read, KeyOf(self.index.index, number), self.passed)
    }

    /// Calls `each` for every block, the newest first, with the number of its first row and with
    /// whether the reader sees the row at each place. A row that this transaction has changed is
    /// not seen here: it is pending.
    fn each_block(&self, each: &mut dyn FnMut(u32, &[bool]) -> Result<()>) -> Result<()> {
        self.read
            .words(Block(self.index.index, u32::MAX), &mut |record, value| {
                (self.passed)((record.key().as_bytes().len() + value.len()) as u64)?;
                let damaged = || self.read.damaged(Damage::Record);
                let (Block(_, block), Some(all)) = (record, BlockRows::decode(value)) else {
                    return Err(damaged());
                };
                let first = first_number(block).ok_or_else(damaged)?;
                let sees =
                    |id: &[u8; 16]| (self.sees_context)(Some(ContextId(Uuid::from_bytes(*id))));
                let contexts: Vec<bool> = all.contexts.iter().map(sees).collect();
                let without = (self.sees_context)(None);
                let mut seen = Vec::from_iter(all.rows.iter().map(|row| {
                    *row != DEPARTED && *contexts.get(usize::from(*row)).unwrap_or(&without)
                }));
                for number in self.departed.range(first..=first + (WORD_BLOCK_ROWS - 1)) {
                    let changed = seen.get_mut((number - first) as usize);
                    *changed.ok_or_else(damaged)? = false;
                }
                each(first, &seen)?;
                Ok(true)
            })
    }

    /// Calls `each` for every row of a block that holds a word asked for, word by word: with which
    /// word it is, the place of the row and how strongly the row holds the word. Whether the reader
    /// sees the row is left to `each`: a branch here, row by row, doubles the time of a count for a
    /// reader of half the Contexts.
    fn each_holder(
        &self,
        first: u32,
        seen: &[bool],
        question: &Question,
        mut each: impl FnMut(usize, usize, u8),
    ) -> Result<()> {
        for (at, word) in question.words.iter().enumerate() {
            let record = Word(self.index.index, first / WORD_BLOCK_ROWS, word);
            find(self.read, record, self.passed, |value| {
                for (place, strength) in holders(value)? {
                    let place = usize::from(place);
                    seen.get(place)?;
                    each(at, place, strength);
                }
                Some(())
            })?;
        }
        Ok(())
    }
}

impl Found {
    /// How many rows they are, the pending ones all.
    pub(crate) fn len(&self) -> u64 {
        self.in_blocks + self.pending.len() as u64
    }

    fn has(&self, number: u32) -> bool {
        let (block, place) = (number / WORD_BLOCK_ROWS, number % WORD_BLOCK_ROWS);
        let found = self.blocks.binary_search_by(|(other, _)| block.cmp(other));
        found.is_ok_and(|at| has(&self.blocks[at].1, place))
    }

    /// The keys of all, in key order. `passed` as for a `VisibleIndex`.
    pub(crate) fn keys(
        &mut self,
        read: &dyn Read,
        passed: &dyn Fn(u64) -> Result<()>,
    ) -> Result<Vec<Key>> {
        let mut keys = Vec::new();
        let numbers = self.blocks.iter().flat_map(|(block, rows)| {
            let places = (0..WORD_BLOCK_ROWS).filter(|place| has(rows, *place));
            places.map(move |place| block * WORD_BLOCK_ROWS + place)
        });
        let in_blocks = numbers.map(|number| key(read, KeyOf(self.index, number), passed));
        for key in in_blocks.chain(self.pending.iter().cloned().map(Ok)) {
            let key = key?;
            self.held.grow(key.as_bytes().len() as u64)?;
            self.held.reserve(&mut keys)?;
            keys.push(key);
        }
        keys.sort_unstable();
        Ok(keys)
    }

    /// Whether the row with this key is among them. `passed` as for a `VisibleIndex`.
    pub(crate) fn holds(
        &self,
        read: &dyn Read,
        key: &Key,
        passed: &dyn Fn(u64) -> Result<()>,
    ) -> Result<bool> {
        let number = || find(read, NumberOf(self.index, key), passed, decode_number);
        Ok(self.pending.contains(key) || number()?.is_some_and(|number| self.has(number)))
    }
}

fn has(rows: &Bits, place: u32) -> bool {
    rows[place as usize / 64] >> (place % 64) & 1 == 1
}

/// The key that `record`, a [`KeyOf`], has of a row in a block.
fn key(read: &dyn Read, record: WordRecord, passed: &dyn Fn(u64) -> Result<()>) -> Result<Key> {
    let key = find(read, record, passed, |key| Some(Key::from_bytes(key)))?;
    key.ok_or_else(|| read.damaged(Damage::Record))
}
