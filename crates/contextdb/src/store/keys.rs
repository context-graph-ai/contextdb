//! How a key is written as bytes, and which bytes lie between two keys.
//!
//! Each value of a key is written as one tag byte and then the value, in a form whose bytes
//! compare as the values do and that no other value's form begins with. A key of several
//! columns is its values one after another, so it compares column by column, and a key of
//! fewer columns is the beginning of every key that starts with the same values.
//!
//! NULL has the greatest tag, so it comes after every value. A value in a descending column,
//! NULL too, has every bit of its form turned, which is the same order backwards. No tag is
//! 0x00 or 0xFF, so no form begins with 0xFF whichever way its column runs.

use std::ops::Bound;

use super::disk::WORDS;
use super::{IndexId, Key, VectorId, VectorRecord, WordRecord};
use crate::byte_reader;
use crate::types::{ColumnType, Error, Result, SortDirection, Value};

/// No value's form begins with this byte, turned or not, so a key followed by it sorts after
/// every key that begins with that key and before every other key above it.
const PAST: u8 = 0xFF;

/// The tag byte that begins a value's form. NULL's is the greatest.
#[derive(Clone, Copy)]
enum Tag {
    Bool = 1,
    Int64 = 2,
    Float64 = 3,
    Text = 4,
    Uuid = 5,
    Timestamp = 6,
    TxId = 7,
    Null = 0xFE,
}

impl Tag {
    const ALL: [Tag; 8] = [Bool, Int64, Float64, Text, Uuid, Timestamp, TxId, Null];

    /// The tag a byte is, `None` for a byte that begins no value's form.
    fn of(byte: u8) -> Option<Tag> {
        Tag::ALL.into_iter().find(|tag| *tag as u8 == byte)
    }
}
use Tag::*;

/// The bytes from the first, which a span includes, to the second, which it does not.
pub(crate) type Span = (Vec<u8>, Vec<u8>);

/// The form [`Key::from_values`] gives, where `room` is `usize::MAX`: every value whole.
///
/// A text whose form is longer than `room` bytes is cut to exactly `room`: its leading bytes,
/// the mark and the digest of the whole text. The second answer is where in the key the kept
/// bytes of the first cut text end.
pub(super) fn encode(
    values: &[Value],
    directions: &[SortDirection],
    room: usize,
) -> Result<(Vec<u8>, Option<usize>)> {
    let mut key = Vec::new();
    let mut first_cut = None;
    for (column, value) in values.iter().enumerate() {
        let at = key.len();
        match value {
            Value::Null => key.push(Null as u8),
            Value::Bool(flag) => key.extend([Bool as u8, u8::from(*flag)]),
            Value::Int64(number) => put(&mut key, Int64, &signed(*number)),
            Value::Float64(number) => put(&mut key, Float64, &real(*number)),
            Value::Text(text) => {
                key.push(Text as u8);
                // A zero byte inside the text is followed by 0xFF, and two zero bytes end it:
                // a text sorts before every longer text it begins. The mark of a cut text
                // sorts after that end and before any further byte.
                let end = at.saturating_add(room - CUT_BYTES);
                let mut cut = None;
                for byte in text.bytes() {
                    if key.len() + 1 + usize::from(byte == 0) > end {
                        cut = Some(key.len());
                        break;
                    }
                    key.push(byte);
                    if byte == 0 {
                        key.push(0xFF);
                    }
                }
                match cut {
                    None => key.extend([0, 0]),
                    Some(_) => {
                        key.extend([0, 1]);
                        key.extend(digest(text));
                    }
                }
                first_cut = first_cut.or(cut);
            }
            Value::Uuid(id) => put(&mut key, Uuid, id.as_bytes()),
            Value::Timestamp(millis) => put(&mut key, Timestamp, &signed(*millis)),
            Value::TxId(id) => put(&mut key, TxId, &id.0.to_be_bytes()),
            Value::Json(_) | Value::Vector(_) => {
                return Err(Error::ValueNotKeyable);
            }
        }
        if directions.get(column) == Some(&SortDirection::Desc) {
            key[at..].iter_mut().for_each(|byte| *byte = !*byte);
        }
    }
    Ok((key, first_cut))
}

pub(crate) fn encoded_len(values: &[Value]) -> usize {
    values
        .iter()
        .map(|value| match value {
            Value::Null => 1,
            Value::Bool(_) => 2,
            Value::Uuid(_) => 17,
            Value::Text(t) => t
                .len()
                .saturating_add(t.bytes().filter(|&b| b == 0).count() + 3),
            _ => 9,
        })
        .fold(0, usize::saturating_add)
}

/// The bytes the form of a cut text ends with: its mark and its digest.
const CUT_BYTES: usize = 2 + 16;

/// The FNV-1a 128-bit digest of a text, most significant byte first. It is written out here
/// because a stored digest must be the same bytes in every build.
pub(crate) fn digest(text: &str) -> [u8; 16] {
    let mut digest: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for byte in text.bytes() {
        digest ^= u128::from(byte);
        digest = digest.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    digest.to_be_bytes()
}

fn put(key: &mut Vec<u8>, tag: Tag, bytes: &[u8]) {
    key.push(tag as u8);
    key.extend(bytes);
}

/// A signed number with its sign bit turned, most significant byte first.
fn signed(number: i64) -> [u8; 8] {
    (number.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

/// A real number in one total order: negative numbers, zero, positive numbers, then NaN. The
/// two zeros are one key, and so is every NaN.
fn real(number: f64) -> [u8; 8] {
    let number = if number.is_nan() {
        f64::NAN
    } else if number == 0.0 {
        0.0
    } else {
        number
    };
    let bits = number.to_bits();
    let ordered = if number.is_sign_negative() {
        !bits
    } else {
        bits ^ (1 << 63)
    };
    ordered.to_be_bytes()
}

/// The values a key of ascending columns was made from; `None` for bytes that are no such key.
pub(super) fn decode(mut key: &[u8]) -> Option<Vec<Value>> {
    let whole = |bytes: [u8; 8]| i64::from_be_bytes(bytes) ^ i64::MIN;
    let mut values = Vec::new();
    while !key.is_empty() {
        let mut key = cell(&mut key)?;
        let [tag] = byte_reader::array(&mut key)?;
        values.push(match Tag::of(tag)? {
            Null => Value::Null,
            Bool => Value::Bool(byte_reader::array::<1>(&mut key)? != [0]),
            Int64 => Value::Int64(whole(byte_reader::array(&mut key)?)),
            Float64 => {
                let ordered = u64::from_be_bytes(byte_reader::array(&mut key)?);
                let bits = if ordered >> 63 == 0 {
                    !ordered
                } else {
                    ordered ^ (1 << 63)
                };
                Value::Float64(f64::from_bits(bits))
            }
            Text => {
                let bytes = key[..key.len() - 2].iter().filter(|&&byte| byte != 0xFF);
                Value::Text(String::from_utf8(bytes.copied().collect()).ok()?)
            }
            Uuid => Value::Uuid(crate::types::Uuid::from_bytes(byte_reader::array(
                &mut key,
            )?)),
            Timestamp => Value::Timestamp(whole(byte_reader::array(&mut key)?)),
            TxId => Value::TxId(crate::types::TxId(u64::from_be_bytes(byte_reader::array(
                &mut key,
            )?))),
        });
    }
    Some(values)
}

/// One complete ascending cell, validating text without allocating decoded values.
pub(super) fn cell<'a>(key: &mut &'a [u8]) -> Option<&'a [u8]> {
    let start = *key;
    let size = match Tag::of(byte_reader::array::<1>(key)?[0])? {
        Null => 0,
        Bool => 1,
        Int64 | Float64 | Timestamp | TxId => 8,
        Uuid => 16,
        Text => loop {
            let end = key.iter().position(|byte| *byte == 0)?;
            std::str::from_utf8(&key[..end]).ok()?;
            *key = &key[end + 1..];
            match byte_reader::array(key)? {
                [0] => break 0,
                [0xFF] => {}
                _ => return None,
            }
        },
    };
    *key = key.get(size..)?;
    Some(&start[..start.len() - key.len()])
}

/// Where the first `n` cells of a key end; `None` past its end or at a cut text. A cell for
/// which `turned` is true has its bytes turned, as a descending column's are.
pub(crate) fn cells_end(key: &[u8], turned: impl Fn(usize) -> bool, n: usize) -> Option<usize> {
    let mut rest = key;
    for at in 0..n {
        let flipped = turned(at).then(|| rest.iter().map(|byte| !byte).collect::<Vec<_>>());
        let mut of = flipped.as_deref().unwrap_or(rest);
        let size = of.len();
        cell(&mut of)?;
        rest = &rest[size - of.len()..];
    }
    Some(key.len() - rest.len())
}

/// The span of keys between two bounds. A bound stands for every key that begins with it: an
/// included bound takes them all in, an excluded bound leaves them all out.
pub(crate) fn span(from: Bound<&Key>, to: Bound<&Key>) -> Span {
    let past = |key: &Key| [key.0.as_slice(), &[PAST]].concat();
    let start = match from {
        Bound::Unbounded => Vec::new(),
        Bound::Included(key) => key.0.clone(),
        Bound::Excluded(key) => past(key),
    };
    let end = match to {
        Bound::Unbounded => vec![PAST],
        Bound::Included(key) => past(key),
        Bound::Excluded(key) => key.0.clone(),
    };
    // Bounds that cross hold nothing; a span never ends before it starts.
    let end = end.max(start.clone());
    (start, end)
}

/// A key as the data file holds it: the number of its table or index, then the key.
pub(super) fn stored(id: u32, key: &[u8]) -> Vec<u8> {
    [&id.to_be_bytes(), key].concat()
}

/// The first byte of the stored key of a record of the vector part: its kind. Blocks, centroids
/// and binary codes are kept in a table of their own. The bytes from 10 to 36 begin the event
/// records, the records of word indexes and the marks of dropped ranges, which are no record of
/// this part.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Block = 0,
    Partition = 1,
    Pending = 2,
    Ivf = 3,
    Centroids = 4,
    Build = 5,
    Assigned = 6,
    Binary = 7,
    Mean = 8,
    Departed = 9,
    SlotPlaces = 37,
}

impl Kind {
    /// Every kind, in the order of its byte.
    const ALL: [Kind; 11] = {
        use Kind::*;
        [
            Block, Partition, Pending, Ivf, Centroids, Build, Assigned, Binary, Mean, Departed,
            SlotPlaces,
        ]
    };

    fn of(byte: u8) -> Option<Kind> {
        Kind::ALL.into_iter().find(|kind| *kind as u8 == byte)
    }
}

/// Every kind's byte, in order.
pub(super) fn kinds() -> impl Iterator<Item = u8> {
    Kind::ALL.into_iter().map(|kind| kind as u8)
}

/// True for the kinds of record that are kept in the table of blocks.
pub(super) fn with_blocks(kind: u8) -> bool {
    matches!(
        Kind::of(kind),
        Some(Kind::Block | Kind::Centroids | Kind::Binary)
    )
}

/// A record of the vector part as the data file keys it: one byte for its kind, the column,
/// and then the rest of its fields in order, every number most significant byte first. So the
/// records of one kind are one run of keys in the order of their fields: the columns follow
/// each other by number, and within a column a partition's pending rows or blocks are one run.
pub(super) fn vector(record: VectorRecord<'_>) -> Vec<u8> {
    let number = u32::to_be_bytes;
    match record {
        VectorRecord::Block(column, partition, block) => {
            let numbers = [number(column.0), number(partition), number(block)];
            [&[Kind::Block as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Partition(column, tuple) => {
            [&[Kind::Partition as u8][..], &number(column.0), &tuple.0].concat()
        }
        VectorRecord::Pending(column, partition, row) => {
            let numbers = [number(column.0), number(partition)];
            [&[Kind::Pending as u8][..], numbers.as_flattened(), &row.0].concat()
        }
        VectorRecord::Ivf(column, ivf) => {
            let numbers = [number(column.0), number(ivf)];
            [&[Kind::Ivf as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Centroids(column, ivf, place) => {
            let numbers = [number(column.0), number(ivf), number(place)];
            [&[Kind::Centroids as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Build(column, partition) => {
            let numbers = [number(column.0), number(partition)];
            [&[Kind::Build as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Assigned(column, ivf, place) => {
            let numbers = [number(column.0), number(ivf), number(place)];
            [&[Kind::Assigned as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Binary(column, under, block) => {
            let numbers = [number(column.0), number(under), number(block)];
            [&[Kind::Binary as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Mean(column, partition) => {
            let numbers = [number(column.0), number(partition)];
            [&[Kind::Mean as u8][..], numbers.as_flattened()].concat()
        }
        VectorRecord::Departed(column, partition, row)
        | VectorRecord::SlotPlaces(column, partition, row) => {
            let kind = if matches!(record, VectorRecord::Departed(..)) {
                Kind::Departed
            } else {
                Kind::SlotPlaces
            } as u8;
            let numbers = [number(column.0), number(partition)];
            [&[kind][..], numbers.as_flattened(), &row.0].concat()
        }
    }
}

/// The record a stored key of the vector part stands for. A key tuple or a row key is read
/// into `key`, which the record then borrows.
pub(super) fn vector_of<'a>(stored: &[u8], key: &'a mut Key) -> Option<VectorRecord<'a>> {
    let number = |at: usize| Some(u32::from_be_bytes(*stored.get(at..)?.first_chunk()?));
    let column = VectorId(number(1)?);
    key.0.clear();
    let kind = Kind::of(stored[0])?;
    Some(match kind {
        Kind::Block => VectorRecord::Block(column, number(5)?, number(9)?),
        Kind::Partition => {
            key.0.extend_from_slice(&stored[5..]);
            VectorRecord::Partition(column, key)
        }
        Kind::Pending => {
            let partition = number(5)?;
            key.0.extend_from_slice(&stored[9..]);
            VectorRecord::Pending(column, partition, key)
        }
        Kind::Ivf => VectorRecord::Ivf(column, number(5)?),
        Kind::Centroids => VectorRecord::Centroids(column, number(5)?, number(9)?),
        Kind::Build => VectorRecord::Build(column, number(5)?),
        Kind::Assigned => VectorRecord::Assigned(column, number(5)?, number(9)?),
        Kind::Binary => VectorRecord::Binary(column, number(5)?, number(9)?),
        Kind::Mean => VectorRecord::Mean(column, number(5)?),
        Kind::Departed | Kind::SlotPlaces => {
            let partition = number(5)?;
            key.0.extend_from_slice(&stored[9..]);
            match kind {
                Kind::Departed => VectorRecord::Departed(column, partition, key),
                _ => VectorRecord::SlotPlaces(column, partition, key),
            }
        }
    })
}

/// A record of a word index as the data file keys it: the byte of word indexes, the index, one byte
/// for the record's kind, and then the rest of its fields in order. So the records of one index are
/// one run of keys, in it those of one kind, and among those the words of one block. The number of
/// a block is counted down in its own record, so the last block is met first.
pub(super) fn word(record: WordRecord<'_>) -> Vec<u8> {
    let (index, kind, rest) = match record {
        WordRecord::Block(index, block) => (index, 0, (!block).to_be_bytes().to_vec()),
        WordRecord::KeyOf(index, number) => (index, 1, number.to_be_bytes().to_vec()),
        WordRecord::NumberOf(index, row) => (index, 2, row.0.clone()),
        WordRecord::Word(index, block, word) => (index, 3, stored(block, word.as_bytes())),
        WordRecord::Departed(index, row, number) => {
            (index, 4, [&row.0[..], &number.to_be_bytes()].concat())
        }
    };
    [&[WORDS][..], &index.0.to_be_bytes(), &[kind], &rest].concat()
}

/// The record a stored key of a word index stands for. A row key is read into `key`, which the
/// record then borrows.
pub(super) fn word_of<'a>(stored: &'a [u8], key: &'a mut Key) -> Option<WordRecord<'a>> {
    let ([_, index @ .., kind], rest) = stored.split_first_chunk::<6>()?;
    let index = IndexId(u32::from_be_bytes(*index));
    let number = || Some(u32::from_be_bytes(*rest.first_chunk()?));
    Some(match kind {
        0 => WordRecord::Block(index, !number()?),
        1 => WordRecord::KeyOf(index, number()?),
        2 => {
            *key = Key::from_bytes(rest);
            WordRecord::NumberOf(index, key)
        }
        3 => WordRecord::Word(index, number()?, std::str::from_utf8(&rest[4..]).ok()?),
        4 => {
            let (row, number) = rest.split_last_chunk()?;
            *key = Key::from_bytes(row);
            WordRecord::Departed(index, key, u32::from_be_bytes(*number))
        }
        _ => return None,
    })
}

/// The most bytes a row key, a partition-key tuple, a maintained count's values or an index entry
/// takes.
pub(crate) const KEY_LIMIT: usize = 2704;

/// The most bytes a TEXT value takes in an index entry. A longer one is cut and given a digest;
/// the row is read again wherever the entry cannot decide, so this sets the index's size and
/// how many rows an order over texts that begin alike reads together, never an answer.
const ENTRY_TEXT: usize = 256;

/// How the entries of one index are made: its columns' directions, and the room each of its
/// TEXT columns has. The columns of fixed size take what they take, and the TEXT columns share
/// the rest of [`KEY_LIMIT`] equally, each at most [`ENTRY_TEXT`], so no entry is longer than the
/// limit.
pub(crate) struct EntryShape {
    directions: Vec<SortDirection>,
    room: usize,
}

/// One index entry, and where its first cut value's kept bytes end when it holds one.
pub(crate) struct Entry {
    pub key: Key,
    pub cut: Option<usize>,
}

impl EntryShape {
    /// The shape of the entries of an index over columns of these types and directions.
    pub(crate) fn new(types: &[ColumnType], directions: &[SortDirection]) -> EntryShape {
        let texts = types.iter().filter(|column| **column == ColumnType::Text);
        let fixed = types.iter().map(|column| match column {
            ColumnType::Text => 0,
            ColumnType::Uuid => 17,
            ColumnType::Boolean => 2,
            _ => 9,
        });
        EntryShape {
            directions: directions.to_vec(),
            room: ((KEY_LIMIT - fixed.sum::<usize>()) / texts.count().max(1)).min(ENTRY_TEXT),
        }
    }

    /// The entry of a row's values in the index's columns; given only leading values, the bytes
    /// every entry with those values begins with. This is the only place an entry is made.
    ///
    /// A text that fits its column's room is whole, as [`Key::from_values`] writes it. A longer
    /// one is cut, so entries are in the order of their values except that long texts with
    /// the same kept bytes follow each other in the order of their digests.
    pub(crate) fn entry(&self, values: &[Value]) -> Result<Entry> {
        let (key, cut) = encode(values, &self.directions, self.room)?;
        Ok(Entry { key: Key(key), cut })
    }
}

/// Writes `values` to `out` in bytes that compare as `sort_order` compares them, each turned
/// where `descending` says so. Each is a kind byte, in the order `sort_order` gives values that do
/// not compare (BOOL, numbers, JSON, TEXT, TIMESTAMP, TXID, UUID, VECTOR, NULL), then a form no
/// other form begins with; 1 and 1.0 are the same bytes. A text read as a UUID, TIMESTAMP or VECTOR has no bytes that agree.
pub(crate) fn working<'v>(
    out: &mut Vec<u8>,
    values: impl IntoIterator<Item = &'v Value>,
    descending: &[bool],
) {
    for (at, value) in values.into_iter().enumerate() {
        let start = out.len();
        match value {
            Value::Null => out.push(0xFE),
            Value::Bool(flag) => out.extend([1, u8::from(*flag)]),
            Value::Int64(whole) => number(out, i128::from(*whole), *whole as f64),
            Value::Float64(real) => number(out, 0, *real),
            Value::Json(json) => (out.push(3), json_form(out, json)).1,
            Value::Text(text) => (out.push(4), text_form(out, text)).1,
            Value::Timestamp(millis) => out.extend([5].into_iter().chain(signed(*millis))),
            Value::TxId(id) => out.extend([6].into_iter().chain(id.0.to_be_bytes())),
            Value::Uuid(id) => out.extend([7].into_iter().chain(*id.as_bytes())),
            Value::Vector(numbers) => {
                out.push(8);
                for n in numbers {
                    // As `real` orders reals: every NaN is one, and adding zero makes the two
                    // zeros one.
                    let n = if n.is_nan() { f32::NAN } else { n + 0.0 };
                    let bits = n.to_bits();
                    let bits = if bits >> 31 == 1 {
                        !bits
                    } else {
                        bits ^ 1 << 31
                    };
                    out.extend([1].into_iter().chain(bits.to_be_bytes()));
                }
                out.push(0);
            }
        }
        if descending.get(at) == Some(&true) {
            out[start..].iter_mut().for_each(|byte| *byte = !*byte);
        }
    }
}

/// The bytes [`working`] writes for `values`, and those of the lists it puts the pairs of JSON
/// objects in order in while it writes them, freed once it has: what a caller charges first.
pub(crate) fn working_len<'v>(values: impl IntoIterator<Item = &'v Value>) -> [usize; 2] {
    let mut pairs = 0;
    let mut len = |value: &Value| match value {
        Value::Null => 1,
        Value::Bool(_) => 2,
        Value::Int64(_) | Value::Float64(_) => 11,
        Value::Json(json) => 1 + json_len(json, &mut pairs),
        Value::Text(text) => 1 + text_len(text),
        Value::Timestamp(_) | Value::TxId(_) => 9,
        Value::Uuid(_) => 17,
        Value::Vector(numbers) => 2 + 5 * numbers.len(),
    };
    let form = values.into_iter().map(&mut len).sum();
    [form, pairs * size_of::<(&String, &serde_json::Value)>()]
}

fn text_len(text: &str) -> usize {
    text.len() + text.bytes().filter(|b| *b == 0).count() + 2
}

fn json_len(json: &serde_json::Value, pairs: &mut usize) -> usize {
    use serde_json::Value as Json;
    match json {
        Json::Null => 1,
        Json::String(text) => 1 + text_len(text),
        Json::Number(_) => 28,
        Json::Bool(_) => 2,
        Json::Array(items) => 9 + items.iter().map(|i| json_len(i, pairs)).sum::<usize>(),
        Json::Object(map) => {
            *pairs += map.len();
            9 + map
                .iter()
                .map(|p| text_len(p.0) + json_len(p.1, pairs))
                .sum::<usize>()
        }
    }
}

/// A number: the nearest real not above it, then what is left over, under 1,024 for a whole
/// number of 64 bits. `whole` is the number when it is whole and not 0, and 0 otherwise.
fn number(out: &mut Vec<u8>, whole: i128, real: f64) {
    let below = match whole != 0 && real as i128 > whole {
        true => real.next_down(),
        false => real,
    };
    let left = if whole == 0 { 0 } else { whole - below as i128 };
    out.push(2);
    out.extend(
        self::real(below)
            .into_iter()
            .chain((left as u16).to_be_bytes()),
    );
}

/// A text whole, as an index key writes one that is not cut.
fn text_form(out: &mut Vec<u8>, text: &str) {
    for (n, part) in text.as_bytes().split(|b| *b == 0).enumerate() {
        out.extend_from_slice(if n == 0 { &[] } else { &[0, 0xFF] });
        out.extend_from_slice(part);
    }
    out.extend_from_slice(&[0, 0]);
}

/// A JSON value as Postgres orders `jsonb`: null, string, number, boolean, array, object. An
/// array is its count, then item by item; an object its count, then its pairs ordered by the
/// key's length and then the key, so the order they were written in never shows; a number its
/// value and then its exact value, which tells apart whole numbers one real cannot.
fn json_form(out: &mut Vec<u8>, json: &serde_json::Value) {
    use serde_json::Value as Json;
    match json {
        Json::Null => out.push(0),
        Json::String(text) => (out.push(1), text_form(out, text)).1,
        Json::Number(n) => {
            let real = n.as_f64().unwrap_or_default();
            out.push(2);
            let whole = n.as_i64();
            number(
                out,
                whole.map_or(0, i128::from),
                whole.map_or(real, |w| w as f64),
            );
            let exact = n.as_i128().unwrap_or(real as i128);
            out.extend((exact.cast_unsigned() ^ 1 << 127).to_be_bytes());
        }
        Json::Bool(flag) => out.extend([3, u8::from(*flag)]),
        Json::Array(items) => {
            out.extend([4].into_iter().chain((items.len() as u64).to_be_bytes()));
            items.iter().for_each(|item| json_form(out, item));
        }
        Json::Object(pairs) => {
            out.extend([5].into_iter().chain((pairs.len() as u64).to_be_bytes()));
            let mut pairs: Vec<_> = pairs.iter().collect();
            pairs.sort_unstable_by_key(|(key, _)| (key.len(), *key));
            for (key, value) in pairs {
                text_form(out, key);
                json_form(out, value);
            }
        }
    }
}
