//! How a row and its values are written as bytes.
//!
//! A row is its cells one after another. A cell is one tag byte and then the value; text, JSON
//! and vectors carry their length in bytes first, as a `u64`. That is a value's record. A
//! text, JSON or vector value whose record is more than 1,024 bytes is kept beside the row, and
//! the row keeps a cell that says where and how many bytes are stored for it.
//!
//! What is stored for a large value is its record in one of two forms, and the first byte says
//! which. The plain form is the record itself. The compressed form is the tag with its top bit
//! set, the same eight bytes of length, and one LZ4 block that decodes to exactly that many
//! bytes and runs to the end. A text or JSON value of at most 1 MiB is stored compressed when
//! that saves an eighth of its bytes; a longer one and a vector are always stored plain. Either
//! form reads back as the same value. A value that stays in its row is compressed only with it:
//! a row's record of 256 bytes or more is stored, when that saves an eighth, as the byte `0xFF`
//! (which begins no cell), its length as a `u32` and one LZ4 block.
//!
//! A vector cell that comes with a scale and codes is written in a third form, in its row or
//! beside it: the tag `0x88`, the count of its numbers as a `u64`, the scale as an `f32` and
//! one signed byte a number. It reads back as each code times the scale.

use std::io::Write;

use lz4_flex::block::{compress_into, decompress_into, get_maximum_output_size};

use super::disk::SLICE;
use super::failure::Stored;
use super::{Beside, Cell, Compact, Row};
use crate::memory::{Lease, PeakLease};
use crate::types::{self, Damage, TxId, Uuid, Value};

/// A text, JSON or vector value that takes more bytes than this is kept beside its row.
pub(super) const BESIDE_FROM: usize = 1024;

/// The tag and the length in front of a text, JSON or vector value.
const FRONT: usize = 9;

/// Set in the first byte of a stored record whose value is one LZ4 block.
const COMPRESSED: u8 = 0x80;

/// The longest text or JSON value that is compressed. Reading a compressed value holds its
/// stored bytes and its real bytes together for a moment, so this keeps that extra under 1 MiB
/// and a longer value reads holding no more than its own bytes.
const COMPRESS_TO: usize = 1 << 20;
/// The fewest bytes a record, or a saved event after its head, is compressed from.
pub(super) const PACK_FROM: usize = 256;

const NULL: u8 = 0;
const BOOL: u8 = 1;
const INT64: u8 = 2;
const FLOAT64: u8 = 3;
const TEXT: u8 = 4;
const UUID: u8 = 5;
const TIMESTAMP: u8 = 6;
const JSON: u8 = 7;
const VECTOR: u8 = 8;
const TXID: u8 = 9;
const BESIDE: u8 = 10;
pub(super) const WRITTEN: u8 = 11;
/// In front of a kept version's record when the row ended there: its commit deleted the row, or
/// gave its key to another row. A version without it was left by a change of the row.
const ROW_ENDED: u8 = 12;
/// A vector as a scale and one signed byte a number.
const REDUCED: u8 = 0x88;
/// The first byte of a row's record that is stored as one block.
const PACKED: u8 = 0xFF;

/// The tag, the count and the scale in front of the codes of such a vector.
const REDUCED_FRONT: u64 = 13;

/// A record too long to compress goes out a page of slices at a time. Only its last
/// slice may be short, just as if the entire record had been handed to the store.
const CHUNK: usize = 16 * SLICE;

/// A whole record, or a part of a plain record and how many bytes remain from its start.
pub(super) enum Large<'a> {
    Whole(&'a mut Vec<u8>),
    Part(&'a [u8], usize),
}

impl std::ops::Deref for Large<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Whole(bytes) => bytes,
            Self::Part(bytes, _) => bytes,
        }
    }
}

impl Large<'_> {
    /// Bytes yet to write, including this part.
    pub(super) fn remaining(&self) -> u64 {
        match self {
            Self::Whole(record) => record.len() as u64,
            Self::Part(_, remaining) => *remaining as u64,
        }
    }

    /// Puts the compressed form of a whole text or JSON record in its place when that
    /// saves an eighth of its bytes. A part, even the last, is always written plain.
    pub(super) fn compress(&mut self, lease: &mut Lease) -> u64 {
        let Self::Whole(record) = self else {
            return 0;
        };
        if matches!(record[0], VECTOR | REDUCED) {
            return 0;
        }
        let mut front = *record
            .first_chunk::<FRONT>()
            .expect("a large value has a front");
        front[0] |= COMPRESSED;
        squeeze(record, FRONT, &front, lease)
    }
}

/// The value codec writes to an infallible buffer. Keep the first failure and discard
/// later bytes so the codec can finish without another call into the store.
struct Chunks<'a, F, E> {
    buffer: &'a mut Vec<u8>,
    beside: &'a mut F,
    remaining: usize,
    first: Result<Option<u64>, E>,
}

impl<F: FnMut(Large<'_>) -> Result<u64, E>, E> Write for Chunks<'_, F, E> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let Ok(first) = self.first else {
            return Ok(bytes.len());
        };
        let count = bytes.len().min(CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&bytes[..count]);
        if count > 0 && self.buffer.len() == self.remaining.min(CHUNK) {
            self.first = (self.beside)(Large::Part(self.buffer, self.remaining))
                .map(|place| first.or(Some(place)));
            self.remaining = self.remaining.saturating_sub(self.buffer.len());
            self.buffer.clear();
        }
        Ok(count)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn put_cell(out: &mut impl Write, value: &Value, compact: Option<&Compact>) {
    match compact {
        Some(cell) => {
            put(out, REDUCED, &(cell.codes.len() as u64).to_le_bytes());
            out.write_all(&cell.scale.to_le_bytes()).unwrap();
            for code in &cell.codes {
                out.write_all(&[code.cast_unsigned()]).unwrap();
            }
        }
        None => put_value(out, value),
    }
}

/// Writes a row. Each large value is handed to `beside` in one or more pieces. The row's
/// cell holds the length of what was kept and its first place. A cell that `compact` names
/// is written as its scale and codes.
pub(super) fn encode_row<E: From<types::Error>>(
    values: &[Value],
    compact: &[Compact],
    (schema_version, left): (Option<u32>, &[(usize, Beside)]),
    cover: &mut PeakLease,
    mut beside: impl FnMut(Large<'_>) -> Result<u64, E>,
) -> Result<Vec<u8>, E> {
    let width = |cell: Option<&Compact>, value: &Value| match (cell, value) {
        (Some(c), _) => REDUCED_FRONT as usize + c.codes.len(),
        (None, Value::Json(json)) => FRONT + json_len(json),
        (None, _) => value_len(value),
    };
    let mut size = 5 * usize::from(schema_version.is_some());
    let mut largest = 0;
    let mut streaming = false;
    for (at, value) in values.iter().enumerate() {
        if left.iter().any(|(slot, _)| *slot == at) {
            size += 17;
            continue;
        }
        let len = width(compact.iter().find(|c| c.at == at), value);
        size += if len > BESIDE_FROM { 17 } else { len };
        if len > COMPRESS_TO + FRONT {
            streaming = true;
            largest = largest.max(CHUNK);
        } else {
            largest = largest.max(len);
        }
    }
    cover.cover((size + largest) as u64)?;
    let mut row = Vec::with_capacity(size);
    if let Some(version) = schema_version {
        put(&mut row, WRITTEN, &version.to_le_bytes());
    }
    let mut record = Vec::with_capacity(largest);
    for (at, value) in values.iter().enumerate() {
        if let Some((_, kept)) = left.iter().find(|(slot, _)| *slot == at) {
            put(&mut row, BESIDE, &kept.bytes.to_le_bytes());
            row.extend(kept.place.to_le_bytes());
            continue;
        }
        if !matches!(value, Value::Text(_) | Value::Json(_) | Value::Vector(_)) {
            put_value(&mut row, value);
            continue;
        }
        record.clear();
        let cell = compact.iter().find(|cell| cell.at == at);
        let len = if streaming { width(cell, value) } else { 0 };
        let (place, bytes) = if len > COMPRESS_TO + FRONT {
            let mut chunks = Chunks {
                buffer: &mut record,
                beside: &mut beside,
                remaining: len,
                first: Ok(None),
            };
            put_cell(&mut chunks, value, cell);
            (chunks.first?.expect("a large value has a first slice"), len)
        } else {
            put_cell(&mut record, value, cell);
            if record.len() <= BESIDE_FROM {
                row.extend(&record);
                continue;
            }
            (beside(Large::Whole(&mut record))?, record.len())
        };
        put(&mut row, BESIDE, &(bytes as u64).to_le_bytes());
        row.extend(place.to_le_bytes());
    }
    Ok(row)
}

/// Puts a row's record of 256 bytes or more in its stored form, when that saves an eighth.
pub(super) fn pack(row: &mut Vec<u8>, lease: &mut Lease) -> u64 {
    if row.len() < PACK_FROM {
        return 0;
    }
    let front = [&[PACKED][..], &(row.len() as u32).to_le_bytes()].concat();
    squeeze(row, 0, &front, lease)
}

/// Puts `front` and one LZ4 block of `record[from..]` in its place when [`squeeze_at`] packs it.
/// Answers the compressor's room `lease` holds, to give back once the record is written.
pub(super) fn squeeze(record: &mut Vec<u8>, from: usize, front: &[u8], lease: &mut Lease) -> u64 {
    let Squeezed {
        packed,
        compressor_room,
    } = squeeze_at(record, from, front.len(), lease);
    if packed {
        record[..front.len()].copy_from_slice(front);
    }
    compressor_room
}

/// Replaces `record[to..]` with one LZ4 block of `record[from..]` when the slice is at most
/// 1 MiB and placing it at `to` saves an eighth of its length. The compressor's buffer (1.1 times
/// the slice and 20 bytes) is asked of `lease` first and its size answered; without room for it
/// the record stays plain: compression never refuses a commit.
pub(super) fn squeeze_at(
    record: &mut Vec<u8>,
    from: usize,
    to: usize,
    lease: &mut Lease,
) -> Squeezed {
    let bytes = &record[from..];
    let len = bytes.len();
    let room = get_maximum_output_size(len);
    let squeezed = |packed, room: usize| Squeezed {
        packed,
        compressor_room: room as u64,
    };
    if len > COMPRESS_TO || lease.grow(room as u64).is_err() {
        return squeezed(false, 0);
    }
    let mut block = vec![0; room];
    if let Ok(size) = compress_into(bytes, &mut block)
        && to + size <= record.len() - len / 8
    {
        // Packed in place, so no second copy of the record is held.
        record[to..to + size].copy_from_slice(&block[..size]);
        record.truncate(to + size);
        return squeezed(true, room);
    }
    squeezed(false, room)
}

/// What [`squeeze_at`] did: whether it packed the record, and the compressor's room it holds on
/// the lease, which a plain record can hold too when packing saved too little.
pub(super) struct Squeezed {
    pub(super) packed: bool,
    pub(super) compressor_room: u64,
}

pub(crate) struct Length(pub(crate) usize);
impl Write for Length {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_len(json: &serde_json::Value) -> usize {
    let mut len = Length(0);
    serde_json::to_writer(&mut len, json).expect("a JSON value writes as text");
    len.0
}

pub(crate) fn put_value(out: &mut impl Write, value: &Value) {
    match value {
        Value::Null => out.write_all(&[NULL]).unwrap(),
        Value::Bool(flag) => out.write_all(&[BOOL, u8::from(*flag)]).unwrap(),
        Value::Int64(number) => put(out, INT64, &number.to_le_bytes()),
        Value::Float64(number) => put(out, FLOAT64, &number.to_bits().to_le_bytes()),
        Value::Text(text) => put_long(out, TEXT, text.as_bytes()),
        Value::Uuid(id) => put(out, UUID, id.as_bytes()),
        Value::Timestamp(millis) => put(out, TIMESTAMP, &millis.to_le_bytes()),
        Value::Json(json) => {
            put(out, JSON, &(json_len(json) as u64).to_le_bytes());
            serde_json::to_writer(out, json).expect("a JSON value writes as text");
        }
        Value::Vector(numbers) => {
            put(out, VECTOR, &(4 * numbers.len() as u64).to_le_bytes());
            for number in numbers {
                out.write_all(&number.to_le_bytes()).unwrap();
            }
        }
        Value::TxId(id) => put(out, TXID, &id.0.to_le_bytes()),
    }
}

/// A row's values in column order, with NULL for each large value that was left beside the
/// row, and those cells with the columns they are of.
pub(crate) fn split_cells(cells: Vec<Cell>) -> (Vec<Value>, Vec<(usize, Beside)>) {
    let mut left = Vec::new();
    let values = cells.into_iter().enumerate().map(|(at, cell)| match cell {
        Cell::Here(value) => value,
        Cell::Beside(beside) => {
            left.push((at, beside));
            Value::Null
        }
    });
    (values.collect(), left)
}

pub(crate) fn join_cells(values: Vec<Value>, left: &[(usize, Beside)]) -> Vec<Cell> {
    let mut cells: Vec<_> = values.into_iter().map(Cell::Here).collect();
    for (at, beside) in left {
        cells[*at] = Cell::Beside(beside.clone());
    }
    cells
}

/// Serialized size, measured by the same encoder without allocating another value.
pub(crate) fn value_len(value: &Value) -> usize {
    let mut count = Length(0);
    put_value(&mut count, value);
    count.0
}

fn put(out: &mut impl Write, tag: u8, bytes: &[u8]) {
    out.write_all(&[tag]).unwrap();
    out.write_all(bytes).unwrap();
}

fn put_long(out: &mut impl Write, tag: u8, bytes: &[u8]) {
    put(out, tag, &(bytes.len() as u64).to_le_bytes());
    out.write_all(bytes).unwrap();
}

/// Whether a kept version's record says that the row ended there.
pub(super) fn row_ended(version: &[u8]) -> bool {
    version.first() == Some(&ROW_ENDED)
}

/// The record of a row or of a kept version as a version that says whether the row `ended` there.
pub(super) fn version(record: &[u8], ended: bool) -> Vec<u8> {
    let front: &[u8] = if ended { &[ROW_ENDED] } else { &[] };
    [front, record.strip_prefix(&[ROW_ENDED]).unwrap_or(record)].concat()
}

/// A stored row's record as it was written, the one way a stored row is read; a block that does
/// not decode to its length is damage. Its buffer is admitted before expansion.
pub(super) fn unpack_row<'a>(
    row: &'a [u8],
    cover: &mut PeakLease,
) -> Stored<std::borrow::Cow<'a, [u8]>> {
    let row = row.strip_prefix(&[ROW_ENDED]).unwrap_or(row);
    let Some(([PACKED, len @ ..], block)) = row.split_first_chunk::<5>() else {
        return Ok(row.into());
    };
    let len = u64::from(u32::from_le_bytes(*len));
    Ok(unsqueeze(block, len, |bytes| cover.cover(bytes))?
        .ok_or(Damage::Record)?
        .into())
}

/// Decodes one block [`squeeze`] wrote into `len` bytes, calling `grow` before the output is
/// allocated. Answers `None` for a damaged block or a length outside 256 bytes to 1 MiB.
pub(super) fn unsqueeze(
    block: &[u8],
    len: u64,
    grow: impl FnOnce(u64) -> types::Result<()>,
) -> types::Result<Option<Vec<u8>>> {
    if !(PACK_FROM as u64..=COMPRESS_TO as u64).contains(&len) {
        return Ok(None);
    }
    unpack(&[], block, len, grow)
}

/// Reads cells only after their lengths, tags and payloads have been checked.
pub(super) fn decode_record(row: &[u8], cover: &mut PeakLease) -> Stored<Row> {
    let row_ended = row_ended(row);
    let row = unpack_row(row, cover)?;
    let (schema_version, cells) = match row.split_first_chunk::<5>() {
        Some(([WRITTEN, s @ ..], rest)) => (Some(u32::from_le_bytes(*s)), rest),
        _ => (None, row.as_ref()),
    };
    let (count, bytes) = super::measure_cells(cells).ok_or(Damage::Record)?;
    let bytes = bytes + row.len() as u64 * u64::from(matches!(row, std::borrow::Cow::Owned(_)));
    cover.cover(bytes)?;
    Ok(Row {
        cells: decode_row(cells, count)?,
        schema_version,
        bytes,
        row_ended,
    })
}

pub(super) fn decode_row(mut row: &[u8], count: usize) -> Stored<Vec<Cell>> {
    let mut cells = Vec::with_capacity(count);
    while !row.is_empty() {
        let tag = take(&mut row, 1).ok_or(Damage::Record)?[0];
        let cell = if tag == BESIDE {
            Cell::Beside(Beside {
                bytes: u64::from_le_bytes(take_array(&mut row).ok_or(Damage::Record)?),
                place: u64::from_le_bytes(take_array(&mut row).ok_or(Damage::Record)?),
            })
        } else {
            Cell::Here(take_value(tag, &mut row).ok_or(Damage::Record)?)
        };
        cells.push(cell);
    }
    Ok(cells)
}

/// Walks the framing without allocating, bounding the cells and their decoded heap together.
pub(crate) fn measure_cells(mut row: &[u8]) -> Option<(usize, u64)> {
    let (mut count, mut bytes) = (0, size_of::<Row>() as u64);
    while !row.is_empty() {
        let cell = row;
        skip_cell(&mut row)?;
        let cell = &cell[..cell.len() - row.len()];
        let heap = match cell[0] {
            TEXT | VECTOR => (cell.len() - FRONT) as u64,
            JSON => 2 * types::json_bytes(&cell[FRONT..]) + (cell.len() - FRONT) as u64,
            REDUCED => 4 * (cell.len() - REDUCED_FRONT as usize) as u64,
            _ => 0,
        };
        bytes += size_of::<Cell>() as u64 + heap;
        count += 1;
    }
    Some((count, bytes))
}

/// Steps over one checked cell, returning its external value's address if present.
fn skip_cell(row: &mut &[u8]) -> Option<Option<Beside>> {
    let tag = take(row, 1)?[0];
    let width = match tag {
        NULL => 0,
        BOOL => 1,
        WRITTEN => 4,
        UUID => 16,
        TEXT | JSON | VECTOR => usize::try_from(u64::from_le_bytes(take_array(row)?)).ok()?,
        REDUCED => usize::try_from(u64::from_le_bytes(take_array(row)?))
            .ok()?
            .checked_add(4)?,
        BESIDE => {
            return Some(Some(Beside {
                bytes: u64::from_le_bytes(take_array(row)?),
                place: u64::from_le_bytes(take_array(row)?),
            }));
        }
        INT64 | FLOAT64 | TIMESTAMP | TXID => 8,
        _ => return None,
    };
    take(row, width)?;
    Some(None)
}

fn from_cell(mut row: &[u8], slot: usize) -> Stored<&[u8]> {
    if row.first() == Some(&WRITTEN) {
        skip_cell(&mut row).ok_or(Damage::Record)?;
    }
    for _ in 0..slot {
        if !row.is_empty() {
            skip_cell(&mut row).ok_or(Damage::Record)?;
        }
    }
    Ok(row)
}

/// A row without one cell, and the external value removed with it.
pub(super) fn without_cell(row: &[u8], slot: usize) -> Stored<Option<(Vec<u8>, Option<Beside>)>> {
    let mut rest = from_cell(row, slot)?;
    let start = row.len() - rest.len();
    if rest.is_empty() {
        return Ok(None);
    }
    let kept = skip_cell(&mut rest).ok_or(Damage::Record)?;
    Ok(Some(([&row[..start], rest].concat(), kept)))
}

/// A row with one more cell, after a cell of `missing` for each one it does not have.
pub(super) fn with_cell(row: &[u8], missing: &[Value], cell: &Value) -> Stored<Vec<u8>> {
    let (mut rest, mut has) = (from_cell(row, 0)?, 0);
    while !rest.is_empty() {
        skip_cell(&mut rest).ok_or(Damage::Record)?;
        has += 1;
    }
    let mut row = row.to_vec();
    for value in missing.iter().skip(has).chain([cell]) {
        put_value(&mut row, value);
    }
    Ok(row)
}

/// Makes a large value from its stored record, in either form. `lease` already holds
/// the record's bytes, and holds the bytes of the value's plain record when the value is made.
///
/// A compressed record is decoded first. The lease is grown by the bytes of the plain
/// record before one of them exists, so a value that does not fit under the memory limit is
/// refused and never produced; the stored bytes are given back once it is decoded. A text
/// keeps the plain record's buffer as its own. A JSON tree is counted, before it is made, as
/// the most its text can make. While a vector is made, the record and the vector both exist,
/// and the lease holds the bytes twice for that moment.
///
/// The inner error is the reason a record's own bytes do not support the length it gives:
/// the store is damaged. Nothing is allocated from such a length.
pub(super) fn load(mut stored: Vec<u8>, lease: &mut Lease) -> types::Result<Result<Value, Damage>> {
    let Some(front) = stored.first_chunk::<FRONT>() else {
        return Ok(Err(Damage::LargeValueFront));
    };
    if front[0] == REDUCED {
        let count = u64::from_le_bytes(front[1..].try_into().expect("a checked front"));
        if (stored.len() as u64).checked_sub(REDUCED_FRONT) != Some(count) {
            return Ok(Err(Damage::ReducedVectorLength));
        }
        // The numbers are four bytes each where the record has one.
        lease.grow(4 * count)?;
        let value = decode_value(&stored);
        lease.shrink(REDUCED_FRONT - FRONT as u64 + count);
        return Ok(value.ok_or(Damage::ReducedVector));
    }
    if front[0] & COMPRESSED != 0 {
        let len = u64::from_le_bytes(front[1..].try_into().expect("a checked front"));
        let grow = |bytes| lease.grow(bytes);
        let Some(mut plain) = unpack(front, &stored[FRONT..], len, grow)? else {
            return Ok(Err(Damage::LargeValueCompressed));
        };
        plain[0] &= !COMPRESSED;
        lease.shrink(stored.len() as u64);
        stored = plain;
    }
    let len = u64::from_le_bytes(stored[1..FRONT].try_into().expect("a checked front"));
    if len != (stored.len() - FRONT) as u64 {
        return Ok(Err(Damage::LargeValueLength));
    }
    if stored[0] == TEXT {
        stored.drain(..FRONT);
        let text = String::from_utf8(stored).map(Value::Text);
        return Ok(text.map_err(|_| Damage::LargeText));
    }
    let bytes = stored.len() as u64;
    let value = if matches!(stored[0], JSON | VECTOR) {
        read_value(&mut stored.as_slice(), lease)?
    } else {
        None
    };
    drop(stored);
    lease.shrink(bytes);
    Ok(value.ok_or(Damage::LargeValueType))
}

/// `front` and the `len` bytes an LZ4 block decodes to, or `None`. `grow` is asked for them before
/// they are made, and only when no more than 255 times the block, the most a block decodes to.
fn unpack(
    front: &[u8],
    block: &[u8],
    len: u64,
    grow: impl FnOnce(u64) -> types::Result<()>,
) -> types::Result<Option<Vec<u8>>> {
    if len > 255 * block.len() as u64 {
        return Ok(None);
    }
    grow(front.len() as u64 + len)?;
    let mut plain = vec![0; front.len() + len as usize];
    plain[..front.len()].copy_from_slice(front);
    let decoded = decompress_into(block, &mut plain[front.len()..]);
    Ok((decoded.ok() == Some(len as usize)).then_some(plain))
}

/// Reads one complete standalone value.
pub(super) fn decode_value(mut bytes: &[u8]) -> Option<Value> {
    let tag = take(&mut bytes, 1)?[0];
    take_value(tag, &mut bytes).filter(|_| bytes.is_empty())
}

/// Steps over one value of a saved event without decoding it. `None` for a cell an event never
/// holds (one written beside the row, a reduced vector, a write's number) or one cut short.
pub(crate) fn skip_event_value(bytes: &mut &[u8]) -> Option<()> {
    if matches!(bytes.first(), Some(&(WRITTEN | BESIDE | REDUCED))) {
        return None;
    }
    skip_cell(bytes).map(drop)
}

pub(crate) fn read_value(bytes: &mut &[u8], held: &mut Lease) -> types::Result<Option<Value>> {
    if bytes.first() == Some(&REDUCED) {
        return Ok(None);
    }
    let mut decoded = held.split(0);
    let Some(value) = read_cell(bytes, |cell, _| {
        // The encoded buffer and Value slot are already held by this caller.
        decoded.grow(match cell[0] {
            JSON => types::json_bytes(&cell[FRONT..]),
            TEXT | VECTOR => (cell.len() - FRONT) as u64,
            _ => 0,
        })
    })?
    else {
        return Ok(None);
    };
    let heap = types::heap_bytes(&value);
    if heap > decoded.bytes() {
        decoded.grow(heap - decoded.bytes())?;
    }
    decoded.give(held, heap);
    Ok(Some(value))
}

/// A row of `width` values as it was put and its bytes, charged to `lease`; `None` when the
/// bytes are no row.
pub(super) fn spill_row(
    value: &[u8],
    width: usize,
    lease: &mut Lease,
) -> types::Result<Option<(Vec<Value>, u64)>> {
    let Some((bytes, mut cells)) = value.split_first_chunk() else {
        return Ok(None);
    };
    let bytes = u64::from_be_bytes(*bytes);
    let Some(slots) = width
        .checked_mul(size_of::<Value>())
        .filter(|&slots| slots <= isize::MAX as usize && width <= cells.len())
    else {
        return Ok(None);
    };
    let mut decoded = lease.split(0);
    decoded.grow(slots as u64)?;
    let mut row = Vec::with_capacity(width);
    for _ in 0..width {
        let Some(value) = read_value(&mut cells, &mut decoded)? else {
            return Ok(None);
        };
        row.push(value);
    }
    if !cells.is_empty() {
        return Ok(None);
    }
    // The caller counts the entry in its own form, which may include a key or use no Vec.
    if bytes > decoded.bytes() {
        decoded.grow(bytes - decoded.bytes())?;
    }
    decoded.give(lease, bytes);
    Ok(Some((row, bytes)))
}

/// The shared value codec used by rows and stored declarations.
pub(crate) fn value_prefix(
    bytes: &mut &[u8],
    cover: &mut PeakLease,
) -> types::Result<Option<Value>> {
    read_cell(bytes, |_, bound| cover.cover(bound))
}

fn read_cell(
    bytes: &mut &[u8],
    admit: impl FnOnce(&[u8], u64) -> types::Result<()>,
) -> types::Result<Option<Value>> {
    let cell = *bytes;
    let mut rest = cell;
    if skip_cell(&mut rest).is_none() {
        return Ok(None);
    }
    let cell = &cell[..cell.len() - rest.len()];
    let Some((_, bound)) = measure_cells(cell) else {
        return Ok(None);
    };
    admit(cell, bound)?;
    let tag = take(bytes, 1).expect("a checked cell")[0];
    Ok(take_value(tag, bytes))
}

fn take_value(tag: u8, bytes: &mut &[u8]) -> Option<Value> {
    Some(match tag {
        NULL => Value::Null,
        BOOL => match take(bytes, 1)?[0] {
            0 => Value::Bool(false),
            1 => Value::Bool(true),
            _ => return None,
        },
        INT64 => Value::Int64(i64::from_le_bytes(take_array(bytes)?)),
        FLOAT64 => Value::Float64(f64::from_le_bytes(take_array(bytes)?)),
        TEXT => Value::Text(take_text(bytes)?),
        UUID => Value::Uuid(Uuid::from_bytes(take_array(bytes)?)),
        TIMESTAMP => Value::Timestamp(i64::from_le_bytes(take_array(bytes)?)),
        JSON => Value::Json(serde_json::from_slice(take_long(bytes)?).ok()?),
        VECTOR => {
            let numbers = take_long(bytes)?;
            if !numbers.len().is_multiple_of(4) {
                return None;
            }
            Value::Vector(
                numbers
                    .chunks_exact(4)
                    .map(|n| f32::from_le_bytes(n.try_into().expect("four bytes")))
                    .collect(),
            )
        }
        REDUCED => {
            let count = usize::try_from(u64::from_le_bytes(take_array(bytes)?)).ok()?;
            let scale = f32::from_le_bytes(take_array(bytes)?);
            let codes = take(bytes, count)?;
            if scale <= 0.0
                || !(scale * 127.0).is_finite()
                || (!(scale * 128.0).is_finite() && codes.contains(&128))
            {
                return None;
            }
            Value::Vector(
                codes
                    .iter()
                    .map(|c| scale * f32::from(c.cast_signed()))
                    .collect(),
            )
        }
        TXID => Value::TxId(TxId(u64::from_le_bytes(take_array(bytes)?))),
        _ => return None,
    })
}

/// A stored text's characters, copied out in a function of its own: inside [`take_value`] the
/// copy's allocation was inlined or not as the code around it grew, which every row pays for.
#[inline(never)]
fn take_text(bytes: &mut &[u8]) -> Option<String> {
    Some(std::str::from_utf8(take_long(bytes)?).ok()?.to_owned())
}

fn take<'a>(bytes: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
    let (taken, rest) = bytes.split_at_checked(count)?;
    *bytes = rest;
    Some(taken)
}

fn take_array<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    take(bytes, N)?.try_into().ok()
}

fn take_long<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let count = usize::try_from(u64::from_le_bytes(take_array(bytes)?)).ok()?;
    take(bytes, count)
}
