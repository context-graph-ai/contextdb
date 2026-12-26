//! A block: the quantized form of as many vectors of one partition as fit in the block's bytes
//! (328 at 768 numbers a vector with a UUID key), each with the key of its row.
//!
//! A block is `count` as four bytes, then `count` slots of one length, a quantized vector each,
//! then `count` numbers of four bytes, each the end of a key within the bytes that follow, then
//! the keys one after another. Every number is low byte first. The slots come first and are of one
//! length, so a search strides over them without reading a key.

use super::quantized_vector::{quantized_len, valid_quantized};
use crate::store::Key;

/// The most bytes a block is written with: 64 less than 256 KiB. The storage library keeps a
/// record in a run of pages whose length is a power of two, so a block of this size fills its
/// run and one byte more would take a run twice as long.
pub(in crate::vector) const BLOCK_BYTES: usize = (256 << 10) - 64;

/// Bytes of a block's count, and of each key end.
const NUMBER: usize = 4;

/// Each slot needs a header, at least one code byte, and a key end.
pub(in crate::vector) const MIN_SLOT_BYTES: u64 =
    (super::quantized_vector::QUANTIZED_HEADER + 1 + NUMBER) as u64;
pub(in crate::vector) const MAX_SLOTS: u64 = (BLOCK_BYTES - NUMBER) as u64 / MIN_SLOT_BYTES;

/// The block after `last`. Its number must leave room for the partition's block count.
pub(in crate::vector) fn next(last: u32) -> Option<u32> {
    last.checked_add(1).filter(|n| *n < u32::MAX)
}

/// How many of `keys`, in their order, a block of `bytes` bytes takes within [`BLOCK_BYTES`],
/// and the bytes of those keys together. Even the first slot must fit.
pub(in crate::vector) fn takes(dimension: usize, bytes: usize, keys: &[Key]) -> (usize, usize) {
    let (mut count, mut key_bytes) = (0, 0);
    for key in keys {
        let more = key_bytes + key.as_bytes().len();
        let with = bytes + (count + 1) * (quantized_len(dimension) + NUMBER) + more;
        if with > BLOCK_BYTES {
            break;
        }
        (count, key_bytes) = (count + 1, more);
    }
    (count, key_bytes)
}

/// A block being put together.
pub(in crate::vector) struct BlockWriter {
    slots: Vec<u8>,
    ends: Vec<u32>,
    keys: Vec<u8>,
}

impl BlockWriter {
    /// A writer that starts with the slots and keys of the block `from`, or with none for
    /// `None`, and how many of `keys` it [`takes`]. Its lists are made here with room for those
    /// and never grow. A block that takes none is not copied: its writer has no slot.
    pub(in crate::vector) fn new(
        dimension: usize,
        from: Option<&[u8]>,
        keys: &[Key],
    ) -> (BlockWriter, usize) {
        let (count, key_bytes) = takes(dimension, from.map_or(NUMBER, <[u8]>::len), keys);
        let block = from.filter(|_| count > 0).unwrap_or(&[0; NUMBER]);
        let reader = BlockReader::new(block, dimension);
        let mut slots =
            Vec::with_capacity(reader.ends_at() - NUMBER + count * quantized_len(dimension));
        let mut ends = Vec::with_capacity(reader.len() + count);
        let mut keys = Vec::with_capacity(block.len() - reader.keys_at() + key_bytes);
        slots.extend_from_slice(&block[NUMBER..reader.ends_at()]);
        ends.extend((0..reader.len()).map(|at| reader.end(at) as u32));
        keys.extend_from_slice(&block[reader.keys_at()..]);
        let writer = BlockWriter { slots, ends, keys };
        (writer, count)
    }

    /// Bytes the block has now.
    pub(in crate::vector) fn bytes(&self) -> usize {
        NUMBER + self.slots.len() + NUMBER * self.ends.len() + self.keys.len()
    }

    /// Adds `vector` quantized and the key of its row.
    #[cfg(test)]
    pub(in crate::vector) fn push(&mut self, key: &Key, vector: &[f32]) {
        let mut quantized = vec![0; quantized_len(vector.len())];
        super::quantized_vector::write_quantized(vector, &mut quantized);
        self.push_quantized(key, &quantized);
    }

    /// Adds a quantized vector as it was written for another block, with the key of its row.
    pub(in crate::vector) fn push_quantized(&mut self, key: &Key, quantized: &[u8]) {
        self.slots.extend_from_slice(quantized);
        self.keys.extend_from_slice(key.as_bytes());
        self.ends.push(self.keys.len() as u32);
    }

    /// How many slots the writer has.
    pub(in crate::vector) fn len(&self) -> usize {
        self.ends.len()
    }

    /// The block's bytes.
    pub(in crate::vector) fn finish(self) -> Vec<u8> {
        let mut block = Vec::with_capacity(self.bytes());
        block.extend_from_slice(&(self.ends.len() as u32).to_le_bytes());
        block.extend_from_slice(&self.slots);
        block.extend(self.ends.iter().flat_map(|end| end.to_le_bytes()));
        block.extend_from_slice(&self.keys);
        block
    }
}

/// A block as it was written, read in place.
pub(in crate::vector) struct BlockReader<'a> {
    bytes: &'a [u8],
    dimension: usize,
}

impl<'a> BlockReader<'a> {
    /// Reads a block [`BlockWriter::finish`] gave for vectors of this dimension.
    pub(in crate::vector) fn new(bytes: &'a [u8], dimension: usize) -> BlockReader<'a> {
        BlockReader { bytes, dimension }
    }

    /// Checks the size limit, nonzero count, slot headers and key ends. No end comes
    /// before the preceding one, and the last must land at the end of the block. Check this
    /// before reading a slot or key so a malformed offset cannot take a read past the block.
    pub(in crate::vector) fn is_whole(&self) -> bool {
        let Some(count) = self.bytes.first_chunk::<NUMBER>() else {
            return false;
        };
        let count = u32::from_le_bytes(*count) as usize;
        if count == 0 || self.bytes.len() > BLOCK_BYTES {
            return false;
        }
        let keys_at = count
            .checked_mul(quantized_len(self.dimension) + NUMBER)
            .and_then(|n| n.checked_add(NUMBER));
        let Some(keys_at) = keys_at.filter(|at| *at <= self.bytes.len()) else {
            return false;
        };
        let (slots, ends) = self.bytes[NUMBER..keys_at].split_at(self.ends_at() - NUMBER);
        let slots = slots.chunks_exact(quantized_len(self.dimension));
        let (ends, _) = ends.as_chunks::<NUMBER>();
        let end = slots.zip(ends).try_fold(0, |last, (slot, end)| {
            let end = u32::from_le_bytes(*end) as usize;
            (last <= end && valid_quantized(slot, self.dimension)).then_some(end)
        });
        end == Some(self.bytes.len() - keys_at)
    }

    /// The number of four bytes that begins at this byte of the block.
    fn number(&self, at: usize) -> usize {
        let bytes = self.bytes;
        u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]]) as usize
    }

    /// Where the key ends begin: after the count and the slots.
    fn ends_at(&self) -> usize {
        NUMBER + self.len() * quantized_len(self.dimension)
    }

    /// Where the keys begin: after the key ends.
    fn keys_at(&self) -> usize {
        self.ends_at() + NUMBER * self.len()
    }

    /// Where the key at this place ends, counted from where the keys begin.
    fn end(&self, at: usize) -> usize {
        self.number(self.ends_at() + NUMBER * at)
    }

    /// How many slots the block has.
    pub(in crate::vector) fn len(&self) -> usize {
        self.number(0)
    }

    /// The quantized vector in the slot at this place, counted from zero.
    pub(in crate::vector) fn quantized(&self, at: usize) -> &'a [u8] {
        let len = quantized_len(self.dimension);
        &self.bytes[NUMBER + at * len..][..len]
    }

    /// The key of the row the slot at this place was written for.
    pub(in crate::vector) fn key(&self, at: usize) -> Key {
        let start = if at == 0 { 0 } else { self.end(at - 1) };
        Key::from_bytes(&self.bytes[self.keys_at()..][start..self.end(at)])
    }
}
