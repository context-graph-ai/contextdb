//! Walks the store's physical records for verification and snapshot export.

use redb::ReadableTable;

use super::disk::{
    COMMIT, EVENT, NEXT_PLACE, OWED, Record, SCHEDULE, SINK_POS, SLICE, STORE_ID_HIGH,
    STORE_ID_LOW, check_key, checked_entry, entry_of,
};
use super::failure::unsound;
use super::{
    ChangeSet, CountId, IndexId, Key, Read, TableId, VectorId, View, counts, drop, keys, record,
};
use crate::memory::Quota;
use crate::types::{Result, StoreId};

/// Where a record walk found a pair, in the walk's order: a table of the store, the vectors table
/// told apart by a key's first byte into its records, event records and owed marks, then what
/// an export copies after the walk.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Walked {
    Rows,
    Index,
    Counts,
    Blocks,
    Vectors,
    Events,
    Owed,
    Versions,
    Schema,
    Numbers,
    Slices,
}
use Walked::*;

impl View {
    /// Visits every physical record, decoding its store-owned framing exactly once.
    pub(crate) fn records(
        &self,
        quota: &Quota,
        mut f: impl FnMut(Record<'_>, u64) -> Result<()>,
    ) -> Result<()> {
        let mut cover = quota.peak_lease("verify row")?;
        let m = &*self.tables;
        let mut lent = Key(Vec::new());
        self.pairs(|kind, key, value| {
            let bytes = (key.len() + value.len()) as u64;
            match kind {
                Owed => {
                    let mark = self.told(drop::read_mark(key, value))?;
                    if mark.source == drop::SLICES && mark.bound > self.number(NEXT_PLACE)? {
                        return Err(self.damaged("owed slices exceed allocated places"));
                    }
                    return Ok(());
                }
                Events => return f(self.runtime_record(key, value)?, bytes),
                _ => {}
            }
            // A record under an owed range is no table's and is passed by.
            let vector = matches!(kind, Blocks | Vectors);
            let at = usize::from(vector);
            let id = key
                .get(at..)
                .and_then(<[u8]>::first_chunk::<4>)
                .ok_or_else(|| m.damaged("a record key lacks its owner"))?;
            let source = match kind {
                Index => drop::INDEX,
                Counts => drop::KEPT,
                Blocks | Vectors => drop::VECTOR,
                _ => drop::ROWS,
            };
            let (stored, replaced) = if kind == Versions {
                let (row, commit) = key
                    .split_last_chunk::<8>()
                    .filter(|(row, _)| row.len() >= 4)
                    .ok_or_else(|| m.damaged("an invalid version key"))?;
                (row, Some(u64::from_be_bytes(*commit)))
            } else {
                (key, None)
            };
            if self.owed(source, id)?.is_some() {
                return Ok(());
            }
            if let Some(commit) = replaced
                && self.retired(id, stored)?.is_some_and(|gone| commit <= gone)
            {
                return Ok(());
            }
            if vector {
                let record = keys::vector_of(key, &mut lent)
                    .ok_or_else(|| m.damaged("an invalid vector record key"))?;
                if keys::vector(record) != key || keys::with_blocks(key[0]) != (kind == Blocks) {
                    return Err(m.damaged("a vector record is under the wrong key"));
                }
                let id = VectorId(u32::from_be_bytes(*id));
                f(Record::Vector(id, kind == Blocks, record, value), bytes)?;
                return Ok(());
            }
            let id = u32::from_be_bytes(*id);
            let key = &stored[4..];
            if matches!(kind, Rows | Versions) {
                self.told(check_key(key))?;
            }
            let record = match kind {
                Rows => {
                    let row = self.told(record::decode_record(value, &mut cover))?;
                    let large = row
                        .cells
                        .iter()
                        .filter_map(|c| match c {
                            super::Cell::Beside(b) => {
                                Some(b.bytes.saturating_add(8 * b.bytes.div_ceil(SLICE as u64)))
                            }
                            _ => None,
                        })
                        .fold(0, u64::saturating_add);
                    Record::Row(TableId(id), row, large)
                }
                Index => {
                    let joined = self.told(checked_entry(key, value))?;
                    Record::Index(IndexId(id), Key::from_bytes(key), joined)
                }
                Versions => Record::Version(
                    TableId(id),
                    self.told(record::decode_record(value, &mut cover))?,
                ),
                _ => {
                    self.told(counts::read(value).ok_or_else(unsound))?;
                    Record::Count(CountId(id))
                }
            };
            f(record, bytes)
        })
    }

    /// The lent byte-table walk shared by inspection and record copying.
    fn pairs(&self, mut each: impl FnMut(Walked, &[u8], &[u8]) -> Result<()>) -> Result<()> {
        let m = &*self.tables;
        let tables = [Rows, Index, Counts, Blocks, Vectors, Versions];
        let at = [
            &m.rows,
            &m.index,
            &m.counts,
            &m.blocks,
            &m.vectors,
            &m.versions,
        ];
        for (kind, table) in tables.into_iter().zip(at) {
            let mut records = self.told(table.range(..))?;
            while let Some((key, value)) = self.told(records.next_lent())? {
                let kind = match (kind, key.first()) {
                    (Vectors, Some(&OWED)) => Owed,
                    (Vectors, Some(&(SCHEDULE | EVENT | SINK_POS))) => Events,
                    _ => kind,
                };
                each(kind, key, value)?;
            }
        }
        Ok(())
    }

    /// Preserves physical framing through the ordinary writer. An export batch is always
    /// discarded as a whole, so each copied entry needs just one key and no undo record.
    pub(super) fn copy_to(
        &self,
        dest: &super::Store,
        quota: &super::Quota,
        id: StoreId,
    ) -> Result<u64> {
        let m = &*self.tables;
        let mut changes = ChangeSet::new(dest.view()?, quota)?;
        let mut records = 0;
        let mut stage = |kind, k: &[u8], v: &[u8]| -> Result<()> {
            if changes.reserved.bytes() >= super::PART_BYTES {
                let batch = std::mem::replace(&mut changes, ChangeSet::new(dest.view()?, quota)?);
                dest.commit(batch)?;
                changes.rebase(dest.view()?);
            }
            let bytes = (k.len() + v.len()) as u64;
            match kind {
                Index => {
                    let id = u32::from_be_bytes(
                        *k.first_chunk()
                            .ok_or_else(|| m.damaged("an invalid index key"))?,
                    );
                    let joined = &k[4..];
                    let entry = self.told(entry_of(joined, v).ok_or_else(unsound))?;
                    changes.write_room(super::STAGED_BYTES + joined.len() as u64)?;
                    changes
                        .index
                        .entry(id)
                        .or_default()
                        .insert(Key::from_bytes(joined), Some(entry));
                }
                Blocks | Vectors => {
                    let _scratch = quota.lease(k.len() as u64, "export")?;
                    let mut key = Key(Vec::with_capacity(k.len()));
                    let record = self.told(keys::vector_of(k, &mut key).ok_or_else(unsound))?;
                    changes.write_room(super::STAGED_BYTES + bytes)?;
                    changes
                        .vectors
                        .insert(Key(keys::vector(record)), Some(v.to_vec()));
                }
                Schema => {
                    let name = self.told(std::str::from_utf8(k).map_err(|_| unsound()))?;
                    changes.write_room(super::STAGED_BYTES + bytes)?;
                    changes.schema.insert(name.to_owned(), Some(v.to_vec()));
                }
                Numbers => changes.put_number(
                    u64::from_le_bytes(k.try_into().expect("a number key")),
                    u64::from_le_bytes(v.try_into().expect("a number value")),
                )?,
                _ => {
                    changes.write_room(bytes)?;
                    changes.reserved.room(&mut changes.copied, usize::MAX)?;
                    changes.copied.push((kind, k.to_vec(), v.to_vec()));
                }
            }
            records += 1;
            Ok(())
        };
        self.pairs(&mut stage)?;
        let mut beside = self.told(m.beside.range(..))?;
        while let Some((k, v)) = self.told(beside.next_lent())? {
            stage(Slices, &k.to_le_bytes(), v)?;
        }
        let mut schema = self.told(m.schema.range(..))?;
        while let Some((k, v)) = self.told(schema.next_lent())? {
            stage(Schema, k.as_bytes(), v)?;
        }
        for number in self.told(m.numbers.range(..))? {
            let (k, v) = self.told(number)?;
            if !matches!(k.value(), COMMIT | STORE_ID_HIGH | STORE_ID_LOW) {
                stage(Numbers, &k.value().to_le_bytes(), &v.value().to_le_bytes())?;
            }
        }
        stage(Numbers, &COMMIT.to_le_bytes(), &m.commit.0.to_le_bytes())?;
        changes.put_store_id(id)?;
        dest.commit(changes)?;
        Ok(records + 2)
    }
}
