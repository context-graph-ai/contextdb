//! Walks the store's physical records for verification and snapshot export.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use redb::ReadableTable;

use super::disk::{
    COMMIT, DROPPED_RANGE, EVENT, NEXT_PLACE, Record, SCHEDULE, SINK_POS, SLICE, STORE_ID_HIGH,
    STORE_ID_LOW, WORDS, check_key, checked_entry, entry_of,
};
use super::file_lock::Locked;
use super::open_for_writing::{self, WriteOpenOptions};
use super::unfinished_files::RemovedUnlessKept;
use super::{
    ChangeSet, CountId, IndexId, Key, Read, Store, TableId, VectorId, View, drop, failure, keys,
    maintained_count, record,
};
use crate::memory::Quota;
use crate::system::{self, Folder, Opening};
use crate::types::{Damage, Result, StoreId};

/// Where a record walk found a pair, in the walk's order: a table of the store, the vectors table
/// told apart by a key's first byte into its records, event records, those of word indexes and the
/// marks of dropped ranges, then what an export copies after the walk.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Walked {
    Rows,
    Index,
    Counts,
    Blocks,
    Vectors,
    Events,
    Words,
    DroppedRanges,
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
                DroppedRanges => {
                    let mark = self.told(drop::read_mark(key, value))?;
                    if mark.source == drop::SLICES && mark.bound > self.number(NEXT_PLACE)? {
                        return Err(self.damaged(Damage::RemovalPastEnd));
                    }
                    return Ok(());
                }
                Events => return f(self.runtime_record(key, value)?, bytes),
                _ => {}
            }
            // A record under a dropped range is no table's and is passed by.
            let vector = matches!(kind, Blocks | Vectors);
            let at = usize::from(vector || kind == Words);
            let id = key
                .get(at..)
                .and_then(<[u8]>::first_chunk::<4>)
                .ok_or_else(|| m.damaged(Damage::KeyOwner))?;
            let source = match kind {
                Index | Words => drop::INDEX,
                Counts => drop::MAINTAINED_COUNT,
                Blocks | Vectors => drop::VECTOR,
                _ => drop::ROWS,
            };
            let (stored, replaced) = if kind == Versions {
                let (row, commit) = key
                    .split_last_chunk::<8>()
                    .filter(|(row, _)| row.len() >= 4)
                    .ok_or_else(|| m.damaged(Damage::VersionKey))?;
                (row, Some(u64::from_be_bytes(*commit)))
            } else {
                (key, None)
            };
            if self.dropped_to(source, id)?.is_some() {
                return Ok(());
            }
            if let Some(commit) = replaced
                && self.retired(id, stored)?.is_some_and(|gone| commit <= gone)
            {
                return Ok(());
            }
            if vector {
                let record =
                    keys::vector_of(key, &mut lent).ok_or_else(|| m.damaged(Damage::VectorKey))?;
                if keys::vector(record) != key || keys::with_blocks(key[0]) != (kind == Blocks) {
                    return Err(m.damaged(Damage::VectorUnderWrongKey));
                }
                let id = VectorId(u32::from_be_bytes(*id));
                f(Record::Vector(id, kind == Blocks, record, value), bytes)?;
                return Ok(());
            }
            let id = u32::from_be_bytes(*id);
            if kind == Words {
                let record = keys::word_of(key, &mut lent)
                    .filter(|record| keys::word(*record) == key)
                    .ok_or_else(|| m.damaged(Damage::KeyOwner))?;
                return f(Record::Word(IndexId(id), record), bytes);
            }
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
                    self.told(maintained_count::read(value).ok_or(Damage::Record))?;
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
                    (Vectors, Some(&DROPPED_RANGE)) => DroppedRanges,
                    (Vectors, Some(&(SCHEDULE | EVENT | SINK_POS))) => Events,
                    (Vectors, Some(&WORDS)) => Words,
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
                let _nobody_waits = dest.commit(batch)?;
                changes.rebase(dest.view()?);
            }
            let bytes = (k.len() + v.len()) as u64;
            match kind {
                Index => {
                    let id = u32::from_be_bytes(
                        *k.first_chunk().ok_or_else(|| m.damaged(Damage::IndexKey))?,
                    );
                    let joined = &k[4..];
                    let entry = self.told(entry_of(joined, v).ok_or(Damage::Record))?;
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
                    let record = self.told(keys::vector_of(k, &mut key).ok_or(Damage::Record))?;
                    changes.write_room(super::STAGED_BYTES + bytes)?;
                    changes
                        .vectors
                        .insert(Key(keys::vector(record)), Some(v.to_vec()));
                }
                Schema => {
                    let name = self.told(std::str::from_utf8(k).map_err(|_| Damage::Record))?;
                    changes.write_room(super::STAGED_BYTES + bytes)?;
                    changes.schema.insert(name.to_owned(), Some(v.to_vec()));
                }
                Numbers => changes.put_number(
                    u64::from_le_bytes(k.try_into().expect("a number key")),
                    u64::from_le_bytes(v.try_into().expect("a number value")),
                )?,
                _ => {
                    changes.write_room(bytes)?;
                    changes.reserved.reserve(&mut changes.copied)?;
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
        let _nobody_waits = dest.commit(changes)?;
        Ok(records + 2)
    }
}

/// An export's own folder, made beside its destination: the folder it was made in and that
/// folder itself, both open, its name and the destination's, and the path it is named by in
/// a refusal. It is removed when dropped unless published.
pub(super) struct Export {
    beside: File,
    made: Folder,
    temp: RemovedUnlessKept,
    to: std::ffi::OsString,
    path: PathBuf,
}

impl Export {
    /// A folder in the folder that holds `dest`, made under a short name nobody else had and
    /// that is not `dest`'s, refusing at once a `dest` that is already there. Both folders are
    /// opened once, here, and the export is written, published and removed through them, so a
    /// later change of the working directory, of a link on the way or of where either is moves
    /// none of it.
    pub(super) fn beside(dest: &Path) -> io::Result<Export> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = dest.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
        let parent = fs::canonicalize(parent.unwrap_or(Path::new(".")))?;
        let beside = File::open(&parent)?;
        let copy = beside.try_clone()?;
        if fs::symlink_metadata(parent.join(name)).is_ok() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let temp = format!(".contextdb-export-{}-{n}", std::process::id());
            if temp.eq_ignore_ascii_case(&name.to_string_lossy()) {
                continue;
            }
            match system::create_dir_in(&beside, temp.as_ref(), 0o777) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                made => made?,
            }
            let removed = RemovedUnlessKept::within(copy, temp.as_ref(), true);
            return Ok(Export {
                made: Folder(
                    system::open_in(&beside, temp.as_ref(), Opening::Folder, true)?,
                    true,
                ),
                beside,
                temp: removed,
                to: name.into(),
                path: parent.join(temp),
            });
        }
    }

    /// The store written in the export's folder, every file of it opened in that folder.
    pub(super) fn writer(&self, quota: &Quota, options: &WriteOpenOptions) -> Result<Store> {
        let dir = self.made.0.try_clone().map(|made| Folder(made, true));
        let dir = dir.map_err(|e| failure::failed(&self.path, "export", e))?;
        open_for_writing::open(&self.path, dir, quota, options, 0).and_then(Store::publish_new_file)
    }

    /// The bytes of the data file in the export's folder, wherever that has moved.
    pub(super) fn data_len(&self) -> io::Result<u64> {
        self.made
            .open("data".as_ref(), Opening::Read)?
            .metadata()
            .map(|data| data.len())
    }

    /// Moves the export's folder to its destination, refusing one that is there, and keeps it.
    pub(super) fn publish(self) -> io::Result<()> {
        system::rename_no_replace_in(&self.beside, self.temp.name(), &self.to)?;
        self.temp.keep();
        // A power cut must not take the finished copy away.
        self.beside.sync_all()
    }
}

impl Store {
    /// Closes a store written in the export folder `temp` and moves that folder to its
    /// destination, `dest` as the caller named it; answers the bytes of its data file.
    pub(super) fn publish(self, temp: Export, dest: &Path) -> Result<u64> {
        let failed = |e| failure::failed(dest, "export", e);
        self.close()?;
        let bytes = temp.data_len().map_err(failed)?;
        temp.publish().map_err(failed).map(|()| bytes)
    }

    /// Copies records through bounded commits into a folder of its own beside `dest`, closes
    /// it, and moves it to `dest` in one step that refuses a `dest` made meanwhile. Only that step
    /// holds a `PURGE` back. A `PURGE` cuts `view` off before it is saved, and that step refuses a
    /// view cut off, so the copy is there before the `PURGE` or not at all. A failure leaves nothing
    /// behind.
    pub(crate) fn copy_view(
        view: &View,
        dest: &Path,
        quota: &Quota,
        id: StoreId,
    ) -> Result<(u64, u64)> {
        let failed = |e| failure::failed(dest, "export", e);
        let temp = Export::beside(dest).map_err(failed)?;
        let store = temp.writer(quota, &Default::default())?;
        let records = view.copy_to(&store, quota, id)?;
        // The copy's page is counted and holds its limit before a reader can find it.
        let limit = view.setting(crate::settings::DiskLimit as usize)?;
        store.put_disk_limit_in_force(crate::settings::disk_ceiling(limit));
        let readers = system::open_in(&view.tables.dir, "readers".as_ref(), Opening::Folder, true);
        let gate = readers.and_then(Locked::shared).map_err(failed)?;
        let published = view.valid().and_then(|()| store.publish(temp, dest));
        gate.release().map_err(failed)?;
        published.map(|bytes| (records, bytes))
    }
}
