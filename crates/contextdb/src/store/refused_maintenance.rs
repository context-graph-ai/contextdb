//! The file `refused_maintenance` in the store's folder: the clean-up work that the disk limit
//! refused, so that it is tried again. The commit that was refused cannot hold it. Only the writer
//! writes the file, under the commit lock, by replacing it whole; any process reads it. Each entry names the committed
//! state it was decided at and counts only while that state holds, so a missing or damaged file says
//! nothing, never something wrong.

use std::fs::File;
use std::io::{Read as _, Write as _};

use super::unfinished_files::RemovedUnlessKept;
use super::{Store, VectorId, locked};
use crate::byte_reader;
use crate::system::{self, Folder, Opening};

/// The compaction retry and the partitions refused for room, as the writer decided them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RefusedMaintenance {
    /// The release mark the retry was chosen under, the next candidate's ordinal, and whether
    /// the refused attempt had chosen nothing, so no smaller move is to be tried.
    pub retry: ((u64, u64), u32, bool),
    /// Partitions whose step into blocks or build step was refused for room, by column and number,
    /// with the stamp of the partition's committed state then, and whether the disk was full
    /// rather than at its limit; never a partition's key values.
    pub full: Vec<(VectorId, u32, u64, bool)>,
}

const VERSION: u8 = 1;

/// The most bytes the advisory `refused_maintenance` file holds, and so the most a reader reads of it.
/// Unrelated to the disk write reserve.
const LIMIT: usize = (16 * crate::types::MIB) as usize;

/// FNV-1a, 64 bits: the file's checksum and a partition's stamp.
pub(crate) fn fnv(bytes: &[u8]) -> u64 {
    let step = |hash: u64, byte: &u8| (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3);
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, step)
}

impl RefusedMaintenance {
    /// The file in the open folder `dir`, wherever it has since been moved; a missing or
    /// damaged one, or one of another version, is empty.
    pub(crate) fn read(dir: &File) -> RefusedMaintenance {
        RefusedMaintenance::read_from(system::open_in(
            dir,
            "refused_maintenance".as_ref(),
            Opening::Read,
            true,
        ))
    }

    fn read_from(file: std::io::Result<File>) -> RefusedMaintenance {
        let mut bytes = Vec::new();
        let read = file.and_then(|f| f.take(LIMIT as u64).read_to_end(&mut bytes));
        read.ok()
            .and_then(|_| RefusedMaintenance::decode(&bytes))
            .unwrap_or_default()
    }

    /// The writer's copy at open, from its folder open as `dir`, after removing a replacement a
    /// kill left half written, and that the file holds it.
    pub(super) fn opened(dir: &Folder) -> std::sync::Mutex<(RefusedMaintenance, bool)> {
        drop(system::unlink_in(
            &dir.0,
            "refused_maintenance.tmp".as_ref(),
        ));
        let file = dir.open("refused_maintenance".as_ref(), Opening::Read);
        std::sync::Mutex::new((RefusedMaintenance::read_from(file), true))
    }

    fn decode(bytes: &[u8]) -> Option<RefusedMaintenance> {
        let (mut at, sum) = bytes.split_at_checked(bytes.len().checked_sub(8)?)?;
        if fnv(at).to_le_bytes() != sum || byte_reader::array(&mut at)? != [VERSION] {
            return None;
        }
        let mark = (
            u64::from_le_bytes(byte_reader::array(&mut at)?),
            u64::from_le_bytes(byte_reader::array(&mut at)?),
        );
        let k = u32::from_le_bytes(byte_reader::array(&mut at)?);
        let retry = (mark, k, byte_reader::array(&mut at)? == [1]);
        let mut full = Vec::new();
        for _ in 0..u32::from_le_bytes(byte_reader::array(&mut at)?) {
            let vector = VectorId(u32::from_le_bytes(byte_reader::array(&mut at)?));
            let number = u32::from_le_bytes(byte_reader::array(&mut at)?);
            let stamp = u64::from_le_bytes(byte_reader::array(&mut at)?);
            full.push((vector, number, stamp, byte_reader::array(&mut at)? == [1]));
        }
        Some(RefusedMaintenance { retry, full })
    }

    fn encode(&self) -> Vec<u8> {
        let ((last, reader), k, terminal) = self.retry;
        let mut out = vec![VERSION];
        for part in [
            &last.to_le_bytes()[..],
            &reader.to_le_bytes(),
            &k.to_le_bytes(),
        ] {
            out.extend(part);
        }
        out.push(u8::from(terminal));
        // The retry always, and the partitions in order while they fit with the count and sum.
        let full = &self.full[..self.full.len().min((LIMIT - out.len() - 12) / 17)];
        out.extend((full.len() as u32).to_le_bytes());
        for (vector, number, stamp, disk) in full {
            out.extend(vector.0.to_le_bytes());
            out.extend(number.to_le_bytes());
            out.extend(stamp.to_le_bytes());
            out.push(u8::from(*disk));
        }
        out.extend(fnv(&out).to_le_bytes());
        out
    }

    // Replaces the file whole: a synced replacement renamed over it, then the folder synced.
    fn write(&self, dir: &Folder) -> std::io::Result<()> {
        let temp = "refused_maintenance.tmp".as_ref();
        let copy = dir.0.try_clone()?;
        let mut file = dir.open(temp, Opening::Replaced)?;
        let removed = RemovedUnlessKept::within(copy, temp, false);
        file.write_all(&self.encode())?;
        file.sync_all()?;
        system::rename_in(&dir.0, temp, "refused_maintenance".as_ref())?;
        removed.keep();
        dir.0.sync_all()
    }
}

impl Store {
    /// The retry of a refused compaction step, from the writer's copy of the folder's
    /// `refused_maintenance` file.
    pub(crate) fn refused_retry(&self) -> ((u64, u64), u32, bool) {
        locked(&self.refused_maintenance).0.retry
    }

    /// Changes the writer's copy and writes the file when it changed or an earlier write
    /// failed. A failure to write, a full file system included, leaves the old file, and the
    /// writer goes on from its copy and writes it again at the next change.
    pub(crate) fn remember(&self, change: impl FnOnce(&mut RefusedMaintenance)) {
        let (refused, written) = &mut *locked(&self.refused_maintenance);
        let before = refused.clone();
        change(refused);
        if *refused != before || !*written {
            *written = refused.write(&self.dir).is_ok();
        }
    }
}
