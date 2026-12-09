//! The store format lines: bytes 3840 to 4095 of `data`, which the storage library never writes
//! or reads. Each of the two lines is its text, zeros to byte 120, then the FNV-1a 64 of those
//! 120 bytes, low byte first. This release writes line 0 once, as a new store's file is first
//! lengthened, and reads the lines before the storage library reads a byte. A later release
//! raises a store by writing the line that is not current and syncing it before its first
//! commit holding anything new; the valid line with the higher number names the format.

use std::io;
use std::path::Path;
use std::sync::Mutex;

use super::failure::{Failed, Stored};
use super::folder::DataFile;
use super::{StorageBackend, fnv};
use crate::system::locked;
use crate::types::{Error, FormatRefusal, RELEASE, StoreFormat};

/// Where line 0 starts; line 1 follows it.
const AT: u64 = 3840;
const LINE: usize = 128;
/// The bytes of a line its check covers.
const TEXT: usize = 120;
// The line's text is 44 bytes, the number's digits and the release: ten digits still fit.
const _: () = assert!(RELEASE.len() <= 66);

/// Writes line 0, naming this format and release, and flushes it to disk (fsync).
pub(super) fn mark(file: &dyn StorageBackend) -> io::Result<()> {
    let mut line = [0; LINE];
    let text = StoreFormat::this().to_string();
    line[..text.len()].copy_from_slice(text.as_bytes());
    let check = fnv(&line[..TEXT]);
    line[TEXT..].copy_from_slice(&check.to_le_bytes());
    file.write(AT, &line).and_then(|()| file.sync_data())
}

/// The format the store in `file`, at `folder`, is marked with, or `None` for an empty file a
/// writer may create in; refuses a store this release did not mark or cannot read, and lines
/// written and failing their checks as damage.
pub(super) fn opened(file: &DataFile, folder: &Path) -> Stored<Option<StoreFormat>> {
    let len = redb::StorageBackend::len(file)?;
    let mut lines = [0; 2 * LINE];
    let lines = (len >= AT + 2 * LINE as u64)
        .then(|| redb::StorageBackend::read(file, AT, &mut lines).map(|()| lines))
        .transpose()?;
    let marked = lines.as_ref().and_then(|lines| marked(lines));
    let written = lines.is_some_and(|lines| lines.iter().any(|b| *b != 0));
    let refused = |refusal| {
        Failed::from(Error::StoreFormat {
            path: folder.into(),
            refusal,
        })
    };
    let damaged = "the store format lines at bytes 3840 to 4095 fail their checks";
    match (len, marked, written) {
        (0, ..) => Ok(None),
        (_, Some(format), _) if format.number <= StoreFormat::this().number => Ok(Some(format)),
        (_, Some(format), _) => Err(refused(FormatRefusal::Newer(format))),
        (_, None, true) => Err(redb::Error::Corrupted(damaged.into()).into()),
        (_, None, false) => Err(refused(FormatRefusal::NoLine)),
    }
}

/// The valid line with the higher number.
fn marked(lines: &[u8]) -> Option<StoreFormat> {
    let valid = |line: &[u8]| -> Option<StoreFormat> {
        let (text, check) = line.split_at(TEXT);
        if fnv(text).to_le_bytes() != check {
            return None;
        }
        let end = text.iter().position(|b| *b == 0).unwrap_or(TEXT);
        std::str::from_utf8(&text[..end]).ok()?.parse().ok()
    };
    lines
        .chunks(LINE)
        .filter_map(valid)
        .max_by_key(|f| f.number)
}

/// A reading store's data file, and the commit its lines were last read after.
pub(super) struct Lines(pub(super) DataFile, pub(super) Mutex<Option<u64>>);

impl Lines {
    /// Passes `read`, which the storage library has begun, once the lines read after it allow
    /// this release on; an error on a store a later release raised becomes that refusal. They
    /// are read again only for a commit they were not read after: a raise is synced before the
    /// first commit holding anything new.
    pub(super) fn begun<T>(
        &self,
        read: Stored<T>,
        of: fn(&T) -> &redb::ReadTransaction,
        folder: &Path,
    ) -> Stored<T> {
        let checked = *locked(&self.1);
        match read {
            Ok(read) if Some(of(&read).commit_id()) == checked => Ok(read),
            read => opened(&self.0, folder)
                .and(read)
                .inspect(|read| *locked(&self.1) = Some(of(read).commit_id())),
        }
    }
}
