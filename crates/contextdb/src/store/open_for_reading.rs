//! A store folder held for reading: no commit, no part written through, no compaction and no
//! recovery exist on it, and each view it makes is kept by a reader's file in `readers/`, or in
//! a read-only folder by the store's lock held shared.

use std::fs::File;
use std::io;
use std::io::ErrorKind::{PermissionDenied, ReadOnlyFilesystem};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use super::data::DataFile;
use super::failure::{self, Stored};
use super::file_lock::Locked;
use super::format::{self, Lines};
use super::readers::{self, ReadersFolder};
use super::writer_lock::{self, admit_session};
use super::{
    CACHE_NEEDED, Held, PageCacheCounts, View, Viewing, WrapStorage, reader_commit_check_bytes,
    reader_page_cache_bytes,
};
use crate::memory::Quota;
use crate::system::Opening;
use crate::types::{Error, Result, StoreFormat};
use redb::ReadableDatabase;

/// One store folder held for reading. The format lines' handle to the data file goes first, so
/// the storage library's makes the file's last call; that handle goes before the lock `readers`
/// may hold on the folder.
pub(crate) struct ReadStore {
    lines: Lines,
    data: Arc<redb::ReadOnlyDatabase>,
    pub(super) readers: Mutex<ReadersFolder>,
    pub(super) held: Held,
}

/// A reading store's parts as its open leaves them.
type Opened = (Lines, Arc<redb::ReadOnlyDatabase>, Mutex<ReadersFolder>);

impl Viewing for ReadStore {
    /// Takes the short shared lock, reads which commit is newest and leaves the reader's file
    /// naming it; a view of the commit this store already holds costs no file work.
    fn view_on(&self, standing: &Quota, alone: bool) -> Result<View> {
        let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        let held_read = readers.hold_newest_commit(&self.data, alone);
        drop(readers);
        let held_read = self
            .lines
            .confirm_format(held_read, |(read, ..)| read, &self.held.folder);
        self.held.view(standing, held_read)
    }
}

impl ReadStore {
    /// Opens the folder for reading. Refuses with `StoreMissing` when there is no store, and makes
    /// what a copy of `data` alone lacks: `readers/` and the files `writer` and `lock`. At
    /// open, waits for an owning writer to pass the readers gate; a writer waiting for
    /// store ownership does not hold readers back. Existing sessions keep reading, and each
    /// view holds the gate only while choosing and registering its commit. Reserves the
    /// page cache that the quota's limit calls for, not the remembered limit.
    pub(crate) fn open(
        folder: &Path,
        quota: &Quota,
        cache_share: Option<u64>,
        storage: Option<&WrapStorage>,
    ) -> Result<ReadStore> {
        let cache = reader_page_cache_bytes(quota.ceiling(), cache_share);
        let reserved = quota.lease(cache + reader_commit_check_bytes(), CACHE_NEEDED)?;
        let state = Arc::new((
            Mutex::new(reserved.peak_lease()),
            Default::default(),
            Default::default(),
        ));
        // The folder is opened once: `data`, `spill/` and `disk_usage` are all found in it.
        let missing = || Error::StoreMissing {
            path: folder.to_path_buf(),
        };
        let dir = match File::open(folder) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(missing()),
            dir => dir.map_err(|e| failure::failed(folder, "open", e))?,
        };
        let opened = Self::open_data(folder, &dir, storage, cache, &state);
        let Some((lines, data, readers)) =
            opened.map_err(|e| failure::failed(folder, "open", e))?
        else {
            return Err(missing());
        };
        let held = Held {
            state,
            folder: folder.into(),
            dir: Arc::new(dir),
            backend: Arc::downgrade(&lines.0.0),
            quota: quota.clone(),
            _cache: reserved,
        };
        Ok(ReadStore {
            lines,
            data,
            readers,
            held,
        })
    }

    /// The newest committed moment.
    pub(crate) fn view(&self) -> Result<View> {
        self.view_on(&self.held.quota, false)
    }

    /// Whether a commit has come after `view`'s, read from the file's header alone: no file is
    /// left and nothing is charged. It locks `readers`, as a view does, so no view is made while
    /// it reloads the header.
    pub(crate) fn past(&self, view: &View) -> Result<bool> {
        let readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        let read = self.data.begin_read().map_err(Into::into);
        let read = self
            .lines
            .confirm_format(read, |read| read, &self.held.folder);
        drop(readers);
        let read = read.map_err(|e| failure::failed(&self.held.folder, "read", e))?;
        Ok(read.commit_id() > view.tables.physical)
    }

    /// The store format its lines name now.
    pub(crate) fn format(&self) -> Result<StoreFormat> {
        let (folder, path) = (&self.held.folder, self.held.folder.to_path_buf());
        let format = format::read(&self.lines.0, folder);
        format
            .map_err(|e| failure::failed(folder, "read", e))?
            .ok_or(Error::StoreMissing { path })
    }

    /// The file's cache.
    pub(crate) fn page_cache_counts(&self) -> PageCacheCounts {
        PageCacheCounts(self.data.clone())
    }

    /// Whether this open, alone on the store under its shared lock, dropped a damaged newest
    /// commit. Beside a writer it is never asked: a commit the writer replaced fails the same way.
    pub(crate) fn past_damage(&self) -> bool {
        let readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        readers.shared.is_some() && self.data.opened_past_damaged_commit()
    }

    pub(crate) fn writer_running(&self) -> Result<bool> {
        let running = writer_lock::writer_running(&self.held.dir);
        running.map_err(|e| failure::failed(&self.held.folder, "writer status", e))
    }

    /// Opens the data file with a page cache of `cache` bytes, or answers `None` when there is
    /// no data file.
    fn open_data(
        folder: &Path,
        dir: &File,
        storage: Option<&WrapStorage>,
        cache: u64,
        state: &super::DataFileState,
    ) -> Stored<Option<Opened>> {
        // Every file is opened in the folder held open, wherever its path has since led.
        let open = |name: &str, how| crate::system::open_in(dir, name.as_ref(), how, false);
        let data = || open("data", Opening::Read);
        match data() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            opened => drop(opened?),
        }
        let gate = match open("readers", Opening::Folder) {
            // A folder that holds only `data`. Nothing is made where that is no store.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let backend = DataFile::over(data()?, storage, state)?;
                if format::read(&backend, folder)?.is_none() {
                    return Ok(None);
                }
                readers::make(folder, dir)?
            }
            gate => gate?,
        };
        let marked = gate.metadata()?.permissions().readonly();
        let (shared, alone) = match (!marked).then(|| open("writer", Opening::Kept)) {
            Some(Ok(mark)) => (None, admit_session(folder, dir, mark)?),
            Some(Err(e)) if !matches!(e.kind(), PermissionDenied | ReadOnlyFilesystem) => {
                return Err(e.into());
            }
            _ => {
                let lock = open("lock", Opening::Read)?;
                let shared = Locked::try_shared(lock)?.map_err(|_| Error::DatabaseLocked {
                    path: folder.to_path_buf(),
                })?;
                (Some(shared), None)
            }
        };
        // Opened once admitted: a creation's or a replace's `data` appears whole, under the mark
        let file = data()?;
        let readers = ReadersFolder {
            gate,
            hold: Weak::new(),
            shared,
        };
        // The open checks the newest commit, so it holds every commit while it does, as a view
        // does; each view then holds the commit it reads.
        let pinned = readers
            .shared
            .is_none()
            .then(|| readers.hold_all_commits())
            .transpose()?;
        let mut data = redb::Builder::new();
        data.set_incremental_recovery(true)
            .set_verify_on_read(true)
            .set_cache_size(super::bytes_left_for_pages(cache));
        let backend = DataFile::over(file, storage, state)?;
        if format::read(&backend, folder)?.is_none() {
            return Ok(None);
        }
        let lines = Lines(backend.clone(), Mutex::new(None));
        // With the mark or `lock` held no writer runs: the open takes the store as one would
        let data = if alone.is_some() || readers.shared.is_some() {
            data.open_alone_with_backend(backend)
        } else {
            data.open_beside_writer_with_backend(backend)
        };
        // Read again after the open's read of the newest commit, for a raise landed between
        let data = format::read(&lines.0, folder).and(data.map_err(Into::into))?;
        drop((pinned, alone));
        Ok(Some((lines, Arc::new(data), Mutex::new(readers))))
    }
}
