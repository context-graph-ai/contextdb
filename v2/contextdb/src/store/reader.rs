//! A store folder held for reading: no commit, no part written through, no compaction and no
//! recovery exist on it, and each view it makes is fixed by a reader's file in `readers/`, or in
//! a read-only folder by the store's lock held shared.

use std::fs::{File, TryLockError};
use std::io;
use std::io::ErrorKind::{PermissionDenied, ReadOnlyFilesystem};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use super::failure::{self, Stored};
use super::folder::{self, DataFile, Hold, Locked, admit};
use super::format::{self, Lines};
use super::{
    CACHE_NEEDED, Fixed, Held, Pages, Read, View, Viewing, WrapStorage, reader_commit_check_bytes,
    reader_page_cache_bytes,
};
use crate::memory::Quota;
use crate::system::Opening;
use crate::types::{Error, Result, StoreFormat};
use redb::ReadableDatabase;

/// One store folder held for reading. The format lines' handle to the data file goes first, so
/// the storage library's makes the file's last call; that handle goes before the lock its fixing
/// may hold on the folder.
pub(crate) struct ReadStore {
    lines: Lines,
    data: Arc<redb::ReadOnlyDatabase>,
    fixing: Mutex<Fixing>,
    held: Held,
}

/// What a reading store fixes a view with: the `readers/` folder, open as the short lock, the
/// file its newest view left there, or the store's lock held shared when it may leave none.
struct Fixing {
    gate: File,
    hold: Weak<Hold>,
    shared: Option<Locked>,
}

impl Fixing {
    /// Pins every commit while verifying outside the short lock, then fixes the chosen view.
    fn fixed(&mut self, data: &redb::ReadOnlyDatabase, alone: bool) -> Stored<Fixed> {
        if self.shared.is_some() {
            return Ok((data.begin_read()?, None, None));
        }
        let pinned = self.pin()?;
        let read = data.begin_read()?;
        let gate = Locked::shared(&self.gate)?;
        let fixed = (|| {
            if !pinned.valid()? {
                return Err(Error::AuthoritativeErasure.into());
            }
            Self::fix(&mut self.hold, &self.gate, read, alone)
        })();
        gate.release()?;
        fixed
    }

    /// Leaves a file holding every commit, under the short lock, before a commit is checked.
    fn pin(&self) -> Stored<Hold> {
        let gate = Locked::shared(&self.gate)?;
        let pinned = Hold::leave(&self.gate, 0);
        gate.release()?;
        Ok(pinned?)
    }

    /// Makes sure a file names the verified commit. The caller holds the short lock.
    fn fix(
        held: &mut Weak<Hold>,
        readers: &File,
        read: redb::ReadTransaction,
        alone: bool,
    ) -> Stored<Fixed> {
        let commit = read.commit_id();
        let hold = match held.upgrade() {
            Some(hold) if hold.commit == commit && !alone => hold,
            _ => {
                let hold = Arc::new(Hold::leave(readers, commit)?);
                if !alone {
                    *held = Arc::downgrade(&hold);
                }
                hold
            }
        };
        Ok((read, Some(hold), None))
    }
}

/// A reading store's parts as its open leaves them.
type Opened = (Lines, Arc<redb::ReadOnlyDatabase>, Mutex<Fixing>);

impl Viewing for ReadStore {
    /// Takes the short shared lock, reads which commit is newest and leaves the reader's file
    /// naming it; a view of the commit this store already holds costs no file work.
    fn view_on(&self, standing: &Quota, alone: bool) -> Result<View> {
        let mut fixing = self.fixing.lock().unwrap_or_else(PoisonError::into_inner);
        let fixed = fixing.fixed(&self.data, alone);
        drop(fixing);
        let fixed = self
            .lines
            .begun(fixed, |(read, ..)| read, &self.held.folder);
        self.held.view(standing, fixed)
    }
}

impl ReadStore {
    /// Opens the folder for reading. Never creates anything: refuses with `StoreMissing` when
    /// there is no store. At open, waits for an owning writer to pass the readers gate; a
    /// writer waiting for store ownership does not hold readers back. Existing sessions keep
    /// reading, and each view holds the gate only while choosing and registering its commit.
    /// Reserves the page cache that the quota's limit calls for, not the remembered limit.
    pub(crate) fn open(
        folder: &Path,
        quota: &Quota,
        cache_share: Option<u64>,
        storage: Option<&WrapStorage>,
    ) -> Result<ReadStore> {
        let cache = reader_page_cache_bytes(quota.ceiling(), cache_share);
        let reserved = quota.lease(cache + reader_commit_check_bytes(), CACHE_NEEDED)?;
        let maps = Arc::new((
            Mutex::new(reserved.peak_lease()),
            Default::default(),
            Default::default(),
        ));
        // The folder is opened once: `data`, `work/` and `room` are all found in it.
        let missing = || Error::StoreMissing {
            path: folder.to_path_buf(),
        };
        let dir = match File::open(folder) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(missing()),
            dir => dir.map_err(|e| failure::failed(folder, "open", e))?,
        };
        let opened = Self::reading(folder, &dir, storage, cache, &maps);
        let Some((lines, data, fixing)) = opened.map_err(|e| failure::failed(folder, "open", e))?
        else {
            return Err(missing());
        };
        let held = Held {
            maps,
            folder: folder.into(),
            dir: Arc::new(dir),
            backend: Arc::downgrade(&lines.0.0),
            quota: quota.clone(),
            _cache: reserved,
        };
        Ok(ReadStore {
            lines,
            data,
            fixing,
            held,
        })
    }

    /// The newest committed moment.
    pub(crate) fn view(&self) -> Result<View> {
        self.view_on(&self.held.quota, false)
    }

    /// Whether a commit has come after `view`'s, read from the file's header alone: no file is
    /// left and nothing is charged. It reads under the store's fixing, as a view is fixed, so
    /// no view is fixed while it reloads the header.
    pub(crate) fn past(&self, view: &View) -> Result<bool> {
        let fixing = self.fixing.lock().unwrap_or_else(PoisonError::into_inner);
        let read = self.data.begin_read().map_err(Into::into);
        let read = self.lines.begun(read, |read| read, &self.held.folder);
        drop(fixing);
        let read = read.map_err(|e| failure::failed(&self.held.folder, "read", e))?;
        Ok(read.commit_id() > view.moment.physical)
    }

    /// The store format its lines name now.
    pub(crate) fn format(&self) -> Result<StoreFormat> {
        let (folder, path) = (&self.held.folder, self.held.folder.to_path_buf());
        let format = format::opened(&self.lines.0, folder);
        format
            .map_err(|e| failure::failed(folder, "read", e))?
            .ok_or(Error::StoreMissing { path })
    }

    /// The file's cache.
    pub(crate) fn pages(&self) -> Pages {
        Pages(self.data.clone())
    }

    /// Whether this open, alone on the store under its shared lock, dropped a damaged newest
    /// commit. Beside a writer it is never asked: a commit the writer replaced fails the same way.
    pub(crate) fn past_damage(&self) -> bool {
        let fixing = self.fixing.lock().unwrap_or_else(PoisonError::into_inner);
        fixing.shared.is_some() && self.data.opened_past_damaged_commit()
    }

    pub(crate) fn writer_running(&self) -> Result<bool> {
        let running = folder::writer_running(&self.held.dir);
        running.map_err(|e| failure::failed(&self.held.folder, "writer status", e))
    }

    /// Opens the data file with a page cache of `cache` bytes, or answers `None` when there is
    /// no data file.
    fn reading(
        folder: &Path,
        dir: &File,
        storage: Option<&WrapStorage>,
        cache: u64,
        maps: &super::MapCover,
    ) -> Stored<Option<Opened>> {
        // Every file is opened in the folder held open, wherever its path has since led.
        let open = |name: &str, how| crate::system::open_in(dir, name.as_ref(), how, false);
        let data = || open("data", Opening::Read);
        match data() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            opened => drop(opened?),
        }
        let gate = open("readers", Opening::Folder)?;
        let marked = gate.metadata()?.permissions().readonly();
        let (shared, alone) = match (!marked).then(|| open("writer", Opening::Kept)) {
            Some(Ok(mark)) => (None, admit(folder, dir, mark)?),
            Some(Err(e)) if !matches!(e.kind(), PermissionDenied | ReadOnlyFilesystem) => {
                return Err(e.into());
            }
            _ => {
                let lock = open("lock", Opening::Read)?;
                match lock.try_lock_shared() {
                    Err(TryLockError::WouldBlock) => {
                        let path = folder.to_path_buf();
                        return Err(Error::DatabaseLocked { path }.into());
                    }
                    locked => locked.map_err(io::Error::from)?,
                }
                (Some(Locked::taken(lock)), None)
            }
        };
        // Opened once admitted: a creation's or a replace's `data` appears whole, under the mark
        let file = data()?;
        let fixing = Fixing {
            gate,
            hold: Weak::new(),
            shared,
        };
        // The open checks the newest commit, so it holds every commit while it does, as a view
        // does; each view then holds the commit it reads.
        let pinned = fixing.shared.is_none().then(|| fixing.pin()).transpose()?;
        let mut data = redb::Builder::new();
        data.set_incremental_recovery(true)
            .set_verify_on_read(true)
            .set_cache_size(super::pages(cache));
        let backend = DataFile::over(file, storage, maps)?;
        if format::opened(&backend, folder)?.is_none() {
            return Ok(None);
        }
        let lines = Lines(backend.clone(), Mutex::new(None));
        // With the mark or `lock` held no writer runs: the open takes the store as one would
        let data = if alone.is_some() || fixing.shared.is_some() {
            data.open_alone_with_backend(backend)
        } else {
            data.open_beside_writer_with_backend(backend)
        };
        // Read again after the open's read of the newest commit, for a raise landed between
        let data = format::opened(&lines.0, folder).and(data.map_err(Into::into))?;
        drop((pinned, alone));
        Ok(Some((lines, Arc::new(data), Mutex::new(fixing))))
    }
}

impl View {
    /// Another view of this view's moment with a file of its own, so that letting either go
    /// never lets the other's pages be reused. It never reads a later commit: the second file
    /// names the same physical commit, left under the readers gate once the original is seen
    /// still sound (an emptied one is `AuthoritativeErasure`, and no file is left). A view the
    /// store's lock held shared protects needs nothing more.
    pub(crate) fn held_again(&self, store: &ReadStore) -> Result<View> {
        if self.hold.is_none() {
            return Ok(self.clone());
        }
        let fixing = store.fixing.lock().unwrap_or_else(PoisonError::into_inner);
        let left = (|| -> Stored<Hold> {
            let gate = Locked::shared(&fixing.gate)?;
            let left: Stored<Hold> = (self.valid().map_err(Into::into))
                .and_then(|()| Ok(Hold::leave(&fixing.gate, self.moment.physical)?));
            gate.release()?;
            left
        })();
        let hold = left.map_err(|e| failure::failed(&store.held.folder, "read", e))?;
        Ok(View {
            hold: Some(Arc::new(hold)),
            ..self.clone()
        })
    }
}
