//! The folder half of an open for writing: the lock, the files, the storage library. An export
//! makes its copy through it too.

use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use super::data::DataFile;
use super::disk_usage::SharedDiskUsage;
use super::failure::{self, Stored};
use super::file_lock::Locked;
use super::readers::oldest_held_commit;
use super::spill::{Sweep, sweep};
use super::unfinished_files::{CREATING, DISK_USAGE_CREATING, prepare_open};
use super::writer_lock;
use super::{
    DataFileState, Held, Pins, Store, Unnamed, WrapStorage, disk, locked, writer_page_cache_bytes,
};
use crate::memory::Quota;
use crate::system::{self, Clock, Folder, Opening};
use crate::types::{Error, Result};

/// How a writable open treats the folder's `data` file. Only the default, `IfMissing`, goes
/// on when there is no `data` file: the other two return [`crate::Error::StoreMissing`].
/// [`crate::Database::created`] says whether the open made a new store.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Create {
    /// Opens the `data` file that is there, or makes a new, empty store when the folder or its
    /// `data` file is missing. The folder is made too.
    #[default]
    IfMissing,
    /// Opens the `data` file that is there and makes no `data` file: a missing one returns
    /// `StoreMissing`. A `data` file that is there but empty is made a new store in place.
    Never,
    /// Needs a `data` file to be there, whatever it holds, and replaces it with a new, empty
    /// store; its old contents are never read. The new store is made beside the old file,
    /// its definitions are applied, and only then is it renamed to `data`: an open refused
    /// before that rename leaves the old file whole, and one refused after it leaves the new
    /// store, holding only those definitions. A missing `data` file returns `StoreMissing`.
    Fresh,
}

/// What a writable open of a store folder reads of the database's open options.
#[derive(Clone, Copy, Default)]
pub(crate) struct WriteOpenOptions<'a> {
    pub(crate) create: Create,
    /// `None`: the one that the store remembers.
    pub(crate) memory_limit: Option<crate::types::MemoryLimit>,
    pub(crate) clock: Option<&'a Arc<dyn Clock>>,
    pub(crate) deadline: Option<SystemTime>,
    pub(crate) cancel: Option<&'a AtomicBool>,
    pub(crate) storage: Option<&'a WrapStorage>,
}

impl Store {
    /// Opens the folder for writing, creating the store if the folder is missing or empty.
    ///
    /// Waits for the folder's `lock` and holds it for the life of the value.
    /// Clears what a killed reader or writer left behind.
    ///
    /// Reserves the page cache from `quota`: the cache the limit in `options` calls for, and with
    /// no limit there the cache that the limit the store remembers calls for. The caller sets
    /// the remembered limit on the quota afterwards, and the cache fits under it.
    ///
    /// A store the open creates keeps its temporary name until the caller names it with
    /// [`Unnamed::publish_new_file`], or at once with [`Self::publish_new_file`].
    pub(crate) fn open_for_writing<'a>(
        folder: &Path,
        quota: &Quota,
        options: impl Into<WriteOpenOptions<'a>>,
    ) -> Result<(Store, Unnamed)> {
        let options = options.into();
        let failed = |e| failure::failed(folder, "open", e);
        if options.create != Create::IfMissing
            && !folder.join("data").try_exists().map_err(failed)?
        {
            return Err(Error::StoreMissing {
                path: folder.into(),
            });
        }
        let dir = make_folder(folder).and_then(|()| File::open(folder));
        let dir = Folder(dir.map_err(failed)?, false);
        let cache = writer_page_cache_bytes(options.memory_limit.unwrap_or_default());
        open(folder, dir, quota, &options, cache)
    }
}

/// Makes the folder and those above it that are missing, and flushes the name of each to the disk,
/// so that a power cut does not take the store away.
fn make_folder(folder: &Path) -> io::Result<()> {
    let missing = |at: &&Path| !at.as_os_str().is_empty() && !at.is_dir();
    let made: Vec<_> = folder.ancestors().take_while(missing).collect();
    fs::create_dir_all(folder)?;
    for at in made {
        match File::open(at.join("..")) {
            // A folder that may be written in and not read cannot be opened to be flushed.
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            above => above?.sync_all()?,
        }
    }
    Ok(())
}

/// Takes writer ownership of the folder open as `dir`, named `folder`, within the caller's
/// deadline, and prepares the data file. The cache follows the explicit limit, or the stored
/// limit unless copying with zero cache.
pub(super) fn open(
    folder: &Path,
    dir: Folder,
    quota: &Quota,
    options: &WriteOpenOptions,
    mut bytes: u64,
) -> Result<(Store, Unnamed)> {
    let failed = |e| failure::failed(folder, "open", e);
    let mut cache = quota.lease(bytes, super::CACHE_NEEDED)?;
    let state: DataFileState = Arc::new((
        Mutex::new(cache.peak_lease()),
        Default::default(),
        Default::default(),
    ));
    let clock = options.clock.cloned().unwrap_or_else(system::machine_clock);
    let (lock, waiting, claim, gate) =
        writer_lock::take(&dir, folder, options, &*clock).map_err(failed)??;
    let gate = Arc::new(gate);
    let mut marked = false;
    let (open, own) = (|name: &str, how| dir.open(name.as_ref(), how), dir.1);
    let opened = (|| -> Stored<_> {
        let (created, creating) = prepare_open(&dir, options.create)?;
        let name = if creating.is_some() { CREATING } else { "data" };
        let backend = DataFile::over(open(name, Opening::Kept)?, options.storage, &state)?;
        // A newer-format refusal never modifies `disk_usage`.
        super::format::read(&backend, folder)?;
        // A store this open creates counts on its own page, and leaves `disk_usage` as it is.
        if creating.is_none() {
            marked = SharedDiskUsage::unmark(&dir)?;
        }
        // Only a writer holds the page maps of its file.
        locked(&state.0).cover(super::writer_file_index_bytes(redb::StorageBackend::len(
            &backend,
        )?))?;
        // Waits at most for a probe's instant.
        let running = Locked::exclusive(open(name, Opening::Read)?)?;
        let file = backend.clone();
        if options.memory_limit.is_none() && bytes != 0 {
            bytes = remembered_cache(backend.clone())?;
        }
        cache.grow(bytes.saturating_sub(cache.bytes()))?;
        let (pins, gate, clock) = (Pins::default(), gate.clone(), clock.clone());
        let data = redb::Builder::new()
            .set_incremental_recovery(true)
            .set_verify_on_read(true)
            .set_cache_size(super::bytes_left_for_pages(bytes))
            .set_manual_compaction(true)
            // When the files cannot be looked through, every commit counts as held.
            .set_held_commits_callback({
                let pins = pins.clone();
                move || {
                    let mut pins = locked(&pins);
                    pins.retain(|_, pin| pin.strong_count() != 0);
                    let local = pins.first_key_value().map(|(commit, _)| *commit);
                    // A read that begins takes it, and shall not wait for the files.
                    drop(pins);
                    let now = system::monotonic_millis(&*clock);
                    let external = oldest_held_commit(&gate, own, now).unwrap_or(Some(0));
                    local.into_iter().chain(external).min()
                }
            })
            .create_with_backend(backend)?;
        Ok((
            Arc::new(data),
            pins,
            [running, lock],
            (created, creating),
            file,
        ))
    })();
    let (data, pins, _locks, (created, creating), file) =
        opened.map_err(|e| failure::failed(folder, "open", e))?;
    let held = dir
        .0
        .try_clone()
        .map_err(|e| failure::failed(folder, "open", e))?;
    let store = Store {
        data: Some(data),
        pins,
        _locks,
        claim,
        created,
        marks: Default::default(),
        surplus: Default::default(),
        refused_maintenance: super::refused_maintenance::RefusedMaintenance::opened(&dir),
        dir,
        disk_usage: file.2.clone(),
        held: Held {
            state,
            folder: folder.into(),
            dir: Arc::new(held),
            backend: Arc::downgrade(&file.0),
            quota: quota.clone(),
            _cache: cache,
        },
    };
    let failed = |e| failure::failed(folder, "open", e).past_damage(store.past_damage(), folder);
    super::write::prepare(store.data()).map_err(failed)?;
    // The folder is counted under the readers gate held alone. Everything that can fail is done
    // with `disk_usage` unmarked, so a failure or a kill leaves readers counting `data` itself; a
    // page that was not marked waits for `data` on disk.
    let held = Locked::exclusive_within(&*gate, options, &*clock);
    let held = held
        .map_err(|e| failed(e.into()))?
        .map_err(|(cancelled, _)| {
            let path = folder.to_path_buf();
            let refused = match cancelled {
                true => Error::OpenCancelled { path },
                false => Error::HeldByReaders { path },
            };
            refused.past_damage(store.past_damage(), folder)
        })?;
    end_older_readers(&store, &held).map_err(failed)?;
    let page = if creating.is_some() {
        DISK_USAGE_CREATING
    } else {
        "disk_usage"
    };
    let usage = SharedDiskUsage::uncounted(&store.dir, page).map_err(|e| failed(e.into()))?;
    let flushed = if marked { Ok(()) } else { file.0.sync_data() };
    let len = flushed
        .and_then(|()| Ok(file.0.len()? + sweep(&store.dir.0, None, Sweep::Dead(None))?))
        .map_err(|e| failed(e.into()))?;
    usage.set_used_bytes(len);
    drop((held, file.2.set(usage)));
    drop(waiting);
    Ok((store, Unnamed(creating)))
}

/// Ends every reader of an older moment where the open finds a `PURGE` that is not finished: its
/// writer may have died before other programs saw it, and a reader have begun on the old rows since.
fn end_older_readers(store: &Store, gate: &Locked<&File>) -> Stored<()> {
    let read = redb::ReadableDatabase::begin_read(&**store.data())?;
    if disk::number(&read.open_table(disk::NUMBERS)?, disk::PURGE_UNFINISHED)? != 0 {
        super::readers::cut_off(gate, store.dir.1, read.commit_id())?;
    }
    Ok(())
}

/// The page cache the limit a store remembers calls for, read from its data file.
fn remembered_cache(backend: DataFile) -> Stored<u64> {
    let cache = super::writer_page_cache_bytes(crate::types::MemoryLimit::Default);
    if redb::StorageBackend::len(&backend)? == 0 {
        return Ok(cache);
    }
    let data = redb::Builder::new()
        .set_incremental_recovery(true)
        .set_verify_on_read(true)
        .set_cache_size(super::bytes_left_for_pages(cache))
        .open_alone_with_backend(backend)?;
    match disk::remembered_limit(&data) {
        Ok(limit) => Ok(super::writer_page_cache_bytes(limit)),
        Err(failure::Failed::Storage(redb::Error::TableDoesNotExist(_))) => Ok(cache),
        Err(error) => Err(error),
    }
}
