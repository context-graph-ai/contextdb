//! The files of a store folder around the pages of `data`: how the data file is read and
//! written, the writer's `lock`, and the readers' files in `readers/`.
//!
//! Every lock here is an operating-system lock on an open file, so it goes when its process
//! does, however the process ends. The `readers/` folder itself is the short lock: a reader
//! holds it, shared, for the moment it takes to find the newest commit and leave a file naming
//! it; the writer holds it, alone, while it looks through those files. So the writer never
//! sees a reader between its choice of a commit and the file that says so.
//!
//! Such a lock belongs to the open file, and a child process has a copy of every file its
//! parent had open when it was started, until it replaces itself with its program. So every
//! lock is let go by unlocking the file before it is closed: a copy a child still has then
//! holds nothing.
//!
//! # Which files last, and where the folder may live
//!
//! `data` is the store: everything committed, and the one file a snapshot copies. `space` is a
//! note maintenance keeps across restarts; losing it says nothing wrong, and a snapshot does not
//! copy it. Every other file is local to the processes running now and is made again on a fresh
//! machine: `lock`, `writer`, `writer.sock`, `readers/`, `room` and `work/`.
//!
//! A live store folder must be on a filesystem of the one machine whose processes open it: a
//! local disk, a pod's own volume, or `tmpfs`. Never put it on a network filesystem (NFS, SMB)
//! that several machines mount: the locks on `lock` and in `readers/`, the socket `writer.sock`,
//! and the numbers on the mapped page of `room` work only between processes of one operating
//! system. Several machines share a store's data by sync or by snapshots in an object store,
//! never by mounting one folder.

use crate::types::Ceiling;
use std::borrow::Borrow;
use std::fs::{self, File, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{FileExt, FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::SystemTime;

use super::spill::{Sweep, sweep};
use crate::memory::Quota;
use crate::system::{self, Clock, Folder, Opening};
use crate::types::{Error, Result};

use super::failure::{self, Stored};
use super::{Held, MapCover, Pins, StorageBackend, Store, WrapStorage, disk, locked};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::ThreadId;

/// The store folder's link to the directory that holds the writer's channel.
const CHANNEL: &str = "writer.channel";

/// The number this process writes in a store's `lock` when it is the writer.
pub(crate) fn writer_id() -> u32 {
    std::process::id()
}

/// The bytes of the store's data file.
pub(crate) fn data_len(folder: &Path) -> io::Result<u64> {
    fs::metadata(folder.join("data")).map(|data| data.len())
}

/// The device and file number of the store's data file, which name its channel.
pub(crate) fn data_identity(folder: &Path) -> io::Result<(u64, u64)> {
    fs::metadata(folder.join("data")).map(|data| (data.dev(), data.ino()))
}

/// The full path of a store folder being opened.
pub(crate) fn canonical(folder: &Path) -> crate::types::Result<PathBuf> {
    fs::canonicalize(folder).map_err(|error| Error::StoreIo {
        operation: "open",
        path: folder.into(),
        reason: crate::types::excerpt(error),
    })
}

/// An export's own folder, made beside its destination: the folder it was made in and that
/// folder itself, both open, its name and the destination's, and the path it is named by in
/// a refusal. It is removed when dropped unless published.
pub(super) struct Export {
    beside: File,
    made: Folder,
    temp: Removed,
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
            let removed = Removed::within(copy, temp.as_ref(), true);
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
        writing_in(&self.path, dir, quota, options, 0).and_then(Store::publish_new_file)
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
        system::rename_no_replace_in(&self.beside, self.temp.path().as_os_str(), &self.to)?;
        self.temp.keep();
        Ok(())
    }
}

/// Removes a socket an earlier writer left at `path`, and refuses to touch anything else there.
pub(crate) fn remove_stale_socket(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
        Ok(found) if !found.file_type().is_socket() => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            Error::WriterSockNotASocket,
        )),
        Ok(_) => match fs::remove_file(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            removed => removed,
        },
    }
}

/// Points the store folder's channel link at the canonical `directory` the channel listens in,
/// replacing an earlier link.
pub(crate) fn link_channel(folder: &Path, directory: &Path) -> io::Result<()> {
    unlink_channel(folder);
    std::os::unix::fs::symlink(directory, folder.join(CHANNEL))
}

/// Removes the store folder's channel link.
pub(crate) fn unlink_channel(folder: &Path) {
    let _ = fs::remove_file(folder.join(CHANNEL));
}

/// The directory the channel link names, or the store folder itself when there is none.
pub(crate) fn channel_directory(folder: &Path) -> PathBuf {
    fs::read_link(folder.join(CHANNEL)).unwrap_or_else(|_| folder.into())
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
}
