//! What each file of a store's folder is for, and the link to the writer's socket.
//!
//! # Which files last, and where the folder may live
//!
//! `data` is the store: everything committed, and the one file a snapshot copies.
//! `refused_maintenance` is a note maintenance keeps across restarts; losing it says nothing wrong,
//! and a snapshot does not copy it. Every other file is local to the processes running now and is
//! made again on a fresh machine: `lock`, `writer`, `writer.sock`, `readers/`, `disk_usage` and
//! `spill/`.
//!
//! A live store folder must be on a filesystem of the one machine whose processes open it: a
//! local disk, a pod's own volume, or `tmpfs`. Never put it on a network filesystem (NFS, SMB)
//! that several machines mount: the locks on `lock` and in `readers/`, the socket `writer.sock`,
//! and the numbers on the mapped page of `disk_usage` work only between processes of one operating
//! system. Several machines share a store's data by sync or by snapshots in an object store,
//! never by mounting one folder.

use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use crate::types::Error;

/// The store folder's link to the directory that holds the writer's channel.
const WRITER_SOCK: &str = "writer.sock";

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
pub(crate) fn link_writer_sock(folder: &Path, directory: &Path) -> io::Result<()> {
    unlink_writer_sock(folder);
    std::os::unix::fs::symlink(directory, folder.join(WRITER_SOCK))
}

/// Removes the store folder's channel link.
pub(crate) fn unlink_writer_sock(folder: &Path) {
    let _ = fs::remove_file(folder.join(WRITER_SOCK));
}

/// The directory the channel link names, or the store folder itself when there is none.
pub(crate) fn writer_sock_directory(folder: &Path) -> PathBuf {
    fs::read_link(folder.join(WRITER_SOCK)).unwrap_or_else(|_| folder.into())
}
