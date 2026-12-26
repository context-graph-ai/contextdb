//! Files that are removed again unless what they are for comes to its end.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use super::disk_usage::SharedDiskUsage;
use super::open_for_writing::Create;
use crate::system::{self, Folder, Opening};

/// A file removed when this is dropped, unless it was kept: by its path, or by its name in an
/// open folder, wherever that folder has since moved, as a folder with all it holds or as a file.
pub(super) struct RemovedUnlessKept(Option<PathBuf>, Option<(File, bool)>);

impl RemovedUnlessKept {
    /// `name` in the open folder `dir`, a folder when `folder` says so. `dir` is a copy taken
    /// before `name` was made, so nothing made is left behind by a failure to take one.
    pub(super) fn within(dir: File, name: &OsStr, folder: bool) -> RemovedUnlessKept {
        RemovedUnlessKept(Some(name.into()), Some((dir, folder)))
    }

    pub(super) fn path(&self) -> &Path {
        self.0.as_deref().expect("removed only when dropped")
    }

    pub(super) fn keep(mut self) {
        self.0 = None;
    }

    /// The open folder of a name in one.
    pub(super) fn folder(&self) -> &File {
        &self.1.as_ref().expect("a name in an open folder").0
    }
}

impl Drop for RemovedUnlessKept {
    fn drop(&mut self) {
        let _ = match (self.0.take(), &self.1) {
            (Some(name), Some((dir, true))) => system::remove_dir_all_in(dir, name.as_os_str()),
            (Some(name), Some((dir, false))) => system::unlink_in(dir, name.as_os_str()),
            (Some(path), None) => fs::remove_file(path),
            (None, _) => Ok(()),
        };
    }
}

/// The file a store is created in, moved to `data` once it is whole and synced.
pub(super) const CREATING: &str = "data.creating";
/// The `disk_usage` page of a store an open creates, private to it until the store is named `data`.
pub(super) const DISK_USAGE_CREATING: &str = "disk_usage.creating";

/// The files of a store an open creates, under their temporary names, removed if dropped.
pub(super) struct Creating {
    data: RemovedUnlessKept,
    usage: RemovedUnlessKept,
}

/// Whether the open creates the store, and when there is no `data` to keep, the `CREATING` it
/// creates it in, removed when the creation fails. A creation a cut left is removed first.
pub(super) fn prepare_open(dir: &Folder, create: Create) -> io::Result<(bool, Option<Creating>)> {
    drop(system::unlink_in(&dir.0, CREATING.as_ref()));
    drop(system::unlink_in(&dir.0, DISK_USAGE_CREATING.as_ref()));
    let found = match dir.open("data".as_ref(), Opening::Read) {
        Ok(data) => Some(data.metadata()?.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    // An empty `data`, a link's included, is made a store where it is
    if found.is_some() && create != Create::Fresh {
        return Ok((found == Some(0), None));
    }
    let data = RemovedUnlessKept::within(dir.0.try_clone()?, CREATING.as_ref(), false);
    let usage = RemovedUnlessKept::within(dir.0.try_clone()?, DISK_USAGE_CREATING.as_ref(), false);
    Ok((true, Some(Creating { data, usage })))
}

/// Names a created store's file `data` and its page `disk_usage`, keeps them, and flushes the
/// folder; the commits flushed the whole store to disk. The page there is unmarked first, so a kill
/// part way leaves readers counting `data` themselves.
pub(super) fn name_created(dir: &Folder, creating: Creating) -> io::Result<()> {
    SharedDiskUsage::unmark(dir)?;
    system::rename_in(&dir.0, CREATING.as_ref(), "data".as_ref())?;
    system::rename_in(&dir.0, DISK_USAGE_CREATING.as_ref(), "disk_usage".as_ref())?;
    creating.data.keep();
    creating.usage.keep();
    dir.0.sync_all()
}
