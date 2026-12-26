//! The file `data`: everything the store has committed. It is read and written through the program's
//! own storage when it gives one.

use std::cell::Cell;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use super::disk_usage::SharedDiskUsage;
use super::{DataFileState, StorageBackend, WrapStorage};
use crate::system;
use crate::types::{Ceiling, Error};

thread_local! {
    /// The disk limit, and what the disk had left, when it last had no room for a growth on this
    /// thread: the storage library hands the engine only two numbers of the refusal.
    pub(super) static DISK_LEFT: Cell<(Option<u64>, u64)> = const { Cell::new((None, 0)) };
}

/// The data file as the storage library reads and writes it: through the host's wrapper when
/// it gave one, plainly otherwise.
#[derive(Clone)]
pub(super) struct DataFile(
    pub(super) Arc<dyn StorageBackend>,
    pub(super) super::DataFileState,
    pub(super) Arc<OnceLock<SharedDiskUsage>>,
    /// The file itself, for what is free on the disk it is on.
    pub(super) Arc<File>,
);
impl std::fmt::Debug for DataFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl DataFile {
    pub(super) fn over(
        file: File,
        storage: Option<&WrapStorage>,
        state: &DataFileState,
    ) -> io::Result<DataFile> {
        // What a folder reads as differs between systems, so nothing is asked of one.
        if !file.metadata()?.is_file() {
            return Err(io::Error::other(Error::DataIsNotAFile));
        }
        let same = file.try_clone()?;
        let backend: Box<dyn StorageBackend> = match storage {
            Some(wrap) => wrap(file)?,
            None => Box::new(Plain(file, true)),
        };
        Ok(DataFile(
            Arc::from(backend),
            state.clone(),
            Default::default(),
            Arc::new(same),
        ))
    }

    fn sound(&self) -> io::Result<&dyn StorageBackend> {
        if let Some(path) = self.1.2.closed.get().cloned() {
            return Err(io::Error::other(Error::StoreClosed { path }));
        }
        sound(&self.1).map(|()| &*self.0)
    }

    /// A write, sync or length that failed leaves the store failed until it is opened again,
    /// as it leaves the storage library's handle.
    fn failing<T>(&self, done: io::Result<T>) -> io::Result<T> {
        done.inspect_err(|e| drop(self.1.2.io.set(io::Error::new(e.kind(), e.to_string()))))
    }
}

pub(super) fn sound(state: &DataFileState) -> io::Result<()> {
    match state.1.load(Ordering::Acquire) {
        true => Err(io::Error::other(Error::GrowthNotCutBack)),
        false => Ok(()),
    }
}

impl redb::StorageBackend for DataFile {
    fn len(&self) -> Backed<u64> {
        Ok(self.failing(self.sound()?.len())?)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Backed<()> {
        Ok(self.sound()?.read(offset, out)?)
    }

    fn admit_growth(&self, len: u64) -> Backed<()> {
        self.1
            .0
            .lock()
            .unwrap()
            .cover(super::writer_file_index_bytes(len))
            .map_err(io::Error::other)?;
        Ok(sound(&self.1)?)
    }

    fn failed_read_ends_handle(&self) -> bool {
        false
    }

    /// A lengthening that fails, part way through writing zeros or otherwise, is cut back to the
    /// old length before the refusal is returned. A refused growth still leaves the page maps'
    /// memory set aside for the larger file (at most 768 KiB, used by the next growth) and the
    /// page cache emptied.
    fn set_len(&self, len: u64) -> Backed<()> {
        let (file, usage) = (self.sound()?, self.2.get());
        let old = file.len()?;
        if let Some(usage) = usage.filter(|_| old < len) {
            usage.take(len - old)?;
        }
        // A new store's file carries its format line, flushed to disk (fsync), before any page of
        // the storage library
        let done = file.set_len(len).and_then(|()| match old {
            0 => super::format::mark(file),
            _ => Ok(()),
        });
        // Only bytes the file no longer has come off `used`: an uncut growth is measured.
        let done = done.inspect_err(|_| {
            let cut = old < len && file.set_len(old).is_err();
            self.1.1.fetch_or(cut, Ordering::Release);
            if let Some(usage) = usage.filter(|_| old < len) {
                let has = if cut { file.len().unwrap_or(len) } else { old };
                usage.give_back(len.saturating_sub(has));
            }
        });
        if let Some(usage) = usage.filter(|_| len < old && done.is_ok()) {
            usage.give_back(old - len);
        }
        // A growth the disk has no room for is refused for room, as a declared limit refuses it.
        let full = |e: &io::Error| {
            matches!(
                e.kind(),
                io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
            )
        };
        // A growth that could not be cut back fails the handle, a full disk included.
        if old < len && done.is_err() {
            sound(&self.1)?;
        }
        if old < len && done.as_ref().is_err_and(full) {
            let (used, limit) = usage.map_or((old, Ceiling::Unlimited), SharedDiskUsage::numbers);
            let free = system::free_bytes(&self.3).unwrap_or(0);
            DISK_LEFT.set((limit.bytes(), free));
            let full = redb::FileSizeLimit(used, super::failure::DISK_FULL);
            return Err(redb::BackendError::Io(io::Error::other(full)));
        }
        Ok(if len < old { self.failing(done) } else { done }?)
    }

    fn sync_data(&self) -> Backed<()> {
        Ok(self.failing(self.sound()?.sync_data())?)
    }

    fn write(&self, offset: u64, data: &[u8]) -> Backed<()> {
        Ok(self.failing(self.sound()?.write(offset, data))?)
    }

    fn close(&self) -> Backed<()> {
        // Called from a drop while a panic unwinds, the host's close could panic again and abort.
        if Arc::strong_count(&self.0) == 1 && !std::thread::panicking() {
            self.0.close()?;
        }
        Ok(())
    }
}

/// What the storage library is told of a call to the data file.
type Backed<T> = std::result::Result<T, redb::BackendError>;

/// The file as it is, flushed to disk (fsync) when asked unless it is a file in `spill/`.
#[derive(Debug)]
pub(super) struct Plain(pub(super) File, pub(super) bool);

impl StorageBackend for Plain {
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(out, offset)
    }

    /// A lengthening reserves its disk blocks first, natively where the system can and
    /// otherwise by writing zeros, so a later write into it does not find the disk full; a
    /// failed lease leaves the contents as they were.
    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut from = self.0.metadata()?.len();
        if len > from {
            #[cfg(target_os = "linux")]
            {
                let start = from.try_into().map_err(|_| io::ErrorKind::InvalidInput)?;
                let amount = (len - from)
                    .try_into()
                    .map_err(|_| io::ErrorKind::InvalidInput)?;
                if system::reserve(&self.0, start, amount)? {
                    return self.0.set_len(len);
                }
            }
            let zeros = [0; 8192];
            while from < len {
                let size = (len - from).min(zeros.len() as u64) as usize;
                self.0.write_all_at(&zeros[..size], from)?;
                from += size as u64;
            }
        }
        self.0.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        if self.1 { self.0.sync_data() } else { Ok(()) }
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_all_at(data, offset)
    }
}
