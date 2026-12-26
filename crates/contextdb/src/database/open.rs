//! A store is opened for writing, made or replaced, and closed. Refused at any step: a store being
//! made leaves nothing, and one that was there is as it was. What each file of the folder is for:
//! `store/folder.rs`.

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use super::{Access, Database, DatabaseOpenOptions, Full, Handle, Owner, Requests};
use crate::commit::OpenStore;
use crate::maintenance;
use crate::query;
use crate::reader::{defer, listening_here, retiring_here};
use crate::types::{Error, Result};

/// Why [`Database::close`] closed nothing.
pub enum CloseError<A = Full> {
    /// Another clone, an open transaction, or code running on this thread for the store still
    /// holds it; nothing was stopped, and the handle is given back.
    StillHeld(Database<A>),
    /// The close ran and failed: the drive's or the store's first failure, else the close
    /// hook's.
    Failed(Error),
}

impl<A> CloseError<A> {
    /// The refusal as an [`Error`]: `StillHeld` is a [`crate::Error::StoreStillHeld`] that names the
    /// store, `Failed` its failure.
    pub fn into_error(self) -> Error {
        match self {
            CloseError::StillHeld(db) => Error::StoreStillHeld {
                path: db.inner.writer.gate().folder.clone(),
            },
            CloseError::Failed(error) => error,
        }
    }
}

impl<A> std::fmt::Debug for CloseError<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseError::StillHeld(_) => f.write_str("StillHeld(..)"),
            CloseError::Failed(error) => f.debug_tuple("Failed").field(error).finish(),
        }
    }
}

impl<A> std::fmt::Display for CloseError<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseError::StillHeld(db) => {
                let path = db.inner.writer.gate().folder.clone();
                Error::StoreStillHeld { path }.fmt(f)
            }
            CloseError::Failed(error) => error.fmt(f),
        }
    }
}

impl<A> std::error::Error for CloseError<A> {}

/// The writer joins the worker and request listeners when the last statement releases it.
pub(super) struct Writer {
    pub(super) open: Arc<OpenStore>,
    pub(super) worker: Option<maintenance::BackgroundWorker>,
    pub(super) requests: Arc<Requests>,
    /// The generation the next request connection is given.
    pub(super) next: AtomicU64,
    pub(super) channel_dir: PathBuf,
    pub(super) folder: PathBuf,
}

impl Writer {
    /// Whether this thread runs code the store's close would wait for: the worker's, a
    /// trigger's, a schedule's, a plug-in hook's, delivery code, a request listener's, or a
    /// request channel's drain.
    fn held_here(&self) -> bool {
        let retirements = &self.requests.retirements;
        self.open.signal.notice.here()
            || crate::commit::running_here(&self.open)
            || listening_here(retirements)
            || retiring_here(retirements)
    }

    /// Stops the worker and the request listeners, then closes the store.
    fn shut(self) -> Result<()> {
        let (open, path) = (self.open.clone(), self.folder.clone());
        drop(self);
        let open = Arc::into_inner(open).ok_or(Error::StoreStillHeld { path })?;
        open.close()
    }
}

/// The teardown of [`Writer::shut`], its result ignored: the request channel is retired and
/// drained, every retirement in progress is waited for, and the worker is stopped. On a request
/// listener of this store, or a thread draining one of its channels, nothing may be waited
/// for: the teardown is left to the end of the last retirement.
impl Drop for Writer {
    fn drop(&mut self) {
        let retirements = &self.requests.retirements;
        if let Some(draining) = self.requests.retire(None) {
            draining.end_requests();
        }
        let worker = self.worker.take();
        if listening_here(retirements) || retiring_here(retirements) {
            defer(retirements, Box::new(move || drop(worker)));
        } else {
            retirements.wait();
            drop(worker);
        }
    }
}

impl Database {
    /// Opens the store in this folder for writing. A folder that is missing or empty becomes a
    /// new store, so this never returns [`crate::Error::StoreMissing`].
    ///
    /// After a clean close this takes a few milliseconds whatever the store's size. After a
    /// writer that was killed, the open reads the pages of the newest commit. A background
    /// job finds the free pages.
    ///
    /// # Errors
    ///
    /// Waits until a writer in another process closes, and until readers let the store go.
    /// When the caller's open deadline passes while waiting, [`crate::Error::DatabaseLocked`]
    /// for a writer and [`crate::Error::HeldByReaders`] for readers;
    /// [`crate::Error::OpenCancelled`] when the caller cancels that wait.
    /// [`crate::Error::DatabaseOpenInThisProcess`] when this process already writes the store
    /// and the open gives neither a deadline nor a cancel: use `clone()` for a second handle.
    /// Returns [`crate::Error::CallbackMissing`] if a stored Rust trigger
    /// or callback schedule needs code. SQL functions need no host registration.
    /// [`crate::Error::StoreIo`] when
    /// the folder or a file in it cannot be created, read or written, and
    /// [`crate::Error::StoreCorrupted`] when stored data fails its check.
    /// [`crate::Error::MemoryLimitExceeded`] when the memory limit is too small to open a
    /// store under.
    pub fn open(path: impl AsRef<Path>) -> Result<Database> {
        Database::open_with_options(path, DatabaseOpenOptions::default())
    }

    /// [`Database::open`] with options.
    ///
    /// The default waits without a deadline and starts the background jobs. For one
    /// attempt on contention, pass the current clock time as `deadline`. An open of a store this process already writes
    /// is refused at once unless you give a deadline or cancel; use `clone()` for a second
    /// handle.
    ///
    /// # Errors
    ///
    /// The open errors listed on `Database::open`, including `StoreIo` if path
    /// canonicalization or the start of the background worker fails.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        mut options: DatabaseOpenOptions,
    ) -> Result<Database> {
        let (channel_dir, given) = (options.channel_dir.take(), options.disk_limit);
        let (open, pending) = OpenStore::start(path.as_ref(), options, maintenance::verify)?;
        let failed = |e: Error| e.past_damage(open.store.past_damage(), path.as_ref());
        let folder = crate::store::canonical(path.as_ref()).map_err(failed)?;
        let worker = maintenance::BackgroundWorker::start(&open)
            .map_err(|error| Error::StoreIo {
                operation: "open",
                path: path.as_ref().into(),
                reason: crate::types::excerpt(error),
            })
            .map_err(failed)?;
        let channel_dir = channel_dir.unwrap_or_else(|| folder.clone());
        let db = Database::of(Handle {
            writer: Access::Owner(Arc::new(Owner(Arc::new(Writer {
                open: open.clone(),
                worker: Some(worker),
                folder,
                channel_dir,
                requests: Arc::new(Requests {
                    slot: Mutex::new(None),
                    retirements: Arc::default(),
                }),
                next: AtomicU64::new(0),
            })))),
            reader: query::Reader::admin(),
        });
        // A raise needed for definitions is already saved. A lower limit can wait for
        // maintenance now that the worker is running.
        if let Some(limit) = given
            && limit != db.disk_limit().map_err(failed)?
        {
            db.set_disk_limit(limit).map_err(failed)?;
        }
        pending.publish_new_file(&open.store).map_err(failed)?;
        open.store.finish_opening();
        db.opened()?.worker().let_jobs_start();
        Ok(db)
    }
}

impl<A> Database<A> {
    /// Lets go of the store, so that the next writer can open it. Every commit that returned is
    /// already on disk. Closing stops the background worker and the request listeners
    /// and waits for them. It lets a save finish, including its triggers. A program sink or schedule
    /// can still be running. If a view still holds the file, the next writer recovers the
    /// free pages. Dropping the last handle also closes the store and ignores the result.
    ///
    /// # Errors
    ///
    /// [`CloseError::StillHeld`], with this handle given back and nothing stopped, while
    /// another owner or its transaction holds the store,
    /// or the call is made from code the store runs: a trigger, a schedule, a plug-in hook,
    /// delivery code, a request handler or one of its cancellation callbacks, or the maintenance
    /// worker. [`CloseError::Failed`] with the drive's or the store's first failure, else the
    /// close hook's.
    pub fn close(self) -> std::result::Result<(), CloseError<A>> {
        let Access::Owner(owner) = &self.inner.writer else {
            return Err(CloseError::StillHeld(self));
        };
        let writer = &owner.0;
        if Arc::strong_count(owner) > 1
            || writer.open.gate.here()
            || writer.held_here()
            || writer.open.transactions_open() != 0
        {
            return Err(CloseError::StillHeld(self));
        }
        let writer = writer.clone();
        drop(self);
        Arc::into_inner(writer)
            .unwrap()
            .shut()
            .map_err(CloseError::Failed)
    }
}
