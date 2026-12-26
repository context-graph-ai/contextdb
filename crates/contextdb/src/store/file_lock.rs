//! A lock on a file: let go when it is dropped, however the function ends.
//!
//! Every lock here is an operating-system lock on an open file, so it goes when its process
//! does, however the process ends. A child process has a copy of every file its parent had open
//! when it was started, until it replaces itself with its program. So every lock is let go by
//! unlocking the file before it is closed: a copy a child still has then holds nothing.

use std::borrow::Borrow;
use std::fs::{File, TryLockError};
use std::io;

use super::open_for_writing::WriteOpenOptions;
use super::writer_lock::wait_for_lock;
use crate::system::Clock;

/// A lock this process took on a file it owns or borrows, made only once the lock is taken.
/// `release` lets it go and says whether that failed; a drop on any other path lets it go
/// unheard. An owned file is closed after it is let go.
pub(super) struct Locked<F: Borrow<File> = File>(Option<F>);

impl<F: Borrow<File>> Locked<F> {
    /// Waits for the file alone.
    pub(super) fn exclusive(file: F) -> io::Result<Self> {
        file.borrow().lock()?;
        Ok(Locked(Some(file)))
    }

    /// Waits for the file shared.
    pub(super) fn shared(file: F) -> io::Result<Self> {
        file.borrow().lock_shared()?;
        Ok(Locked(Some(file)))
    }

    /// Takes the file alone when nobody holds it, or hands the file back.
    pub(super) fn try_exclusive(file: F) -> io::Result<std::result::Result<Self, F>> {
        let taken = file.borrow().try_lock();
        Self::tried(taken, file)
    }

    /// Takes the file shared when nobody holds it alone, or hands the file back.
    pub(super) fn try_shared(file: F) -> io::Result<std::result::Result<Self, F>> {
        let taken = file.borrow().try_lock_shared();
        Self::tried(taken, file)
    }

    fn tried(
        taken: std::result::Result<(), TryLockError>,
        file: F,
    ) -> io::Result<std::result::Result<Self, F>> {
        match taken {
            Ok(()) => Ok(Ok(Locked(Some(file)))),
            Err(TryLockError::WouldBlock) => Ok(Err(file)),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    /// Takes the file alone within the open's deadline and cancel. When they end the wait, says
    /// whether it was cancelled and hands the file back.
    pub(super) fn exclusive_within(
        file: F,
        options: &WriteOpenOptions,
        clock: &dyn Clock,
    ) -> io::Result<std::result::Result<Self, (bool, F)>> {
        let at = file.borrow();
        let waited = wait_for_lock(options, clock, || at.try_lock(), || at.lock())?;
        Ok(match waited {
            Ok(()) => Ok(Locked(Some(file))),
            Err(cancelled) => Err((cancelled, file)),
        })
    }

    /// Takes the file shared within the open's deadline and cancel, or says whether the wait
    /// was cancelled.
    pub(super) fn shared_within(
        file: F,
        options: &WriteOpenOptions,
        clock: &dyn Clock,
    ) -> io::Result<std::result::Result<Self, bool>> {
        let at = file.borrow();
        let waited = wait_for_lock(options, clock, || at.try_lock_shared(), || at.lock_shared())?;
        Ok(waited.map(|()| Locked(Some(file))))
    }

    /// Lets the lock go and hands the file back, still open.
    pub(super) fn unlocked(mut self) -> io::Result<F> {
        let file = self.0.take().expect("held until released");
        file.borrow().unlock().map(|()| file)
    }

    pub(super) fn release(mut self) -> io::Result<()> {
        self.0.take().map_or(Ok(()), |file| file.borrow().unlock())
    }
}

impl<F: Borrow<File>> std::ops::Deref for Locked<F> {
    type Target = File;
    fn deref(&self) -> &File {
        self.0.as_ref().expect("held until released").borrow()
    }
}

impl<F: Borrow<File>> Drop for Locked<F> {
    fn drop(&mut self) {
        if let Some(file) = &self.0 {
            let _ = file.borrow().unlock();
        }
    }
}
