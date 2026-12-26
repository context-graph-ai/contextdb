//! A view of one commit keeps the pages of that commit from being used again. In a reading process it
//! does so with a file in `readers/`, locked for as long as the view lives and removed with it. The
//! file holds the commit's number, and a cursor's deadline. Emptied: a `PURGE` cut the view off, and
//! its next read is refused. `!`: the writer let an idle cursor go.
//!
//! The `readers/` folder itself is the short lock: a reader holds it, shared, for the moment it
//! takes to find the newest commit and leave a file naming it; the writer holds it, alone, while
//! it looks through those files. So the writer never sees a reader between its choice of a commit
//! and the file that says so.

use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, Weak};

use redb::ReadableDatabase;

use super::failure::{self, Stored};
use super::file_lock::Locked;
use super::open_for_reading::ReadStore;
use super::unfinished_files::Removed;
use super::{HeldRead, Read as _, View};
use crate::system::{self, Opening};
use crate::types::{Error, Result};

/// What a reading store keeps the commit of a view with: the `readers/` folder, open to be locked
/// for a short time, and the file its newest view left there. Where it may leave no file, it holds
/// the file `lock` shared.
pub(super) struct ReadersFolder {
    pub(super) gate: File,
    pub(super) hold: Weak<Hold>,
    pub(super) shared: Option<Locked>,
}

impl ReadersFolder {
    /// Keeps every commit while the newest is checked, without the lock on `readers/`. Then takes
    /// that lock and leaves the file that names the commit read.
    pub(super) fn hold_newest_commit(
        &mut self,
        data: &redb::ReadOnlyDatabase,
        alone: bool,
    ) -> Stored<HeldRead> {
        if self.shared.is_some() {
            return Ok((data.begin_read()?, None, None));
        }
        let pinned = self.hold_all_commits()?;
        let read = data.begin_read()?;
        let gate = Locked::shared(&self.gate)?;
        let held_read = (|| {
            if !pinned.valid()? {
                return Err(Error::AuthoritativeErasure.into());
            }
            Self::hold_commit(&mut self.hold, &gate, read, alone)
        })();
        gate.release()?;
        held_read
    }

    /// Leaves a file that keeps every commit, before one is checked. Locks `readers/` for it.
    pub(super) fn hold_all_commits(&self) -> Stored<Hold> {
        let gate = Locked::shared(&self.gate)?;
        let pinned = Hold::take(&gate, 0);
        gate.release()?;
        Ok(pinned?)
    }

    /// Makes sure a file names the checked commit. The caller holds the lock on `readers/`.
    fn hold_commit(
        held: &mut Weak<Hold>,
        readers: &Locked<&File>,
        read: redb::ReadTransaction,
        alone: bool,
    ) -> Stored<HeldRead> {
        let commit = read.commit_id();
        let hold = match held.upgrade() {
            Some(hold) if hold.commit == commit && !alone => hold,
            _ => {
                let hold = Arc::new(Hold::take(readers, commit)?);
                if !alone {
                    *held = Arc::downgrade(&hold);
                }
                hold
            }
        };
        Ok((read, Some(hold), None))
    }
}

/// One reader's file in `readers/`. It names the commit the reader reads, the lock held on it
/// says the reader is alive, and it is removed when the reader lets the commit go.
/// The file is removed before it is let go and closed.
pub(super) struct Hold {
    pub(super) commit: u64,
    path: Removed,
    locked: Locked,
}

/// What [`Hold::stamp`] does with a reader's file besides reading it.
#[derive(Clone, Copy)]
pub(crate) enum Stamp {
    Inspect,
    WriteNoDeadline,
    WriteDeadline(u64),
}

impl Hold {
    pub(super) fn valid(&self) -> io::Result<bool> {
        Ok(self.locked.metadata()?.len() > 0)
    }

    /// Leaves a file naming `commit` under a name no other file has, an earlier process's
    /// under the same number included. It is unlocked for a moment, in which only the
    /// lock on `readers` keeps another program from taking it for left behind.
    pub(super) fn take(readers: &Locked<&File>, commit: u64) -> io::Result<Hold> {
        // Two stores read in one process leave two files.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // Open `"."` on `readers` for a fresh open file description so concurrent holds never
        // share one `flock` description and unlock each other in `Hold::stamp`.
        let copy = system::open_in(readers, ".".as_ref(), Opening::Folder, false)?;
        let (path, file) = loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("{}-{n}", std::process::id());
            match system::open_in(readers, name.as_ref(), Opening::New, true) {
                Ok(file) => break (Removed::within(copy, name.as_ref(), false), file),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        };
        let locked = Locked::exclusive(file)?;
        (&*locked).write_all(commit.to_string().as_bytes())?;
        Ok(Hold {
            commit,
            path,
            locked,
        })
    }

    /// Reads the body under the readers gate by this file's own descriptor and rewrites it as
    /// `stamp` says. False when the writer let it go; `AuthoritativeErasure` when a purge did.
    pub(super) fn stamp(&self, stamp: Stamp) -> Stored<bool> {
        let _gate = Locked::shared(self.path.folder())?;
        let (file, mut body, commit) = (&*self.locked, [0; 48], self.commit);
        let len = file.read_at(&mut body, 0)?;
        let new = match (&body[..len], stamp) {
            ([], _) => return Err(Error::AuthoritativeErasure.into()),
            (b"!", _) => return Ok(false),
            (_, Stamp::Inspect) => return Ok(true),
            (_, Stamp::WriteNoDeadline) => commit.to_string(),
            (_, Stamp::WriteDeadline(at)) => format!("{commit} {at}"),
        };
        file.write_all_at(new.as_bytes(), 0)?;
        file.set_len(new.len() as u64)?;
        Ok(true)
    }
}

/// The oldest commit that a living reader's file names, found under the short lock: the
/// `readers/` folder open as `gate`, which is also the folder looked through. A file whose
/// reader is gone is removed.
pub(super) fn oldest_held_commit(gate: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    let Ok(gate) = Locked::try_exclusive(gate)? else {
        return Ok(Some(0));
    };
    let oldest = remove_stale_readers(&gate, own, now);
    gate.release()?;
    oldest
}

/// A reader file's commit, 0 when unreadable, and an idle cursor's deadline.
fn parsed(body: &str) -> (u64, Option<u64>) {
    let (commit, at) = body.trim().split_once(' ').unwrap_or((body.trim(), ""));
    (commit.parse().unwrap_or(0), at.parse().ok())
}

/// Also lets go of an idle cursor, on which no read is in flight, past its deadline at `now`.
/// Looked through again until a walk removes nothing, since one that removes may pass a name.
pub(super) fn remove_stale_readers(readers: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    let (mut oldest, mut removed) = (None, true);
    while std::mem::take(&mut removed) {
        oldest = None;
        system::each_name_in(readers, |name| {
            let mut remove = || removed |= system::unlink_in(readers, name).is_ok();
            let file = match system::open_in(readers, name, Opening::Write, own) {
                Ok(file) => file,
                // Its reader let go and removed it since the folder was listed.
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            match Locked::try_exclusive(&file)? {
                // Nobody holds it: its reader is gone, and may have removed it already.
                Ok(locked) => {
                    remove();
                    locked.release()
                }
                Err(mut held) => {
                    let mut named = String::new();
                    held.read_to_string(&mut named)?;
                    let (commit, deadline) = parsed(&named);
                    // A `!` left by a writer that stopped before removing it holds nothing.
                    if named == "!" || deadline.is_some_and(|at| now > at) {
                        held.write_all_at(b"!", 0)?;
                        held.set_len(1)?;
                        remove();
                        return Ok(());
                    }
                    oldest = Some(oldest.map_or(commit, |oldest: u64| oldest.min(commit)));
                    Ok(())
                }
            }
        })?;
    }
    Ok(oldest)
}

/// Revocation leaves the live hold and its page protection in place; an empty file is revoked.
/// Walked again after a walk that removed an idle cursor's file, which may pass over a name.
pub(super) fn cut_off(readers: &File, own: bool, before: u64) -> io::Result<()> {
    let mut removed = true;
    while std::mem::take(&mut removed) {
        system::each_name_in(readers, |name| {
            let file = match system::open_in(readers, name, Opening::Write, own) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            let mut named = String::new();
            (&file).read_to_string(&mut named)?;
            let (commit, deadline) = parsed(&named);
            // A cursor the writer let go stays an expiry; an idle one needs no page kept.
            if named != "!" && commit < before {
                file.set_len(0)?;
                removed |= deadline.is_some() && system::unlink_in(readers, name).is_ok();
            }
            Ok(())
        })?;
    }
    Ok(())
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
        let readers = store.readers.lock().unwrap_or_else(PoisonError::into_inner);
        let left = (|| -> Stored<Hold> {
            let gate = Locked::shared(&readers.gate)?;
            let left: Stored<Hold> = (self.valid().map_err(Into::into))
                .and_then(|()| Ok(Hold::take(&gate, self.tables.physical)?));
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
