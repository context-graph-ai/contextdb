//! A view of one commit keeps the pages of that commit from being used again. In a reading process it
//! does so with a file in `readers/`, locked for as long as the view lives and removed with it. The
//! file holds the commit's number, and a cursor's deadline. Emptied: a `PURGE` cut the view off, and
//! its next read is refused. `!`: the writer let an idle cursor go. Padded to [`ENDED`] bytes: a
//! write needed the pages, and its next read is refused.
//!
//! The `readers/` folder itself is the short lock: a reader holds it, shared, for the moment it
//! takes to find the newest commit and leave a file naming it; the writer holds it, alone, while
//! it looks through those files. So the writer never sees a reader between its choice of a commit
//! and the file that says so.

use std::fs::File;
use std::io::ErrorKind::{AlreadyExists, PermissionDenied, ReadOnlyFilesystem};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, Weak};

use redb::ReadableDatabase;

use super::failure::{self, Stored};
use super::file_lock::Locked;
use super::open_for_reading::ReadStore;
use super::unfinished_files::RemovedUnlessKept;
use super::{HeldRead, Read as _, View};
use crate::system::{self, Opening};
use crate::types::{Error, Result};
use crate::user_texts::HeldByRead;

/// Makes the folder `readers/` that the store open as `dir` lacks, and opens it.
pub(super) fn make(folder: &Path, dir: &File) -> Stored<File> {
    match system::create_dir_in(dir, "readers".as_ref(), 0o777) {
        Err(e) if matches!(e.kind(), PermissionDenied | ReadOnlyFilesystem) => {
            let path = folder.to_path_buf();
            Err(Error::ReadersFolderMissing { path }.into())
        }
        Err(e) if e.kind() != AlreadyExists => Err(e.into()),
        _ => Ok(system::open_in(
            dir,
            "readers".as_ref(),
            Opening::Folder,
            false,
        )?),
    }
}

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
            pinned.valid()?;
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
            // One cut off for a PURGE that then failed names the newest commit still.
            Some(hold) if hold.commit == commit && !alone && hold.valid().is_ok() => hold,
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
    path: RemovedUnlessKept,
    locked: Locked,
}

/// What [`Hold::stamp`] does with a reader's file besides reading it.
#[derive(Clone, Copy)]
pub(crate) enum Stamp {
    Inspect,
    WriteNoDeadline,
    WriteDeadline(u64),
}

/// How long the file of a reader is that a write has ended: longer than a commit and a deadline.
const ENDED: usize = 48;

impl Hold {
    /// Refused once a purge or a write has ended this reader.
    pub(super) fn valid(&self) -> Stored<()> {
        Self::sound(self.locked.metadata()?.len())
    }

    fn sound(len: u64) -> Stored<()> {
        match len as usize {
            0 => Err(Error::AuthoritativeErasure.into()),
            ENDED => Err(Error::ReadEndedForWrite {
                held: HeldByRead::OldRows,
            }
            .into()),
            _ => Ok(()),
        }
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
                Ok(file) => break (RemovedUnlessKept::within(copy, name.as_ref(), false), file),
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
    /// `stamp` says. False when the writer let it go past its deadline; refused as `valid` is.
    pub(super) fn stamp(&self, stamp: Stamp) -> Stored<bool> {
        let _gate = Locked::shared(self.path.folder())?;
        let (file, mut body, commit) = (&*self.locked, [0; ENDED], self.commit);
        let len = file.read_at(&mut body, 0)?;
        Self::sound(len as u64)?;
        let new = match (&body[..len], stamp) {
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

/// The oldest commit that a living reader's file names. `gate` is the `readers/` folder, locked
/// here while it is looked through; 0, which keeps every commit, when somebody else has it locked.
/// A file whose reader is gone is removed.
pub(super) fn oldest_held_commit(gate: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    let Ok(gate) = Locked::try_exclusive(gate)? else {
        return Ok(Some(0));
    };
    let oldest = remove_stale_readers(&gate, own, now);
    gate.release()?;
    oldest
}

/// A reader file's text, the commit it names, 0 when unreadable, and an idle cursor's deadline.
fn read_file(mut file: &File) -> io::Result<(String, u64, Option<u64>)> {
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    let (commit, at) = text.trim().split_once(' ').unwrap_or((text.trim(), ""));
    let (commit, deadline) = (commit.parse().unwrap_or(0), at.parse().ok());
    Ok((text, commit, deadline))
}

/// One walk over the files in `readers/`: hands `visit` each, with what removes it. Answers whether
/// one was removed. Then a listing may have passed over a name, so the caller walks again.
fn each_reader_file(
    readers: &File,
    own: bool,
    mut visit: impl FnMut(&File, &mut dyn FnMut()) -> io::Result<()>,
) -> io::Result<bool> {
    let mut removed = false;
    system::each_name_in(readers, |name| {
        let mut remove = || removed |= system::unlink_in(readers, name).is_ok();
        match system::open_in(readers, name, Opening::Write, own) {
            Ok(file) => visit(&file, &mut remove),
            // Its reader let go and removed it since the folder was listed.
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    })?;
    Ok(removed)
}

/// Removes the files of readers that are gone, and lets go of idle cursors past their deadline at
/// `now`. Answers the oldest commit that the file of a living reader names in the last walk.
pub(super) fn remove_stale_readers(readers: &File, own: bool, now: u64) -> io::Result<Option<u64>> {
    loop {
        let mut oldest = None;
        let removed = each_reader_file(readers, own, |file, remove| {
            // Nobody holds it: its reader is gone, and may have removed it already.
            if let Ok(locked) = Locked::try_exclusive(file)? {
                remove();
                return locked.release();
            }
            let (text, commit, deadline) = read_file(file)?;
            // A `!` left by a writer that stopped before removing it holds nothing.
            if text == "!" || deadline.is_some_and(|at| now > at) {
                file.write_all_at(b"!", 0)?;
                file.set_len(1)?;
                remove();
            } else {
                oldest = oldest.into_iter().chain([commit]).min();
            }
            Ok(())
        })?;
        if !removed {
            return Ok(oldest);
        }
    }
}

/// Empties the file of every reader of a commit before `before`: its next read is refused, and its
/// pages stay until it lets go. An idle cursor needs no page kept, so its file goes.
pub(super) fn cut_off(readers: &File, own: bool, before: u64) -> io::Result<()> {
    while each_reader_file(readers, own, |file, remove| {
        let (text, commit, deadline) = read_file(file)?;
        // A cursor that the writer let go is told that it expired, not that rows were erased.
        if text != "!" && commit < before {
            file.set_len(0)?;
            if deadline.is_some() {
                remove();
            }
        }
        Ok(())
    })? {}
    Ok(())
}

/// Ends every reader of a commit before `before` whose pages a write needs: its next read is
/// refused. One between two reads needs no page kept, so its file goes, and with it its pages, when
/// `alone` says that `readers` is held alone. One at work keeps them until it lets go: with
/// `at_work` it is told, and its file is among the answered ones, to be waited for. Also answers
/// whether a file went.
pub(super) fn end_older(
    (readers, alone): (&File, bool),
    own: bool,
    before: u64,
    at_work: bool,
) -> io::Result<(bool, Vec<File>)> {
    let (mut gone, mut told) = (false, Vec::new());
    while each_reader_file(readers, own, |file, remove| {
        let (text, commit, deadline) = read_file(file)?;
        let holds = commit != 0 && commit < before && text != "!" && text.len() != ENDED;
        let ends = if deadline.is_some() { alone } else { at_work };
        if !holds || !ends {
            return Ok(());
        }
        // The number first: a reader stamping its file just now may cut the end off.
        file.write_all_at(format!("{commit:<ENDED$}").as_bytes(), 0)?;
        match deadline {
            Some(_) => {
                gone = true;
                remove();
            }
            None => told.push(file.try_clone()?),
        }
        Ok(())
    })? {}
    Ok((gone, told))
}

impl View {
    /// Another view of this view's moment with a file of its own, so that letting either go
    /// never lets the other's pages be reused. It never reads a later commit: the second file
    /// names the same physical commit, left under the readers gate once the original is seen
    /// still sound (one that was ended is refused, and no file is left). A view the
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
