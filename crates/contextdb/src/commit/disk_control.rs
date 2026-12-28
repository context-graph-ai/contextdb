//! A write needs free disk space to complete. When the database is close to
//! its disk limit, we make room by deleting the oldest saved events.
//!
//! # Before a write
//!
//! Eight pages free is the target before every write. That is enough for a
//! commit and its event. If an earlier write was refused for room, the target
//! also covers the pages it missed.
//!
//! When too few pages are free, the writes that still wait for the disk are saved first: that frees
//! pages and stops nobody. Then the reads give way, see `policy::READS_GIVE`. When still too few are
//! free, we delete the oldest events in batches. Each batch deletes the events that fill
//! the pages needed. We check the free space after each batch, and stop when the space is there or
//! no event is eligible to delete.
//!
//! The write can still start with fewer than eight pages free. It waits only
//! when less than 4 KiB is left to grow into and either maintenance is still
//! finding the free pages or no freed page can be reused. We ask the jobs
//! that free space once, and wait as long as one of them can go on.
//!
//! # Pages an open reader still uses
//!
//! The pages that deleted events free cannot be reused while a reader that
//! started before the deletion is still open, because that reader may still
//! read them. A read session or a cursor is ended for the write, unless it is at work and does not
//! let go in time. The write's own transaction, and what runs on the writing handle, are such
//! readers too, and are not ended. The transaction is moved onto the last commit before room is
//! made, and once more when the events deleted for it left no page that it can use. So a reader
//! that stays stops the deletion before the first batch, which would free nothing the write could
//! use yet, and after any batch: the next one would need pages itself, which the reader holds.
//!
//! # After a refusal
//!
//! A write can run out of space after it starts. The store then refuses it, names the pages it
//! missed, and reclaims nothing itself. Only here is room made, with the commit lock still held
//! and no storage transaction open. The reads give way first. If they give no room, we delete, in
//! one batch, the oldest events that fill those pages and the eight kept for any write, and keep
//! them as the target until they are free. When the machine's own disk is full below the limit,
//! the events stay.
//!
//! No other write comes between, and no trigger's code of the program runs twice. Work held in
//! memory is written again as it is when reads gave way (`save::to_disk`). Otherwise all of the
//! work is rolled back before room is made, and a statement in its own transaction runs again
//! from its beginning (`Guard::run_until_it_fits`). One whose commit ran code, and a transaction,
//! is refused then, and the refusal tells the caller to run it again.
//!
//! # Event retention
//!
//! A write deletes old events over the size limit: a first batch in its own commit and the rest
//! after it lets the commit lock go, taking it again for each batch. The job deletes any excess
//! left, events past their age and those past a newly declared limit. An event still waits for a
//! sink while the sink's scan of the log has not yet passed the event, or while a delivery of the
//! event to it is still pending. Retention never deletes an event waiting for a sink that
//! declares a backlog limit. Deleting events to free disk room keeps a waiting event only for a
//! sink whose backlog limit is set to refuse writes; events waiting for any other sink can be
//! deleted, and that sink records that it missed them. A raised disk limit is saved before the
//! deletion so that the deletion can use the new space.

use super::*;
use crate::policy::{DeletedFor, DeletedFor::*, Priority, READS_GIVE, WaitingLimit, keeps_events};
use crate::settings::{EventRetentionAge, EventRetentionSize};
use crate::store::{DELETE_BATCH_KEYS, DELETE_ROOM_KEYS, Earliest, Retention};
use crate::types::SinkDecl;
use crate::user_texts::{DiskHelp, EventsForRoom};
use std::num::NonZeroU64;

/// Latest assessment of the jobs that can make room for a write.
#[derive(Default)]
pub(crate) struct DiskJobs {
    pub(crate) can_go_on: bool,
    pub(crate) no_memory: bool,
    pub(crate) reopen: bool,
}

impl DiskJobs {
    fn pending(&self, open: &OpenStore) -> bool {
        self.can_go_on
            || open.maintenance_signal.work.load(Relaxed)
                & (DROPPED | FREED | RETIRE | EXPIRY | ROOM | MAKE_ROOM | SPACE)
                != 0
    }
}

/// The pages kept free for a write at a disk limit: a measured allowance for one commit and its
/// event, which take 5 pages typically and 8 at the most.
const ROOM_PAGES: u64 = 8;

pub(super) fn resolve_retention_size(read: &impl Read) -> Result<Ceiling> {
    Ok(read
        .effective(EventRetentionSize)?
        .map_or(Ceiling::Unlimited, Ceiling::Bytes))
}

/// Whether `sink` keeps the events still waiting for it when the oldest are deleted.
pub(super) fn keeps(sink: &SinkDecl, why: DeletedFor) -> bool {
    let limit = match sink.max_waiting_bytes {
        Some(_) => WaitingLimit::Set,
        None => WaitingLimit::NotSet,
    };
    keeps_events(limit, sink.overflow_policy, why)
}

/// What deleting old events for a write's room found: the disk usage when the write must wait
/// for room, and whether any event was deleted.
#[derive(Default)]
struct DeletedForRoom {
    wait_usage: Option<crate::store::DiskUsage>,
    deleted_any: bool,
}

/// Whether work needs room on the disk before it begins.
pub(super) enum Room {
    Needed,
    NotNeeded,
}

enum RoomStep {
    Deleted(u64),
    GroupSaved,
    ReadsEnded,
    WaitForReads,
    Done,
}

impl OpenStore {
    /// Takes the commit lock for `work` of a host first, and then deletes old events while holding
    /// it. Each time it takes the commit lock, `decide` says with whom the work is saved, and then
    /// `prepare` brings it up to date, checks it and says whether it needs room. If either refuses,
    /// its error is returned and nothing more is deleted. Otherwise, still holding the commit lock,
    /// it deletes the oldest saved events, in commits of their own, while the disk is short of room
    /// or events are past retention, and then returns the commit lock to the caller for the write.
    /// If there is still no room, it asks both again when it deleted events, and otherwise the
    /// writer waits outside the commit lock while a job can free space. Work that needs no room
    /// goes on at once: the commit that raises the disk limit uses the additional room.
    ///
    /// Whatever refuses, the memory of the work goes first: the next writer must find it given back,
    /// and the refusal may wait for the disk.
    pub(super) fn acquire_commit_lock_with_room<W>(
        &self,
        mut work: W,
        decide: &dyn Fn(&Guard<'_>, &W) -> Result<SaveWith>,
        prepare: &dyn Fn(&Guard<'_>, &mut W) -> Result<Room>,
    ) -> Result<(Guard<'_>, W)> {
        let (mut asked, mut events_deleted) = (false, false);
        loop {
            let guard = Lock::acquire(self, crate::policy::Kind::Write);
            let mut guard = guard.map_err(|error| telling_deleted_events(error, events_deleted))?;
            guard.events_deleted.set(events_deleted);
            let usage = loop {
                let made = self.finish_purge(&guard);
                let made = made
                    .and_then(|()| decide(&guard, &work))
                    .and_then(|save_with| guard.share_wait_with(save_with))
                    .and_then(|()| prepare(&guard, &mut work))
                    .and_then(|room| match room {
                        Room::Needed => {
                            self.delete_old_events_until_room(&guard, Retention::default())
                        }
                        Room::NotNeeded => Ok(DeletedForRoom::default()),
                    });
                let made = match made {
                    Ok(made) => made,
                    Err(refusal) => {
                        drop(work);
                        let refusal = telling_deleted_events(refusal, guard.events_deleted.get());
                        return Err(guard.refusal_once_saved(refusal));
                    }
                };
                let Some(usage) = made.wait_usage else {
                    return Ok((guard, work));
                };
                // A transaction holds the pages of the events just deleted until it is moved onto
                // the state without them.
                if !made.deleted_any {
                    break usage;
                }
            };
            if !asked && !self.held {
                self.maintenance_signal.name(MAKE_ROOM);
                asked = true;
            }
            let seen = self.maintenance_signal.changes();
            if self.held
                || self.maintenance_signal.stopped()
                || !ordered(&self.disk_jobs).pending(self)
            {
                drop(work);
                return Err(no_room(usage, self.choose_disk_help()?));
            }
            events_deleted = guard.events_deleted.get();
            drop(guard);
            self.maintenance_signal
                .wait(seen, Duration::from_millis(self.interval.load(Relaxed)));
        }
    }

    /// What can be done for a write once nothing gives way for it any more: what still holds the
    /// room, or that nothing is left to free.
    fn choose_disk_help(&self) -> Result<DiskHelp> {
        let jobs = ordered(&self.disk_jobs);
        let (reopen, no_memory, pending) = (jobs.reopen, jobs.no_memory, jobs.pending(self));
        drop(jobs);
        Ok(if reopen {
            DiskHelp::ReopenStore
        } else if self.store.recovery_state()?.finding.is_some() {
            DiskHelp::AwaitRecovery
        } else if self.store.readers_hold()? {
            DiskHelp::EndReader
        } else if no_memory {
            DiskHelp::RaiseMemory
        } else if pending {
            DiskHelp::RaiseOrMaintain
        } else {
            DiskHelp::RemoveOrRaise
        })
    }

    /// Makes room for a write at the disk limit, under the commit lock. The pages needed are
    /// `ROOM_PAGES`, or the extra free-space target an earlier refusal set when that is more.
    ///
    /// While fewer pages are free than that, it deletes batches of the oldest saved events.
    /// Each batch deletes the events whose bytes fill the pages needed. It stops when:
    ///
    /// - the pages are free;
    /// - no eligible event is left to delete;
    /// - an open reader that was not ended still uses the pages deletion would free, and no event
    ///   is deleted yet.
    ///   A batch now would free pages the write cannot use until that reader ends;
    /// - a batch was deleted, and an open reader still uses its pages. They become reusable when
    ///   the reader ends, or when it is the write's own transaction and is moved onto the last
    ///   commit. Another batch before that could itself be refused for room.
    ///
    /// The extra free-space target is cleared once enough pages are free, or once no eligible
    /// saved events remain.
    fn delete_old_events_until_room(
        &self,
        guard: &Guard<'_>,
        mut scan: Retention,
    ) -> Result<DeletedForRoom> {
        let need = self.free_pages_target.load(Relaxed).max(ROOM_PAGES);
        let filling = crate::store::events_filling(need);
        let mut deleted_bytes = 0;
        loop {
            let room = self.store.measure_write_room(need)?;
            // Readers at work are waited for when the write cannot go on.
            let full = room.wait_usage.is_some();
            let step = match deleted_bytes {
                _ if !room.below_target => RoomStep::Done,
                _ if self.store.has_unsaved_commits()? => {
                    guard.save_group()?;
                    RoomStep::GroupSaved
                }
                0 if guard.end_reads(full)? => RoomStep::ReadsEnded,
                0 if self.store.readers_hold()? || !full && self.store.temporary_files() => {
                    RoomStep::WaitForReads
                }
                1.. if self.store.readers_hold()? => match guard.end_reads(full)? {
                    true => RoomStep::ReadsEnded,
                    false => RoomStep::WaitForReads,
                },
                _ => RoomStep::Deleted(self.delete_oldest_events(guard, filling, &mut scan)?),
            };
            match step {
                RoomStep::Deleted(0) | RoomStep::Done => self.free_pages_target.store(0, Relaxed),
                RoomStep::WaitForReads => {}
                RoomStep::GroupSaved | RoomStep::ReadsEnded => continue,
                RoomStep::Deleted(bytes) => {
                    deleted_bytes += bytes;
                    continue;
                }
            }
            return Ok(DeletedForRoom {
                wait_usage: room.wait_usage,
                deleted_any: deleted_bytes > 0,
            });
        }
    }

    /// Makes room after the store refused a write for room, once the write's changes are let go.
    ///
    /// The store may count some pages as free that the write could not use. So the free count
    /// is not trusted here: the write's missing pages, plus the `ROOM_PAGES` kept for any
    /// write, become the extra free-space target. One batch deletes the oldest events whose
    /// bytes fill that target, and the target stays set until its pages are free, so the next
    /// write's own deletion keeps deleting toward it.
    ///
    /// `missing_pages` is what the store counted at the refusal. It counts none for a refusal
    /// caused by an open reader and for a write that would not fit even with every event
    /// deleted, and a refused raise of the disk limit clears them. Answers whether any event was
    /// deleted.
    pub(super) fn delete_old_events_for_room(
        &self,
        guard: &Guard<'_>,
        missing_pages: NonZeroU64,
    ) -> Result<bool> {
        let target = ROOM_PAGES + missing_pages.get();
        let mut scan = Retention::default();
        let deleted_bytes =
            self.delete_oldest_events(guard, crate::store::events_filling(target), &mut scan)?;
        self.free_pages_target.fetch_max(target, Relaxed);
        let more = self.delete_old_events_until_room(guard, scan)?.deleted_any;
        guard.reclaim_freed_pages(target);
        Ok(more || deleted_bytes > 0)
    }

    /// Deletes the oldest eligible events in one commit until they fill `bytes`. The scan reads
    /// at most `DELETE_ROOM_KEYS` events at a time; when every event it reads must be kept,
    /// it moves on to the next ones without writing a commit. Only a sink that refuses writes
    /// past its backlog limit keeps the events still waiting for it from deletion. Answers the
    /// bytes deleted, zero when no event can be deleted.
    fn delete_oldest_events(
        &self,
        guard: &Guard<'_>,
        bytes: u64,
        scan: &mut Retention,
    ) -> Result<u64> {
        let retained = self.last_committed_state()?.view.saved_event_bytes()?;
        let keep = Ceiling::Bytes(retained.saturating_sub(bytes));
        let deleted =
            guard.commit_oldest_events_batch(keep, None, None, DELETE_ROOM_KEYS, DiskShort, scan);
        if deleted.map_err(|error| telling_deleted_events(error, guard.events_deleted.get()))? == 0
        {
            return Ok(0);
        }
        guard.events_deleted.set(true);
        // Deleting for room can remove events that ordinary retention keeps for a sink, so what
        // the retention cache recorded about them is no longer true.
        *locked(&self.old_event_scan) = Retention::default();
        Ok(retained - self.last_committed_state()?.view.saved_event_bytes()?)
    }

    /// Once the write `commit` has let the lock go, retires up to `left` more events, as many as
    /// it added less those it already deleted. Each batch takes the commit lock behind whoever
    /// waits. The write's own events stay even if they alone exceed the limit.
    pub(super) fn delete_for_write(&self, commit: TxId, mut left: u64) -> Result<()> {
        let last = Some(TxId(commit.0 - 1));
        while left > 0 {
            // The lock of a writer, which waits behind at most one job.
            let guard = self.acquire_commit_lock()?;
            let keep = resolve_retention_size(&self.last_committed_state()?.view)?;
            // A failed batch leaves the cache empty, so the job starts at the oldest event.
            let mut scan = std::mem::take(&mut *locked(&self.old_event_scan));
            // Each batch needs a sync.
            let keys = left.min(1_024);
            let deleted = guard.commit_oldest_events_batch(
                keep,
                last,
                None,
                keys,
                PastRetention,
                &mut scan,
            )?;
            *locked(&self.old_event_scan) = scan;
            if deleted == 0 {
                break;
            }
            left -= deleted;
        }
        Ok(())
    }

    /// Applies the log's size and age limits while holding the commit lock, in batches that
    /// each read at most `DELETE_BATCH_KEYS` events, kept ones included.
    pub(crate) fn delete_old_events_past_retention(&self, priority: Priority) -> Result<bool> {
        let guard = self.acquire_commit_lock_for_job(priority)?;
        let view = self.last_committed_state()?.view;
        let keep = resolve_retention_size(&view)?;
        let saved_before = view
            .effective(EventRetentionAge)?
            .map(|age| system::now_millis(&*self.clock).saturating_sub_unsigned(age));
        let bytes = view.saved_event_bytes()?;
        let mut cached = locked(&self.old_event_scan);
        // A damaged byte count must not hide a saved row event.
        if bytes == 0 && view.newest_saved_event()?.is_none() {
            cached.row_events = Some(0);
        }
        let saved_before = saved_before.filter(|&before| match cached.earliest {
            Earliest::Unknown => true,
            Earliest::Empty => false,
            Earliest::At(at) => at < before,
        });
        let within_size = match keep {
            Ceiling::Bytes(limit) => bytes <= limit,
            Ceiling::Unlimited => true,
        };
        if bytes == cached.pinned_bytes || saved_before.is_none() && within_size {
            return Ok(false);
        }
        let mut scan = std::mem::take(&mut *cached);
        drop(cached);
        drop(view);
        if saved_before.is_some() && !scan.more() {
            scan.earliest = Earliest::Empty;
        }
        let (keys, why) = (DELETE_BATCH_KEYS, PastRetention);
        let deleted =
            guard.commit_oldest_events_batch(keep, None, saved_before, keys, why, &mut scan)?;
        let more = deleted > 0 && scan.more();
        // Only a complete pass can rule out an older event beyond this batch.
        if more {
            scan.earliest = Earliest::Unknown;
        }
        *locked(&self.old_event_scan) = scan;
        Ok(more)
    }
}

impl Guard<'_> {
    /// Ends the reads that hold disk this work is short of, the first of `READS_GIVE` that has any,
    /// gives back all that came free, and says whether that gave room. With `wait` it waits for
    /// those at work. A job ends them only for the writes that wait for the disk.
    fn end_reads(&self, wait: bool) -> Result<bool> {
        // A century is as good as no end, and a clock can hold it.
        let most = (self.open.callback_wait).min(Duration::from_secs(u32::MAX.into()));
        let end = || system::machine_clock().now() + most;
        let until = wait.then(|| *self.waits_until.get_or_init(end));
        for held in READS_GIVE {
            let ends = self.ends_reads || self.open.store.has_unsaved_commits()?;
            if ends && self.open.store.end_reads(held, until)? {
                self.reclaim_freed_pages(u64::MAX);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Gives back the freed pages that nobody reads any more, 16 MiB in a commit, until this work
    /// finds `pages` or a commit gave nothing back. Under a disk limit that work gives back the
    /// last 16 MiB itself. The first of these commits saves those that wait.
    fn reclaim_freed_pages(&self, pages: u64) {
        let (store, mut last) = (&self.open.store, None);
        // Held until the end: else each commit would find the few pages that the one before freed.
        let _state_before = self.open.last_committed_state();
        // Where a commit finds no room itself, the write that asked is refused.
        while let Ok((free, waiting)) = store.reclaimable_pages()
            && waiting > 0
            && Some(free) > last
            && free + crate::store::RELEASE_PAGES <= pages
            && let Ok(saved) = store.commit_to_reclaim_freed_pages()
        {
            self.make_visible(
                saved,
                self.open.last_committed_catalog(),
                Default::default(),
            );
            last = Some(free);
        }
    }

    /// Makes way for a write that `error` refused for want of disk: the writes that still wait for
    /// the disk are saved, or else reads end. Says whether anything gave way. Nothing may be begun
    /// in storage.
    pub(super) fn make_way_after(&self, error: &Error) -> Result<bool> {
        if is_no_room(error) && self.open.store.has_unsaved_commits()? {
            self.save_group()?;
            return Ok(true);
        }
        self.end_reads_after(error)
    }

    /// Whether `error` refused a commit for want of disk and reads gave way for it now.
    pub(super) fn end_reads_after(&self, error: &Error) -> Result<bool> {
        let no_room = is_no_room(error);
        if no_room {
            // Nothing gives way for a count that could not be made.
            self.open.store.recount_if_data_length_differs()?;
        }
        Ok(no_room && self.end_reads(true)?)
    }

    /// Makes room for a write that `error` refused, once all of it is rolled back: reads end, and
    /// where none gives room, the oldest events that fill its `missing_pages` go. The error says
    /// to run the write again when something gave way, and otherwise what can be done.
    pub(super) fn make_room_after_refusal(
        &self,
        error: &mut Error,
        missing_pages: Option<NonZeroU64>,
    ) -> Result<bool> {
        let gave = match missing_pages {
            _ if self.make_way_after(error)? => DiskHelp::ReadEnded,
            Some(pages) if self.open.delete_old_events_for_room(self, pages)? => DiskHelp::RunAgain,
            Some(_) => {
                if let Error::DiskLimitExceeded { help, .. } = error {
                    *help = self.open.choose_disk_help()?;
                }
                return Ok(false);
            }
            // The store names a reader, or that the write needs more than all events take.
            None => return Ok(false),
        };
        if let Error::DiskLimitExceeded { help, .. } = error {
            *help = gave;
        }
        Ok(true)
    }

    /// Deletes the oldest saved events until the events kept take `keep` bytes and are
    /// within the age limit, or `keys` events have been read. When every event read must be
    /// kept, the scan moves on to the next `keys` events without writing a commit. The events
    /// still waiting for a sink that [`keeps`] them are kept. The deletion is a commit of its own,
    /// synced so that the next write can reuse the pages it freed. Answers the number deleted.
    ///
    /// At the disk limit, a batch's own commit may not fit in the pages left. At the smallest
    /// memory, only a small batch's list of freed pages fits. So a batch refused for disk or
    /// memory starts again from the oldest saved event with half as many keys, down to one.
    fn commit_oldest_events_batch(
        &self,
        keep: Ceiling,
        last: Option<TxId>,
        saved_before: Option<i64>,
        mut keys: u64,
        why: DeletedFor,
        scan: &mut Retention,
    ) -> Result<u64> {
        let open = self.open;
        let CommittedState { view, catalog } = open.last_committed_state()?;
        let holds = |name: &str| catalog.sink(name).is_some_and(|(_, sink)| keeps(sink, why));
        loop {
            let mut changes = ChangeSet::new(view.clone(), &open.quota)?;
            scan.cache(&open.quota);
            let staged =
                changes.stage_old_events_deletion(keep, keys, scan, last, saved_before, &holds);
            let count = changes.events_deleted();
            let done = match staged {
                Ok(false) if scan.more() => continue,
                Ok(false) => return Ok(0),
                Ok(true) => open.store.commit(&mut changes),
                Err(refused) => Err(refused),
            };
            match done {
                Err(Error::DiskLimitExceeded { .. } | Error::MemoryLimitExceeded { .. })
                    if keys > 1 =>
                {
                    *scan = Retention::default();
                    keys /= 2;
                }
                done => {
                    self.make_visible(done?, catalog, Default::default());
                    open.maintenance_signal.name(FREED);
                    return Ok(count);
                }
            }
        }
    }
}

/// Whether the disk, or its limit, had no room for a write.
pub(super) fn is_no_room(error: &Error) -> bool {
    matches!(
        error,
        Error::DiskLimitExceeded { .. } | Error::DiskFull { .. }
    )
}

/// A refusal by a full disk says so when old events were `deleted` for the write before it.
pub(super) fn telling_deleted_events(mut error: Error, deleted: bool) -> Error {
    if let Error::DiskFull { events, .. } = &mut error
        && deleted
    {
        *events = EventsForRoom::OldestDeleted;
    }
    error
}

/// Builds the error returned when a write does not fit under the disk limit.
fn no_room(usage: crate::store::DiskUsage, help: DiskHelp) -> Error {
    Error::DiskLimitExceeded {
        operation: "write",
        current_bytes: usage.used_bytes,
        limit_bytes: usage.limit_bytes,
        help,
    }
}

impl Guard<'_> {
    /// Deletes the oldest saved events under this lock while the disk is short of room or the
    /// log is past its retention limits. Refuses a remaining shortage at once, without waiting for
    /// maintenance, and otherwise answers this same lock.
    pub(super) fn make_room_without_waiting(self) -> Result<Self> {
        let open = self.open;
        let made = open.delete_old_events_until_room(&self, Retention::default())?;
        match made.wait_usage {
            None => Ok(self),
            Some(usage) => Err(no_room(usage, open.choose_disk_help()?)),
        }
    }
}
