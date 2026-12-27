//! A write needs free disk space to complete. When the database is close to
//! its disk limit, we make room by deleting the oldest saved events.
//!
//! # Before a write
//!
//! Eight pages free is the target before every write. That is enough for a
//! commit and its event. If an earlier write was refused for room, the target
//! also covers the pages it missed.
//!
//! When too few pages are free, the reads give way first, see `policy::READS_GIVE`. When still too
//! few are free, we delete the oldest events in batches. Each batch deletes the events that fill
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
//! readers too, and are not ended. So a reader that stays stops the deletion at two points only.
//! Before the first batch, deleting would free nothing the write could use yet. Once the events
//! deleted fill the pages needed, the pages exist, and the write can use them when it runs again.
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
//! No other write comes between, and no code of the program, a trigger's or a plug-in's, runs
//! twice. Work held in memory is written again as it is when reads gave way (`save::to_disk`).
//! Otherwise all of the work is rolled back before room is made, and a statement in its own
//! transaction runs again from its beginning (`Guard::run_until_it_fits`). One whose commit ran
//! code, and a transaction, is refused then, and the refusal tells the caller to run it again.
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
struct DeletedForRoom {
    wait_usage: Option<crate::store::DiskUsage>,
    deleted_any: bool,
}

enum RoomStep {
    Deleted(u64),
    ReadsEnded,
    WaitForReads,
    Done,
}

impl OpenStore {
    /// Takes the commit lock for a host write first, and then deletes old events while holding
    /// it. Each time it takes the commit lock it runs `check`. If `check` fails, its error is
    /// returned and nothing is deleted. Otherwise, still holding the commit lock, it deletes the
    /// oldest saved events, in commits of their own, while the disk is short of room or events
    /// are past retention, and then returns the commit lock to the caller for the write. If there
    /// is still no room, the writer waits outside the commit lock while a job can free space.
    pub(super) fn acquire_commit_lock_with_room(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Guard<'_>> {
        self.acquire_commit_lock_after_check(&|| Ok((false, check()?)))
            .map(|(guard, ())| guard)
    }

    /// Checks the write under each newly acquired lock. A disk-limit raise proceeds
    /// immediately so its commit can use the additional room.
    pub(super) fn acquire_commit_lock_after_check<T>(
        &self,
        check: &dyn Fn() -> Result<(bool, T)>,
    ) -> Result<(Guard<'_>, T)> {
        let (mut asked, mut events_deleted) = (false, false);
        loop {
            let guard = self.acquire_commit_lock();
            let guard = guard.map_err(|error| telling_deleted_events(error, events_deleted))?;
            guard.events_deleted.set(events_deleted);
            let (immediate, checked) = check()?;
            if immediate {
                return Ok((guard, checked));
            }
            let Some(usage) = self.delete_old_events_before_write(&guard)? else {
                return Ok((guard, checked));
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
                return Err(no_room(usage, self.choose_disk_help()?));
            }
            events_deleted = guard.events_deleted.get();
            drop(guard);
            self.maintenance_signal
                .wait(seen, Duration::from_millis(self.interval.load(Relaxed)));
        }
    }

    /// Under the commit lock, deletes the oldest saved events while the disk is short of room or
    /// the log is past its retention limits. Answers the disk usage when there is still no room.
    pub(super) fn delete_old_events_before_write(
        &self,
        guard: &Guard<'_>,
    ) -> Result<Option<crate::store::DiskUsage>> {
        let wait = self
            .delete_old_events_until_room(guard, Retention::default())?
            .wait_usage;
        Ok(wait)
    }

    /// What can be done for a write once nothing gives way for it any more: what still holds the
    /// room, or that nothing is left to free.
    fn choose_disk_help(&self) -> Result<DiskHelp> {
        let jobs = ordered(&self.disk_jobs);
        let (reopen, no_memory, can_go_on) = (jobs.reopen, jobs.no_memory, jobs.can_go_on);
        drop(jobs);
        Ok(if reopen {
            DiskHelp::ReopenStore
        } else if self.store.recovery_state()?.finding.is_some() {
            DiskHelp::AwaitRecovery
        } else if self.store.readers_hold()? {
            DiskHelp::EndReader
        } else if no_memory {
            DiskHelp::RaiseMemory
        } else if can_go_on || self.last_committed_state()?.view.has_dropped_records()? {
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
    /// - an open reader still uses the freed pages, and the deleted bytes already fill the pages
    ///   needed. The pages exist; they become reusable when the reader, often the write's own
    ///   transaction, ends.
    ///
    /// The extra free-space target is cleared once enough pages are free, once deleting events
    /// has freed enough pages that only an open reader keeps from reuse, or once no eligible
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
            // Only check for open readers before the first batch, or once the events deleted
            // fill the pages needed. Those at work are waited for when the write cannot go on.
            let full = room.wait_usage.is_some();
            let step = match deleted_bytes {
                _ if !room.below_target => RoomStep::Done,
                0 if guard.end_reads(full)? => RoomStep::ReadsEnded,
                0 if self.store.readers_hold()? || !full && self.store.temporary_files() => {
                    RoomStep::WaitForReads
                }
                bytes if bytes >= filling && self.store.readers_hold()? => {
                    match guard.end_reads(full)? {
                        true => RoomStep::ReadsEnded,
                        false => RoomStep::Done,
                    }
                }
                _ => RoomStep::Deleted(self.delete_oldest_events(guard, filling, &mut scan)?),
            };
            match step {
                RoomStep::Deleted(0) | RoomStep::Done => self.free_pages_target.store(0, Relaxed),
                RoomStep::WaitForReads => {}
                RoomStep::ReadsEnded => continue,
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
    /// it moves on to the next ones without writing a commit. Answers the bytes deleted, zero
    /// when no event can be deleted.
    fn delete_oldest_events(
        &self,
        guard: &Guard<'_>,
        bytes: u64,
        scan: &mut Retention,
    ) -> Result<u64> {
        let retained = self.last_committed_state()?.view.saved_event_bytes()?;
        let keep = Ceiling::Bytes(retained.saturating_sub(bytes));
        if !self.delete_oldest_batch_for_room(guard, keep, scan)? {
            return Ok(0);
        }
        Ok(retained - self.last_committed_state()?.view.saved_event_bytes()?)
    }

    /// Deletes one batch of the oldest saved events to make room for a write at the disk limit,
    /// as `commit_oldest_events_batch` does, reading at most `DELETE_ROOM_KEYS` events. Only a
    /// sink that refuses writes past its backlog limit keeps the events still waiting for it from
    /// deletion. Answers false when there was nothing to delete.
    fn delete_oldest_batch_for_room(
        &self,
        guard: &Guard<'_>,
        keep: Ceiling,
        scan: &mut Retention,
    ) -> Result<bool> {
        let why = DiskShort;
        let deleted =
            guard.commit_oldest_events_batch(keep, None, None, DELETE_ROOM_KEYS, why, scan);
        let deleted =
            deleted.map_err(|error| telling_deleted_events(error, guard.events_deleted.get()))? > 0;
        if deleted {
            guard.events_deleted.set(true);
            // Deleting for room can remove events that ordinary retention keeps for a sink, so
            // what the retention cache recorded about them is no longer true.
            *locked(&self.old_event_scan) = Retention::default();
        }
        Ok(deleted)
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
    /// those at work.
    fn end_reads(&self, wait: bool) -> Result<bool> {
        // A century is as good as no end, and a clock can hold it.
        let most = (self.open.callback_wait).min(Duration::from_secs(u32::MAX.into()));
        let end = || system::machine_clock().now() + most;
        let until = wait.then(|| *self.waits_until.get_or_init(end));
        for held in READS_GIVE {
            if self.ends_reads && self.open.store.end_reads(held, until)? {
                self.reclaim_freed_pages(u64::MAX);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Gives back what came free until this work finds `pages`.
    fn reclaim_freed_pages(&self, pages: u64) {
        self.open.store.reclaim_freed_pages(pages);
        // The pages were given back by a commit that a view opened before it does not see.
        ordered(&self.open.last_committed_state).view = None;
    }

    /// Whether `error` refused a write for want of disk and reads gave way for it now. Nothing may
    /// be begun in storage.
    pub(super) fn end_reads_after(&self, error: &Error) -> Result<bool> {
        let for_disk = matches!(
            error,
            Error::DiskLimitExceeded { .. } | Error::DiskFull { .. }
        );
        if for_disk {
            // Nothing gives way for a count that could not be made.
            self.open.store.recount_if_data_length_differs()?;
        }
        Ok(for_disk && self.end_reads(true)?)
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
            _ if self.end_reads_after(error)? => DiskHelp::ReadEnded,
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
                    open.set_last_committed_state(done?, catalog, Default::default());
                    open.maintenance_signal.name(FREED);
                    return Ok(count);
                }
            }
        }
    }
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
        match open.delete_old_events_before_write(&self)? {
            None => Ok(self),
            Some(usage) => Err(no_room(usage, open.choose_disk_help()?)),
        }
    }
}
