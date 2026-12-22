//! A write needs free disk space to complete. When the database is close to
//! its disk limit, we make room by deleting the oldest saved events.
//!
//! # Before a write
//!
//! Eight pages free is the target before every write. That is enough for a
//! commit and its event. If an earlier write was refused for room, the target
//! also covers the pages it missed.
//!
//! When too few pages are free, we delete the oldest events in batches. Each
//! batch deletes the events that fill the pages needed. We check the free
//! space after each batch, and stop when the space is there or no event is
//! eligible to delete.
//!
//! The write can still start with fewer than eight pages free. It waits only
//! when less than 4 KiB is left to grow into and either maintenance is still
//! finding the free pages or no freed page can be reused. When maintenance
//! runs automatically, we wake it and look again after each pass, and refuse
//! the write once a pass frees nothing. When the caller runs maintenance, we
//! refuse the write at once so that the caller can run it.
//!
//! # Pages an open reader still uses
//!
//! The pages that deleted events free cannot be reused while a reader that
//! started before the deletion is still open, because that reader may still
//! read them. The write's own transaction is such a reader. So an open reader
//! stops the deletion at two points only. Before the first batch, deleting
//! would free nothing the write could use yet. Once the events deleted fill
//! the pages needed, the pages exist, and the write's retry can use them once
//! its transaction ends.
//!
//! # After a refusal
//!
//! A write can run out of space after it starts. The store then refuses it
//! and names the pages it missed. We delete, in one batch, the oldest events
//! that fill those pages and the eight kept for any write, and keep them as
//! the target until they are free. If any event was deleted, the refusal tells the
//! caller to run the write again. We never retry the write ourselves.
//!
//! # Event retention
//!
//! The log's declared size and age limits are applied before each write. A sink is owed an
//! event while its scan of the log has not yet passed the event, or while a delivery of the
//! event to it is still pending. Retention never deletes an event owed to a sink that declares
//! a backlog limit. Deleting events to free disk room keeps an owed event only for a sink whose
//! backlog limit is set to refuse writes; events owed to any other sink can be deleted, and
//! that sink records that it missed them. A raised disk limit is saved before the deletion so
//! that the deletion can use the new space.

use super::*;
use crate::settings::{EventRetentionAge, EventRetentionSize};
use crate::store::{DELETE_BATCH_KEYS, DELETE_ROOM_KEYS, Earliest, Retention};
use crate::types::SinkDecl;
use std::num::NonZeroU64;

/// The pages kept free for a write at a disk limit: a measured allowance for one commit and its
/// event, which take 5 pages typically and 8 at the most.
const ROOM_PAGES: u64 = 8;
const EVENTS_DELETED: &str =
    "the oldest saved events were deleted to free the room it missed; run it again";

pub(super) fn retention_size_ceiling(read: &impl Read, size: Option<Declared>) -> Result<Ceiling> {
    let size = match size {
        Some(size) => EventRetentionSize.effective(size),
        None => read.effective(EventRetentionSize)?,
    };
    Ok(size.map_or(Ceiling::Unlimited, Ceiling::Bytes))
}

/// What deleting old events for a write's room found: the disk usage when the write must wait
/// for room, and whether any event was deleted.
struct DeletedForRoom {
    wait_usage: Option<crate::store::DiskUsage>,
    deleted_any: bool,
}

enum RoomStep {
    Deleted(u64),
    WaitForReaders,
    Done,
}

impl Open {
    /// Takes the writer's turn for a host write first, and then deletes old events while
    /// holding it. Each time it takes the turn it runs `check`. If `check` fails, its error is
    /// returned and nothing is deleted. Otherwise, still holding the turn, it deletes the oldest
    /// saved events, in commits of their own, while the disk is short of room or events are
    /// past retention, and then returns the turn to the caller for the write. If there is still
    /// no room and the engine runs maintenance, the writer gives up the turn, wakes maintenance
    /// and waits for it to finish a cycle, then takes the turn again and looks again; the
    /// declarations can change in between, which is why `check` runs again. A write inside a
    /// sink callback or under caller-run maintenance is refused immediately when room is still
    /// short. A waiting writer is refused after a cycle that freed nothing.
    pub(crate) fn writing_turn_after_deleting_old_events(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<turn::Held<'_>> {
        self.checked_writing_turn(&|| Ok((false, check()?)))
            .map(|(held, ())| held)
    }

    /// Checks the write under each newly acquired turn. A disk-limit raise proceeds
    /// immediately so its commit can use the additional room.
    pub(super) fn checked_writing_turn<T>(
        &self,
        check: &dyn Fn() -> Result<(bool, T)>,
    ) -> Result<(turn::Held<'_>, T)> {
        let mut waited = false;
        loop {
            let held = self.turn()?;
            let (immediate, checked) = check()?;
            if immediate {
                return Ok((held, checked));
            }
            let Some(usage) = self.delete_old_events_before_write(&held)? else {
                return Ok((held, checked));
            };
            if self.maintenance != Maintenance::Engine || self.deliveries.in_sink_call() {
                return Err(self.no_room_now(usage)?);
            }
            let last_cycle = locked(&self.last_cycle).clone().unwrap_or_default();
            let removed = last_cycle.removed_records.unwrap_or(0);
            let expired = last_cycle.expired_rows.unwrap_or(0);
            if waited
                && last_cycle.recovery_advanced != Some(true)
                && last_cycle.removal_advanced != Some(true)
                && last_cycle.compaction_advanced != Some(true)
                && removed + expired == 0
            {
                return Err(self.nothing_to_free(usage)?);
            }
            let generation = self.signal.generation();
            drop(held);
            self.signal.wake();
            if !self.signal.wait_progress(generation) {
                return Err(self.nothing_to_free(usage)?);
            }
            waited = true;
        }
    }

    /// Under the turn, deletes the oldest saved events while the disk is short of room or the
    /// log is past its retention limits. Answers the disk usage when there is still no room.
    pub(super) fn delete_old_events_before_write(
        &self,
        held: &turn::Held<'_>,
    ) -> Result<Option<crate::store::DiskUsage>> {
        let wait = self
            .delete_old_events_until_room(held, Retention::default())?
            .wait_usage;
        if wait.is_none() {
            self.delete_old_events_over_cap(held, None)?;
        }
        Ok(wait)
    }

    /// The error for a write refused at `usage` that does not wait for maintenance: free space
    /// is still being found, and maintenance should be run, or else nothing more can be freed.
    pub(super) fn no_room_now(&self, usage: crate::store::DiskUsage) -> Result<Error> {
        if self.store.recovery_state()?.finding.is_some() {
            let hint = "free space is being found; run maintenance";
            return Ok(no_room(usage, hint));
        }
        self.nothing_to_free(usage)
    }

    /// The error for a write refused at `usage` when nothing more can be freed: open readers
    /// still use the freed pages, maintenance was refused memory, or nothing is left to delete.
    fn nothing_to_free(&self, usage: crate::store::DiskUsage) -> Result<Error> {
        let last_cycle = locked(&self.last_cycle).clone().unwrap_or_default();
        Ok(no_room(
            usage,
            if self.store.readers_hold()? {
                crate::store::READERS
            } else if last_cycle.memory_refused == Some(true) {
                "maintenance was refused memory and could free no space; raise the memory limit"
            } else {
                "nothing is left to free; raise the disk limit or remove data"
            },
        ))
    }

    /// Makes room for a write at the disk limit, under the turn. The pages needed are
    /// `ROOM_PAGES`, or the extra free-space target an earlier refusal set when that is more.
    ///
    /// While fewer pages are free than that, it deletes batches of the oldest saved events.
    /// Each batch deletes the events whose bytes fill the pages needed. It stops when:
    ///
    /// - the pages are free;
    /// - no eligible event is left to delete;
    /// - an open reader still uses the pages deletion would free, and no event is deleted yet.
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
        held: &turn::Held<'_>,
        mut scan: Retention,
    ) -> Result<DeletedForRoom> {
        let need = self.extra_room_target.load(Relaxed).max(ROOM_PAGES);
        let filling = crate::store::events_filling(need);
        let mut deleted_bytes = 0;
        loop {
            let room = self.store.measure_write_room(need)?;
            // Only check for open readers before the first batch, or once the events deleted
            // fill the pages needed.
            let step = match deleted_bytes {
                _ if !room.below_target => RoomStep::Done,
                0 if self.store.readers_hold()? => RoomStep::WaitForReaders,
                bytes if bytes >= filling && self.store.readers_hold()? => RoomStep::Done,
                _ => RoomStep::Deleted(self.delete_oldest_events(held, filling, &mut scan)?),
            };
            match step {
                RoomStep::Deleted(0) | RoomStep::Done => self.extra_room_target.store(0, Relaxed),
                RoomStep::WaitForReaders => {}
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
    /// Only a refusal with missing pages sets a target. The store leaves them unset for a
    /// refusal caused by an open reader and for a write that would not fit even with every event
    /// deleted, and a refused raise of the disk limit clears them; a hook's refusal has none.
    ///
    /// `missing_pages` is what `ChangeSet::record_write_shortfall` (`store/old_events.rs`)
    /// counted. The callers are a refused commit (`commit/turn.rs`), a statement refused while it
    /// stages a part (`Database::execute` in `database/mod.rs`) and a function sink's delivery
    /// refused for room (`maintenance/deliver/sql.rs`).
    pub(crate) fn delete_old_events_for_missing_room(
        &self,
        held: &turn::Held<'_>,
        missing_pages: Option<NonZeroU64>,
        error: &mut Error,
    ) -> Result<()> {
        if let Some(pages) = missing_pages
            && let Error::DiskLimitExceeded { hint, .. } = error
        {
            let target = ROOM_PAGES + pages.get();
            let mut scan = Retention::default();
            let deleted_bytes =
                self.delete_oldest_events(held, crate::store::events_filling(target), &mut scan)?;
            self.extra_room_target.fetch_max(target, Relaxed);
            if self.delete_old_events_until_room(held, scan)?.deleted_any || deleted_bytes > 0 {
                *hint = EVENTS_DELETED;
            }
        }
        Ok(())
    }

    /// Deletes the oldest eligible events in one commit until they fill `bytes`. The scan reads
    /// at most `DELETE_ROOM_KEYS` events at a time; when every event it reads must be kept,
    /// it moves on to the next ones without writing a commit. Answers the bytes deleted, zero
    /// when no event can be deleted.
    fn delete_oldest_events(
        &self,
        held: &turn::Held<'_>,
        bytes: u64,
        scan: &mut Retention,
    ) -> Result<u64> {
        let retained = self.newest()?.0.saved_event_bytes()?;
        let keep = Ceiling::Bytes(retained.saturating_sub(bytes));
        if !self.delete_oldest_batch_for_room(held, keep, scan)? {
            return Ok(0);
        }
        Ok(retained - self.newest()?.0.saved_event_bytes()?)
    }

    /// Deletes one batch of the oldest saved events to make room for a write at the disk limit,
    /// as `commit_oldest_events_batch` does, reading at most `DELETE_ROOM_KEYS` events. Only a
    /// sink that refuses writes past its backlog limit keeps the events it is still owed from
    /// deletion. Answers false when there was nothing to delete.
    fn delete_oldest_batch_for_room(
        &self,
        _held: &turn::Held<'_>,
        keep: Ceiling,
        scan: &mut Retention,
    ) -> Result<bool> {
        let holds = SinkDecl::holds_events_for_room;
        let deleted =
            self.commit_oldest_events_batch(keep, None, None, DELETE_ROOM_KEYS, holds, scan)?;
        if deleted {
            // Deleting for room can remove events that ordinary retention keeps for a sink, so
            // what the retention cache recorded about them is no longer true.
            *locked(&self.retention) = Retention::default();
        }
        Ok(deleted)
    }

    /// Deletes one batch of the oldest saved events past the log's retention limits, as
    /// `commit_oldest_events_batch` does, reading at most `DELETE_BATCH_KEYS` events. Every sink
    /// with a backlog limit keeps the events it is still owed from deletion. Answers false when
    /// there was nothing to delete.
    fn delete_oldest_retention_batch(
        &self,
        _held: &turn::Held<'_>,
        keep: Ceiling,
        last: Option<TxId>,
        saved_before: Option<i64>,
        scan: &mut Retention,
    ) -> Result<bool> {
        let holds = SinkDecl::holds_events_past_retention;
        self.commit_oldest_events_batch(keep, last, saved_before, DELETE_BATCH_KEYS, holds, scan)
    }

    /// Deletes the oldest saved events until the events kept take `keep` bytes and are
    /// within the age limit, or `keys` events have been read. When every event read must be
    /// kept, the scan moves on to the next `keys` events without writing a commit. When
    /// `sink_holds` answers true for a sink's declaration, the events that sink is still owed
    /// are kept. The deletion is a commit of its own, synced so
    /// that the next write can reuse the pages it freed. When `last` is given, no event of a
    /// later commit is deleted. Answers false when there was nothing to delete. Only the two
    /// callers above call it, each under the writer's turn.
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
        sink_holds: fn(&SinkDecl) -> bool,
        scan: &mut Retention,
    ) -> Result<bool> {
        let (view, catalog) = self.newest()?;
        let holds = |name: &str| catalog.sink(name).is_some_and(|(_, sink)| sink_holds(sink));
        loop {
            let mut changes = ChangeSet::new(view.clone(), &self.quota)?;
            scan.cache(&self.quota);
            let staged =
                changes.stage_old_events_deletion(keep, keys, scan, last, saved_before, &holds);
            let done = match staged {
                Ok(false) if scan.more() => continue,
                Ok(false) => return Ok(false),
                Ok(true) => self.store.commit(&mut changes),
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
                    self.adopt(done?, catalog, Default::default());
                    return Ok(true);
                }
            }
        }
    }

    /// Applies the log's size and age limits while holding the writer's turn, in batches that
    /// each read at most `DELETE_BATCH_KEYS` events, kept ones included. When `last` is given,
    /// events of later commits are left alone.
    pub(crate) fn delete_old_events_over_cap(
        &self,
        held: &turn::Held<'_>,
        last: Option<TxId>,
    ) -> Result<()> {
        let (view, _) = self.newest()?;
        let keep = retention_size_ceiling(&view, None)?;
        let saved_before = view
            .effective(EventRetentionAge)?
            .map(|age| system::now_millis(&*self.clock).saturating_sub_unsigned(age));
        let bytes = view.saved_event_bytes()?;
        let mut cached = locked(&self.retention);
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
            return Ok(());
        }
        let mut scan = std::mem::take(&mut *cached);
        drop(cached);
        drop(view);
        // The cache records the earliest time of any event that age retention keeps. Only a
        // pass that reaches the end of the log can move that earliest time later: a pass that
        // stops at `last` has not read the times of the commits after it.
        if saved_before.is_some() && last.is_none() {
            scan.earliest = Earliest::Empty;
        }
        while self.delete_oldest_retention_batch(held, keep, last, saved_before, &mut scan)?
            && scan.more()
        {}
        *locked(&self.retention) = scan;
        Ok(())
    }
}

/// Builds the error returned when a write does not fit under the disk limit.
fn no_room(usage: crate::store::DiskUsage, hint: &'static str) -> Error {
    Error::DiskLimitExceeded {
        operation: "write",
        current_bytes: usage.used_bytes,
        limit_bytes: usage.limit_bytes,
        hint,
    }
}
