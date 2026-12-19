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
//! left.
//!
//! The write can still start with fewer than eight pages free. It waits only
//! when less than 4 KiB is left to grow into and either maintenance is still
//! finding the free pages or no freed page can be reused. When maintenance
//! runs automatically, we wake it and look again after each pass, and refuse
//! the write once a pass frees nothing. When the caller runs maintenance, we
//! refuse the write at once so that the caller can run it.
//!
//! # Pages a reader holds
//!
//! The pages that deleted events free stay in use while a reader started
//! before the deletion is still open. The write's own transaction is such a
//! reader. So a reader can stop the deletion at two points only. Before the
//! first batch, deleting would free nothing the write could use yet. Once the
//! events deleted fill the pages needed, the pages exist, and the write's
//! retry gets them when its transaction ends.
//!
//! # After a refusal
//!
//! A write can run out of space after it starts. The store then refuses it
//! and names the pages it missed. We delete, in one batch, the oldest events
//! that fill those pages and the eight kept for any write, and keep them as
//! the target until they are free. If any event was deleted, the refusal tells the
//! caller to run the write again. We never retry the write ourselves.
//!
//! # The size limit of the log
//!
//! Saved events also have their own size limit, `EVENT_LOG_MAX`. We delete
//! the events past it before each write. When the caller raises the disk
//! limit, we save the new limit first, so the deletion can use the new space.

use super::*;
use std::num::NonZeroU64;

/// The pages kept free for a write at a disk limit: a measured allowance for one commit and its
/// event, which take 5 pages typically and 8 at the most.
const ROOM_PAGES: u64 = 8;
const EVENTS_DELETED: &str =
    "the oldest saved events were deleted to free the room it missed; run it again";

/// What deleting old events for a write's room found: the disk usage when the write must wait
/// for room, and whether any event was deleted.
pub(super) struct DeletedForRoom {
    wait_usage: Option<crate::store::DiskUsage>,
    deleted_any: bool,
}

impl Open {
    /// Refuses `plan` when it no longer passes against the declarations as they are now: what
    /// it names must exist, a function it declares must read what its sinks and triggers
    /// supply, and `reader` must hold its write grants.
    pub(crate) fn statement_still_valid(
        &self,
        plan: &crate::sql::Plan,
        reader: &crate::query::Reader,
    ) -> Result<()> {
        let catalog = self.newest()?.1;
        crate::schema::check_statement_dependencies(plan, &catalog, &self.quota)?;
        crate::query::check_write_grant_table(plan, &catalog, reader)
    }

    /// Takes the writer's turn for a host write. Each time it gets the turn it runs `check`, and
    /// then, before handing the turn over, deletes the oldest saved events, in commits of their
    /// own, while the disk is short of room or the log is past `EVENT_LOG_MAX`. If `check`
    /// fails, its error is returned and nothing is deleted. If there is still no room and the
    /// engine runs maintenance, the writer gives up the turn, wakes maintenance and waits for it
    /// to finish a cycle, then takes the turn and looks again; the declarations can change in
    /// between, which is why `check` runs again. If that cycle freed nothing, or the caller runs
    /// maintenance, the write is refused.
    pub(crate) fn writing_turn_with_room(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<turn::Held<'_>> {
        let wait = self.maintenance == Maintenance::Engine;
        let mut waited = false;
        loop {
            let held = self.turn()?;
            check()?;
            let Some(usage) = self.delete_old_events_before_write(&held)? else {
                return Ok(held);
            };
            if !wait {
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
    /// log is past `EVENT_LOG_MAX`. Answers the disk usage when there is still no room.
    pub(super) fn delete_old_events_before_write(
        &self,
        held: &turn::Held<'_>,
    ) -> Result<Option<crate::store::DiskUsage>> {
        let Some(usage) = self.delete_old_events_until_room(held)?.wait_usage else {
            self.delete_old_events_over_cap(held, None)?;
            return Ok(None);
        };
        Ok(Some(usage))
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

    /// The error for a write refused at `usage` when nothing more can be freed: readers hold
    /// the old pages, maintenance was refused memory, or nothing is left to delete.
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
    /// - no event is left to delete;
    /// - a reader holds the freed pages, and no event is deleted yet. A batch now would free
    ///   pages the write cannot use until that reader ends;
    /// - a reader holds the freed pages, and the deleted bytes already fill the pages needed.
    ///   The pages exist; the reader, often the write's own transaction, frees them when it
    ///   ends.
    ///
    /// The extra free-space target is cleared once enough pages are free, a reader holds enough
    /// pages freed by deleting events, or no saved events remain.
    pub(super) fn delete_old_events_until_room(
        &self,
        held: &turn::Held<'_>,
    ) -> Result<DeletedForRoom> {
        let need = self.extra_room_target.load(Relaxed).max(ROOM_PAGES);
        let filling = crate::store::events_filling(need);
        let mut deleted_bytes = 0;
        loop {
            let room = self.store.measure_write_room(need)?;
            let readers_hold = || self.store.readers_hold();
            let step = room_step(room.below_target, deleted_bytes, filling, readers_hold)?;
            let batch = match step {
                RoomStep::DeleteBatch => self.delete_oldest_events(held, filling)?,
                RoomStep::Stop { clear_target } => {
                    if clear_target {
                        self.extra_room_target.store(0, Relaxed);
                    }
                    0
                }
            };
            if batch == 0 {
                if step == RoomStep::DeleteBatch {
                    // Nothing was left to delete.
                    self.extra_room_target.store(0, Relaxed);
                }
                return Ok(DeletedForRoom {
                    wait_usage: room.wait_usage,
                    deleted_any: deleted_bytes > 0,
                });
            }
            deleted_bytes += batch;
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
    /// refusal caused by a reader and for a write that would not fit even with every event
    /// deleted, and a refused raise of the disk limit clears them; a hook's refusal has none.
    ///
    /// `missing_pages` is what `ChangeSet::record_write_shortfall` (`store/old_events.rs`)
    /// counted. The callers are a refused commit (`commit/turn.rs`), a statement refused while it
    /// stages a part (`Database::execute` in `database/mod.rs`) and a function sink's delivery
    /// refused for room (`maintenance/deliver.rs`).
    pub(crate) fn delete_old_events_for_missing_room(
        &self,
        held: &turn::Held<'_>,
        missing_pages: Option<NonZeroU64>,
        error: &mut Error,
    ) -> Result<()> {
        if let Some(target) = room_target(error, missing_pages) {
            let deleted_bytes =
                self.delete_oldest_events(held, crate::store::events_filling(target))?;
            self.extra_room_target.fetch_max(target, Relaxed);
            let deleted_any =
                self.delete_old_events_until_room(held)?.deleted_any || deleted_bytes > 0;
            if let (true, Error::DiskLimitExceeded { hint, .. }) = (deleted_any, error) {
                *hint = EVENTS_DELETED;
            }
        }
        Ok(())
    }

    /// Deletes the oldest saved events in one commit, until `bytes` of them are gone or
    /// `DELETE_ROOM_KEYS` events have gone. Answers the bytes deleted, zero when no event is
    /// left.
    fn delete_oldest_events(&self, held: &turn::Held<'_>, bytes: u64) -> Result<u64> {
        let retained = self.newest()?.0.saved_event_bytes()?;
        let (keep, keys) = (
            retained.saturating_sub(bytes),
            crate::store::DELETE_ROOM_KEYS,
        );
        if !self.delete_oldest_batch(held, keep, keys, None)? {
            return Ok(0);
        }
        Ok(retained - self.newest()?.0.saved_event_bytes()?)
    }

    /// Deletes the oldest saved events, at most `keys` of them, until the events kept take
    /// `keep` bytes. The deletion is a commit of its own, synced so that the next write can
    /// reuse the pages it freed. When `last` is given, no event of a later commit is deleted.
    /// Answers false when there was nothing to delete.
    ///
    /// At the disk limit, a batch's own commit may not fit in the pages left. At the smallest
    /// memory, only a small batch's list of freed pages fits. So a batch refused for disk or
    /// memory is tried again with half as many events, down to one.
    fn delete_oldest_batch(
        &self,
        _held: &turn::Held<'_>,
        keep: u64,
        mut keys: u64,
        last: Option<TxId>,
    ) -> Result<bool> {
        let (view, catalog) = self.newest()?;
        if view.saved_event_bytes()? <= keep {
            return Ok(false);
        }
        let commit = loop {
            let mut changes = ChangeSet::new(view.clone(), &self.quota)?;
            let cap = crate::store::DeleteCap::Events(keys);
            let done = match changes.stage_old_events_deletion(keep, cap, last) {
                Ok(false) => return Ok(false),
                Ok(true) => self.store.commit(&mut changes),
                Err(refused) => Err(refused),
            };
            match done {
                Err(Error::DiskLimitExceeded { .. } | Error::MemoryLimitExceeded { .. })
                    if keys > 1 =>
                {
                    keys /= 2;
                }
                done => break done?,
            }
        };
        self.adopt(commit, catalog, Default::default());
        Ok(true)
    }

    /// Keeps the saved events within `EVENT_LOG_MAX` before a write under the turn: deletes the
    /// oldest in commits of their own, `DELETE_BATCH_KEYS` at a time, none of a commit after
    /// `last` when it is given.
    pub(crate) fn delete_old_events_over_cap(
        &self,
        held: &turn::Held<'_>,
        last: Option<TxId>,
    ) -> Result<()> {
        let (keep, keys) = (crate::store::EVENT_LOG_MAX, crate::store::DELETE_BATCH_KEYS);
        while self.delete_oldest_batch(held, keep, keys, last)? {}
        Ok(())
    }
}

/// The free pages a write refused for room should leave behind: `None` when deleting events
/// cannot help, which the store says by leaving `missing_pages` unset.
fn room_target(error: &Error, missing_pages: Option<NonZeroU64>) -> Option<u64> {
    let for_room = matches!(error, Error::DiskLimitExceeded { .. });
    missing_pages
        .filter(|_| for_room)
        .map(|pages| ROOM_PAGES + pages.get())
}

/// What `delete_old_events_until_room` does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoomStep {
    /// Delete another batch of the oldest events.
    DeleteBatch,
    /// Stop; `clear_target` clears the extra free-space target.
    Stop { clear_target: bool },
}

/// Chooses the next step from whether the store is below its free-page target, the bytes
/// deleted so far and the bytes that fill the pages needed. A reader holding the freed pages
/// stops the deletion before the first batch, and once the deleted bytes fill the pages; only
/// then is `readers_hold` asked.
fn room_step(
    below_target: bool,
    deleted_bytes: u64,
    filling: u64,
    readers_hold: impl FnOnce() -> Result<bool>,
) -> Result<RoomStep> {
    if !below_target {
        return Ok(RoomStep::Stop { clear_target: true });
    }
    let filled = deleted_bytes >= filling;
    if (deleted_bytes == 0 || filled) && readers_hold()? {
        return Ok(RoomStep::Stop {
            clear_target: filled,
        });
    }
    Ok(RoomStep::DeleteBatch)
}

/// Builds the error returned when a write does not fit under the disk limit.
fn no_room(usage: crate::store::DiskUsage, hint: &'static str) -> Error {
    Error::DiskLimitExceeded {
        operation: "write",
        current_bytes: usage.used_bytes,
        limit_bytes: usage.limit.bytes().unwrap_or(u64::MAX),
        hint,
    }
}
