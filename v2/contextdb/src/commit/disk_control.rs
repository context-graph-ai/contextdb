//! A write needs free disk space to complete. When the database is close to
//! its disk limit, we make room by removing the oldest saved events.
//!
//! # Before a write
//!
//! Eight pages free is the target before every write. That is enough for a
//! commit and its event. If an earlier write was refused for room, the pages
//! it missed are owed as well.
//!
//! When too few pages are free, we remove the oldest events in batches. Each
//! batch removes the events that fill the pages needed. We check the free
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
//! The pages that removed events free stay in use while a reader started
//! before the removal is still open. The write's own transaction is such a
//! reader. So a reader can stop the removal at two points only. Before the
//! first batch, removing would free nothing the write could use yet. Once the
//! events removed fill the pages needed, the pages exist, and the write's
//! retry gets them when its transaction ends.
//!
//! # After a refusal
//!
//! A write can run out of space after it starts. The store then refuses it
//! and names the pages it missed. We remove, in one batch, the oldest events
//! that fill those pages and the eight kept for any write, and owe the pages
//! until they are free. If any event was removed, the refusal tells the
//! caller to run the write again. We never retry the write ourselves.
//!
//! # The size limit of the log
//!
//! Saved events also have their own size limit, `EVENT_LOG_MAX`. We remove
//! the events past it before each write. When the caller raises the disk
//! limit, we save the new limit first, so the removal can use the new space.

use super::*;

/// The pages kept free for a write at a disk limit: a measured allowance for one commit and its
/// event, which take 5 pages typically and 8 at the most.
const ROOM_PAGES: u64 = 8;
const GAVE_WAY: &str = "the oldest saved events gave way for the room it missed; run it again";

/// What reclaiming saved events' pages for a write found: the bytes used and the limit when the
/// write must wait for room, and whether any event was retired.
pub(super) struct Reclaimed {
    wait_bounds: Option<(u64, u64)>,
    retired: bool,
}

impl Open {
    /// Starts every host-write transaction through the same number allocator. A writer at the
    /// disk limit wakes maintenance and, after each cycle, retakes the turn and looks for room
    /// again; it waits for another cycle only when that one moved what frees room.
    pub(crate) fn writing_turn(&self) -> Result<turn::Held<'_>> {
        let mut waited = false;
        loop {
            let held = self.turn()?;
            let Some((current_bytes, limit_bytes)) = self.reclaim_event_pages(&held)?.wait_bounds
            else {
                self.drain_events_to_cap(&held, None)?;
                return Ok(held);
            };
            let refused = |hint| Error::DiskLimitExceeded {
                operation: "write",
                current_bytes,
                limit_bytes,
                hint,
            };
            let last_cycle = locked(&self.last_cycle).clone().unwrap_or_default();
            let stuck = || {
                // The write has already failed; a failed look only means the hint does not
                // mention readers.
                refused(if self.store.readers_hold().unwrap_or(false) {
                    crate::store::READERS
                } else if last_cycle.memory_refused == Some(true) {
                    "maintenance was refused memory and could free no space; raise the memory limit"
                } else {
                    "nothing is left to give back; raise the disk limit or remove data"
                })
            };
            if self.maintenance == Maintenance::Caller {
                let finding = |_| refused("free space is being found; run maintenance");
                return Err(self.store.recovery_state()?.0.map_or_else(stuck, finding));
            }
            let removed = last_cycle.removed_records.unwrap_or(0);
            let expired = last_cycle.expired_rows.unwrap_or(0);
            if waited
                && last_cycle.recovery_advanced != Some(true)
                && last_cycle.removal_advanced != Some(true)
                && last_cycle.compaction_advanced != Some(true)
                && removed + expired == 0
            {
                return Err(stuck());
            }
            let generation = self.signal.generation();
            drop(held);
            self.signal.wake();
            if !self.signal.wait_progress(generation) {
                return Err(stuck());
            }
            waited = true;
        }
    }

    /// Makes room for a write at the disk limit, under the turn. The pages needed are
    /// `ROOM_PAGES`, or the owed pages when an earlier refusal owes more.
    ///
    /// While fewer pages are free than that, it retires batches of the oldest saved events.
    /// Each batch retires the events whose bytes fill the pages needed. It stops when:
    ///
    /// - the pages are free;
    /// - no event is left to retire;
    /// - a reader holds the freed pages, and no event is retired yet. A batch now would free
    ///   pages the write cannot use until that reader ends;
    /// - a reader holds the freed pages, and the retired bytes already fill the pages needed.
    ///   The pages exist; the reader, often the write's own transaction, gives them back when
    ///   it ends.
    ///
    /// The owed pages are paid once the pages are free, once the retired bytes fill them, or
    /// once no event is left.
    pub(super) fn reclaim_event_pages(&self, held: &turn::Held<'_>) -> Result<Reclaimed> {
        let need = self.owed.load(Relaxed).max(ROOM_PAGES);
        let filling = crate::store::events_filling(need);
        let mut retired_bytes = 0;
        loop {
            let room = self.store.recovery_wait(need)?;
            let (below_target, wait_bounds) = (room.below_target_pages, room.wait_bounds);
            let (retired, filled) = (retired_bytes > 0, retired_bytes >= filling);
            let reader_stops = below_target && (!retired || filled) && self.store.readers_hold()?;
            if reader_stops {
                if filled {
                    self.owed.store(0, Relaxed);
                }
                return Ok(Reclaimed {
                    wait_bounds,
                    retired,
                });
            }
            let batch = if below_target {
                self.retire_oldest(held, filling)?
            } else {
                0
            };
            if batch == 0 {
                self.owed.store(0, Relaxed);
                return Ok(Reclaimed {
                    wait_bounds,
                    retired,
                });
            }
            retired_bytes += batch;
        }
    }

    /// Makes room after the store refused a write for room, once the write's changes are let go.
    ///
    /// The store may count some pages as free that the write could not use. So the free count
    /// is not trusted here: the write's missing pages, plus the `ROOM_PAGES` kept for any
    /// write, become the target. One batch retires the oldest events whose bytes fill that
    /// target, and the target stays owed until its pages are free, so the next write's own
    /// reclaim keeps retiring toward it.
    ///
    /// Some refusals owe nothing: one from a hook, one caused by a reader, a refused raise of
    /// the disk limit, and a write that would not fit even with every event retired.
    ///
    /// `missing_pages` is what `ChangeSet::refused` (`store/events.rs`) reckoned. The callers
    /// are a refused commit (`commit/turn.rs`) and a statement refused while it stages a part
    /// (`Database::execute` in `database/mod.rs`).
    pub(crate) fn reclaim_after_refusal(
        &self,
        held: &turn::Held<'_>,
        missing_pages: u64,
        mut error: Error,
    ) -> Result<Error> {
        if let Error::DiskLimitExceeded { hint, .. } = &mut error
            && missing_pages > 0
            && ![crate::store::READERS, turn::RAISE_REFUSED].contains(hint)
        {
            let owed = ROOM_PAGES + missing_pages;
            let retired_bytes = self.retire_oldest(held, crate::store::events_filling(owed))?;
            self.owed.fetch_max(owed, Relaxed);
            if self.reclaim_event_pages(held)?.retired || retired_bytes > 0 {
                *hint = GAVE_WAY;
            }
        }
        Ok(error)
    }

    /// Retires the oldest saved events in one commit, until `bytes` of them are gone or
    /// `RETIRE_ROOM_KEYS` events have gone. Answers the bytes removed, zero when no event is
    /// left.
    fn retire_oldest(&self, held: &turn::Held<'_>, bytes: u64) -> Result<u64> {
        let retained = self.newest()?.0.saved_event_bytes()?;
        let (keep, keys) = (
            retained.saturating_sub(bytes),
            crate::store::RETIRE_ROOM_KEYS,
        );
        if !self.retire_batch(held, keep, keys, None)? {
            return Ok(0);
        }
        Ok(retained - self.newest()?.0.saved_event_bytes()?)
    }

    /// Retires the oldest saved events, at most `keys` of them, until the events kept take
    /// `keep` bytes. The retirement is a commit of its own, synced so that the next write can
    /// reuse the pages it freed. When `last` is given, no event of a later commit is retired.
    /// Answers false when there was nothing to retire.
    ///
    /// At the disk limit, a batch's own commit may not fit in the pages left. At the smallest
    /// memory, only a small batch's list of freed pages fits. So a batch refused for disk or
    /// memory is tried again with half as many events, down to one.
    fn retire_batch(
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
            let done = match changes.stage_event_retirement(keep, keys, last) {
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

    /// Keeps the saved events within `EVENT_LOG_MAX` before a write under the turn: retires the
    /// oldest in commits of their own, `RETIRE_BATCH_KEYS` at a time, none of a commit after
    /// `last` when it is given.
    pub(crate) fn drain_events_to_cap(
        &self,
        held: &turn::Held<'_>,
        last: Option<TxId>,
    ) -> Result<()> {
        let (keep, keys) = (crate::store::EVENT_LOG_MAX, crate::store::RETIRE_BATCH_KEYS);
        while self.retire_batch(held, keep, keys, last)? {}
        Ok(())
    }
}
