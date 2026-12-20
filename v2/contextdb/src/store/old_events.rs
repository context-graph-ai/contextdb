//! Deletes the oldest saved events, to honor retention or to free room at the disk limit.
//! `PURGE` and `DROP TABLE` instead replace each row event they reach with a one-byte tombstone,
//! keeping its id. When a write is refused for room, this works out whether
//! deleting saved events could make it fit. The events themselves are in `events.rs`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included, Unbounded};

use super::disk::EVENT;
use super::events::{
    CommitLayer, ERASED, EVENT_KEY_BYTES, EventRoute, StoredEvent, event_bill, event_id, key,
};
use super::sinks::{OwnedPendingId, PendingDelivery, PendingId, SinkPosition, pending_id};
use super::{ChangeSet, Key, Read as _, STAGED_BYTES, TableId};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Ceiling, Error, Result, TxId};

// Deleting old events: the oldest saved events are chosen to go, and what deleting them takes.

/// The most saved events one batch examines before or during a write. Each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch takes is bounded however large its events. A guesstimate; one at the least.
pub(crate) const DELETE_BATCH_KEYS: u64 = 64;
/// The most saved events one batch examines to make room for a write at the disk limit: as
/// many as keep the storage library's list of freed pages within the 8,192 that `DRAIN_BYTES`
/// already charges (see [`delete_bill`]). Some 1,900 of the smallest events fill about 19
/// pages, more than the room a write is given.
pub(crate) const DELETE_ROOM_KEYS: u64 = (8_192 - 4_095 - 2 * TREE_DEPTH) / 2;

#[derive(Clone, Copy)]
struct Resume {
    from: EventId,
    /// Last pinned event that needs its summary, even in the next window.
    protected: Option<EventId>,
}

/// A run of pinned events. The next window can skip it even if earlier events
/// were too new to delete on the previous pass.
#[derive(Clone, Copy)]
struct Pinned {
    first: EventId,
    after: Resume,
}

/// The writer takes the scan under its turn and publishes only committed progress.
#[derive(Default)]
pub(crate) struct Retention {
    /// Minimum time of unpinned events after a complete age scan. Appends can only
    /// lower the bound, even when the clock rolls back. None means unknown.
    pub(crate) earliest: Option<i64>,
    /// A lower bound on bytes that no write can reclaim until a sink moves.
    pub(crate) pinned_bytes: u64,
    pinned: Vec<Pinned>,
    held: Option<Lease>,
    resume: Option<Resume>,
}

impl Retention {
    /// Recheck the settled event, leaving its siblings pinned. A summary belongs
    /// to the last pin in its run, so removing that pin also rechecks the summary.
    pub(crate) fn release(&mut self, id: EventId) {
        let pins = &mut self.pinned;
        let at = pins.partition_point(|run| run.after.from <= id);
        if let Some(run) = pins.get(at).copied()
            && run.first <= id
        {
            self.pinned_bytes = 0;
            pins.remove(at);
            if run.after.protected > Some(id) {
                let first = id.following();
                pins.insert(at, Pinned { first, ..run });
            }
            if run.first < id
                && let Some(held) = &mut self.held
                && held.room(pins, usize::MAX).is_ok()
            {
                let mut left = run;
                left.after.from = id;
                left.after.protected = Some(EventId::new(id.commit(), id.index() - 1));
                pins.insert(at, left);
            }
        }
        self.earliest = None;
        self.resume = None;
    }

    /// Keep contiguous pins together within each commit. A cache miss costs a
    /// later scan. Never refuse a write to grow the cache.
    fn pin(&mut self, id: EventId, after: Resume, bill: u64, lease: &mut Lease) {
        let at = self.pinned.partition_point(|run| run.first < id);
        if at > 0
            && self.pinned[at - 1].first.commit() == id.commit()
            && self.pinned[at - 1].after.from == id
        {
            self.pinned[at - 1].after = after;
        } else if after.protected == Some(id) {
            let held = self.held.get_or_insert_with(|| lease.split(0));
            if held.room(&mut self.pinned, usize::MAX).is_err() {
                return;
            }
            self.pinned.insert(at, Pinned { first: id, after });
        } else {
            return;
        }
        self.pinned_bytes = self.pinned_bytes.saturating_add(bill);
    }

    pub(crate) fn more(&self) -> bool {
        self.resume.is_some()
    }
}

/// The storage library's page number in memory: two `u32` and a `u8`, aligned to four bytes.
const PAGE_NUMBER: u64 = 12;
/// The storage library's deepest tree (its `MAX_BTREE_DEPTH`), whose path a removal rewrites.
const TREE_DEPTH: u64 = 128;

/// The memory the storage library takes to delete `keys` saved events, worked out from how it
/// keeps freed pages.
///
/// Deleting the events frees at most `freed_pages` pages: a leaf and a branch for each key,
/// plus the two paths from the root to the ends of the range. The library notes each freed
/// page's number in a list of its own. That list doubles as it grows, so it can hold room for
/// up to three times `freed_pages` numbers.
///
/// The transaction also keeps one shared list of freed pages. It is written out each time it
/// reaches 4,096, so it holds at most 4,095 between writes, and `DRAIN_BYTES` already charges
/// room for 8,192. Only when the pending pages, 4,095 plus `freed_pages`, are more than that
/// does the shared list grow, to the next power of two, and that growth is charged here too.
pub(crate) const fn delete_bill(keys: u64) -> u64 {
    let freed_pages = 2 * keys + 2 * TREE_DEPTH;
    let total_pending_pages = 4_095 + freed_pages;
    let shared = if total_pending_pages > 8_192 {
        total_pending_pages.next_power_of_two()
    } else {
        0
    };
    PAGE_NUMBER * (3 * freed_pages + shared)
}

/// The bytes of saved events whose deletion frees at least `pages` pages. A leaf holds at
/// most a page of them, and the two leaves at the ends of the range deleted may keep some of
/// theirs, so two more pages' worth are counted.
pub(crate) const fn events_filling(pages: u64) -> u64 {
    (pages + 2) * super::PAGE_BYTES
}

/// The oldest saved events a commit deletes: the range, the events kept within it, and the
/// deleted bytes.
pub(super) struct DeletingOldEvents {
    pub(super) first: EventId,
    pub(super) last: EventId,
    pub(super) bytes: u64,
    pub(super) kept: Vec<EventId>,
    /// Pays for the exceptions to the range until the storage commit removes it.
    kept_lease: Lease,
    count: u64,
}

impl DeletingOldEvents {
    /// Extend the range and settle the event's deliveries together. The first
    /// deletion must make progress or report the memory refusal.
    fn delete(
        &mut self,
        changes: &ChangeSet,
        sinks: &mut SinkChanges,
        id: EventId,
        record: StoredEvent<'_>,
        bill: u64,
    ) -> Result<bool> {
        let drain = u64::from(!changes.drain) * super::DRAIN_BYTES as u64;
        if self.count == 0 {
            self.first = id;
        } else if sinks.staging_bytes(record) + delete_bill(self.count + 1) + drain
            > changes.reserved.free()
        {
            return Ok(false);
        }
        sinks.drop_deliveries(changes, id, record, bill, true, None)?;
        self.last = id;
        self.count += 1;
        self.bytes += bill;
        Ok(true)
    }

    /// A retained key needs space only once the deletion range has begun.
    fn keep(&mut self, id: EventId) -> Result<bool> {
        match self.kept_lease.room(&mut self.kept, usize::MAX) {
            Err(Error::MemoryLimitExceeded { .. }) => return Ok(false),
            room => room?,
        }
        self.kept.push(id);
        Ok(true)
    }

    /// Only keys inside the deletion range need exceptions.
    fn stage(mut self, changes: &mut ChangeSet, sinks: SinkChanges) -> Result<bool> {
        if self.count == 0 {
            return Ok(false);
        }
        self.kept
            .truncate(self.kept.partition_point(|id| *id < self.last));
        sinks.stage(changes)?;
        changes.write_room(delete_bill(self.count))?;
        changes.deleting_old_events = Some(self);
        Ok(true)
    }
}

/// Events that may have lost a pin. Separate overflows can be far apart in the log.
pub(crate) struct Released {
    pub(crate) events: Vec<EventId>,
    held: Lease,
}

impl Released {
    pub(super) fn new(held: Lease) -> Self {
        let events = Vec::new();
        Self { events, held }
    }

    pub(crate) fn record(&mut self, event: EventId) -> Result<()> {
        if self.events.last() != Some(&event) {
            self.held.room(&mut self.events, usize::MAX)?;
            self.events.push(event);
        }
        Ok(())
    }
}

impl ChangeSet {
    /// Deletes the oldest saved events past the size or age limit, one scan window at a time.
    /// A window examines at most `keys` entries, including those kept. A sink for which
    /// `holds` answers true pins its outstanding events and their summaries.
    /// Returns whether any events were deleted.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`record_write_shortfall` reads `first()`, the
    /// moment the write began, because only events saved before the write can be deleted for it.)
    ///
    /// It never deletes this commit's own events, nor any event of a commit after `last` when
    /// `last` is given. For each event it deletes, a sink still owed it loses its pending record,
    /// has it taken off `waiting`, and gets `missed_before`, in this same commit. A sink that had
    /// finished it, or that no route of it names, is left alone. A batch ends early when the
    /// sinks' records or the keys kept within the range would not fit the memory left.
    /// The storage library's memory for the deleted keys is charged first. A count too large
    /// to add this commit's events to, an event that takes more bytes than the count still has,
    /// a sink owed a delivery that counts nothing waiting, or a record that cannot be read is
    /// damage, refused as `StoreCorrupted`.
    pub(crate) fn stage_old_events_deletion(
        &mut self,
        keep: Ceiling,
        mut keys: u64,
        scan: &mut Retention,
        last: Option<TxId>,
        saved_before: Option<i64>,
        holds: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        let damaged = || {
            self.base
                .damaged("saved events take a number of bytes their count cannot hold")
        };
        let added = self.new_event_bytes();
        let mut retained = self
            .base
            .saved_event_bytes()?
            .checked_add(added)
            .and_then(|bytes| bytes.checked_sub(self.erased_event_bytes))
            .ok_or_else(damaged)?;
        let keep = keep.bytes().unwrap_or(u64::MAX);
        if retained <= keep && saved_before.is_none()
            || scan.pinned_bytes > 0 && retained.checked_sub(added) == Some(scan.pinned_bytes)
        {
            scan.resume = None;
            return Ok(false);
        }
        let before_own = TxId(self.commit_number().0 - 1);
        let through = last.unwrap_or(before_own).min(before_own);
        let mut cursor = match scan.resume.take() {
            Some(cursor) => cursor,
            None => Resume {
                from: self.base.oldest_event_mark()?,
                protected: None,
            },
        };
        let pins = &scan.pinned;
        let at = pins.partition_point(|run| run.after.from <= cursor.from);
        let next = pins[at..].iter().copied().find(|run| {
            if run.first > cursor.from {
                return true;
            }
            cursor = run.after;
            false
        });
        if cursor.from.commit() > through {
            return Ok(false);
        }
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        let mut deleting = DeletingOldEvents {
            first: cursor.from,
            last: cursor.from,
            bytes: 0,
            count: 0,
            kept: Vec::new(),
            kept_lease: self.reserved.split(0),
        };
        let mut age = None;
        // End the deletion range before a known run so its keys need no exception list.
        let next = next.filter(|run| run.first.commit() <= through);
        let end = next.map_or(Included(EventId::new(through, u32::MAX)), |run| {
            Excluded(run.first)
        });
        let range = (Included(cursor.from), end);
        self.base.events_oldest_first(range, &mut |id, value| {
            // A staged tombstone's payload has already come off the byte count.
            let value = if self.erased_event_bytes != 0 && self.vectors.contains_key(&key(id)) {
                &[ERASED][..]
            } else {
                value
            };
            let record = self.base.read_event(value)?;
            let commit = id.commit();
            let summary = match record {
                StoredEvent::Kept(record) => record.commit_layer().map(|(at, ..)| at),
                StoredEvent::Erased => None,
            };
            let pinned = summary.is_some() && cursor.protected.map(EventId::commit) == Some(commit)
                || sinks.event_is_held(self, id, record, holds)?;
            let mut keep_event = pinned;
            if !pinned
                && retained <= keep
                && let Some(before) = saved_before
            {
                let at = self.saved_at(commit, summary, &mut age)?;
                if at >= before {
                    keep_event = true;
                    scan.earliest = scan.earliest.map(|min| min.min(at));
                }
            }
            if keep_event {
                if deleting.count > 0 && !deleting.keep(id)? {
                    scan.resume = Some(cursor);
                    return Ok(false);
                }
            } else {
                let bill = event_bill(value);
                let remaining = retained.checked_sub(bill).ok_or_else(damaged)?;
                if !deleting.delete(self, &mut sinks, id, record, bill)? {
                    scan.resume = Some(cursor);
                    return Ok(false);
                }
                retained = remaining;
            }
            cursor.from = id.following();
            if pinned {
                if summary.is_none() {
                    cursor.protected = Some(id);
                } else if commit.0 < u64::MAX {
                    cursor.from = EventId::new(TxId(commit.0 + 1), 0);
                }
                scan.pin(id, cursor, event_bill(value), &mut deleting.kept_lease);
            }
            keys -= 1;
            if retained <= keep && saved_before.is_none() {
                return Ok(false);
            }
            if keys == 0 {
                scan.resume = Some(cursor);
            }
            Ok(!scan.more())
        })?;
        if !scan.more() && (retained > keep || saved_before.is_some()) {
            scan.resume = next.map(|run| run.after);
        }
        // A full window may end exactly at the last old key. Never reacquire
        // the writer's turn merely to check an empty suffix or this write's own events.
        self.more_retention = retained > keep
            && scan.more()
            && retained.checked_sub(added) != Some(scan.pinned_bytes)
            && self.next_event_index > 0
            && self.first().newest_saved_event()? >= scan.resume.map(|next| next.from);
        deleting.stage(self, sinks)
    }

    /// Look up a commit's time at most once per window, only for age retention.
    fn saved_at(
        &self,
        commit: TxId,
        summary: Option<i64>,
        age: &mut Option<(TxId, i64)>,
    ) -> Result<i64> {
        match (summary, *age) {
            (Some(at), _) => return Ok(at),
            (_, Some((seen, at))) if seen == commit => return Ok(at),
            _ => {}
        }
        let mut layer = CommitLayer::default();
        let mut held = self.reserved.peak_lease().lease();
        self.base.load_commit_layer(commit, &mut layer, &mut held)?;
        let at = layer.commit(commit).at();
        *age = Some((commit, at));
        Ok(at)
    }

    /// Drops the oldest deliveries `sink` is owed down to `limit` bytes. Pending records
    /// precede the sink's next position. Earlier writes in this change set can add either.
    pub(crate) fn drop_oldest_deliveries(&mut self, sink: &str, limit: u64) -> Result<()> {
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        let damaged = || self.base.damaged("inconsistent sink position");
        let position = self.staged_position(sink)?.ok_or_else(damaged)?;
        let over = |batch: &SinkChanges| {
            batch.positions.get(sink).unwrap_or(&position).waiting_bytes > limit
        };
        if !over(&sinks) {
            return Ok(());
        }
        std::mem::swap(&mut sinks.released, &mut self.released);
        let overflow = Some((sink, limit));
        let mut each = |id, value: &[u8]| {
            let record = self.base.read_event(value)?;
            sinks.drop_deliveries(self, id, record, event_bill(value), true, overflow)?;
            Ok(over(&sinks))
        };
        // Pending deliveries may be arbitrarily far behind the sink's cursor.
        // Visit each pending event once, settling all of its routes together.
        let mut stored = |id, bytes: Option<&[u8]>| {
            self.staged_or_stored(&key(id), bytes, |value| each(id, value))
                .map(|more| more.unwrap_or(true))
        };
        let mut seen = None;
        let mut more = true;
        for pending in self.pending_keys(sink, None)? {
            let event = pending_id(sink, &pending?.0).ok_or_else(damaged)?.event;
            if seen != Some(event) {
                seen = Some(event);
                more = stored(event, None)?;
                if !more {
                    break;
                }
            }
        }
        let from = position.next;
        if more {
            self.base
                .events_oldest_first((Included(from), Unbounded), &mut |id, value| {
                    more = stored(id, Some(value))?;
                    Ok(more)
                })?;
        }
        if more {
            let end = Key(vec![EVENT + 1]);
            let own = EventId::new(self.commit_number(), 0).max(from);
            for (event_key, value) in self.vectors.range(key(own)..end) {
                if let Some(value) = value
                    && !each(event_id(&event_key.0).ok_or_else(damaged)?, value)?
                {
                    break;
                }
            }
        }
        if over(&sinks) {
            return Err(damaged());
        }
        std::mem::swap(&mut sinks.released, &mut self.released);
        sinks.stage(self)
    }

    /// The tables this change set drops whole.
    pub(crate) fn dropped_tables(&self) -> Vec<TableId> {
        self.dropped
            .iter()
            .filter_map(|dropped| match dropped {
                super::Dropped::Rows(table) => Some(*table),
                _ => None,
            })
            .collect()
    }

    /// Erases one row event: its values, its slices and its pending deliveries. Sinks still owed
    /// it settle each delivery and keep their missed mark. `EVENT_BYTES` loses what the erased record
    /// no longer takes. Deleting old events later in this commit counts the event at its erased
    /// size.
    pub(crate) fn erase_event(&mut self, id: EventId) -> Result<()> {
        let at = key(id);
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        // The record is read where it is, staged or stored, and not copied.
        let bill = self
            .staged_or_stored(&at, None, |bytes| {
                if id.index() == u32::MAX {
                    return Err(self.damaged("an invalid event key"));
                }
                let record = self.base.read_event(bytes)?;
                if matches!(record, StoredEvent::Erased) {
                    return Ok(None);
                }
                let bill = event_bill(bytes);
                sinks.drop_deliveries(self, id, record, bill, false, None)?;
                Ok(Some(bill))
            })?
            .flatten();
        let Some(bill) = bill else {
            return Ok(());
        };
        let erased = self
            .erased_event_bytes
            .checked_add(bill - (EVENT_KEY_BYTES + 1))
            .ok_or_else(|| self.damaged("erased event bytes overflow"))?;
        self.retention_changed = true;
        sinks.stage(self)?;
        let charge = self.counted(&at, 1)?;
        self.stage_record(at, Some(vec![ERASED]), charge)?;
        self.erased_event_bytes = erased;
        Ok(())
    }
}

/// The sink positions and pending records that change when events are deleted or erased,
/// collected before they are staged. The memory of both lists is charged as they grow.
struct SinkChanges {
    positions: BTreeMap<String, SinkPosition>,
    pending: Vec<(OwnedPendingId, Option<PendingDelivery>)>,
    released: Released,
    held: Lease,
}

impl SinkChanges {
    /// What a staged record of a sink's takes, with its two entries in the undo list.
    const STAGED: u64 = STAGED_BYTES + 2 * 64 + 2 * size_of::<(super::Undo, u64)>() as u64;

    fn new(mut held: Lease) -> Self {
        Self {
            positions: BTreeMap::new(),
            pending: Vec::new(),
            released: Released::new(held.split(0)),
            held,
        }
    }

    /// The positions and pending removals collected so far, plus the most the next
    /// event can add. Existing leases are already deducted from the free memory.
    fn staging_bytes(&self, record: StoredEvent<'_>) -> u64 {
        let staged = (self.positions.len() + self.pending.len()) as u64 * Self::STAGED;
        let StoredEvent::Kept(record) = record else {
            return staged;
        };
        record.routes().fold(staged, |bytes, route| {
            bytes + 2 * Self::STAGED + 2 * route.sink.len() as u64 + route.route.len() as u64 + 192
        })
    }

    /// A delivery is owed until the sink passes it, or longer if it is pending. Only
    /// changed positions are kept in the batch, so reading a hold stages nothing.
    fn owed<'a>(
        &self,
        changes: &ChangeSet,
        event: EventId,
        route: EventRoute<'a>,
    ) -> Result<Option<(PendingId<'a>, SinkPosition)>> {
        let sink = route.sink;
        let position = match self.positions.get(sink) {
            Some(position) => Some(*position),
            None => changes.staged_position(sink)?,
        };
        let Some(position) = position else {
            return Ok(None);
        };
        let id = PendingId {
            sink,
            event,
            route: route.route,
        };
        let owed = event >= position.next || changes.staged_pending(id)?.is_some();
        Ok(owed.then_some((id, position)))
    }

    /// A pending delivery, or one the sink's scan has yet to reach, holds the event.
    fn event_is_held(
        &self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        holds: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        if let StoredEvent::Kept(record) = record {
            for route in record.routes() {
                if holds(route.sink) && self.owed(changes, id, route)?.is_some() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Settles every owed delivery of a deleted or erased event. For overflow, settles only the
    /// named sink's oldest deliveries until its byte limit holds. Remaining siblings in the
    /// event that reached the limit become pending so only the settled ones are dropped.
    fn drop_deliveries(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        bill: u64,
        missed: bool,
        overflow: Option<(&str, u64)>,
    ) -> Result<()> {
        let StoredEvent::Kept(record) = record else {
            return Ok(());
        };
        let mut advanced = false;
        for route in record.routes() {
            if overflow.is_some_and(|(sink, _)| route.sink != sink) {
                continue;
            }
            let Some((pending_id, mut position)) = self.owed(changes, id, route)? else {
                continue;
            };
            let unread = id >= position.next;
            let dropping = overflow.is_none_or(|(_, limit)| position.waiting_bytes > limit);
            if dropping {
                if overflow.is_some() {
                    self.released.record(id)?;
                }
                let damaged = || changes.damaged("inconsistent sink position");
                position.settle(bill).ok_or_else(damaged)?;
                if missed {
                    position.missed_deliveries = position
                        .missed_deliveries
                        .checked_add(1)
                        .ok_or_else(damaged)?;
                    let after = id.following();
                    position.missed_before =
                        Some(position.missed_before.map_or(after, |m| m.max(after)));
                }
                match self.positions.get_mut(route.sink) {
                    Some(saved) => *saved = position,
                    None => {
                        self.held.grow(route.sink.len() as u64 + 112)?;
                        self.positions.insert(route.sink.to_owned(), position);
                    }
                }
                advanced |= unread;
            }
            if dropping != unread {
                self.held
                    .grow((route.sink.len() + route.route.len()) as u64)?;
                self.held.room(&mut self.pending, usize::MAX)?;
                let delivery = (!dropping).then_some(PendingDelivery::FRESH);
                self.pending.push((pending_id.owned(), delivery));
            }
        }
        if let Some((sink, _)) = overflow
            && advanced
        {
            let position = self
                .positions
                .get_mut(sink)
                .ok_or_else(|| changes.damaged("inconsistent sink position"))?;
            position.next = id.following();
        }
        Ok(())
    }

    /// Stages the changed pending records and positions.
    fn stage(self, changes: &mut ChangeSet) -> Result<()> {
        for (id, delivery) in &self.pending {
            match delivery {
                Some(delivery) => changes.put_pending(id.borrowed(), *delivery)?,
                None => changes.remove_pending(id.borrowed())?,
            }
        }
        for (sink, position) in &self.positions {
            changes.put_sink_position(sink, position)?;
        }
        Ok(())
    }
}

// A write refused for room: what the saved events can do for it.

/// The hint of a write refused for room that deleting every saved event cannot make fit.
pub(crate) const NEVER_FITS: &str =
    "the write needs more room than deleting every saved event makes; raise the disk limit";

impl ChangeSet {
    /// Records how far a write refused for room fell short, and adds to the refusal what the
    /// saved events can do about it. A reader holding freed pages takes precedence. If the
    /// unwritten value needs more pages than the whole log holds, the disk limit must rise.
    /// Otherwise the missing pages are the larger of the unwritten value and the staged data.
    /// A failure to read the store while finding out is returned in place of the refusal.
    pub(super) fn record_write_shortfall(
        &mut self,
        data: &redb::Database,
        mut error: Error,
    ) -> Error {
        let unwritten_pages = std::mem::take(&mut self.unwritten).div_ceil(super::PAGE_BYTES);
        let Error::DiskLimitExceeded { hint, .. } = &mut error else {
            return error;
        };
        let folder = self.first().folder();
        let readers_hold = match super::space::readers_hold(data) {
            Ok(readers_hold) => readers_hold,
            Err(failed) => return super::failure::failed(folder, "readers_hold", failed),
        };
        let event_bytes = match self.first().saved_event_bytes() {
            Ok(bytes) => bytes,
            Err(failed) => return failed,
        };
        let staged: u64 = self.calls.iter().map(|(_, bytes)| bytes).sum();
        // Event leaves are at least half full, so their pages take at most twice their
        // bytes rounded up to pages, plus one branch.
        let event_pages = 2 * event_bytes.div_ceil(super::PAGE_BYTES) + 1;
        if readers_hold {
            *hint = super::READERS;
        } else if unwritten_pages > event_pages {
            *hint = NEVER_FITS;
        } else {
            let staged_pages = 2 * staged.div_ceil(super::PAGE_BYTES);
            let missing = unwritten_pages.max(staged_pages);
            self.missing_pages = Some(NonZeroU64::new(missing).unwrap_or(NonZeroU64::MIN));
        }
        error
    }
}
