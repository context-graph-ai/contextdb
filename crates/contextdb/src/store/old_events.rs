//! Deletes the oldest saved events, to honor retention or to free room at the disk limit.
//! `PURGE` and `DROP TABLE` instead replace each row event they reach with a one-byte tombstone,
//! keeping its id. When a write is refused for room, this works out whether
//! deleting saved events could make it fit. The events themselves are in `events.rs`.
//!
//! An event still waits for a sink while the sink's scan of the log has not yet passed the event,
//! or while a delivery of the event to it is still pending. An event is protected, and so cannot
//! be deleted, while it waits for a sink whose declaration keeps its waiting events (any sink
//! with a backlog limit, against the retention limits; only one that refuses writes past that
//! limit, when a write needs disk room). The summary that records when the event's commit
//! happened and who made it is protected with it. The code calls a protected event pinned, and a
//! stretch of protected events within one commit a pinned run.

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included, Unbounded};

use super::events::{
    CommitLayer, ERASED, EVENT_KEY_BYTES, EventRoute, StoredEvent, event_bill, event_id, key,
};
use super::sinks::{DoneBy, OwnedPendingId, POSITION_BYTES, PendingId, PendingState, SinkPosition};
use super::{ChangeSet, Read as _, STAGED_BYTES};
use crate::memory::{Grows, Lease, Quota};
use crate::types::event::EventId;
use crate::types::{Ceiling, Damage, Error, Result, TxId};
use crate::user_texts::DiskHelp;

// Deleting old events: which of the oldest saved events go, and the memory deleting them needs.

/// The most saved events one batch examines before or during a write. Each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch needs has a fixed ceiling however large its events. A rough estimate; one at the least.
pub(crate) const DELETE_BATCH_KEYS: u64 = 64;
/// The most saved events one batch examines to make room for a write at the disk limit: as
/// many as keep the storage library's list of freed pages within the 8,192 that `DRAIN_BYTES`
/// already charges (see [`delete_bill`]). Some 1,900 of the smallest events fill about 19
/// pages, more than the room a write is given.
pub(crate) const DELETE_ROOM_KEYS: u64 = (8_192 - 4_095 - 2 * TREE_DEPTH) / 2;

/// Where a scan of the oldest events goes on from.
#[derive(Clone, Copy)]
struct Resume {
    from: EventId,
    /// The last protected event read so far. Its commit's summary must be kept too, even when
    /// the scan reaches that summary only in a later batch.
    protected: Option<EventId>,
}

/// A stretch of protected events within one commit, together with any events this scan
/// deleted between them. A later batch skips the whole stretch without reading its events
/// again, even if events before it were too new to delete when it was recorded.
#[derive(Clone, Copy)]
struct Pinned {
    first: EventId,
    after: Resume,
    bytes: u64,
}

#[derive(Default)]
pub(crate) enum Earliest {
    #[default]
    Unknown,
    Empty,
    At(i64),
}

/// What the scan of the oldest events has learned, kept between writes. The writer takes it
/// while it holds the commit lock and puts it back only with progress that was committed.
#[derive(Default)]
pub(crate) struct Retention {
    /// Tables that may have saved row events. Unknown after open, until a full walk or
    /// an empty log. A dropped route can leave events, so only the log proves absence.
    pub(crate) row_events: Option<u128>,
    /// The earliest time of any unprotected event, known once an age scan has read the whole
    /// log. A new event can only make it earlier, even when the clock goes back.
    pub(crate) earliest: Earliest,
    /// The total bytes of the protected events recorded in `pinned`. Some protected events may
    /// not be recorded, so the protected events take at least this many bytes.
    pub(crate) pinned_bytes: u64,
    /// The recorded stretches of protected events, oldest first, so a scan can skip them.
    pinned: VecDeque<Pinned>,
    held: Option<Lease>,
    resume: Option<Resume>,
}

impl super::TableId {
    /// A collision only costs a log walk. Erasure always checks the full table id.
    pub(crate) fn event_bit(self) -> u128 {
        1 << (self.0 % u128::BITS)
    }
}

impl Retention {
    pub(crate) fn include_time(&mut self, at: i64) {
        self.earliest = match self.earliest {
            Earliest::Unknown => Earliest::Unknown,
            Earliest::Empty => Earliest::At(at),
            Earliest::At(min) => Earliest::At(min.min(at)),
        };
    }

    pub(crate) fn cache(&mut self, quota: &Quota) {
        if self.held.is_none() {
            self.held = quota.lease(0, "event retention pins").ok();
        }
    }

    /// Forgets what was recorded about an event that may no longer be protected, because a
    /// delivery of it was settled, so the next scan reads it again. This forgets the event's
    /// own stretch and, when the commit summary it protected was recorded in a separate stretch
    /// in a later batch, that stretch too.
    pub(crate) fn release(&mut self, id: EventId) {
        let at = if self.pinned.front().is_some_and(|run| id < run.after.from) {
            0
        } else {
            self.pinned.partition_point(|run| run.after.from <= id)
        };
        // A summary recorded in a separate stretch is forgotten with the last protected event
        // of its commit, even if that event's own stretch was never recorded or is already
        // forgotten.
        while let Some(run) = self
            .pinned
            .get(at)
            .filter(|run| run.first <= id || run.after.protected == Some(id))
        {
            self.pinned_bytes -= run.bytes;
            if at == 0 {
                self.pinned.pop_front();
            } else {
                self.pinned.remove(at);
            }
        }
        // The record may be missing a settled event that a scan already passed, so the
        // earliest time and the place to go on from are no longer known.
        self.earliest = Earliest::Unknown;
        self.resume = None;
    }

    /// Moves the scan past `id`, even when there is no memory to record another stretch. A
    /// stretch can span keys that are missing and keys this scan deleted. A protected summary
    /// that comes after events kept only for being too new starts a stretch of its own.
    fn advance(
        &mut self,
        cursor: &mut Resume,
        id: EventId,
        summary: bool,
        keep_event: bool,
        pinned: Option<u64>,
        staging_room: u64,
    ) {
        let from = cursor.from;
        cursor.from = id.following();
        if pinned.is_some() {
            if !summary {
                cursor.protected = Some(id);
            } else if id.commit().0 < u64::MAX {
                cursor.from = EventId::new(TxId(id.commit().0 + 1), 0);
            }
        } else if keep_event || cursor.protected.map(EventId::commit) != Some(id.commit()) {
            return;
        }
        let bytes = pinned.unwrap_or_default();
        let Some(total) = self.pinned_bytes.checked_add(bytes) else {
            return;
        };
        let at = self.pinned.partition_point(|run| run.first < id);
        if at > 0
            && self.pinned[at - 1].first.commit() == id.commit()
            && self.pinned[at - 1].after.from == from
        {
            let run = &mut self.pinned[at - 1];
            run.after = *cursor;
            run.bytes += bytes;
        } else if pinned.is_some()
            && let Some(held) = &mut self.held
            && growth_peak(&self.pinned, self.pinned.len() + 1)
                <= held.free().saturating_sub(staging_room)
            && held.reserve(&mut self.pinned).is_ok()
        {
            let after = *cursor;
            self.pinned.insert(
                at,
                Pinned {
                    first: id,
                    after,
                    bytes,
                },
            );
        } else {
            return;
        }
        self.pinned_bytes = total;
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
        if self.count == 0 {
            self.first = id;
        } else if sinks.staging_bytes(changes, record)
            + delete_bill(self.count + 1)
            + changes.drain_due()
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
    fn keep(&mut self, id: EventId, staging_room: u64) -> Result<bool> {
        if growth_peak(&self.kept, self.kept.len() + 1)
            > self.kept_lease.free().saturating_sub(staging_room)
        {
            return Ok(false);
        }
        match self.kept_lease.reserve(&mut self.kept) {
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

/// Events that may no longer be protected, because deliveries of them were dropped to bring a
/// sink back under its backlog limit. Such events can be far apart in the log, so each is
/// listed on its own rather than as a range.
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
            self.held.reserve(&mut self.events)?;
            self.events.push(event);
        }
        Ok(())
    }
}

impl ChangeSet {
    pub(crate) fn events_deleted(&self) -> u64 {
        self.deleting_old_events.as_ref().map_or(0, |d| d.count)
    }

    /// Deletes the oldest saved events past the size or age limit, reading at most `keys` events
    /// in this call, kept ones included. When `holds` answers true for a sink, every event that
    /// still waits for that sink is protected, and so is the summary of that event's commit.
    /// Returns whether any events were deleted.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`record_write_shortfall` reads `first()`, the
    /// moment the write began, because only events saved before the write can be deleted for it.)
    ///
    /// It never deletes this commit's own events or events after the last commit given. For each
    /// event it deletes, a sink it still waits for loses its pending record, has it taken off
    /// `waiting`, and gets `missed_before`, in this same commit. A sink that had finished it, or
    /// that no route of it names, is left alone. A batch ends early when the sinks' records or
    /// the keys kept within the range would not fit the memory left. The storage library's memory
    /// for the deleted keys is charged first. A count too large to add this commit's events to,
    /// an event that takes more bytes than the count still has, a delivery that waits for a sink
    /// that counts nothing waiting, or a record that cannot be read is damage, refused as
    /// `StoreCorrupted`.
    pub(crate) fn stage_old_events_deletion(
        &mut self,
        keep: Ceiling,
        mut keys: u64,
        scan: &mut Retention,
        last: Option<TxId>,
        saved_before: Option<i64>,
        holds: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        let damaged = || self.base.damaged(Damage::EventCounts);
        let added = self.new_event_bytes();
        let mut retained = self
            .base
            .saved_event_bytes()?
            .checked_add(added)
            .and_then(|bytes| bytes.checked_sub(self.erased_event_bytes))
            .ok_or_else(damaged)?;
        let within_size = |retained| match keep {
            Ceiling::Bytes(limit) => retained <= limit,
            Ceiling::Unlimited => true,
        };
        if within_size(retained) && saved_before.is_none()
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
        let next = pins.range(at..).copied().find(|run| {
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
        let mut staging_room = 0;
        // End the deletion range before the next recorded stretch of protected events, so its
        // keys need not be listed as kept.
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
                && within_size(retained)
                && let Some(before) = saved_before
            {
                let at = self.saved_at(commit, summary, &mut age)?;
                if at >= before {
                    keep_event = true;
                    scan.include_time(at);
                }
            }
            if keep_event {
                if deleting.count > 0 && !deleting.keep(id, staging_room)? {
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
                staging_room = sinks.collected_staging_bytes(self)
                    + delete_bill(deleting.count)
                    + self.drain_due();
                retained = remaining;
            }
            scan.advance(
                &mut cursor,
                id,
                summary.is_some(),
                keep_event,
                pinned.then(|| event_bill(value)),
                staging_room,
            );
            keys -= 1;
            if within_size(retained) && saved_before.is_none() {
                return Ok(false);
            }
            if keys == 0 {
                scan.resume = Some(cursor);
            }
            Ok(!scan.more())
        })?;
        if !scan.more() && (!within_size(retained) || saved_before.is_some()) {
            scan.resume = next.map(|run| run.after);
        }
        // A full batch may end exactly at the last event older than this write.
        let more = !within_size(retained)
            && scan.more()
            && retained.checked_sub(added) != Some(scan.pinned_bytes)
            && self.next_event_index > 0
            && self.first().newest_saved_event()? >= scan.resume.map(|next| next.from);
        self.more_retention =
            more.then_some(u64::from(self.next_event_index).saturating_sub(deleting.count));
        deleting.stage(self, sinks)
    }

    /// Looks up a commit's time at most once per call, and only for age retention.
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

    /// Drops the oldest deliveries waiting for `sink` down to `limit` bytes. Pending records
    /// precede the sink's next position. Earlier writes in this change set can add either.
    pub(crate) fn drop_oldest_deliveries(&mut self, sink: &str, limit: u64) -> Result<()> {
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        let damaged = || self.base.damaged(Damage::SinkPosition);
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
        let mut stored = |id, bytes: Option<&[u8]>| {
            self.staged_or_stored(&key(id), bytes, |value| each(id, value))
                .map(|more| more.unwrap_or(true))
        };
        let mut more = true;
        let from = position.next();
        self.base
            .events_oldest_first((Included(from), Unbounded), &mut |id, value| {
                more = stored(id, Some(value))?;
                Ok(more)
            })?;
        if more {
            let own = EventId::new(self.commit_number(), 0).max(from);
            for (event_key, value) in self.staged_events(own) {
                if !each(event_id(event_key.as_bytes()).ok_or_else(damaged)?, value)? {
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

    /// Erases one row event: its values, its slices and its pending deliveries. Sinks it still
    /// waits for settle each delivery and keep their missed mark. `EVENT_BYTES` loses what the
    /// erased record no longer takes. Deleting old events later in this commit counts the event
    /// at its erased size.
    pub(crate) fn erase_event(&mut self, id: EventId) -> Result<()> {
        let at = key(id);
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        // The record is read where it is, staged or stored, and not copied.
        let Some(bill) = self
            .staged_or_stored(&at, None, |bytes| {
                let record = self.base.read_event(bytes)?;
                if matches!(record, StoredEvent::Erased) {
                    return Ok(None);
                }
                let bill = event_bill(bytes);
                sinks.drop_deliveries(self, id, record, bill, false, None)?;
                Ok(Some(bill))
            })?
            .flatten()
        else {
            return Ok(());
        };
        let deduction = bill - (EVENT_KEY_BYTES + 1);
        if self.erased_event_bytes > u64::MAX - deduction {
            return Err(self.damaged(Damage::EventCounts));
        }
        self.retention_changed = true;
        sinks.stage(self)?;
        let charge = self.counted(&at, 1)?;
        // Sink staging can reset the count by flushing. Charge the part that takes the tombstone.
        self.erased_event_bytes += deduction;
        self.stage_record(at, Some(vec![ERASED]), charge)
    }
}

/// The sink positions and pending records that change when events are deleted or erased,
/// collected before they are staged. The memory of both lists is charged as they grow.
struct SinkChanges {
    positions: BTreeMap<String, SinkPosition>,
    pending: Vec<(OwnedPendingId, bool)>,
    staged_bytes: u64,
    released: Released,
    held: Lease,
}

/// The peak additional charge from repeated `Lease::reserve` calls, including the old
/// allocation still held when the replacement is charged.
fn growth_peak<T>(list: &impl Grows<T>, needed: usize) -> u64 {
    let initial = list.capacity();
    let mut capacity = initial;
    let mut peak = 0;
    while capacity < needed {
        let new_capacity = capacity + capacity.max(4);
        peak = new_capacity + (capacity - initial);
        capacity = new_capacity;
    }
    peak as u64 * size_of::<T>() as u64
}

impl SinkChanges {
    // The staging charge counts both copies of each serialized key and the value (see sinks.rs).
    fn position_bytes(sink: &str) -> u64 {
        STAGED_BYTES + 2 * (2 + sink.len() as u64) + POSITION_BYTES as u64
    }

    fn pending_bytes(names: u64, present: bool) -> u64 {
        STAGED_BYTES + 2 * (18 + names) + 9 * u64::from(present)
    }

    fn new(mut held: Lease) -> Self {
        Self {
            positions: BTreeMap::new(),
            pending: Vec::new(),
            staged_bytes: 0,
            released: Released::new(held.split(0)),
            held,
        }
    }

    /// The positions and pending removals collected so far, plus the most the next
    /// event can add. Existing leases are already deducted from the free memory.
    fn staging_bytes(&self, changes: &ChangeSet, record: StoredEvent<'_>) -> u64 {
        let mut staged = self.staged_bytes;
        let mut collected = 0;
        let mut routes = 0;
        let mut positions = self.positions.len();
        for route in record.routes() {
            routes += 1;
            let names = (route.sink.len() + route.route.len()) as u64;
            collected += names;
            staged += Self::pending_bytes(names, false);
            if !self.positions.contains_key(route.sink) {
                collected += route.sink.len() as u64 + 112 + POSITION_BYTES as u64;
                staged += Self::position_bytes(route.sink);
                positions += 1;
            }
        }
        let pending = self.pending.len() + routes;
        collected
            + growth_peak(&self.pending, pending)
            + staged
            + Self::undo_room(changes, positions + pending)
    }

    fn collected_staging_bytes(&self, changes: &ChangeSet) -> u64 {
        self.staged_bytes + Self::undo_room(changes, self.positions.len() + self.pending.len())
    }

    fn undo_room(changes: &ChangeSet, entries: usize) -> u64 {
        // A streaming change set discards these undo entries immediately. The final
        // write_room call still asks for one spare slot even though it appends no entry.
        let entries = if changes.data.is_none() { entries } else { 0 };
        growth_peak(&changes.calls, changes.calls.len() + entries + 1)
    }

    /// An event can have several routes to the same sink, delivered in stored order.
    fn undelivered<'a>(
        &self,
        changes: &ChangeSet,
        event: EventId,
        index: usize,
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
        let undelivered = event >= position.next() && index >= position.route(event) as usize;
        Ok(undelivered.then_some((id, position)))
    }

    /// Whether the event is protected: a sink for which `holds` answers true has a pending
    /// delivery of it, or has not yet scanned past it.
    fn event_is_held(
        &self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        holds: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        for (index, route) in record.routes().enumerate() {
            if holds(route.sink) && self.undelivered(changes, id, index, route)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Settles every waiting delivery of a deleted or erased event. When `overflow` names a sink
    /// and its backlog byte limit, settles only that sink's deliveries of this event, while its
    /// waiting bytes are over the limit; the caller hands it the sink's events oldest first.
    /// That sink's other deliveries of the same event, left once the limit is met, become
    /// pending, so only the settled ones are dropped.
    fn drop_deliveries(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        bill: u64,
        missed: bool,
        overflow: Option<(&str, u64)>,
    ) -> Result<()> {
        let mut routes = record.routes().enumerate().peekable();
        while let Some((index, route)) = routes.next() {
            if overflow.is_some_and(|(sink, _)| route.sink != sink) {
                continue;
            }
            let Some((pending_id, mut position)) = self.undelivered(changes, id, index, route)?
            else {
                continue;
            };
            if overflow.is_none_or(|(_, limit)| position.waiting_bytes > limit) {
                if let Some(delivery) = changes.staged_pending(pending_id)? {
                    let names = (route.sink.len() + route.route.len()) as u64;
                    self.held.grow(names)?;
                    self.held.reserve(&mut self.pending)?;
                    let erased = !missed && delivery.state == PendingState::InFlight;
                    self.pending.push((pending_id.owned(), erased));
                    self.staged_bytes += Self::pending_bytes(names, false);
                    if delivery.state == PendingState::Skipped {
                        continue;
                    }
                }
                if overflow.is_some() {
                    self.released.record(id)?;
                }
                let damaged = || changes.damaged(Damage::SinkPosition);
                if missed {
                    if overflow.is_some() {
                        let next = if routes.peek().is_some() {
                            index as u32 + 1
                        } else {
                            0
                        };
                        position.done(DoneBy::Overflow, id, next, bill, 0)
                    } else {
                        position.settle_missed(bill)
                    }
                    .ok_or_else(damaged)?;
                    let after = id.following();
                    position.missed_before =
                        Some(position.missed_before.map_or(after, |m| m.max(after)));
                } else {
                    position.settle(bill).ok_or_else(damaged)?;
                }
                match self.positions.get_mut(route.sink) {
                    Some(saved) => *saved = position,
                    None => {
                        self.held
                            .grow(route.sink.len() as u64 + 112 + POSITION_BYTES as u64)?;
                        self.positions.insert(route.sink.to_owned(), position);
                        self.staged_bytes += Self::position_bytes(route.sink);
                    }
                }
            }
        }
        Ok(())
    }

    /// Stages the changed pending records and positions.
    fn stage(self, changes: &mut ChangeSet) -> Result<()> {
        for (id, erased) in &self.pending {
            if *erased {
                changes.void_sinks.insert(id.sink.clone());
            }
            changes.remove_pending(id.borrowed())?;
        }
        for (sink, position) in &self.positions {
            changes.put_sink_position(sink, position)?;
        }
        Ok(())
    }
}

// A write refused for room: what the saved events can do for it.

impl ChangeSet {
    /// Lets go what a refused write, none of whose parts was written, noted on the way.
    pub(super) fn forget_refused_write(&mut self) {
        self.unwritten = 0;
        self.tally.values_mut().for_each(|table| table.0 = 0);
    }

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
        let Error::DiskLimitExceeded { help, .. } = &mut error else {
            return error;
        };
        let folder = self.first().folder();
        let readers_hold = match super::compaction::readers_hold(data) {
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
            *help = DiskHelp::EndReader;
        } else if unwritten_pages > event_pages {
            *help = DiskHelp::RaiseOnly;
        } else {
            let staged_pages = 2 * staged.div_ceil(super::PAGE_BYTES);
            let missing = unwritten_pages.max(staged_pages);
            self.missing_pages = Some(NonZeroU64::new(missing).unwrap_or(NonZeroU64::MIN));
        }
        error
    }
}
