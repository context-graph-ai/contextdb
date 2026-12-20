//! Deletes the oldest saved events, to honor retention or to free room at the disk limit.
//! `PURGE` and `DROP TABLE` instead replace each row event they reach with a one-byte tombstone,
//! keeping its id. When a write is refused for room, this works out whether
//! deleting saved events could make it fit. The events themselves are in `events.rs`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Bound::{Included, Unbounded};

use super::disk::EVENT;
use super::events::{
    CommitLayer, ERASED, EVENT_KEY_BYTES, EventRoute, StoredEvent, event_bill, event_id, key,
};
use super::sinks::{
    OwnedPendingId, PendingDelivery, PendingId, SinkPosition, pending_id, pending_prefix,
};
use super::{ChangeSet, Key, Read as _, STAGED_BYTES, TableId};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Ceiling, Error, Result, TxId};

// Deleting old events: the oldest saved events are chosen to go, and what deleting them takes.

/// The most saved events one batch examines before a write, or in a setting's commit: each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch takes is bounded however large its events. A guesstimate; one at the least.
pub(crate) const DELETE_BATCH_KEYS: u64 = 64;
/// The most saved events one batch examines to make room for a write at the disk limit: as
/// many as keep the storage library's list of freed pages within the 8,192 that `DRAIN_BYTES`
/// already charges (see [`delete_bill`]). Some 1,900 of the smallest events fill about 19
/// pages, more than the room a write is given.
pub(crate) const DELETE_ROOM_KEYS: u64 = (8_192 - 4_095 - 2 * TREE_DEPTH) / 2;
/// How much of the log a commit may retire.
pub(crate) enum DeleteCap<'a> {
    /// Delete at most this many events, counting protected keys against the scan window.
    Events(u64),
    /// A separate cleanup commit examines at most `keys` records, including holds. Resume
    /// at the next key, remembering which commit still needs its summary across the boundary.
    Batch {
        keys: u64,
        resume: &'a mut Option<(EventId, Option<TxId>)>,
        earliest: Option<&'a mut i64>,
    },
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
    kept_lease: Lease,
    protected: Option<TxId>,
}

impl ChangeSet {
    /// Deletes the oldest saved events past the size or age limit, up to `cap`. A sink for which
    /// `holds` answers true keeps the events it is still owed. Answers whether any went.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`record_write_shortfall` reads `first()`, the
    /// moment the write began, because only events saved before the write can be deleted for it.)
    ///
    /// It never deletes this commit's own events, nor any event of a commit after `last` when
    /// `last` is given. Each deleted delivery is settled with its pending record and advances
    /// the sink's missed mark. A batch ends early when the sinks' records or the keys kept within
    /// the range would not fit the memory left. The storage library's memory is charged for the
    /// deleted keys. An inconsistent byte count, sink position or record is `StoreCorrupted`.
    pub(crate) fn stage_old_events_deletion(
        &mut self,
        keep: Ceiling,
        cap: DeleteCap<'_>,
        last: Option<TxId>,
        saved_before: Option<i64>,
        holds: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        if self.streaming() && self.deleting_old_events.is_some() {
            self.put_part(false)?;
        }
        let (window, most, mut resume, mut earliest) = match cap {
            DeleteCap::Events(n) => (n.max(DELETE_BATCH_KEYS), n, None, None),
            DeleteCap::Batch {
                keys,
                resume,
                earliest,
            } => (keys, keys, Some(resume), earliest),
        };
        let mut deleting = self.deleting_old_events.take();
        let damaged = || {
            self.base
                .damaged("saved events take a number of bytes their count cannot hold")
        };
        let mut retained = self
            .base
            .saved_event_bytes()?
            .checked_add(self.new_event_bytes())
            .and_then(|n| n.checked_sub(self.erased_event_bytes))
            .and_then(|n| n.checked_sub(deleting.as_ref().map_or(0, |d| d.bytes)))
            .ok_or_else(damaged)?;
        let keep = keep.bytes().unwrap_or(u64::MAX);
        let next = resume.as_mut().and_then(|at| at.take());
        if retained <= keep && saved_before.is_none() || most == 0 {
            self.deleting_old_events = deleting;
            return Ok(false);
        }
        let before_own = TxId(self.commit_number().0 - 1);
        let through = last.unwrap_or(before_own).min(before_own);
        let (from, mut protected) = match (deleting.as_ref(), next) {
            (Some(d), _) => (d.last.following(), d.protected),
            (_, Some(next)) => next,
            _ => (self.base.oldest_event_mark()?, None),
        };
        if from.commit() > through {
            self.deleting_old_events = deleting;
            return Ok(false);
        }
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        let mut layer_lease = self.reserved.split(0);
        let mut layer = CommitLayer::default();
        let (mut age, mut next) = (None, None);
        let (mut count, mut left) = (0, window);
        let range = (Included(from), Included(EventId::new(through, u32::MAX)));
        self.base.events_oldest_first(range, &mut |id, value| {
            // A staged tombstone's payload has already come off the byte count.
            let value = if self.erased_event_bytes != 0 && self.vectors.contains_key(&key(id)) {
                &[ERASED][..]
            } else {
                value
            };
            let record = self.base.read_event(value)?;
            let summary = match record {
                StoredEvent::Kept(record) => record.commit_layer(),
                StoredEvent::Erased => None,
            };
            let commit = id.commit();
            let fresh = if let Some(before) = saved_before.filter(|_| retained <= keep) {
                let at = match (age, summary) {
                    (Some((seen, at)), _) if seen == commit => at,
                    (_, Some((at, ..))) => at,
                    _ => {
                        self.base
                            .load_commit_layer(commit, &mut layer, &mut layer_lease)?;
                        layer.commit(commit).at()
                    }
                };
                age = Some((commit, at));
                at >= before
            } else {
                false
            };
            if fresh
                || summary.is_some() && protected == Some(commit)
                || sinks.event_is_held(self, id, record, holds)?
            {
                if let (Some((at, ..)), Some(min)) = (summary, earliest.as_deref_mut()) {
                    *min = (*min).min(at);
                }
                if let Some(d) = &mut deleting {
                    match d.kept_lease.room(&mut d.kept, usize::MAX) {
                        Err(Error::MemoryLimitExceeded { .. }) => {
                            next = Some((id, protected));
                            return Ok(false);
                        }
                        room => room?,
                    }
                    d.kept.push(id);
                }
                protected = Some(commit);
            } else {
                let room = sinks.staging_bytes(record) + delete_bill(count + 1);
                let drain = u64::from(!self.drain) * super::DRAIN_BYTES as u64;
                if count > 0 && room + drain > self.reserved.free() {
                    // The first deletion either makes progress or reports a memory refusal.
                    next = Some((id, protected));
                    return Ok(false);
                }
                let bill = event_bill(value);
                retained = retained.checked_sub(bill).ok_or_else(damaged)?;
                sinks.drop_deliveries(self, id, record, bill, true, None)?;
                let d = deleting.get_or_insert_with(|| DeletingOldEvents {
                    first: id,
                    last: id,
                    bytes: 0,
                    kept: Vec::new(),
                    kept_lease: sinks.held.split(0),
                    protected,
                });
                (d.last, d.protected) = (id, protected);
                d.bytes += bill;
                count += 1;
            }
            left -= 1;
            if left == 0 || count == most || retained <= keep && saved_before.is_none() {
                next = Some((id.following(), protected));
            }
            Ok(next.is_none())
        })?;
        if let Some(resume) = resume {
            *resume = next;
        } else {
            self.more_retention = next.is_some() && retained > keep;
        }
        drop(layer);
        drop(layer_lease);
        if let Some(d) = &mut deleting {
            d.kept.truncate(d.kept.partition_point(|id| *id < d.last));
            if d.kept.is_empty() {
                d.kept = Vec::new();
                d.kept_lease.shrink(d.kept_lease.bytes());
            }
        }
        if count > 0 {
            sinks.stage(self)?;
            self.write_room(delete_bill(count))?;
        }
        self.deleting_old_events = deleting;
        Ok(count > 0)
    }

    /// Drops the oldest deliveries `sink` is owed down to `limit` bytes. Pending records
    /// precede the sink's next position. Earlier writes in this change set can add either.
    pub(crate) fn drop_oldest_deliveries(&mut self, sink: &str, limit: u64) -> Result<()> {
        let mut sinks = SinkChanges::new(self.reserved.split(0));
        let damaged = || self.damaged("inconsistent sink position");
        let position = self.staged_position(sink)?.ok_or_else(damaged)?;
        let over = |batch: &SinkChanges| {
            batch.positions.get(sink).unwrap_or(&position).waiting_bytes > limit
        };
        if !over(&sinks) {
            return Ok(());
        }
        let overflow = Some((sink, limit));
        let mut each = |id, value: &[u8]| {
            if over(&sinks) {
                let record = self.base.read_event(value)?;
                sinks.drop_deliveries(self, id, record, event_bill(value), true, overflow)?;
            }
            Ok(over(&sinks))
        };
        // Merge pending keys by event, visiting each event once. The gap between a failed
        // delivery and the sink's cursor can be arbitrarily long.
        let prefix = Key(pending_prefix(sink));
        let mut staged = self
            .vectors
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.0.starts_with(&prefix.0))
            .filter_map(|(key, value)| value.as_ref().map(|_| key))
            .map(|key| pending_id(sink, &key.0).map(|id| id.event))
            .peekable();
        let mut seen = None;
        let mut pending = |event| {
            if seen == Some(event) {
                return Ok(true);
            }
            seen = Some(event);
            self.staged_or_stored(&key(event), None, |value| each(event, value))
                .map(|more| more.unwrap_or(true))
        };
        let mut more = true;
        self.base.pending_deliveries(sink, None, &mut |id, _| {
            while let Some(event) = staged.peek() {
                let event = event.ok_or_else(damaged)?;
                if event > id.event {
                    break;
                }
                staged.next();
                if !pending(event)? {
                    more = false;
                    return Ok(false);
                }
            }
            more = pending(id.event)?;
            Ok(more)
        })?;
        for event in staged {
            if !more {
                break;
            }
            more = pending(event.ok_or_else(damaged)?)?;
        }
        let from = position.next;
        if more {
            self.base
                .events_oldest_first((Included(from), Unbounded), &mut |id, value| {
                    self.staged_or_stored(&key(id), Some(value), |value| each(id, value))
                        .map(|more| more.unwrap_or(true))
                })?;
        }
        let end = Key(vec![EVENT + 1]);
        let own = EventId::new(self.commit_number(), 0).max(from);
        for (event_key, value) in self.vectors.range(key(own)..end) {
            if let Some(value) = value
                && !each(event_id(&event_key.0).ok_or_else(damaged)?, value)?
            {
                break;
            }
        }
        if over(&sinks) {
            return Err(damaged());
        }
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
    held: Lease,
}

impl SinkChanges {
    /// What a staged record of a sink's takes, with its two entries in the undo list.
    const STAGED: u64 = STAGED_BYTES + 2 * 64 + 2 * size_of::<(super::Undo, u64)>() as u64;

    fn new(held: Lease) -> Self {
        Self {
            positions: BTreeMap::new(),
            pending: Vec::new(),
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
            self.positions.get_mut(sink).unwrap().next = id.following();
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
