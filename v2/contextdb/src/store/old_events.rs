//! Deletes the oldest saved events, to keep the log within `EVENT_LOG_MAX` or to free room at
//! the disk limit. `PURGE` and `DROP TABLE` instead replace each row event they reach with a
//! one-byte tombstone, keeping its id. When a write is refused for room, this works out whether
//! deleting saved events could make it fit. The events themselves are in `events.rs`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included};

use super::events::{ERASED, EVENT_KEY_BYTES, EventRoute, StoredEvent, event_bill, key};
use super::sinks::{OwnedPendingId, PendingId, SinkPosition};
use super::{ChangeSet, Read as _, STAGED_BYTES, TableId};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Error, MIB, Result, TxId};

// Deleting old events: the oldest saved events are chosen to go, and what deleting them takes.

/// The most bytes of saved events `data` keeps (counted as `EVENT_BYTES` counts them); the
/// oldest are deleted past it. A guesstimate: months of commits of a busy store.
pub(crate) const EVENT_LOG_MAX: u64 = 64 * MIB;
/// The most saved events one commit deletes before a write, or in a setting's commit: each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch takes is bounded however large its events. A guesstimate; one at the least.
pub(crate) const DELETE_BATCH_KEYS: u64 = 64;
/// The most saved events one commit deletes to make room for a write at the disk limit: as
/// many as keep the storage library's list of freed pages within the 8,192 that `DRAIN_BYTES`
/// already charges (see [`delete_bill`]). Some 1,900 of the smallest events fill about 19
/// pages, more than the room a write is given.
pub(crate) const DELETE_ROOM_KEYS: u64 = (8_192 - 4_095 - 2 * TREE_DEPTH) / 2;
/// How many saved events one commit may delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteCap {
    /// At most this many.
    Events(u64),
    /// As many as bring the events kept down to their byte target.
    Unlimited,
}

impl DeleteCap {
    /// Whether `count` deleted events is all this cap allows.
    const fn reached(self, count: u64) -> bool {
        matches!(self, Self::Events(most) if count == most)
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

/// The oldest saved events a commit deletes: the first and the last, and the deleted bytes of
/// all of them.
pub(super) struct DeletingOldEvents {
    pub(super) first: EventId,
    pub(super) last: EventId,
    pub(super) bytes: u64,
}

impl ChangeSet {
    /// Deletes the oldest saved events, one at a time, until the retained events take at most
    /// `keep` bytes or `cap` is reached. Answers whether any event was deleted.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`record_write_shortfall` reads `first()`, the
    /// moment the write began, because only events saved before the write can be deleted for it.)
    ///
    /// It never deletes this commit's own events, nor any event of a commit after `last` when
    /// `last` is given. For each event it deletes, a sink still owed it loses its pending record,
    /// has it taken off `waiting`, and gets `missed_before`, in this same commit. A sink that had
    /// finished it, or that no route of it names, is left alone. A batch ends early when the
    /// sinks' records would not fit the memory left. The deleted events form one range, which
    /// the commit deletes whole; the storage library's memory for that deletion is charged
    /// first. The retained bytes start from the store's count. A count too large to add this
    /// commit's events to, an event that takes more bytes than the count still has, a sink owed
    /// a delivery that counts nothing waiting, or a record that cannot be read is damage,
    /// refused as `StoreCorrupted`.
    pub(crate) fn stage_old_events_deletion(
        &mut self,
        keep: u64,
        cap: DeleteCap,
        last: Option<TxId>,
    ) -> Result<bool> {
        let held = self.reserved.split(0);
        let Some(chosen) = self.choose_old_events((keep, cap, last), held)? else {
            return Ok(false);
        };
        chosen.sinks.stage(self)?;
        self.write_room(delete_bill(chosen.count))?;
        let first = self
            .deleting_old_events
            .as_ref()
            .map_or(chosen.first, |deleting| deleting.first);
        self.deleting_old_events = Some(DeletingOldEvents {
            first,
            last: chosen.last,
            bytes: chosen.bytes,
        });
        Ok(true)
    }

    /// Selects the oldest events to delete. Collects the updated sink positions and the pending
    /// records to delete, charging both collections to `held`. Stages nothing: the caller does.
    fn choose_old_events(
        &self,
        (keep, cap, last): (u64, DeleteCap, Option<TxId>),
        held: Lease,
    ) -> Result<Option<OldestBatch>> {
        let damaged = || {
            self.base
                .damaged("saved events take a number of bytes their count cannot hold")
        };
        let counted = (self.base.saved_event_bytes()?)
            .checked_add(self.new_event_bytes())
            .and_then(|counted| counted.checked_sub(self.erased_event_bytes))
            .ok_or_else(damaged)?;
        // An earlier call in this commit may have deleted events already: carry on after them.
        let (range_start, deleted_so_far) = match &self.deleting_old_events {
            Some(deleting) => (Excluded(deleting.last), deleting.bytes),
            None => (Included(self.base.oldest_event_mark()?), 0),
        };
        let before_own = TxId(self.commit_number().0 - 1);
        let through = last.map_or(before_own, |last| last.min(before_own));
        let range_end = Included(EventId::new(through, u32::MAX));
        let mut retained = counted.checked_sub(deleted_so_far).ok_or_else(damaged)?;
        let mut count = 0;
        let (mut first, mut newest) = (None, None);
        // The sinks' changes are collected during the walk and staged only once it has chosen
        // which events go.
        let mut sinks = SinkChanges::new(held);
        let room = self.reserved.free();
        self.base
            .events_oldest_first((range_start, range_end), &mut |id, value| {
                if retained <= keep || cap.reached(count) {
                    return Ok(false);
                }
                // An event this commit erased is counted at its staged tombstone's size:
                // `erased_event_bytes` already took its payload off the count.
                self.staged_or_stored(&key(id), Some(value), |value| {
                    let record = self.base.read_event(value)?;
                    if count > 0
                        && sinks.staging_bytes() + SinkChanges::most_staging_bytes(record) > room
                    {
                        // The sinks' records would not fit: the batch ends before this event. The
                        // first event is always taken, so a batch whose first event's records do not
                        // fit is refused for memory when they are staged, never answered as nothing
                        // to delete.
                        return Ok(false);
                    }
                    sinks.drop_deliveries_of_old_event(self, id, record)?;
                    retained = retained
                        .checked_sub(event_bill(value))
                        .ok_or_else(damaged)?;
                    count += 1;
                    first = first.or(Some(id));
                    newest = Some(id);
                    Ok(true)
                })?
                .ok_or_else(|| {
                    self.base
                        .damaged("a saved event staged for deletion before old-event removal")
                })
            })?;
        Ok(first.zip(newest).map(|(first, last)| OldestBatch {
            first,
            last,
            bytes: counted - retained,
            count,
            sinks,
        }))
    }

    /// The tables this change set drops whole.
    pub(crate) fn dropped_tables(&self) -> Vec<TableId> {
        let dropped = self.dropped.iter().filter_map(|dropped| match dropped {
            super::Dropped::Rows(table) => Some(*table),
            _ => None,
        });
        dropped.collect()
    }

    /// Erases one row event: its values, its slices and its pending deliveries. Sinks still owed
    /// it wait for one less, with no `missed_before`. `EVENT_BYTES` loses what the erased record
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
                self.drop_deliveries_of_erased(id, bytes, &mut sinks)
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

    /// What erasing the saved event `stored` takes from the sinks, collected in `sinks`, and its
    /// bytes as `EVENT_BYTES` counts them; `None` when it is erased already.
    fn drop_deliveries_of_erased(
        &self,
        id: EventId,
        stored: &[u8],
        sinks: &mut SinkChanges,
    ) -> Result<Option<u64>> {
        match self.base.read_event(stored)? {
            StoredEvent::Erased => Ok(None),
            record => {
                sinks.drop_deliveries(self, id, record, |_| {})?;
                Ok(Some(event_bill(stored)))
            }
        }
    }
}

/// The first and last event selected in this batch and how many there are, the bytes deleted so
/// far in this commit (earlier batches included), and the sink updates for this batch.
struct OldestBatch {
    first: EventId,
    last: EventId,
    bytes: u64,
    count: u64,
    sinks: SinkChanges,
}

/// The sink positions and pending records that change when events are deleted or erased,
/// collected before they are staged. The memory of both lists is charged as they grow.
struct SinkChanges {
    positions: BTreeMap<String, PositionDraft>,
    gone: Vec<OwnedPendingId>,
    held: Lease,
}

/// A sink's position as it was read, or as the deletion changed it. Only a changed one is staged.
enum PositionDraft {
    Read(SinkPosition),
    Changed(SinkPosition),
}

impl PositionDraft {
    fn position(&self) -> &SinkPosition {
        match self {
            Self::Read(position) | Self::Changed(position) => position,
        }
    }

    /// The position to change, marked so it is staged with the other sink updates.
    fn edit(&mut self) -> &mut SinkPosition {
        if let Self::Read(position) = *self {
            *self = Self::Changed(position);
        }
        match self {
            Self::Read(position) | Self::Changed(position) => position,
        }
    }
}

impl SinkChanges {
    /// What a staged record of a sink's takes, with its two entries in the undo list.
    const STAGED: u64 = STAGED_BYTES + 2 * 64 + 2 * size_of::<(super::Undo, u64)>() as u64;

    fn new(held: Lease) -> Self {
        Self {
            positions: BTreeMap::new(),
            gone: Vec::new(),
            held,
        }
    }

    /// The memory needed to stage the positions and pending removals collected so far.
    fn staging_bytes(&self) -> u64 {
        let records = self.positions.len() + self.gone.len();
        records as u64 * Self::STAGED + self.held.bytes()
    }

    /// The most memory the sinks' records of the saved event `record` can add, staged.
    fn most_staging_bytes(record: StoredEvent<'_>) -> u64 {
        let StoredEvent::Kept(record) = record else {
            return 0;
        };
        let routes = record.routes();
        let each = |route: EventRoute<'_>| 2 * Self::STAGED + 2 * route.sink.len() as u64;
        routes
            .map(|route| each(route) + route.route.len() as u64 + 160)
            .sum()
    }

    /// Event `id` is deleted as one of the oldest. Each sink still owed it waits for one less,
    /// loses its pending record of it, and has `missed_before` moved past it.
    fn drop_deliveries_of_old_event(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
    ) -> Result<()> {
        self.drop_deliveries(changes, id, record, |position| {
            let after = id.following();
            position.missed_before = Some(position.missed_before.map_or(after, |m| m.max(after)));
        })
    }

    /// For each delivery of event `id` a sink has not finished, takes it off the sink's
    /// `waiting`, notes its pending record for removal, and applies `also` to the position. A
    /// sink that no longer has a position was dropped and is skipped; one owed the delivery
    /// that counts nothing waiting is damage.
    fn drop_deliveries(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        also: impl Fn(&mut SinkPosition),
    ) -> Result<()> {
        let StoredEvent::Kept(record) = record else {
            return Ok(());
        };
        for route in record.routes() {
            let draft = match self.positions.get_mut(route.sink) {
                Some(draft) => draft,
                None => {
                    let Some(position) = changes.staged_position(route.sink)? else {
                        continue;
                    };
                    self.held.grow(route.sink.len() as u64 + 96)?;
                    let entry = self.positions.entry(route.sink.to_owned());
                    entry.or_insert(PositionDraft::Read(position))
                }
            };
            let pending_id = PendingId {
                sink: route.sink,
                event: id,
                route: route.route,
            };
            let is_pending = changes.staged_pending(pending_id)?.is_some();
            if !is_pending && id < draft.position().next {
                // Finished: nothing changes for this sink.
                continue;
            }
            let position = draft.edit();
            position.waiting = (position.waiting.checked_sub(1))
                .ok_or_else(|| changes.base().damaged("inconsistent sink position"))?;
            also(position);
            if is_pending {
                self.held
                    .grow((route.sink.len() + route.route.len()) as u64 + 64)?;
                self.held.room(&mut self.gone, usize::MAX)?;
                self.gone.push(pending_id.owned());
            }
        }
        Ok(())
    }

    /// Stages the pending removals and the changed positions.
    fn stage(self, changes: &mut ChangeSet) -> Result<()> {
        for id in &self.gone {
            changes.remove_pending(id.borrowed())?;
        }
        for (sink, draft) in &self.positions {
            if let PositionDraft::Changed(position) = draft {
                changes.put_sink_position(sink, position)?;
            }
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
    /// saved events can do about it; `classify_shortfall` says which. A failure to read the
    /// store while finding out is returned in place of the refusal.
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
        let pages = Pages {
            unwritten: unwritten_pages,
            staged: 2 * staged.div_ceil(super::PAGE_BYTES),
            events: 2 * event_bytes.div_ceil(super::PAGE_BYTES) + 1,
        };
        match classify_shortfall(readers_hold, pages) {
            Shortfall::Readers => *hint = super::READERS,
            Shortfall::NeverFits => *hint = NEVER_FITS,
            Shortfall::MissingPages(pages) => self.missing_pages = Some(pages),
        }
        error
    }
}

/// The pages a refused write left unwritten and staged, and the most pages the saved events can
/// take: their leaves are at least half full, so twice the pages of their bytes, plus one branch.
struct Pages {
    unwritten: u64,
    staged: u64,
    events: u64,
}

/// What deleting saved events can do for a write refused for room.
#[derive(Debug, PartialEq, Eq)]
enum Shortfall {
    /// A reader holds back freed pages: the hint names that reader.
    Readers,
    /// The value left unwritten needs more pages than every saved event takes.
    NeverFits,
    /// Deleting events can help: the pages of the value left unwritten, or of the bytes the
    /// write staged, whichever is more.
    MissingPages(NonZeroU64),
}

fn classify_shortfall(readers_hold: bool, pages: Pages) -> Shortfall {
    if readers_hold {
        Shortfall::Readers
    } else if pages.unwritten > pages.events {
        Shortfall::NeverFits
    } else {
        let pages = pages.unwritten.max(pages.staged);
        Shortfall::MissingPages(NonZeroU64::new(pages).unwrap_or(NonZeroU64::MIN))
    }
}
