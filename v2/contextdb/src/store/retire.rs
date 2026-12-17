//! Removes the oldest saved events, to keep the log within `EVENT_LOG_MAX` or to free room at
//! the disk limit. `PURGE` and `DROP TABLE` instead replace each row event they reach with a
//! one-byte tombstone, keeping its id. When a write is refused for room, this works out whether
//! removing saved events could make it fit. The events themselves are in `events.rs`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included};

use super::events::{
    ERASED, EVENT_KEY_BYTES, EventRoute, StoredEvent, event_bill, key, read_event,
};
use super::sinks::{PendingId, SinkPosition};
use super::{ChangeSet, Read as _, STAGED_BYTES, TableId};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Error, MIB, Result, TxId};

// Retired: the oldest saved events are chosen to go, and what removing them takes.

/// The most bytes of saved events `data` keeps (counted as `EVENT_BYTES` counts them); the
/// oldest are retired past it. A guesstimate: months of commits of a busy store.
pub(crate) const EVENT_LOG_MAX: u64 = 64 * MIB;
/// The most saved events one commit retires before a write, or in a setting's commit: each
/// adds at most a page number to the storage library's list of freed pages, so the memory a
/// batch takes is bounded however large its events. A guesstimate; one at the least.
pub(crate) const RETIRE_BATCH_KEYS: u64 = 64;
/// The most saved events one commit retires to make room for a write at the disk limit: as
/// many as keep the storage library's list of freed pages within the 8,192 that `DRAIN_BYTES`
/// already charges (see [`retire_bill`]). Some 1,900 of the smallest events fill about 19
/// pages, more than the room a write is given.
pub(crate) const RETIRE_ROOM_KEYS: u64 = (8_192 - 4_095 - 2 * TREE_DEPTH) / 2;
/// How many saved events one retirement may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetireCap {
    /// At most this many.
    Events(u64),
    /// As many as bring the events kept down to their byte target.
    Unlimited,
}

impl RetireCap {
    /// Whether `count` retired events is all this cap allows.
    const fn reached(self, count: u64) -> bool {
        matches!(self, Self::Events(most) if count == most)
    }
}

/// The storage library's page number in memory: two `u32` and a `u8`, aligned to four bytes.
const PAGE_NUMBER: u64 = 12;
/// The storage library's deepest tree (its `MAX_BTREE_DEPTH`), whose path a removal rewrites.
const TREE_DEPTH: u64 = 128;

/// The memory the storage library takes to remove `keys` saved events, worked out from how it
/// keeps freed pages.
///
/// Removing the events frees at most `freed_pages` pages: a leaf and a branch for each key,
/// plus the two paths from the root to the ends of the range. The library notes each freed
/// page's number in a list of its own. That list doubles as it grows, so it can hold room for
/// up to three times `freed_pages` numbers.
///
/// The transaction also keeps one shared list of freed pages. It is written out each time it
/// reaches 4,096, so it holds at most 4,095 between writes, and `DRAIN_BYTES` already charges
/// room for 8,192. Only when the pending pages, 4,095 plus `freed_pages`, are more than that
/// does the shared list grow, to the next power of two, and that growth is charged here too.
pub(crate) const fn retire_bill(keys: u64) -> u64 {
    let freed_pages = 2 * keys + 2 * TREE_DEPTH;
    let total_pending_pages = 4_095 + freed_pages;
    let shared = if total_pending_pages > 8_192 {
        total_pending_pages.next_power_of_two()
    } else {
        0
    };
    PAGE_NUMBER * (3 * freed_pages + shared)
}

/// The bytes of saved events whose retirement frees at least `pages` pages. A leaf holds at
/// most a page of them, and the two leaves at the ends of the range removed may keep some of
/// theirs, so two more pages' worth are counted.
pub(crate) const fn events_filling(pages: u64) -> u64 {
    (pages + 2) * super::PAGE_BYTES
}

/// The saved events a commit retires: the first and the last, and the retired bytes of all of
/// them.
pub(super) struct Retiring {
    pub(super) first: EventId,
    pub(super) last: EventId,
    pub(super) bytes: u64,
}

impl ChangeSet {
    /// Retires the oldest saved events, one at a time, until the retained events take at most
    /// `keep` bytes or `cap` is reached. Answers whether any event was retired.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`refused` reads `first()`, the moment the write
    /// began, because only events saved before the write can be retired for it.)
    ///
    /// It never retires this commit's own events, nor any event of a commit after `last` when
    /// `last` is given. For each event it retires, a sink still owed it loses its pending record,
    /// has it taken off `waiting`, and gets `missed_before`, in this same commit. A sink that had
    /// finished it, or that no route of it names, is left alone. A batch ends early when the
    /// sinks' records would not fit the memory left. The retired events form one range, which
    /// the commit removes whole; the storage library's memory for that removal is charged
    /// first. The retained bytes start from the store's count. A count too large to add this
    /// commit's events to, an event that takes more bytes than the count still has, or a record
    /// that cannot be read is damage, refused as `StoreCorrupted`.
    pub(crate) fn stage_event_retirement(
        &mut self,
        keep: u64,
        cap: RetireCap,
        last: Option<TxId>,
    ) -> Result<bool> {
        let held = self.reserved.split(0);
        let Some(chosen) = self.choose_retirement((keep, cap, last), held)? else {
            return Ok(false);
        };
        chosen.sinks.stage(self)?;
        self.write_room(retire_bill(chosen.count))?;
        let first = self
            .retiring
            .as_ref()
            .map_or(chosen.first, |retiring| retiring.first);
        self.retiring = Some(Retiring {
            first,
            last: chosen.last,
            bytes: chosen.bytes,
        });
        Ok(true)
    }

    /// Selects the oldest events to remove. Collects the updated sink positions and the pending
    /// records to delete, charging both collections to `held`. Stages nothing: the caller does.
    fn choose_retirement(
        &self,
        (keep, cap, last): (u64, RetireCap, Option<TxId>),
        held: Lease,
    ) -> Result<Option<Chosen>> {
        let damaged = || {
            self.base
                .damaged("saved events take a number of bytes their count cannot hold")
        };
        let counted = (self.base.saved_event_bytes()?)
            .checked_add(self.new_event_bytes())
            .and_then(|counted| counted.checked_sub(self.erased_event_bytes))
            .ok_or_else(damaged)?;
        // An earlier call in this commit may have retired events already: carry on after them.
        let (range_start, retired_so_far) = match &self.retiring {
            Some(retiring) => (Excluded(retiring.last), retiring.bytes),
            None => (Included(self.base.oldest_event_mark()?), 0),
        };
        let before_own = TxId(self.commit_number().0 - 1);
        let through = last.map_or(before_own, |last| last.min(before_own));
        let range_end = Included(EventId::new(through, u32::MAX));
        let mut retained = counted.checked_sub(retired_so_far).ok_or_else(damaged)?;
        let (mut bytes, mut count) = (retired_so_far, 0);
        let (mut first, mut newest) = (None, None);
        // The sinks' changes are collected during the walk and staged only once it has chosen
        // which events go.
        let mut sinks = Owed::new(held);
        let room = self.reserved.free();
        self.base
            .events_oldest_first((range_start, range_end), &mut |id, value| {
                if retained <= keep || cap.reached(count) {
                    return Ok(false);
                }
                // An event this commit erased is counted at its staged tombstone's size:
                // `erased_event_bytes` already took its payload off the count.
                let value = match self.vectors.get(&key(id)) {
                    Some(Some(staged)) => staged.as_slice(),
                    _ => value,
                };
                let record = read_event(value)
                    .ok_or_else(|| self.base.damaged("an invalid event record"))?;
                if count > 0 && sinks.staging() + Owed::most(record) > room {
                    // The sinks' records would not fit: the batch ends before this event. The
                    // first event is always taken, so a batch whose first event's records do not
                    // fit is refused for memory when they are staged, never answered as nothing
                    // to delete.
                    return Ok(false);
                }
                sinks.lose_to_retirement(self, id, record)?;
                let bill = event_bill(value);
                retained = retained.checked_sub(bill).ok_or_else(damaged)?;
                bytes += bill;
                count += 1;
                first = first.or(Some(id));
                newest = Some(id);
                Ok(true)
            })?;
        Ok(first.zip(newest).map(|(first, last)| Chosen {
            first,
            last,
            bytes,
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
    /// no longer takes. A removal for room later in this commit counts the event at its erased
    /// size.
    pub(crate) fn erase_event(&mut self, id: EventId) -> Result<()> {
        let at = key(id);
        let mut sinks = Owed::new(self.reserved.split(0));
        // The record is read where it is, staged or stored, and not copied.
        let bill = match self.vectors.get(&at) {
            Some(Some(staged)) => self.lose_to_erasure(id, staged, &mut sinks)?,
            Some(None) => None,
            None => {
                let mut bill = None;
                let range = (Included(at.0.as_slice()), Included(at.0.as_slice()));
                self.base.runtime_records(range, &mut |_, stored| {
                    bill = self.lose_to_erasure(id, stored, &mut sinks)?;
                    Ok(false)
                })?;
                bill
            }
        };
        let Some(bill) = bill else {
            return Ok(());
        };
        sinks.stage(self)?;
        let bytes = self.counted(&at, 1)?;
        self.stage_record(at, Some(vec![ERASED]), bytes)?;
        self.erased_event_bytes += bill - (EVENT_KEY_BYTES + 1);
        Ok(())
    }

    /// What erasing the saved event `stored` takes from the sinks, collected in `sinks`, and its
    /// bytes as `EVENT_BYTES` counts them; `None` when it is erased already.
    fn lose_to_erasure(&self, id: EventId, stored: &[u8], sinks: &mut Owed) -> Result<Option<u64>> {
        match read_event(stored) {
            None => Err(self.base.damaged("an invalid event record")),
            Some(StoredEvent::Erased) => Ok(None),
            Some(record) => {
                sinks.lose(self, id, record, |_| {})?;
                Ok(Some(event_bill(stored)))
            }
        }
    }
}

/// The first and last event selected in this batch and how many there are, the bytes retired so
/// far in this commit (earlier batches included), and the sink updates for this batch.
struct Chosen {
    first: EventId,
    last: EventId,
    bytes: u64,
    count: u64,
    sinks: Owed,
}

/// The sink positions and pending records that change when events are removed or erased,
/// collected before they are staged. The memory of both lists is charged as they grow.
struct Owed {
    places: BTreeMap<String, Place>,
    gone: Vec<(String, EventId, String)>,
    held: Lease,
}

/// A sink's position as it was read, or as the removal changed it. Only a changed one is staged.
enum Place {
    Read(SinkPosition),
    Changed(SinkPosition),
}

impl Place {
    fn position(&self) -> &SinkPosition {
        match self {
            Self::Read(position) | Self::Changed(position) => position,
        }
    }

    /// The position to change, marked so it is staged with the other sink updates.
    fn change(&mut self) -> &mut SinkPosition {
        if let Self::Read(position) = *self {
            *self = Self::Changed(position);
        }
        match self {
            Self::Read(position) | Self::Changed(position) => position,
        }
    }
}

impl Owed {
    /// What a staged record of a sink's takes, with its two entries in the undo list.
    const STAGED: u64 = STAGED_BYTES + 2 * 64 + 2 * size_of::<(super::Undo, u64)>() as u64;

    fn new(held: Lease) -> Self {
        Self {
            places: BTreeMap::new(),
            gone: Vec::new(),
            held,
        }
    }

    /// The memory needed to stage the positions and pending removals collected so far.
    fn staging(&self) -> u64 {
        let records = self.places.len() + self.gone.len();
        records as u64 * Self::STAGED + self.held.bytes()
    }

    /// The most memory the sinks' records of the saved event `record` can add, staged.
    fn most(record: StoredEvent<'_>) -> u64 {
        let StoredEvent::Kept(record) = record else {
            return 0;
        };
        let routes = record
            .row_header()
            .into_iter()
            .flat_map(|header| header.routes());
        let each = |route: EventRoute<'_>| 2 * Self::STAGED + 2 * route.sink.len() as u64;
        routes
            .map(|route| each(route) + route.route.len() as u64 + 160)
            .sum()
    }

    /// Event `id` is removed for room. Each sink still owed it waits for one less, loses its
    /// pending record of it, and has `missed_before` moved past it.
    fn lose_to_retirement(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
    ) -> Result<()> {
        self.lose(changes, id, record, |position| {
            let after = id.following();
            position.missed_before = Some(position.missed_before.map_or(after, |m| m.max(after)));
        })
    }

    /// For each delivery of event `id` a sink has not finished, takes it off the sink's
    /// `waiting`, notes its pending record for removal, and applies `also` to the position.
    fn lose(
        &mut self,
        changes: &ChangeSet,
        id: EventId,
        record: StoredEvent<'_>,
        also: impl Fn(&mut SinkPosition),
    ) -> Result<()> {
        let StoredEvent::Kept(record) = record else {
            return Ok(());
        };
        let Some(header) = record.row_header() else {
            return Ok(());
        };
        for route in header.routes() {
            let place = match self.places.get_mut(route.sink) {
                Some(place) => place,
                None => {
                    let Some(position) = changes.staged_position(route.sink)? else {
                        continue;
                    };
                    self.held.grow(route.sink.len() as u64 + 96)?;
                    let entry = self.places.entry(route.sink.to_owned());
                    entry.or_insert(Place::Read(position))
                }
            };
            let pending_id = PendingId {
                sink: route.sink,
                event: id,
                route: route.route,
            };
            let is_pending = changes.staged_pending(pending_id)?.is_some();
            if !is_pending && id < place.position().next {
                // Finished: nothing changes for this sink.
                continue;
            }
            let position = place.change();
            position.waiting = position.waiting.saturating_sub(1);
            also(position);
            if is_pending {
                self.held
                    .grow((route.sink.len() + route.route.len()) as u64 + 64)?;
                self.held.room(&mut self.gone, usize::MAX)?;
                let names = (route.sink.to_owned(), route.route.to_owned());
                self.gone.push((names.0, id, names.1));
            }
        }
        Ok(())
    }

    /// Stages the pending removals and the changed positions.
    fn stage(self, changes: &mut ChangeSet) -> Result<()> {
        for (sink, event, route) in &self.gone {
            let id = PendingId {
                sink,
                event: *event,
                route,
            };
            changes.remove_pending(id)?;
        }
        for (sink, place) in &self.places {
            if let Place::Changed(position) = place {
                changes.put_sink_position(sink, position)?;
            }
        }
        Ok(())
    }
}

// A write refused for room: what the saved events can do for it.

/// The hint of a write refused for room that retiring every saved event cannot make fit.
pub(crate) const NEVER_FITS: &str =
    "the write needs more room than retiring every saved event makes; raise the disk limit";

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
