//! How far each sink has got in the saved events, and the deliveries it is still owed.
//! A sink stands at one event and route until delivery finishes. A pending record keeps
//! its attempts, or marks another route of the same event skipped by the administrator.
//!
//! Both records are in `VECTORS` under the byte `SINK_POS` (14). A sink's position is under `P` and
//! its name. A pending delivery is under `Q`, the length of the sink's name in four big-endian
//! bytes, the name, the event's commit and index, big-endian, and the route's name, so a sink's
//! pending deliveries are in event order and then route order. Every number of a value is
//! little-endian.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::ReadableTable as _;

use super::disk::SINK_POS;
use super::{ChangeSet, Key, Read as _, View, staged_bytes};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Result, TxId};

const POSITION: u8 = b'P';
const POSITION_PREFIX: [u8; 2] = [SINK_POS, POSITION];
const PENDING: u8 = b'Q';
const PENDING_HEADER: usize = 2 + size_of::<u32>();
const EVENT_KEY_BYTES: usize = size_of::<u64>() + size_of::<u32>();
/// Fixed fields, followed by the first 64 bytes at most of the last skip reason.
const FIXED: usize = 74;
pub(super) const POSITION_BYTES: usize = FIXED + 64;
/// The bytes of a pending delivery: its attempts (8) and its state (1).
const PENDING_BYTES: usize = 9;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SinkOffset {
    event: EventId,
    route: u32,
}

pub(crate) enum DoneBy {
    Success,
    Skip(String),
    Function,
    NotVisible,
    RowGone,
    SkipEvent,
    Overflow,
}

/// One for each sink, made with the first event saved for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SinkPosition {
    offset: SinkOffset,
    pub(crate) failures_in_a_row: u32,
    pub(crate) suspended: bool,
    pub(crate) skipped: u64,
    reason: [u8; 64],
    length: u8,
    pub(crate) waiting: u64,
    /// The saved event bill of each delivery counted in `waiting`.
    pub(crate) waiting_bytes: u64,
    /// Deliveries the sink lost while they were still owed.
    pub(crate) missed_deliveries: u64,
    pub(crate) last_delivered_at_ms: Option<i64>,
    /// The mark just past the latest delivery the sink lost to retention or overflow.
    pub(crate) missed_before: Option<EventId>,
    pub(crate) last_failure: Option<DeliveryFailure>,
}

impl SinkPosition {
    /// The position of a sink no event was saved for yet: its first will be `next`.
    pub(crate) const fn new(next: EventId) -> Self {
        Self {
            offset: SinkOffset {
                event: next,
                route: 0,
            },
            failures_in_a_row: 0,
            suspended: false,
            skipped: 0,
            reason: [0; 64],
            length: 0,
            waiting: 0,
            waiting_bytes: 0,
            missed_deliveries: 0,
            last_delivered_at_ms: None,
            missed_before: None,
            last_failure: None,
        }
    }

    /// Appending deliveries can increase the two bills without moving the head.
    pub(crate) fn still_at(&self, mut before: Self) -> bool {
        before.waiting = self.waiting;
        before.waiting_bytes = self.waiting_bytes;
        before == *self
    }

    pub(crate) fn next(&self) -> EventId {
        self.offset.event
    }
    pub(crate) fn route(&self, event: EventId) -> u32 {
        if self.next() == event {
            self.offset.route
        } else {
            0
        }
    }
    pub(crate) fn seek(&mut self, to: EventId) {
        self.offset = SinkOffset {
            event: to,
            route: 0,
        };
    }
    pub(crate) fn reason(&self) -> Option<&str> {
        (self.length != 0)
            .then(|| std::str::from_utf8(&self.reason[..usize::from(self.length)]).unwrap())
    }
    pub(crate) fn clear_reason(&mut self) {
        self.length = 0;
        self.reason.fill(0);
    }
    pub(crate) fn done(
        &mut self,
        by: DoneBy,
        event: EventId,
        route: u32,
        bytes: u64,
        now: i64,
    ) -> Option<()> {
        self.settle(bytes)?;
        match by {
            DoneBy::Success | DoneBy::Function => {
                self.last_delivered_at_ms = Some(now);
                self.failures_in_a_row = 0;
            }
            DoneBy::Skip(reason) => {
                self.skipped = self.skipped.saturating_add(1);
                let mut end = reason.len().min(64);
                while !reason.is_char_boundary(end) {
                    end -= 1;
                }
                self.clear_reason();
                self.reason[..end].copy_from_slice(&reason.as_bytes()[..end]);
                self.length = end as u8;
            }
            DoneBy::Overflow | DoneBy::RowGone | DoneBy::SkipEvent => self.missed()?,
            DoneBy::NotVisible => {}
        }
        if route == 0 || self.waiting == 0 {
            self.seek(event.following());
        } else {
            self.offset = SinkOffset { event, route };
        }
        Some(())
    }

    /// Settles one owed delivery. A count that would fall below zero is damage.
    pub(crate) fn settle(&mut self, bytes: u64) -> Option<()> {
        let waiting = self.waiting.checked_sub(1)?;
        let waiting_bytes = self.waiting_bytes.checked_sub(bytes)?;
        (self.waiting, self.waiting_bytes) = (waiting, waiting_bytes);
        Some(())
    }

    /// Settles one owed delivery that the sink never got.
    pub(crate) fn settle_missed(&mut self, bytes: u64) -> Option<()> {
        self.settle(bytes)?;
        self.missed()
    }

    fn missed(&mut self) -> Option<()> {
        self.missed_deliveries = self.missed_deliveries.checked_add(1)?;
        Some(())
    }
}

/// Why a delivery did not finish. The sink's own text is not kept, since it can quote a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryFailure {
    Transient = 1,
    Uncertain = 2,
    Function = 3,
    Panicked = 4,
}
impl DeliveryFailure {
    fn from_code(code: u8) -> Option<Self> {
        use DeliveryFailure::*;
        [Transient, Uncertain, Function, Panicked]
            .into_iter()
            .find(|f| *f as u8 == code)
    }
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Uncertain => "uncertain",
            Self::Function => "function failed",
            Self::Panicked => "code panicked",
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PendingId<'a> {
    pub(crate) sink: &'a str,
    pub(crate) event: EventId,
    pub(crate) route: &'a str,
}

impl PendingId<'_> {
    /// The same delivery, holding its own names.
    pub(crate) fn owned(self) -> OwnedPendingId {
        OwnedPendingId {
            sink: self.sink.to_owned(),
            event: self.event,
            route: self.route.to_owned(),
        }
    }
}

/// [`PendingId`] holding its own names, for a delivery kept past the record it was read from.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OwnedPendingId {
    pub(crate) sink: String,
    pub(crate) event: EventId,
    pub(crate) route: String,
}

impl OwnedPendingId {
    pub(crate) fn borrowed(&self) -> PendingId<'_> {
        PendingId {
            sink: &self.sink,
            event: self.event,
            route: &self.route,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PendingDelivery {
    pub(crate) attempts: u64,
    pub(crate) state: PendingState,
}

impl PendingDelivery {
    /// A delivery no call has been made for yet.
    pub(crate) const FRESH: Self = Self {
        attempts: 0,
        state: PendingState::Idle,
    };

    /// Whether a delivery was tried or left in flight or uncertain.
    pub(crate) fn failed(self) -> bool {
        self.attempts > 0 || matches!(self.state, PendingState::InFlight | PendingState::Uncertain)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingState {
    /// No call in flight and none uncertain: waiting for a call or a retry.
    Idle,
    /// The sink's code was called and its answer is not saved yet.
    InFlight,
    /// An earlier call may have acted. It is tried again under the same id.
    Uncertain,
    Skipped,
}

fn position_key(sink: &str) -> Key {
    Key([POSITION_PREFIX.as_slice(), sink.as_bytes()].concat())
}

/// What every pending record of `sink` begins with.
fn pending_prefix(sink: &str, tail: usize) -> Vec<u8> {
    let mut header = [0; PENDING_HEADER];
    header[..2].copy_from_slice(&[SINK_POS, PENDING]);
    header[2..].copy_from_slice(&(sink.len() as u32).to_be_bytes());
    let mut key = Vec::with_capacity(PENDING_HEADER + sink.len() + tail);
    key.extend(header);
    key.extend(sink.as_bytes());
    key
}

fn pending_key_bytes(id: PendingId<'_>) -> usize {
    PENDING_HEADER + id.sink.len() + EVENT_KEY_BYTES + id.route.len()
}

fn pending_key(id: PendingId<'_>) -> Key {
    let (commit, index) = (id.event.commit().get(), id.event.index());
    let mut key = pending_prefix(id.sink, EVENT_KEY_BYTES + id.route.len());
    key.extend(commit.to_be_bytes());
    key.extend(index.to_be_bytes());
    key.extend(id.route.as_bytes());
    Key(key)
}

/// The pending delivery a key of `sink` names.
pub(super) fn pending_id<'k>(sink: &'k str, key: &'k [u8]) -> Option<PendingId<'k>> {
    let rest = key.get(PENDING_HEADER + sink.len()..)?;
    let (commit, rest) = rest.split_first_chunk::<8>()?;
    let (index, route) = rest.split_first_chunk::<4>()?;
    let index = u32::from_be_bytes(*index);
    let route = std::str::from_utf8(route).ok()?;
    (!sink.is_empty() && !route.is_empty() && index < u32::MAX).then_some(PendingId {
        sink,
        event: EventId::new(TxId(u64::from_be_bytes(*commit)), index),
        route,
    })
}

/// The range of pending keys for one sink in both the store and the staged map.
fn pending_range(sink: &str, after: Option<Key>) -> (Bound<Key>, Bound<Key>) {
    let prefix = Key(pending_prefix(sink, 0));
    let end = prefix.prefix_end().map_or(Unbounded, Excluded);
    (after.map_or(Included(prefix), Excluded), end)
}

fn decode_position(bytes: &[u8]) -> Option<SinkPosition> {
    let (bytes, text) = bytes.split_first_chunk::<FIXED>()?;
    std::str::from_utf8(text).ok()?;
    let mut reason = [0; 64];
    reason.get_mut(..text.len())?.copy_from_slice(text);
    let at = |from: usize| u64::from_le_bytes(bytes[from..from + 8].try_into().unwrap());
    let id = |from: usize| EventId::from_le_bytes(bytes[from..from + 12].try_into().unwrap());
    let flags = bytes[20];
    let next = id(0);
    let missed_before = (flags & 2 != 0).then(|| id(29));
    let waiting = at(12);
    let waiting_bytes = at(42);
    let invalid = |id: EventId| id.index() == u32::MAX;
    if flags > 15
        || invalid(next)
        || missed_before.is_some_and(invalid)
        || (waiting == 0) != (waiting_bytes == 0)
    {
        return None;
    }
    let failure = match flags & 4 {
        0 => None,
        _ => Some(DeliveryFailure::from_code(bytes[41])?),
    };
    Some(SinkPosition {
        offset: SinkOffset {
            event: next,
            route: u32::from_le_bytes(bytes[58..62].try_into().ok()?),
        },
        failures_in_a_row: u32::from_le_bytes(bytes[62..66].try_into().ok()?),
        suspended: flags & 8 != 0,
        skipped: at(66),
        reason,
        length: text.len() as u8,
        waiting,
        waiting_bytes,
        missed_deliveries: at(50),
        last_delivered_at_ms: (flags & 1 != 0).then(|| at(21) as i64),
        missed_before,
        last_failure: failure,
    })
}

fn decode_pending(bytes: &[u8]) -> Option<PendingDelivery> {
    let (attempts, state) = bytes.split_first_chunk::<8>()?;
    let state = match state {
        [0] => PendingState::Idle,
        [1] => PendingState::InFlight,
        [2] => PendingState::Uncertain,
        [3] => PendingState::Skipped,
        _ => return None,
    };
    let attempts = u64::from_le_bytes(*attempts);
    Some(PendingDelivery { attempts, state })
}

/// The sink, event and route a pending record's key names, its delivery, or `None` when the
/// record is not sound. Every record under `SINK_POS` is one of the two kinds.
pub(crate) fn read_record<'k>(key: &'k [u8], value: &[u8]) -> Option<SinkRecord<'k>> {
    let (kind, rest) = key.strip_prefix(&[SINK_POS])?.split_first()?;
    match *kind {
        POSITION => {
            let sink = std::str::from_utf8(rest)
                .ok()
                .filter(|name| !name.is_empty())?;
            Some(SinkRecord::Position(sink, decode_position(value)?))
        }
        PENDING => {
            let (length, rest) = rest.split_first_chunk::<4>()?;
            let sink = rest.get(..u32::from_be_bytes(*length) as usize)?;
            let id = pending_id(std::str::from_utf8(sink).ok()?, key)?;
            Some(SinkRecord::Pending(id, decode_pending(value)?))
        }
        _ => None,
    }
}

/// A record under `SINK_POS`, read in place.
pub(crate) enum SinkRecord<'k> {
    Position(&'k str, SinkPosition),
    Pending(PendingId<'k>, PendingDelivery),
}

impl View {
    /// `None` for a sink no event was saved for. SQL names fit in a stack key.
    pub(crate) fn sink_position(
        &self,
        sink: &str,
        lease: &mut Lease,
    ) -> Result<Option<SinkPosition>> {
        // SQL identifiers take at most 63 bytes. Longer internal names use the same key format.
        let mut stack_key = [0; POSITION_PREFIX.len() + 63];
        let key_bytes = POSITION_PREFIX.len() + sink.len();
        let mut key_held = lease.split(0);
        let heap_key;
        let key = if let Some(key) = stack_key.get_mut(..key_bytes) {
            let (prefix, name) = key.split_at_mut(POSITION_PREFIX.len());
            prefix.copy_from_slice(&POSITION_PREFIX);
            name.copy_from_slice(sink.as_bytes());
            &*key
        } else {
            key_held.grow(key_bytes as u64)?;
            heap_key = position_key(sink);
            heap_key.as_bytes()
        };
        let found = self.told(self.tables.vectors.get(key))?;
        found
            .map(|record| {
                decode_position(record.value())
                    .ok_or_else(|| self.damaged("an invalid sink record"))
            })
            .transpose()
    }

    /// The sink's pending deliveries, oldest first, until `each` answers false.
    pub(crate) fn pending_deliveries(
        &self,
        sink: &str,
        each: &mut dyn FnMut(PendingId<'_>, PendingDelivery) -> Result<bool>,
    ) -> Result<()> {
        let (from, end) = pending_range(sink, None);
        let range = (
            from.as_ref().map(Key::as_bytes),
            end.as_ref().map(Key::as_bytes),
        );
        self.runtime_records(range, &mut |key, value| {
            let bad = || self.damaged("an invalid pending delivery");
            let id = pending_id(sink, key).ok_or_else(bad)?;
            each(id, decode_pending(value).ok_or_else(bad)?)
        })
    }
}

/// How many pending deliveries' keys removing a sink's pending deliveries holds at once.
const PENDING_BATCH: usize = 256;

impl ChangeSet {
    /// The sink's position as this change set leaves it.
    pub(crate) fn staged_position(&self, sink: &str) -> Result<Option<SinkPosition>> {
        let mut lease = self.reserved.peak_lease().lease();
        lease.grow(2 + sink.len() as u64)?;
        self.staged_or_stored(&position_key(sink), None, |bytes| {
            decode_position(bytes).ok_or_else(|| self.damaged("an invalid sink record"))
        })
    }

    /// The pending delivery `id` as this change set leaves it.
    pub(crate) fn staged_pending(&self, id: PendingId<'_>) -> Result<Option<PendingDelivery>> {
        let mut held = self.reserved.peak_lease().lease();
        held.grow(pending_key_bytes(id) as u64)?;
        self.staged_or_stored(&pending_key(id), None, |bytes| {
            decode_pending(bytes).ok_or_else(|| self.damaged("an invalid pending delivery"))
        })
    }

    /// Adds the deliveries and their billed bytes. An idle sink can skip the unrelated
    /// events up to the first new delivery without losing its record of earlier misses.
    /// Overflow of either count is damage.
    pub(crate) fn add_waiting(
        &mut self,
        sink: &str,
        first: EventId,
        deliveries: u64,
        bytes: u64,
    ) -> Result<()> {
        let mut position = self
            .staged_position(sink)?
            .unwrap_or(SinkPosition::new(first));
        if position.waiting == 0 && deliveries > 0 {
            position.seek(position.next().max(first));
        }
        let add = |count: u64, extra| {
            count
                .checked_add(extra)
                .ok_or_else(|| self.damaged("inconsistent sink position"))
        };
        position.waiting = add(position.waiting, deliveries)?;
        position.waiting_bytes = add(position.waiting_bytes, bytes)?;
        self.put_sink_position(sink, &position)
    }

    /// Removes the sink's position in the log and every pending delivery of it, so a sink
    /// declared again under the name starts with neither.
    pub(crate) fn remove_sink_position(&mut self, sink: &str) -> Result<()> {
        self.remove_pending_of(sink)?;
        let key = position_key(sink);
        let bytes = self.counted(&key, 0)?;
        self.stage_record(key, None, bytes)
    }

    fn charged_pending_keys(
        &self,
        sink: &str,
        after: Option<Key>,
    ) -> Result<impl Iterator<Item = Result<(Key, Lease)>> + '_> {
        let mut bounds = self.reserved.peak_lease().lease();
        bounds.grow(2 * (PENDING_HEADER + sink.len()) as u64)?;
        let (from, end) = pending_range(sink, after);
        let range = (
            from.as_ref().map(Key::as_bytes),
            end.as_ref().map(Key::as_bytes),
        );
        let mut stored = self
            .base
            .told(self.base.tables.vectors.lent_range::<&[u8]>(range))?;
        let mut read = self.reserved.peak_lease();
        let stored = std::iter::from_fn(move || {
            let entry = self.base.told(stored.next_lent()).transpose()?;
            Some(entry.and_then(|(key, value)| {
                read_record(key, value)
                    .ok_or_else(|| self.damaged("an invalid pending delivery"))?;
                let mut held = read.lease();
                held.grow(key.len() as u64)?;
                Ok((Key::from_bytes(key), held))
            }))
        });
        let mut copy = self.reserved.peak_lease();
        let staged = self
            .vectors
            .range((from, end))
            .map(|(key, value)| (key, (key, value)));
        Ok(super::overlay(
            stored,
            staged,
            false,
            move |before, (key, value)| {
                drop(before);
                if value.is_none() {
                    return Ok(None);
                }
                let mut held = copy.lease();
                held.grow(key.0.len() as u64)?;
                Ok(Some(held))
            },
        ))
    }

    /// Removes every pending delivery in one write. Hold only one batch plus
    /// its resume key, dropping the read before a write-through part can flush.
    pub(crate) fn remove_pending_of(&mut self, sink: &str) -> Result<()> {
        self.retention_changed = true;
        let mut after = None;
        let mut cursor = self.reserved.split(0);
        loop {
            let mut held = self.reserved.split(0);
            let mut keys = Vec::new();
            let pending = self.charged_pending_keys(sink, after.take())?;
            cursor.shrink(cursor.bytes());
            for entry in pending.take(PENDING_BATCH) {
                let (key, mut key_held) = entry?;
                held.room(&mut keys, PENDING_BATCH)?;
                let bytes = key_held.bytes();
                key_held.give(&mut held, bytes);
                keys.push(key);
            }
            if keys.len() == PENDING_BATCH
                && let Some(last) = keys.last()
            {
                cursor.grow(last.0.len() as u64)?;
                after = Some(last.clone());
            }
            for key in keys {
                let bytes = staged_bytes(&key, 0);
                let key_bytes = key.0.len() as u64;
                // The batch's key moves into the undo entry. Charge the map and its copy here.
                self.write_room(bytes - key_bytes)?;
                held.give(&mut self.reserved, key_bytes);
                self.stage_record(key, None, bytes)?;
            }
            if after.is_none() {
                return Ok(());
            }
        }
    }

    /// Saves `delivery` as the pending record of `id`, reserving staging space, two copies of
    /// the key and room for the value.
    pub(crate) fn put_pending(
        &mut self,
        id: PendingId<'_>,
        delivery: PendingDelivery,
    ) -> Result<()> {
        let key = pending_key(id);
        let bytes = self.counted(&key, PENDING_BYTES as u64)?;
        self.stage_record(key, Some(encode_pending(delivery)), bytes)
    }

    /// Removes the pending record of `id`.
    pub(crate) fn remove_pending(&mut self, id: PendingId<'_>) -> Result<()> {
        self.remove_pending_key(pending_key(id))
    }

    /// Removes the pending record under `key`, reserving staging space and two copies of the key.
    fn remove_pending_key(&mut self, key: Key) -> Result<()> {
        let bytes = self.counted(&key, 0)?;
        self.stage_record(key, None, bytes)
    }

    /// Delivery and seek can release an old pin. Appending deliveries never does.
    pub(crate) fn put_sink_position(&mut self, sink: &str, position: &SinkPosition) -> Result<()> {
        let key = position_key(sink);
        let bytes = self.counted(&key, POSITION_BYTES as u64)?;
        self.stage_record(key, Some(encode_position(position)), bytes)
    }
}

fn encode_pending(delivery: PendingDelivery) -> Vec<u8> {
    let mut out = Vec::with_capacity(PENDING_BYTES);
    out.extend(delivery.attempts.to_le_bytes());
    out.push(delivery.state as u8);
    out
}

fn encode_position(position: &SinkPosition) -> Vec<u8> {
    let mut out = Vec::with_capacity(POSITION_BYTES);
    let flags = u8::from(position.last_delivered_at_ms.is_some())
        | u8::from(position.missed_before.is_some()) << 1
        | u8::from(position.last_failure.is_some()) << 2
        | u8::from(position.suspended) << 3;
    let missed = position.missed_before.unwrap_or(EventId::new(TxId(0), 0));
    out.extend(position.next().to_le_bytes());
    out.extend(position.waiting.to_le_bytes());
    out.push(flags);
    out.extend(position.last_delivered_at_ms.unwrap_or(0).to_le_bytes());
    out.extend(missed.to_le_bytes());
    out.push(position.last_failure.map_or(0, |failure| failure as u8));
    out.extend(position.waiting_bytes.to_le_bytes());
    out.extend(position.missed_deliveries.to_le_bytes());
    out.extend(position.offset.route.to_le_bytes());
    out.extend(position.failures_in_a_row.to_le_bytes());
    out.extend(position.skipped.to_le_bytes());
    out.extend(&position.reason[..usize::from(position.length)]);
    out
}
