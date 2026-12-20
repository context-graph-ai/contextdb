//! How far each sink has got in the saved events, and the deliveries it is still owed.
//! A sink scans the log in order. An event it cannot finish stays behind as a small pending
//! record, and the scan goes on. Neither record holds any of the row's values.
//!
//! Both records are in `VECTORS` under the byte `SINK_POS` (14). A sink's position is under `P` and
//! its name. A pending delivery is under `Q`, the length of the sink's name in four big-endian
//! bytes, the name, the event's commit and index, big-endian, and the route's name, so a sink's
//! pending deliveries are in event order and then route order. Every number of a value is
//! little-endian.

use std::ops::Bound::{Excluded, Included, Unbounded};

use redb::ReadableTable as _;

use super::disk::SINK_POS;
use super::{ChangeSet, Key, Read as _, View, staged_bytes};
use crate::memory::Lease;
use crate::types::event::EventId;
use crate::types::{Result, TxId};

const POSITION: u8 = b'P';
const PENDING: u8 = b'Q';
/// The bytes of a sink's position: `next` (12), `waiting` (8), flags (1), the time of the last
/// delivery (8), `missed_before` (12), the last failure (1), `waiting_bytes` (8) and
/// `missed_deliveries` (8). The flags say which of the time, mark and failure are present.
const POSITION_BYTES: usize = 58;
/// The bytes of a pending delivery: its attempts (8) and its state (1).
const PENDING_BYTES: usize = 9;

/// One for each sink, made with the first event saved for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SinkPosition {
    /// The first event the sink has not looked at. Moving it is no proof of delivery: what was
    /// looked at and not finished is pending.
    pub(crate) next: EventId,
    /// The deliveries the sink is still owed, one for each event and route: those pending, and
    /// those from `next` on. Every commit that adds, finishes, deletes or erases one changes the
    /// count with it, so it is read without looking at an event.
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
            next,
            waiting: 0,
            waiting_bytes: 0,
            missed_deliveries: 0,
            last_delivered_at_ms: None,
            missed_before: None,
            last_failure: None,
        }
    }

    /// Settles one owed delivery. A count that would fall below zero is damage.
    pub(crate) fn settle(&mut self, bytes: u64) -> Option<()> {
        let waiting = self.waiting.checked_sub(1)?;
        let waiting_bytes = self.waiting_bytes.checked_sub(bytes)?;
        (self.waiting, self.waiting_bytes) = (waiting, waiting_bytes);
        Some(())
    }
}

/// Why a delivery did not finish. The sink's own text is not kept, since it can quote a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryFailure {
    Transient,
    Uncertain,
    Permanent,
    OutOfMemory,
    /// A SQL function was refused. SHOW SINKS prints `function failed` without
    /// quoting SQL or row values. Later success can leave this history in place.
    Function,
    CascadeLimit,
}

impl DeliveryFailure {
    const ALL: [Self; 6] = [
        Self::Transient,
        Self::Uncertain,
        Self::Permanent,
        Self::OutOfMemory,
        Self::Function,
        Self::CascadeLimit,
    ];

    /// The word `SHOW SINKS` prints.
    pub(crate) fn as_str(self) -> &'static str {
        self.entry().1
    }

    fn code(self) -> u8 {
        self.entry().0
    }

    fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|failure| failure.code() == code)
    }

    /// The failure's stored code and printed word.
    const fn entry(self) -> (u8, &'static str) {
        match self {
            Self::Transient => (1, "transient"),
            Self::Uncertain => (2, "uncertain"),
            Self::Permanent => (3, "permanent"),
            Self::OutOfMemory => (4, "out of memory"),
            Self::Function => (5, "function failed"),
            Self::CascadeLimit => (6, "cascade limit"),
        }
    }
}

/// One delivery a sink is owed: the event and the route that led it there.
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
        self.attempts > 0 || self.state != PendingState::Idle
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
}

fn position_key(sink: &str) -> Key {
    Key([&[SINK_POS, POSITION][..], sink.as_bytes()].concat())
}

/// What every pending record of `sink` begins with.
pub(super) fn pending_prefix(sink: &str) -> Vec<u8> {
    let length = (sink.len() as u32).to_be_bytes();
    [&[SINK_POS, PENDING][..], &length, sink.as_bytes()].concat()
}

fn pending_key(id: PendingId<'_>) -> Key {
    let (commit, index) = (id.event.commit().get(), id.event.index());
    let mut key = pending_prefix(id.sink);
    key.extend(commit.to_be_bytes());
    key.extend(index.to_be_bytes());
    key.extend(id.route.as_bytes());
    Key(key)
}

/// The pending delivery a key of `sink` names.
pub(super) fn pending_id<'k>(sink: &'k str, key: &'k [u8]) -> Option<PendingId<'k>> {
    let rest = key.get(pending_prefix(sink).len()..)?;
    let (commit, rest) = rest.split_first_chunk::<8>()?;
    let (index, route) = rest.split_first_chunk::<4>()?;
    let index = u32::from_be_bytes(*index);
    let route = std::str::from_utf8(route).ok()?;
    (index < u32::MAX).then_some(PendingId {
        sink,
        event: EventId::new(TxId(u64::from_be_bytes(*commit)), index),
        route,
    })
}

fn decode_position(bytes: &[u8]) -> Option<SinkPosition> {
    let bytes: &[u8; POSITION_BYTES] = bytes.try_into().ok()?;
    let at = |from: usize| u64::from_le_bytes(bytes[from..from + 8].try_into().unwrap());
    let index = |from: usize| u32::from_le_bytes(bytes[from..from + 4].try_into().unwrap());
    let flags = bytes[20];
    if flags > 7 || index(8) == u32::MAX || (flags & 2 != 0 && index(37) == u32::MAX) {
        return None;
    }
    let failure = match flags & 4 {
        0 => None,
        _ => Some(DeliveryFailure::from_code(bytes[41])?),
    };
    Some(SinkPosition {
        next: EventId::new(TxId(at(0)), index(8)),
        waiting: at(12),
        waiting_bytes: at(42),
        missed_deliveries: at(50),
        last_delivered_at_ms: (flags & 1 != 0).then(|| at(21) as i64),
        missed_before: (flags & 2 != 0).then(|| EventId::new(TxId(at(29)), index(37))),
        last_failure: failure,
    })
}

fn decode_pending(bytes: &[u8]) -> Option<PendingDelivery> {
    let (attempts, state) = bytes.split_first_chunk::<8>()?;
    let state = match state {
        [0] => PendingState::Idle,
        [1] => PendingState::InFlight,
        [2] => PendingState::Uncertain,
        _ => return None,
    };
    let attempts = u64::from_le_bytes(*attempts);
    Some(PendingDelivery { attempts, state })
}

/// The sink, event and route a pending record's key names, its delivery, or `None` when the
/// record is not sound. Every record under `SINK_POS` is one of the two kinds.
pub(crate) fn read_record<'k>(key: &'k [u8], value: &[u8]) -> Option<SinkRecord<'k>> {
    match *key.get(1)? {
        POSITION => {
            let sink = std::str::from_utf8(&key[2..]).ok()?;
            Some(SinkRecord::Position(sink, decode_position(value)?))
        }
        PENDING => {
            let (length, rest) = key[2..].split_first_chunk::<4>()?;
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
    /// `None` for a sink no event was saved for. The key it is read under is charged to `lease`,
    /// which keeps the most any read asked of it.
    pub(crate) fn sink_position(
        &self,
        sink: &str,
        lease: &mut Lease,
    ) -> Result<Option<SinkPosition>> {
        let short = (2 + sink.len() as u64).saturating_sub(lease.bytes());
        lease.grow(short)?;
        let key = position_key(sink);
        let found = self.told(self.tables.vectors.get(key.0.as_slice()))?;
        let Some(found) = found else {
            return Ok(None);
        };
        let position = decode_position(found.value());
        position
            .map(Some)
            .ok_or_else(|| self.damaged("an invalid sink record"))
    }

    /// The sink's pending deliveries after `after`, oldest first, until `each` answers false.
    pub(crate) fn pending_deliveries(
        &self,
        sink: &str,
        after: Option<PendingId<'_>>,
        each: &mut dyn FnMut(PendingId<'_>, PendingDelivery) -> Result<bool>,
    ) -> Result<()> {
        let prefix = Key(pending_prefix(sink));
        let from = match after {
            Some(after) => Excluded(pending_key(after).0),
            None => Included(prefix.0.clone()),
        };
        let end = prefix.prefix_end();
        let end = end
            .as_ref()
            .map_or(Unbounded, |end| Excluded(end.0.as_slice()));
        let range = (from.as_ref().map(Vec::as_slice), end);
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
        self.staged_or_stored(&pending_key(id), None, |bytes| {
            decode_pending(bytes).ok_or_else(|| self.damaged("an invalid pending delivery"))
        })
    }

    /// Adds the deliveries and their billed bytes. `first` is where a sink with no record starts.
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
        let damaged = || self.damaged("inconsistent sink position");
        position.waiting = position
            .waiting
            .checked_add(deliveries)
            .ok_or_else(damaged)?;
        position.waiting_bytes = position
            .waiting_bytes
            .checked_add(bytes)
            .ok_or_else(damaged)?;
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

    /// Removes every pending delivery of the sink, in one write, holding the keys of at most
    /// `PENDING_BATCH` deliveries at a time: first those this write staged, then the stored
    /// ones it has not staged over.
    pub(crate) fn remove_pending_of(&mut self, sink: &str) -> Result<()> {
        let prefix = Key(pending_prefix(sink));
        let mut from = Included(prefix.clone());
        loop {
            let mut held = self.reserved.split(0);
            let mut keys = Vec::new();
            let staged = self.vectors.range((from.clone(), Unbounded));
            let staged = staged.take_while(|(key, _)| key.0.starts_with(&prefix.0));
            for (key, _) in staged.filter(|(_, value)| value.is_some()) {
                held.grow(staged_bytes(key, 0))?;
                held.room(&mut keys, PENDING_BATCH)?;
                keys.push(key.clone());
                if keys.len() == PENDING_BATCH {
                    break;
                }
            }
            let Some(last) = keys.last() else {
                break;
            };
            from = Excluded(last.clone());
            for key in keys {
                self.remove_pending_key(key)?;
            }
        }
        // Where the next batch of stored deliveries begins: after this one, its route charged.
        let mut after: Option<((EventId, String), Lease)> = None;
        loop {
            let mut held = self.reserved.split(0);
            let (mut keys, mut full) = (Vec::new(), None);
            let from = after.as_ref().map(|((event, route), _)| PendingId {
                sink,
                event: *event,
                route,
            });
            self.base.pending_deliveries(sink, from, &mut |id, _| {
                let key = pending_key(id);
                if !self.vectors.contains_key(&key) {
                    held.grow(staged_bytes(&key, 0))?;
                    held.room(&mut keys, PENDING_BATCH)?;
                    keys.push(key);
                }
                if keys.len() < PENDING_BATCH {
                    return Ok(true);
                }
                held.grow(id.route.len() as u64)?;
                full = Some((id.event, id.route.to_owned()));
                Ok(false)
            })?;
            let next = full.map(|(event, route)| {
                let charged = held.split(route.len() as u64);
                ((event, route), charged)
            });
            for key in keys {
                self.remove_pending_key(key)?;
            }
            let Some(next) = next else {
                return Ok(());
            };
            after = Some(next);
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

    pub(crate) fn put_sink_position(&mut self, sink: &str, position: &SinkPosition) -> Result<()> {
        let key = position_key(sink);
        let bytes = self.counted(&key, POSITION_BYTES as u64)?;
        self.stage_record(key, Some(encode_position(position)), bytes)
    }
}

fn encode_pending(delivery: PendingDelivery) -> Vec<u8> {
    let state = match delivery.state {
        PendingState::Idle => 0,
        PendingState::InFlight => 1,
        PendingState::Uncertain => 2,
    };
    [&delivery.attempts.to_le_bytes()[..], &[state]].concat()
}

fn encode_position(position: &SinkPosition) -> Vec<u8> {
    let mut out = Vec::with_capacity(POSITION_BYTES);
    let flags = u8::from(position.last_delivered_at_ms.is_some())
        | u8::from(position.missed_before.is_some()) << 1
        | u8::from(position.last_failure.is_some()) << 2;
    let missed = position.missed_before.unwrap_or(EventId::new(TxId(0), 0));
    out.extend(position.next.commit().get().to_le_bytes());
    out.extend(position.next.index().to_le_bytes());
    out.extend(position.waiting.to_le_bytes());
    out.push(flags);
    out.extend(position.last_delivered_at_ms.unwrap_or(0).to_le_bytes());
    out.extend(missed.commit().get().to_le_bytes());
    out.extend(missed.index().to_le_bytes());
    out.push(position.last_failure.map_or(0, DeliveryFailure::code));
    out.extend(position.waiting_bytes.to_le_bytes());
    out.extend(position.missed_deliveries.to_le_bytes());
    out
}
