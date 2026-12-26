//! Reads the saved log by event id, with the shared commit layer for newest-first walks.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use super::{
    EVENT_BYTES, EVENT_RANGE, EventRecord, EventRoute, OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX,
    StoredEvent, event_bill, event_id, key_bytes, read_event,
};
use crate::memory::Lease;
use crate::store::{Read as _, View};
use crate::types::event::{Commit, CommitCause, EventId, Principal, PrincipalRef};
use crate::types::{Damage, Result, TxId};
use redb::ReadableTable as _;

#[derive(Default)]
pub(crate) struct Backlog {
    pub deliveries: u64,
    pub bytes: u64,
}

// Read: the log's oldest event and bill, the walks over it, and a record read in place.

impl View {
    /// The bytes of the saved events kept, each key and value as `EVENT_BYTES` counts them.
    pub(crate) fn saved_event_bytes(&self) -> Result<u64> {
        self.number(EVENT_BYTES)
    }

    /// Where the log begins, as the oldest-event mark says: the oldest saved event kept, or,
    /// when none is kept, the place just past the last one deleted.
    pub(crate) fn oldest_event_mark(&self) -> Result<EventId> {
        let commit = TxId(self.number(OLDEST_EVENT_COMMIT)?);
        let index = self.number(OLDEST_EVENT_INDEX)?;
        if index >= u64::from(u32::MAX) {
            return Err(self.damaged(Damage::OldestEvent));
        }
        Ok(EventId::new(commit, index as u32))
    }

    /// The newest saved event, `None` when none is kept.
    pub(crate) fn newest_saved_event(&self) -> Result<Option<EventId>> {
        let mut events = self.told(self.tables.vectors.range(EVENT_RANGE))?;
        let Some((newest, _)) = self.told(events.next_back().transpose())? else {
            return Ok(None);
        };
        let id = event_id(newest.value()).ok_or_else(|| self.damaged(Damage::EventKey))?;
        Ok(Some(id))
    }

    /// Counts the deliveries and billed bytes for every route to `sink` from `from` on,
    /// including those of `from`.
    pub(crate) fn deliveries_from(&self, sink: &str, from: EventId) -> Result<Backlog> {
        let damaged = || self.damaged(Damage::SinkPosition);
        let mut backlog = Backlog::default();
        self.events_oldest_first((Included(from), Unbounded), &mut |_, bytes| {
            let count = self.count_routes_to(bytes, sink, None)?;
            backlog.deliveries = backlog.deliveries.checked_add(count).ok_or_else(damaged)?;
            let bill = event_bill(bytes).checked_mul(count).ok_or_else(damaged)?;
            backlog.bytes = backlog.bytes.checked_add(bill).ok_or_else(damaged)?;
            Ok(true)
        })?;
        Ok(backlog)
    }

    /// Reads the stored record `bytes` of a saved event. A record that does not read is damage.
    pub(crate) fn read_event<'a>(&self, bytes: &'a [u8]) -> Result<StoredEvent<'a>> {
        read_event(bytes).ok_or_else(|| self.damaged(Damage::EventRecord))
    }

    /// Lends `each` the stored record of event `id`, and answers whether the store keeps one.
    pub(crate) fn with_event(
        &self,
        id: EventId,
        each: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<bool> {
        let found = self.told(self.tables.vectors.get(key_bytes(id).as_slice()))?;
        let Some(found) = found else {
            return Ok(false);
        };
        if id.index() == u32::MAX {
            return Err(self.damaged(Damage::EventKey));
        }
        each(found.value())?;
        Ok(true)
    }

    /// Routes from a saved row or tick to this sink. Erased events have none.
    pub(crate) fn routes_to_sink<'a, 's>(
        &self,
        bytes: &'a [u8],
        sink: &'s str,
    ) -> Result<impl Iterator<Item = EventRoute<'a>> + use<'a, 's>> {
        Ok(self.read_event(bytes)?.routes_to(sink))
    }

    /// How many routes of the stored event `bytes` lead to `sink`, by `route` when one is named.
    pub(crate) fn count_routes_to(
        &self,
        bytes: &[u8],
        sink: &str,
        route: Option<&str>,
    ) -> Result<u64> {
        let routes = self.routes_to_sink(bytes, sink)?;
        Ok(routes
            .filter(|r| route.is_none_or(|route| r.route == route))
            .count() as u64)
    }

    /// Hands `each` the saved events from `from` on, oldest first, until `each` answers false
    /// or the walk passes `to`. The bytes are lent from the page cache.
    pub(crate) fn events_oldest_first(
        &self,
        (from, to): (Bound<EventId>, Bound<EventId>),
        each: &mut dyn FnMut(EventId, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let bounds = KeyBounds::new(from, to);
        self.runtime_records(bounds.range(), &mut |key, value| {
            let id = event_id(key).ok_or_else(|| self.damaged(Damage::EventKey))?;
            each(id, value)
        })
    }

    /// Hands `each` the saved events older than `below`, newest first, until `each` answers
    /// false. Each comes with its commit layer, read from its commit's summary. The bytes are
    /// lent from the page cache; the principal's name is copied once for each commit.
    pub(crate) fn events_newest_first(
        &self,
        below: Option<EventId>,
        lease: &mut Lease,
        each: &mut dyn FnMut(Saved<'_>) -> Result<bool>,
    ) -> Result<()> {
        self.walk_events_newest_first(below, lease, |_| Ok(()), each)
    }

    /// Walks the saved events newest first, calling `admit` with the bytes of every traversed
    /// record, including erased records. The principal's name is held for the duration of the
    /// walk.
    pub(crate) fn walk_events_newest_first(
        &self,
        below: Option<EventId>,
        lease: &mut Lease,
        mut admit: impl FnMut(u64) -> Result<()>,
        each: &mut dyn FnMut(Saved<'_>) -> Result<bool>,
    ) -> Result<()> {
        let bounds = KeyBounds::new(Unbounded, below.map_or(Unbounded, Excluded));
        let range = bounds.range();
        let mut held = lease.split(0);
        let mut layer = CommitLayer::default();
        for stored in self.told(self.tables.vectors.range(range))?.rev() {
            let (key, value) = self.told(stored)?;
            admit(value.value().len() as u64)?;
            let id = event_id(key.value()).ok_or_else(|| self.damaged(Damage::EventKey))?;
            // An erased event is passed over: it keeps its id and nothing to show.
            let record = match self.read_event(value.value())? {
                StoredEvent::Kept(record) => record,
                StoredEvent::Erased => continue,
            };
            if layer.id != Some(id.commit()) {
                match record.commit_layer() {
                    Some((at, principal, cause)) => {
                        layer.keep(id.commit(), at, principal, cause, &mut held)?
                    }
                    None => self.load_commit_layer(id.commit(), &mut layer, &mut held)?,
                }
            }
            let commit = layer.commit(id.commit());
            if !each(Saved { id, commit, record })? {
                break;
            }
        }
        Ok(())
    }

    /// Reads the commit layer of commit `id` from its summary, the last of its saved events.
    /// A walk does this when it starts inside a commit, after its summary.
    pub(in crate::store) fn load_commit_layer(
        &self,
        id: TxId,
        layer: &mut CommitLayer,
        lease: &mut Lease,
    ) -> Result<()> {
        let bounds = KeyBounds::new(
            Included(EventId::new(id, 0)),
            Included(EventId::new(id, u32::MAX)),
        );
        let summary = self
            .told(self.tables.vectors.range(bounds.range()))?
            .next_back();
        let missing = || self.damaged(Damage::SummaryMissing);
        let (key, value) = self.told(summary.ok_or_else(missing)?)?;
        let summary = match (event_id(key.value()), read_event(value.value())) {
            (Some(_), Some(StoredEvent::Kept(record))) => record.commit_layer(),
            _ => None,
        };
        let (at, principal, cause) = summary.ok_or_else(missing)?;
        layer.keep(id, at, principal, cause, lease)
    }
}

/// The stored keys that bound the saved events from one id to another.
struct KeyBounds(Bound<[u8; 13]>, Bound<[u8; 13]>);

impl KeyBounds {
    fn new(from: Bound<EventId>, to: Bound<EventId>) -> Self {
        Self(from.map(key_bytes), to.map(key_bytes))
    }

    fn range(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let Self(from, to) = self;
        let from = match from.as_ref().map(<[_; 13]>::as_slice) {
            Unbounded => Included(EVENT_RANGE.start),
            from => from,
        };
        let to = match to.as_ref().map(<[_; 13]>::as_slice) {
            Unbounded => Excluded(EVENT_RANGE.end),
            to => to,
        };
        (from, to)
    }
}

/// One saved event as a newest-first walk hands it on: its id, its commit layer and its
/// record, all lent for the one call.
pub(crate) struct Saved<'a> {
    pub(crate) id: EventId,
    pub(crate) commit: Commit<'a>,
    pub(crate) record: EventRecord<'a>,
}

/// The commit layer a newest-first walk reads under. A commit's summary is the first of its
/// events the walk meets, so the layer is read from it and lent to each older event of the
/// commit. The principal's texts are copied into one buffer the walk reuses, and the principal
/// is kept as where each text starts and ends in it.
pub(in crate::store) struct CommitLayer {
    id: Option<TxId>,
    at: i64,
    cause: Option<CommitCause>,
    principal: Principal<(usize, usize)>,
    texts: String,
}

impl Default for CommitLayer {
    fn default() -> Self {
        Self {
            id: None,
            at: 0,
            cause: None,
            principal: Principal::HOST,
            texts: String::new(),
        }
    }
}

impl CommitLayer {
    /// Keeps the layer of commit `id`, its principal's texts charged to `lease` when the buffer
    /// grows for them.
    fn keep(
        &mut self,
        id: TxId,
        at: i64,
        principal: PrincipalRef<'_>,
        cause: Option<CommitCause>,
        lease: &mut Lease,
    ) -> Result<()> {
        // The bytes of its texts, counted before the buffer grows for them.
        let mut len = 0;
        principal.map(|text| len += text.len());
        lease.grow(len.saturating_sub(self.texts.capacity()) as u64)?;
        self.texts.clear();
        self.texts.reserve_exact(len);
        let texts = &mut self.texts;
        self.principal = principal.map(|text| {
            texts.push_str(text);
            (texts.len() - text.len(), texts.len())
        });
        (self.id, self.at, self.cause) = (Some(id), at, cause);
        Ok(())
    }

    pub(in crate::store) fn commit(&self, id: TxId) -> Commit<'_> {
        let principal = self.principal.map(|(start, end)| &self.texts[start..end]);
        Commit::new(id, self.at, principal, self.cause)
    }
}
