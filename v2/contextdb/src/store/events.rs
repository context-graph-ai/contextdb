//! Saved events are `EVENT` records in `data`. A commit writes its events in its own write, so
//! after a kill they are there exactly when the commit is.
//!
//! The records live in the `VECTORS` table under the first byte `EVENT` (13), beside the store's
//! other records that are not rows. `events/notes.rs` makes the events a commit saves,
//! `query/events.rs` prints them for `SHOW EVENTS`, `maintenance/verify.rs` checks them, and
//! `commit/disk_control.rs` decides when the oldest retire for room.
//!
//! Each event's key is its commit's number and its index inside the commit, so the log is in
//! commit order. A commit saves its setting changes and declarations first and its summary
//! last. The summary carries the commit layer: when the commit happened and who made it.
//!
//! A record starts with a header that is never compressed: the record's form, its event type
//! and the few fields a reader filters on. For the summary these are the time and the
//! principal; for a setting, its name; for a declaration, the kind and name of what it
//! declared. The body comes after the header. It holds the rest of the change: the commit's
//! rows and tables, the setting's values, or the declaration's statement. A body of 256 bytes
//! or more is kept as one LZ4 block when that saves an eighth of it.
//!
//! The oldest events are removed first, and never the events of the commit being written. This
//! happens past `EVENT_LOG_MAX`, and when a write needs room at the disk limit. Removing the
//! oldest keys first means a commit's summary is always the last of its events to go, so an
//! event that is kept can always find its commit layer.
//!
//! The file follows a saved event's life. Born: it is given a key and made into bytes. Saved:
//! the commit's write keeps it and counts it. Read: the log is walked and each record read in
//! place. Retired: the oldest are chosen and the commit's write removes them.

use std::io;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::ReadableTable as _;

use super::disk::{EVENT, EVENT_BYTES, OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX, number};
use super::failure::Stored;
use super::{ChangeSet, Key, Read as _, STAGED_BYTES, View, record};
use crate::memory::Lease;
use crate::types::event::{
    Change, Commit, Event, EventId, EventType, Principal, PrincipalRef, SchemaObject, SchemaOp,
    SettingValue, Subject, TableNames,
};
use crate::types::{Error, MIB, Result, TxId};

// Born: an event is given its key, made into bytes and staged in its commit.

/// The bytes a saved event's key takes, counted in `EVENT_BYTES` with its value: the `EVENT`
/// tag, the commit's 8-byte number and the event's 4-byte index, both big-endian.
pub(crate) const EVENT_KEY_BYTES: u64 = 13;

pub(super) fn key(id: EventId) -> Key {
    let (commit, index) = (id.commit().get().to_be_bytes(), id.index().to_be_bytes());
    Key([&[EVENT][..], &commit, &index].concat())
}

/// The event a stored key names; `None` for a key that is not an event's.
pub(super) fn event_id(key: &[u8]) -> Option<EventId> {
    let [EVENT, rest @ ..] = key else {
        return None;
    };
    let (commit, index) = rest.split_first_chunk::<8>()?;
    let index = <[u8; 4]>::try_from(index).ok()?;
    let commit = TxId(u64::from_be_bytes(*commit));
    Some(EventId::new(commit, u32::from_be_bytes(index)))
}

// The layout of a record. Every number is little-endian and every text is its length in four
// bytes followed by its UTF-8.
//
//   header   form (1), event type code (1), then by type:
//              commit       at (8), then who made it: the actor, and the one it acted for
//                           when the actor's tag has its high bit set
//              setting.set  the setting's name
//              schema.*     schema object code (1), the declared thing's name
//   body     plain, or in the packed form its plain length (4) and one LZ4 block:
//              commit       rows (8), table count (4), each table's name
//              setting.set  from and to: a kind (1), and 8 bytes for a number
//              schema.*     the statement, to the end of the body
//   subject  a tag (1): host, system, or an id followed by its issuer and its subject, neither
//            empty. The one acted for has its own tag, never with the high bit set, so an
//            actor acts for at most one other.

const PLAIN: u8 = 1;
const PACKED: u8 = 2;

const HOST: u8 = 0;
const SYSTEM: u8 = 1;
const ID: u8 = 2;
/// Set on the actor's tag when the actor acted for someone else, whose subject follows.
const ON_BEHALF: u8 = 0x80;

const DEFAULT: u8 = 1;
const UNLIMITED: u8 = 2;
const WHOLE: u8 = 3;
const RATIO: u8 = 4;

/// The bytes an event takes plain. It checks every length the record writes, so the event can
/// then be encoded without failing.
pub(super) fn encoded_len(event: &Event<'_>) -> Result<usize> {
    // A writer that only counts the bytes put through it (`store/record.rs`); nothing is kept.
    let mut len = record::Length(0);
    put_head(&mut len, event)?;
    put_body(&mut len, event.change())?;
    Ok(len.0)
}

/// An event as it is stored: its header, then its body, packed when that saves room. Answers
/// the compressor's room too, which `lease` holds until the caller gives it back.
pub(super) fn encode(event: &Event<'_>, len: usize, lease: &mut Lease) -> (Vec<u8>, u64) {
    let mut record = Vec::with_capacity(len);
    put_head(&mut record, event).expect("encoded_len checked every length");
    let head = record.len();
    put_body(&mut record, event.change()).expect("encoded_len checked every length");
    let body_len = record.len() - head;
    let room = match u32::try_from(body_len) {
        Ok(unpacked) if body_len >= record::PACK_FROM => {
            let (packed, room) = record::squeeze_at(&mut record, head, head + 4, lease);
            if packed {
                record[0] = PACKED;
                record[head..head + 4].copy_from_slice(&unpacked.to_le_bytes());
            }
            room
        }
        _ => 0,
    };
    (record, room)
}

/// The header: the form and type, then the fields a reader filters on. It is written plain;
/// `pack` changes only the form.
fn put_head(out: &mut impl io::Write, event: &Event<'_>) -> Result<()> {
    put(out, &[PLAIN, event.event_type().code()]);
    match event.change() {
        Change::CommitSummary { .. } => {
            put(out, &event.commit().at().to_le_bytes());
            put_principal(out, event.commit().principal())
        }
        Change::Setting { name, .. } => put_text(out, name),
        Change::Schema { object, name, .. } => {
            put(out, &[object.code()]);
            put_text(out, name)
        }
    }
}

/// The body: what the change holds beyond its header.
fn put_body(out: &mut impl io::Write, change: &Change<'_>) -> Result<()> {
    match change {
        Change::CommitSummary { row_count, tables } => {
            put(out, &row_count.to_le_bytes());
            put(out, &checked_len(tables.len())?);
            tables.iter().try_for_each(|name| put_text(out, name))
        }
        Change::Setting { from, to, .. } => {
            put_setting(out, *from);
            put_setting(out, *to);
            Ok(())
        }
        Change::Schema { statement, .. } => {
            put(out, statement.as_bytes());
            Ok(())
        }
    }
}

fn put_principal(out: &mut impl io::Write, principal: PrincipalRef<'_>) -> Result<()> {
    let on_behalf_of = principal.on_behalf_of();
    let flag = if on_behalf_of.is_some() { ON_BEHALF } else { 0 };
    put_subject(out, principal.actor(), flag)?;
    on_behalf_of.map_or(Ok(()), |subject| put_subject(out, subject, 0))
}

/// A subject: its tag with `flag` set on it, then its texts. An id with an empty issuer or
/// subject, which only the crate's own `Subject::map` can make, is refused, since
/// `take_subject` would read it as damage.
fn put_subject(out: &mut impl io::Write, subject: &Subject<&str>, flag: u8) -> Result<()> {
    match subject {
        Subject::Host => put(out, &[HOST | flag]),
        Subject::System => put(out, &[SYSTEM | flag]),
        Subject::Id(issued) if issued.issuer().is_empty() || issued.subject().is_empty() => {
            return Err(Error::PrincipalEmpty);
        }
        Subject::Id(issued) => {
            put(out, &[ID | flag]);
            put_text(out, issued.issuer())?;
            put_text(out, issued.subject())?;
        }
    }
    Ok(())
}

fn put_setting(out: &mut impl io::Write, value: SettingValue) {
    match value {
        SettingValue::Default => put(out, &[DEFAULT]),
        SettingValue::Unlimited => put(out, &[UNLIMITED]),
        SettingValue::Whole(number) => {
            put(out, &[WHOLE]);
            put(out, &number.to_le_bytes());
        }
        SettingValue::Ratio(ratio) => {
            put(out, &[RATIO]);
            put(out, &ratio.to_bits().to_le_bytes());
        }
    }
}

fn put_text(out: &mut impl io::Write, text: &str) -> Result<()> {
    put(out, &checked_len(text.len())?);
    put(out, text.as_bytes());
    Ok(())
}

/// A length as the four bytes a record keeps it in; refused when it does not fit in them.
fn checked_len(len: usize) -> Result<[u8; 4]> {
    let len = u32::try_from(len).map_err(|_| Error::EventTooLarge)?;
    Ok(len.to_le_bytes())
}

fn put(out: &mut impl io::Write, bytes: &[u8]) {
    out.write_all(bytes).expect("writing to memory never fails");
}

impl ChangeSet {
    /// Saves `change` as the next event of this commit, under the commit layer `commit`, and
    /// answers its id. The event is charged as a staged record before its bytes are made, and
    /// it is packed when that saves room.
    pub(crate) fn put_event(&mut self, commit: Commit<'_>, change: Change<'_>) -> Result<EventId> {
        let next = self
            .next_event_index
            .checked_add(1)
            .ok_or(Error::EventTooLarge)?;
        let event = Event::new(commit, self.next_event_index, change);
        let id = event.id();
        let len = encoded_len(&event)?;
        let charge = STAGED_BYTES + 2 * EVENT_KEY_BYTES + len as u64;
        self.write_room(charge)?;
        let (bytes, room) = encode(&event, len, &mut self.reserved);
        // The compressor's room stays in the transaction's reservation while the event is
        // staged, where a write through counts it towards a part, and is given back after.
        let staged = self.stage_record(key(id), Some(bytes), charge);
        self.reserved.shrink(room);
        staged?;
        self.next_event_index = next;
        Ok(id)
    }

    /// The bytes of the events this commit has staged and not yet written, as `EVENT_BYTES`
    /// counts them.
    fn new_event_bytes(&self) -> u64 {
        let staged = self.vectors.range(Key(vec![EVENT])..Key(vec![EVENT + 1]));
        let staged = staged.filter_map(|(_, value)| value.as_ref());
        staged
            .map(|value| EVENT_KEY_BYTES + value.len() as u64)
            .sum()
    }
}

// Saved: what the commit's write does to the saved events.

/// Writes what a commit does to the saved events: removes the events it retires, adds the bytes
/// of its own, and moves the oldest-event mark to the first event kept. With no event left, the
/// mark goes just past the last one retired.
///
/// A commit written through calls this once for each part it writes. The retirement goes with
/// the first part; each part adds the bytes of the events it carries.
pub(super) fn settle(
    vectors: &mut redb::Table<&[u8], &[u8]>,
    numbers: &mut redb::Table<u64, u64>,
    changes: &mut ChangeSet,
) -> Stored<()> {
    let added = changes.new_event_bytes();
    let retiring = changes.retiring.take();
    if added == 0 && retiring.is_none() {
        return Ok(());
    }
    let mut retained = number(numbers, EVENT_BYTES)?;
    // The oldest event moves when old events go, or when the log was empty before this part.
    let oldest_moves = retained == 0 || retiring.is_some();
    let mut past_retired = None;
    if let Some(Retiring {
        first,
        last,
        bytes: retired,
    }) = retiring
    {
        let (from, to) = (key(first), key(last));
        vectors.retain_in(from.0.as_slice()..=to.0.as_slice(), |_, _| false)?;
        retained = retained.checked_sub(retired).ok_or_else(|| {
            redb::Error::Corrupted("saved events retired past their count of bytes".to_owned())
        })?;
        past_retired = Some(EventId::new(last.commit(), last.index().saturating_add(1)));
    }
    if oldest_moves && let Some(oldest) = first_saved(vectors)?.or(past_retired) {
        numbers.insert_discard(OLDEST_EVENT_COMMIT, oldest.commit().get())?;
        numbers.insert_discard(OLDEST_EVENT_INDEX, u64::from(oldest.index()))?;
    }
    let counted = retained.checked_add(added).ok_or_else(|| {
        redb::Error::Corrupted("saved events counted past the largest count of bytes".to_owned())
    })?;
    numbers.insert_discard(EVENT_BYTES, counted)?;
    Ok(())
}

/// The first saved event in the commit's write, if any is kept.
fn first_saved(vectors: &redb::Table<&[u8], &[u8]>) -> Stored<Option<EventId>> {
    let (from, to) = ([EVENT], [EVENT + 1]);
    let Some(first) = vectors.range(&from[..]..&to[..])?.next().transpose()? else {
        return Ok(None);
    };
    let damaged = || redb::Error::Corrupted("an invalid event key".to_owned());
    Ok(Some(event_id(first.0.value()).ok_or_else(damaged)?))
}

// Read: the log's oldest event and bill, the walks over it, and a record read in place.

impl View {
    /// The bytes of the saved events kept, each key and value as `EVENT_BYTES` counts them.
    pub(crate) fn saved_event_bytes(&self) -> Result<u64> {
        self.number(EVENT_BYTES)
    }

    /// The oldest saved event kept, as the oldest-event mark says. When no event is kept, the
    /// mark is just past the last one retired.
    pub(crate) fn oldest_saved_event(&self) -> Result<EventId> {
        let commit = TxId(self.number(OLDEST_EVENT_COMMIT)?);
        let index = u32::try_from(self.number(OLDEST_EVENT_INDEX)?);
        let index = index.map_err(|_| self.damaged("an invalid oldest-event mark"))?;
        Ok(EventId::new(commit, index))
    }

    /// Hands `each` the saved events from `from` on, oldest first, until `each` answers false
    /// or the walk passes `to`. The bytes are lent from the page cache.
    pub(crate) fn events_oldest_first(
        &self,
        (from, to): (Bound<EventId>, Bound<EventId>),
        each: &mut dyn FnMut(EventId, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let (from, to) = key_bounds(from, to);
        let range = (
            from.as_ref().map(Vec::as_slice),
            to.as_ref().map(Vec::as_slice),
        );
        self.deliveries(range, &mut |key, value| {
            let id = event_id(key).ok_or_else(|| self.damaged("an invalid event key"))?;
            each(id, value)
        })
    }

    /// Hands `each` the saved events older than `below`, newest first, until `each` answers
    /// false. Each comes with its commit layer, read from its commit's summary. The bytes are
    /// lent from the page cache; the principal's name is copied once for each commit, charged
    /// to `lease`.
    pub(crate) fn events_newest_first(
        &self,
        below: Option<EventId>,
        lease: &mut Lease,
        each: &mut dyn FnMut(Saved<'_>) -> Result<bool>,
    ) -> Result<()> {
        let (from, to) = key_bounds(Unbounded, below.map_or(Unbounded, Excluded));
        let range = (
            from.as_ref().map(Vec::as_slice),
            to.as_ref().map(Vec::as_slice),
        );
        let mut layer = CommitLayer::default();
        for stored in self.told(self.moment.vectors.range(range))?.rev() {
            let (key, value) = self.told(stored)?;
            let id = event_id(key.value()).ok_or_else(|| self.damaged("an invalid event key"))?;
            let record = read_event(value.value());
            let record = record.ok_or_else(|| self.damaged("an invalid event record"))?;
            if layer.id != Some(id.commit()) {
                match record.commit_layer() {
                    Some((at, principal)) => layer.keep(id.commit(), at, principal, lease)?,
                    None => self.load_commit_layer(id.commit(), &mut layer, lease)?,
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
    fn load_commit_layer(
        &self,
        id: TxId,
        layer: &mut CommitLayer,
        lease: &mut Lease,
    ) -> Result<()> {
        let (first, last) = (key(EventId::new(id, 0)), key(EventId::new(id, u32::MAX)));
        let range = first.0.as_slice()..=last.0.as_slice();
        let summary = self.told(self.moment.vectors.range(range))?.next_back();
        let missing = || self.damaged("a saved commit does not end in its summary");
        let (_, value) = self.told(summary.ok_or_else(missing)?)?;
        let summary = read_event(value.value()).and_then(|record| record.commit_layer());
        let (at, principal) = summary.ok_or_else(missing)?;
        layer.keep(id, at, principal, lease)
    }
}

/// The stored keys that bound the saved events from `from` to `to`.
fn key_bounds(from: Bound<EventId>, to: Bound<EventId>) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    let edge = |bound: Bound<EventId>, open| match bound {
        Included(id) => Included(key(id).0),
        Excluded(id) => Excluded(key(id).0),
        Unbounded => open,
    };
    (
        edge(from, Included(vec![EVENT])),
        edge(to, Excluded(vec![EVENT + 1])),
    )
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
struct CommitLayer {
    id: Option<TxId>,
    at: i64,
    principal: Principal<(usize, usize)>,
    texts: String,
}

impl Default for CommitLayer {
    fn default() -> Self {
        Self {
            id: None,
            at: 0,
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
        (self.id, self.at) = (Some(id), at);
        Ok(())
    }

    fn commit(&self, id: TxId) -> Commit<'_> {
        let principal = self.principal.map(|(start, end)| &self.texts[start..end]);
        Commit::new(id, self.at, principal)
    }
}

/// A saved event's record, read in place. Its header is read and checked at once; its body is
/// read only when the change is asked for.
#[derive(Clone, Copy)]
pub(crate) struct EventRecord<'a> {
    head: Head<'a>,
    body: Body<'a>,
}

#[derive(Clone, Copy)]
enum Head<'a> {
    Commit {
        at: i64,
        principal: PrincipalRef<'a>,
    },
    Setting {
        name: &'a str,
    },
    Schema {
        op: SchemaOp,
        object: SchemaObject,
        name: &'a str,
    },
}

#[derive(Clone, Copy)]
enum Body<'a> {
    Plain(&'a [u8]),
    Packed { len: u64, block: &'a [u8] },
}

/// Reads a saved event's header and finds its body; `None` when the bytes are not a record:
/// an unknown form, type, kind or subject, an empty issuer or subject, an actor acting for one
/// who acts for another, a cut text, or text that is not UTF-8.
pub(crate) fn read_event(bytes: &[u8]) -> Option<EventRecord<'_>> {
    let mut rest = bytes;
    let [form, code] = *take::<2>(&mut rest)?;
    let head = match EventType::from_code(code)? {
        EventType::Commit => Head::Commit {
            at: i64::from_le_bytes(*take(&mut rest)?),
            principal: take_principal(&mut rest)?,
        },
        EventType::SettingSet => Head::Setting {
            name: take_text(&mut rest)?,
        },
        schema @ (EventType::SchemaCreate | EventType::SchemaAlter | EventType::SchemaDrop) => {
            let [object] = *take(&mut rest)?;
            Head::Schema {
                op: SchemaOp::of(schema)?,
                object: SchemaObject::from_code(object)?,
                name: take_text(&mut rest)?,
            }
        }
    };
    let body = match form {
        PLAIN => Body::Plain(rest),
        PACKED => Body::Packed {
            len: u64::from(u32::from_le_bytes(*take(&mut rest)?)),
            block: rest,
        },
        _ => return None,
    };
    Some(EventRecord { head, body })
}

impl<'a> EventRecord<'a> {
    pub(crate) fn event_type(&self) -> EventType {
        match self.head {
            Head::Commit { .. } => EventType::Commit,
            Head::Setting { .. } => EventType::SettingSet,
            Head::Schema { op, .. } => op.event_type(),
        }
    }

    /// The name the event is about: the setting, or the declared thing; `None` for a summary.
    pub(crate) fn subject(&self) -> Option<&'a str> {
        match self.head {
            Head::Commit { .. } => None,
            Head::Setting { name } | Head::Schema { name, .. } => Some(name),
        }
    }

    /// The commit layer a summary carries; `None` for every other event.
    pub(super) fn commit_layer(&self) -> Option<(i64, PrincipalRef<'a>)> {
        match self.head {
            Head::Commit { at, principal } => Some((at, principal)),
            Head::Setting { .. } | Head::Schema { .. } => None,
        }
    }

    /// The change the record holds; `None` when its body is damaged. A packed body is unpacked
    /// into `scratch`, charged to `lease` before it is made; the charge stays with `lease`.
    pub(crate) fn change<'s>(
        &self,
        scratch: &'s mut Vec<u8>,
        lease: &mut Lease,
    ) -> Result<Option<Change<'s>>>
    where
        'a: 's,
    {
        let body: &'s [u8] = match self.body {
            Body::Plain(body) => body,
            Body::Packed { len, block } => {
                let Some(plain) = record::unsqueeze(block, len, |len| lease.grow(len))? else {
                    return Ok(None);
                };
                *scratch = plain;
                scratch
            }
        };
        Ok(read_change(self.head, body))
    }
}

/// The change from a header and its plain body; `None` when the body does not hold exactly
/// what the header's type says.
fn read_change<'a>(head: Head<'a>, mut body: &'a [u8]) -> Option<Change<'a>> {
    let change = match head {
        Head::Commit { .. } => {
            let row_count = u64::from_le_bytes(*take(&mut body)?);
            let count = u32::from_le_bytes(*take(&mut body)?);
            let tables = TableNames::stored(count, std::mem::take(&mut body))?;
            Change::CommitSummary { row_count, tables }
        }
        Head::Setting { name } => Change::Setting {
            name,
            from: take_setting(&mut body)?,
            to: take_setting(&mut body)?,
        },
        Head::Schema { op, object, name } => Change::Schema {
            op,
            object,
            name,
            statement: std::str::from_utf8(std::mem::take(&mut body)).ok()?,
        },
    };
    body.is_empty().then_some(change)
}

fn take_principal<'a>(bytes: &mut &'a [u8]) -> Option<PrincipalRef<'a>> {
    let [tag] = *take(bytes)?;
    let actor = take_subject(tag & !ON_BEHALF, bytes)?;
    if tag & ON_BEHALF == 0 {
        return Some(Principal::of(actor));
    }
    // The one acted for has a plain tag: with its high bit set it is no known tag.
    let [tag] = *take(bytes)?;
    Some(Principal::delegated(actor, take_subject(tag, bytes)?))
}

fn take_subject<'a>(tag: u8, bytes: &mut &'a [u8]) -> Option<Subject<&'a str>> {
    match tag {
        HOST => Some(Subject::Host),
        SYSTEM => Some(Subject::System),
        ID => {
            let issuer = take_text(bytes)?;
            let subject = take_text(bytes)?;
            Subject::id_ref(issuer, subject).ok()
        }
        _ => None,
    }
}

fn take_setting(bytes: &mut &[u8]) -> Option<SettingValue> {
    let [kind] = *take(bytes)?;
    Some(match kind {
        DEFAULT => SettingValue::Default,
        UNLIMITED => SettingValue::Unlimited,
        WHOLE => SettingValue::Whole(u64::from_le_bytes(*take(bytes)?)),
        // A ratio is a fraction from 0 to 1, as `SET` takes it; any other number is damage.
        RATIO => {
            let ratio = f64::from_bits(u64::from_le_bytes(*take(bytes)?));
            SettingValue::Ratio(Some(ratio).filter(|ratio| (0.0..=1.0).contains(ratio))?)
        }
        _ => return None,
    })
}

fn take_text<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    let len = usize::try_from(u32::from_le_bytes(*take(bytes)?)).ok()?;
    let (text, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    std::str::from_utf8(text).ok()
}

fn take<'a, const N: usize>(bytes: &mut &'a [u8]) -> Option<&'a [u8; N]> {
    let (taken, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(taken)
}

// Retired: the oldest saved events are chosen to go, and what removing them takes.

/// The most bytes of saved events `data` keeps (counted as `EVENT_BYTES` counts them); the
/// oldest are retired past it. A guesstimate: months of commits of a busy store.
/// TODO:user-knobs an audited store may want more history kept, and another store none.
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
    first: EventId,
    last: EventId,
    bytes: u64,
}

impl ChangeSet {
    /// Retires the oldest saved events, one at a time, until the retained events take at most
    /// `keep` bytes or `keys` events are retired. Answers whether any event was retired.
    ///
    /// It reads `self.base`, the moment the commit's current part sits on, because the count and
    /// the records it walks are that moment's. (`refused` reads `first()`, the moment the write
    /// began, because only events saved before the write can be retired for it.)
    ///
    /// It never retires this commit's own events, nor any event of a commit after `last` when
    /// `last` is given. The retired events form one range, which the commit removes whole; the
    /// storage library's memory for that removal is charged first. The retained bytes start
    /// from the store's count. A count too large to add this commit's events to, or an event
    /// that takes more bytes than the count still has, is damage, refused as `StoreCorrupted`.
    pub(crate) fn stage_event_retirement(
        &mut self,
        keep: u64,
        keys: u64,
        last: Option<TxId>,
    ) -> Result<bool> {
        let damaged = || {
            self.base
                .damaged("saved events take a number of bytes their count cannot hold")
        };
        let counted = (self.base.saved_event_bytes()?)
            .checked_add(self.new_event_bytes())
            .ok_or_else(damaged)?;
        // An earlier call in this commit may have retired events already: carry on after them.
        let (range_start, retired_so_far) = match &self.retiring {
            Some(retiring) => (Excluded(retiring.last), retiring.bytes),
            None => (Included(self.base.oldest_saved_event()?), 0),
        };
        let before_own = TxId(self.commit_number().0 - 1);
        let through = last.map_or(before_own, |last| last.min(before_own));
        let range_end = Included(EventId::new(through, u32::MAX));
        let mut retained = counted.checked_sub(retired_so_far).ok_or_else(damaged)?;
        let mut retired = retired_so_far;
        let mut newly_retired = 0;
        let (mut first, mut newest) = (None, None);
        self.base
            .events_oldest_first((range_start, range_end), &mut |id, value| {
                if retained <= keep || newly_retired == keys {
                    return Ok(false);
                }
                let bill = EVENT_KEY_BYTES + value.len() as u64;
                retained = retained.checked_sub(bill).ok_or_else(damaged)?;
                retired += bill;
                newly_retired += 1;
                first = first.or(Some(id));
                newest = Some(id);
                Ok(true)
            })?;
        let (Some(first), Some(last)) = (first, newest) else {
            return Ok(false);
        };
        self.write_room(retire_bill(newly_retired))?;
        let first = self
            .retiring
            .as_ref()
            .map_or(first, |retiring| retiring.first);
        self.retiring = Some(Retiring {
            first,
            last,
            bytes: retired,
        });
        Ok(true)
    }
}

// A write refused for room: what the saved events can do for it.

/// The hint of a write refused for room that retiring every saved event cannot make fit.
pub(crate) const NEVER_FITS: &str =
    "the write needs more room than retiring every saved event makes; raise the disk limit";

impl ChangeSet {
    /// Adds to a refusal for room what the saved events can do about it, and answers the
    /// refusal with that hint. There are three cases:
    ///
    /// - A reader of `data` holds back freed pages. The hint names that reader.
    /// - A large value was left unwritten, and its pages are more than the event pages, the
    ///   most pages the saved events can take. Their leaves are at least half full, so that is
    ///   twice the pages of their bytes, plus one branch. Retiring every event would still not
    ///   make the value fit, so the hint is `NEVER_FITS`.
    /// - Otherwise the write keeps its `missing_pages`: the pages of the value left
    ///   unwritten, or twice the pages of the bytes it staged, whichever is more.
    pub(super) fn refused(&mut self, data: &redb::Database, mut error: Error) -> Error {
        let unwritten_pages = std::mem::take(&mut self.unwritten).div_ceil(super::PAGE_BYTES);
        let events = self.first().saved_event_bytes();
        let event_pages = events.map(|bytes| 2 * bytes.div_ceil(super::PAGE_BYTES) + 1);
        if let Error::DiskLimitExceeded { hint, .. } = &mut error {
            let staged: u64 = self.calls.iter().map(|(_, bytes)| bytes).sum();
            let staged_pages = 2 * staged.div_ceil(super::PAGE_BYTES);
            match event_pages {
                // The write has already failed; a failed look only means the hint does not
                // mention readers.
                _ if super::space::readers_hold(data).unwrap_or(false) => *hint = super::READERS,
                Ok(event_pages) if unwritten_pages > event_pages => *hint = NEVER_FITS,
                Ok(_) => self.missing_pages = unwritten_pages.max(staged_pages).max(1),
                Err(_) => {}
            }
        }
        error
    }
}
