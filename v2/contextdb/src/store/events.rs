//! Saved events are `EVENT` records in `data`. A commit writes its events in its own write, so
//! after a kill they are there exactly when the commit is.
//!
//! The records live in the `VECTORS` table under the first byte `EVENT` (13), beside the store's
//! other records that are not rows. `events/notes.rs` and `events/rows.rs` make the events a
//! commit saves, `query/events.rs` prints them for `SHOW EVENTS`, `maintenance/verify.rs` checks
//! them, and `commit/disk_control.rs` decides when the oldest are deleted for room.
//!
//! Each event's key is its commit's number and its index inside the commit, so the log is in
//! commit order. A commit saves its setting changes and declarations first, then its routed
//! rows, then a schedule's tick, and its summary last. The summary carries the commit layer:
//! when the commit happened and who made it.
//!
//! A record starts with a header that is never compressed: the record's form, its event type
//! and the few fields a reader filters on. For the summary these are the time and the
//! principal; for a setting, its name; for a declaration, the kind and name of what it
//! declared; for a row, its table, its key and the routes that selected it; for a tick, the
//! schedule's name and the routes that selected it. The body comes after the header. It holds
//! the rest of the change: the commit's rows and tables, the setting's values, the
//! declaration's statement, or the row's values; a tick's body is empty. A body of 256 bytes or more is kept
//! as one LZ4 block when that saves an eighth of it. A row's body that still takes more than
//! 1 KiB is kept in slices beside the log, as a large value is beside its row.
//!
//! A `PURGE` or a `DROP TABLE` erases the row events of the rows it takes: the record becomes one
//! byte, so its id stays and the ids kept stay without a gap.
//!
//! The oldest events are deleted first, and never the events of the commit being written. This
//! happens past `EVENT_LOG_MAX`, and when a write needs room at the disk limit. Deleting the
//! oldest keys first means a commit's summary is always the last of its events to go, so an
//! event that is kept can always find its commit layer.
//!
//! This file encodes, saves and reads saved events, and keeps the count of their bytes.
//! `old_events.rs` selects the oldest events to delete. For `PURGE` and `DROP TABLE`, it replaces
//! each event they reach with a one-byte tombstone under the same key.

use std::io;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::ReadableTable as _;

use std::borrow::Cow;
use std::collections::BTreeMap;

use super::disk::{
    EVENT, EVENT_BYTES, OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX, number, remove_slices, save_slices,
};
use super::failure::Stored;
use super::old_events::DeletingOldEvents;
use super::{Beside, Cell, ChangeSet, Key, Read, TableId, View, record, staged_bytes};
use crate::memory::Lease;
use crate::types::event::{
    Change, Commit, CommitSummary, Event, EventId, EventType, NameList, Principal, PrincipalRef,
    RowImage, SchemaObject, SchemaOp, SettingValue, Subject,
};
use crate::types::{ColumnDef, Error, Result, RowOperation, TxId, Value, heap_bytes};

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
    let index = u32::from_be_bytes(index.try_into().ok()?);
    (index < u32::MAX).then_some(EventId::new(TxId(u64::from_be_bytes(*commit)), index))
}

// The layout of a record. Every number is little-endian and every text is its length in four
// bytes followed by its UTF-8.
//
//   header   form (1), event type code (1), then by type:
//              commit       at (8), then who made it: the actor, and the one it acted for
//                           when the actor's tag has its high bit set
//              setting.set  the setting's name
//              schema.*     schema object code (1), the declared thing's name
//              row.*        table id (4), the table's name, the key (length (4) and bytes),
//                           route count (4), and each route's sink, event type and name
//   body     plain, or in the packed form its plain length (4) and one LZ4 block; in the
//            sliced forms, which only a row has, its bytes (8) and its first place (8) among
//            the slices of large values, holding what the body would be in place:
//              commit       rows (8), table count (4), each table's name
//              setting.set  from and to: a kind (1), and 8 bytes for a number
//              schema.*     the statement, to the end of the body
//              row.*        column count (4), each column's name, each value as a row's cell
//   erased   the form byte alone
//   subject  a tag (1): host, system, or an id followed by its issuer and its name, neither
//            empty. The one acted for has its own tag, never with the high bit set, so an
//            actor acts for at most one other.

pub(super) const ERASED: u8 = 0;
const PLAIN: u8 = 1;
const PACKED: u8 = 2;
const SLICED: u8 = 3;
const SLICED_PACKED: u8 = 4;
/// The bytes of a sliced body's place in the record: its length and its first place.
const SLICED_BODY: u64 = 16;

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

/// An event as it is stored: its header, then its body, packed when that saves room.
pub(super) fn encode(event: &Event<'_>, len: usize, lease: &mut Lease) -> EncodedEvent {
    let mut record = Vec::with_capacity(len);
    put_head(&mut record, event).expect("encoded_len checked every length");
    let head = record.len();
    put_body(&mut record, event.change()).expect("encoded_len checked every length");
    pack_body(record, head, lease)
}

/// The header: the form and type, then the fields a reader filters on. It is written plain;
/// `pack` changes only the form.
fn put_head(out: &mut impl io::Write, event: &Event<'_>) -> Result<()> {
    put(out, &[PLAIN, event.event_type().code()]);
    match event.change() {
        Change::CommitSummary(_) => {
            put(out, &event.commit().at().to_le_bytes());
            put_principal(out, event.commit().principal())
        }
        Change::Setting { name, .. } => put_text(out, name),
        Change::Schema { object, name, .. } => {
            put(out, &[object.code()]);
            put_text(out, name)
        }
        Change::RowInsert { .. } | Change::RowUpdate { .. } | Change::RowDelete { .. } => {
            Err(row_by_put_event())
        }
        Change::ScheduleDue { .. } => Err(tick_by_put_event()),
    }
}

/// A row event is saved by `put_row_event`, which reads the row itself.
fn row_by_put_event() -> Error {
    Error::PlanError("a row event is saved with its row, not as a change".to_owned())
}

/// A tick is saved by `put_schedule_due`, with the routes that selected it.
fn tick_by_put_event() -> Error {
    Error::PlanError("a schedule event must be saved with its routes".to_owned())
}

/// The body: what the change holds beyond its header.
fn put_body(out: &mut impl io::Write, change: &Change<'_>) -> Result<()> {
    match change {
        Change::CommitSummary(summary) => {
            put(out, &summary.row_count().to_le_bytes());
            put(out, &checked_len(summary.table_count())?);
            summary.tables().try_for_each(|name| put_text(out, name))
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
        Change::RowInsert { .. } | Change::RowUpdate { .. } | Change::RowDelete { .. } => {
            Err(row_by_put_event())
        }
        Change::ScheduleDue { .. } => Err(tick_by_put_event()),
    }
}

fn put_principal(out: &mut impl io::Write, principal: PrincipalRef<'_>) -> Result<()> {
    let on_behalf_of = principal.on_behalf_of();
    let flag = if on_behalf_of.is_some() { ON_BEHALF } else { 0 };
    put_subject(out, principal.actor(), flag)?;
    on_behalf_of.map_or(Ok(()), |subject| put_subject(out, subject, 0))
}

/// A subject: its tag with `flag` set on it, then its texts. An id with an empty issuer or
/// name, which only the crate's own `Subject::map` can make, is refused, since
/// `take_subject` would read it as damage.
fn put_subject(out: &mut impl io::Write, subject: &Subject<&str>, flag: u8) -> Result<()> {
    match subject {
        Subject::Host => put(out, &[HOST | flag]),
        Subject::System => put(out, &[SYSTEM | flag]),
        Subject::Id(issued) => {
            issued.check()?;
            put(out, &[ID | flag]);
            put_text(out, issued.issuer())?;
            put_text(out, issued.name())?;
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

fn put_text(out: &mut (impl io::Write + ?Sized), text: &str) -> Result<()> {
    put(out, &checked_len(text.len())?);
    put(out, text.as_bytes());
    Ok(())
}

/// A length as the four bytes a record keeps it in; refused when it does not fit in them.
fn checked_len(len: usize) -> Result<[u8; 4]> {
    let len = u32::try_from(len).map_err(|_| Error::EventTooLarge)?;
    Ok(len.to_le_bytes())
}

fn put(out: &mut (impl io::Write + ?Sized), bytes: &[u8]) {
    out.write_all(bytes).expect("writing to memory never fails");
}

impl ChangeSet {
    /// Saves the next event of this commit with the schedule and all
    /// selected routes. An empty route list still records the tick.
    pub(crate) fn put_schedule_due(
        &mut self,
        commit: Commit<'_>,
        schedule: &str,
        routes: &[EventRoute<'_>],
    ) -> Result<EventId> {
        let id = self.next_event(commit)?;
        let put_tick = |out: &mut dyn io::Write| -> Result<()> {
            put(out, &[PLAIN, EventType::ScheduleDue.code()]);
            put_text(out, schedule)?;
            put_routes(out, routes)
        };
        let mut len = record::Length(0);
        put_tick(&mut len)?;
        let charge = staged_bytes(&key(id), len.0 as u64);
        self.write_room(charge)?;
        let mut record = Vec::with_capacity(len.0);
        put_tick(&mut record)?;
        let encoded = EncodedEvent {
            record,
            compressor_room: 0,
        };
        self.stage_event(id, encoded, charge)
    }

    /// Saves a summary, setting or declaration. Rows and ticks must be
    /// saved through their own writers with the routes that matched. The event is charged as a staged record before its bytes are made, and
    /// it is packed when that saves room.
    pub(crate) fn put_event(&mut self, commit: Commit<'_>, change: Change<'_>) -> Result<EventId> {
        let event = Event::new(commit, self.next_event(commit)?.index(), change);
        let len = encoded_len(&event)?;
        let charge = staged_bytes(&key(event.id()), len as u64);
        self.write_room(charge)?;
        let encoded = encode(&event, len, &mut self.reserved);
        self.stage_event(event.id(), encoded, charge)
    }

    /// The id the next event takes, reserving the last index for an end-of-commit cursor.
    fn next_event(&self, commit: Commit<'_>) -> Result<EventId> {
        let index = self.next_event_index;
        (index < u32::MAX)
            .then_some(EventId::new(commit.id(), index))
            .ok_or(Error::EventTooLarge)
    }

    /// Stages `encoded` as event `id`, charged `charge`, and moves to the next index. The
    /// compressor's room stays in the transaction's reservation while the event is staged,
    /// where a write through counts it towards a part, and is given back after.
    fn stage_event(&mut self, id: EventId, encoded: EncodedEvent, charge: u64) -> Result<EventId> {
        let staged = self.stage_record(key(id), Some(encoded.record), charge);
        self.reserved.shrink(encoded.compressor_room);
        staged?;
        self.next_event_index = id.index() + 1;
        Ok(id)
    }

    /// The bytes of the events this commit has staged and not yet written, as `EVENT_BYTES`
    /// counts them. An older event it erased is no new event: `erased_event_bytes` counts it.
    pub(super) fn new_event_bytes(&self) -> u64 {
        let own = key(EventId::new(self.commit_number(), 0));
        let staged = self.vectors.range(own..Key(vec![EVENT + 1]));
        let staged = staged.filter_map(|(_, value)| value.as_ref());
        staged.map(|value| event_bill(value)).sum()
    }
}

/// The bytes a saved event counts for in `EVENT_BYTES`: its key and its record, and for a body
/// kept in slices, the body's bytes instead of the 16 bytes that say where the slices are. So an
/// event counts the same whether its body is in the record or in slices.
pub(crate) fn event_bill(value: &[u8]) -> u64 {
    let len = EVENT_KEY_BYTES + value.len() as u64;
    match sliced(value) {
        Some(body) => len - SLICED_BODY + body.bytes,
        None => len,
    }
}

/// The place of a row's body kept in slices, when the record is one. A body so long that the
/// event's bill would overflow 64 bits is no body any store holds: the record is damaged, and
/// it reads as none.
fn sliced(value: &[u8]) -> Option<Beside> {
    if !matches!(value.first(), Some(&(SLICED | SLICED_PACKED))) {
        return None;
    }
    let place = value.last_chunk::<16>()?;
    let bytes = u64::from_le_bytes(place[..8].try_into().ok()?);
    (EVENT_KEY_BYTES + value.len() as u64).checked_add(bytes)?;
    Some(Beside {
        bytes,
        place: u64::from_le_bytes(place[8..].try_into().ok()?),
    })
}

/// The table of the slices of large values and large event bodies.
type Slices<'t> = redb::Table<'t, u64, &'static [u8]>;

/// Stores a row event body larger than 1 KiB in slices and replaces the body in the record with
/// the place of those slices. Returns the bytes freed by shrinking the record's buffer. When the
/// event is removed or erased, removes the old body's slices instead.
pub(super) fn write_or_remove_body_slices(
    vectors: &mut redb::Table<&[u8], &[u8]>,
    (beside, free): (&mut Slices<'_>, &mut u64),
    key: &Key,
    value: Option<&mut Vec<u8>>,
    write: &redb::WriteTransaction,
) -> Stored<u64> {
    let (value, at, form) = match (body_slice_action(value.as_deref()), value) {
        (BodySlices::RemoveOld, _) => {
            let old = vectors
                .get(key.0.as_slice())?
                .and_then(|old| sliced(old.value()));
            return old.map_or(Ok(0), |old| remove_slices(beside, &old, write).map(|()| 0));
        }
        (BodySlices::Save { at, form }, Some(value)) => (value, at, form),
        _ => return Ok(0),
    };
    let section = &value[at..];
    let place = save_slices(beside, free, section, write)?;
    let bytes = section.len() as u64;
    value.truncate(at);
    value.extend(bytes.to_le_bytes());
    value.extend(place.to_le_bytes());
    value[0] = if form == PLAIN { SLICED } else { SLICED_PACKED };
    // The body is given back before the row encoder needs its buffer.
    let held = value.capacity();
    value.shrink_to_fit();
    Ok((held - value.capacity()) as u64)
}

/// What `write_or_remove_body_slices` does for a record staged under a saved event's key.
enum BodySlices {
    /// The event is removed or erased: the old body's slices, if any, go.
    RemoveOld,
    /// The record stays as it is.
    KeepInline,
    /// A row body past `BESIDE_FROM` bytes, from byte `at`, goes to slices.
    Save { at: usize, form: u8 },
}

fn body_slice_action(value: Option<&Vec<u8>>) -> BodySlices {
    let Some(value) = value.filter(|value| value.first() != Some(&ERASED)) else {
        return BodySlices::RemoveOld;
    };
    match split_head(value) {
        Some(SplitHead {
            form: form @ (PLAIN | PACKED),
            head: Head::Row { .. },
            body,
        }) if body.len() > record::BESIDE_FROM => BodySlices::Save {
            at: value.len() - body.len(),
            form,
        },
        _ => BodySlices::KeepInline,
    }
}

// A routed row: the routes that selected it and how its values are read for its event.

/// One destination selected when a row or tick committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EventRoute<'a> {
    /// The sink that is owed this delivery.
    pub(crate) sink: &'a str,
    /// The declared event type that matched.
    pub(crate) event_type: &'a str,
    /// The route name used for retry and replay.
    pub(crate) route: &'a str,
}

/// A row the commit changed, and its table's columns with the value an older row reads for each.
pub(crate) struct ChangedRow<'a> {
    pub(crate) table: TableId,
    pub(crate) table_name: &'a str,
    pub(crate) key: &'a Key,
    pub(crate) operation: RowOperation,
    pub(crate) columns: &'a [ColumnDef],
    pub(crate) missing: &'a [Value],
}

/// Where a changed row's values are: staged in the change set, or stored, as the commit leaves
/// it or, for a delete, as the write found it.
enum RowSource<'s> {
    Staged(&'s [Value], &'s [(usize, Beside)]),
    Stored(super::Row, bool),
}

impl ChangeSet {
    fn row_source(
        &self,
        row: &ChangedRow<'_>,
        cover: &mut crate::memory::PeakLease,
    ) -> Result<RowSource<'_>> {
        let staged = self
            .rows
            .get(&row.table.0)
            .and_then(|rows| rows.get(row.key));
        if let Some(staged) = staged
            && let Some(values) = staged.values.as_deref()
        {
            return Ok(RowSource::Staged(values, &staged.left));
        }
        let removed = row.operation == RowOperation::Delete;
        let view: &dyn Read = if removed { self.first() } else { self };
        let stored = view.row(row.table, row.key, cover)?;
        let stored = stored.ok_or_else(|| self.damaged("a changed row is not where it was"))?;
        Ok(RowSource::Stored(stored, removed))
    }

    fn source_value<'s>(
        &self,
        source: &'s RowSource<'_>,
        row: &ChangedRow<'s>,
        column: usize,
        lease: &mut Lease,
    ) -> Result<Cow<'s, Value>> {
        let missing = || {
            row.missing
                .get(column)
                .map_or(Cow::Owned(Value::Null), Cow::Borrowed)
        };
        match source {
            RowSource::Staged(values, left) => {
                match left.iter().find(|(slot, _)| *slot == column) {
                    Some((_, beside)) => self.base.load(beside, lease).map(Cow::Owned),
                    None => Ok(values.get(column).map_or_else(missing, Cow::Borrowed)),
                }
            }
            RowSource::Stored(stored, removed) => match stored.cells.get(column) {
                Some(Cell::Here(value)) => Ok(Cow::Borrowed(value)),
                Some(Cell::Beside(beside)) => {
                    let view = if *removed { self.first() } else { &self.base };
                    view.load(beside, lease).map(Cow::Owned)
                }
                None => Ok(missing()),
            },
        }
    }

    /// One value of a changed row. A large value is loaded, charged to `lease`.
    pub(crate) fn changed_value(
        &self,
        row: &ChangedRow<'_>,
        column: usize,
        lease: &mut Lease,
    ) -> Result<Cow<'_, Value>> {
        let mut cover = lease.peak_lease();
        let source = self.row_source(row, &mut cover)?;
        if let RowSource::Staged(values, left) = &source
            && !left.iter().any(|(slot, _)| *slot == column)
            && let Some(value) = values.get(column)
        {
            return Ok(Cow::Borrowed(value));
        }
        // A large value is charged as it is loaded, a stored one as it is copied out.
        let before = lease.bytes();
        let value = self.source_value(&source, row, column, lease)?;
        let loaded = lease.bytes() > before;
        let value = value.into_owned();
        if !loaded {
            lease.grow(heap_bytes(&value))?;
        }
        Ok(Cow::Owned(value))
    }

    /// Saves the row as the commit's next event. It reads the row itself, one large value at a
    /// time, so the row is never held twice.
    pub(crate) fn put_row_event(
        &mut self,
        commit: Commit<'_>,
        row: &ChangedRow<'_>,
        routes: &[EventRoute<'_>],
    ) -> Result<EventId> {
        let id = self.next_event(commit)?;
        let mut held = self.reserved.split(0);
        let mut loaded = self.reserved.split(0);
        let mut cover = self.reserved.peak_lease();
        let (record, head) = {
            let source = self.row_source(row, &mut cover)?;
            let mut each = |out: &mut dyn io::Write| -> Result<()> {
                put(out, &checked_len(row.columns.len())?);
                for column in row.columns {
                    put_text(out, &column.name)?;
                }
                for at in 0..row.columns.len() {
                    let value = self.source_value(&source, row, at, &mut loaded)?;
                    record::put_value(&mut Writer(&mut *out), &value);
                    drop(value);
                    loaded.shrink(loaded.bytes());
                }
                Ok(())
            };
            let mut head = record::Length(0);
            put_row_head(&mut head, row, routes)?;
            let mut body = record::Length(0);
            each(&mut body)?;
            held.grow((head.0 + body.0) as u64)?;
            let mut record = Vec::with_capacity(head.0 + body.0);
            put_row_head(&mut record, row, routes)?;
            each(&mut record)?;
            (record, head.0)
        };
        let len = record.len();
        let charge = staged_bytes(&key(id), len as u64);
        // The record's own bytes are already held: they move over instead of being charged again.
        self.write_room(charge - len as u64)?;
        held.give(&mut self.reserved, len as u64);
        let encoded = pack_body(record, head, &mut self.reserved);
        self.stage_event(id, encoded, charge)
    }
}

/// A writer of `io::Write` for the value encoder, which takes a sized one.
struct Writer<'w>(&'w mut dyn io::Write);
impl io::Write for Writer<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn put_row_head(
    out: &mut dyn io::Write,
    row: &ChangedRow<'_>,
    routes: &[EventRoute<'_>],
) -> Result<()> {
    put(out, &[PLAIN, row.operation.saved_event_type().code()]);
    put(out, &row.table.0.to_le_bytes());
    put_text(out, row.table_name)?;
    put(out, &checked_len(row.key.as_bytes().len())?);
    put(out, row.key.as_bytes());
    put_routes(out, routes)
}

/// The routes of a row or tick: their count, then each sink, event type and route name.
fn put_routes(out: &mut dyn io::Write, routes: &[EventRoute<'_>]) -> Result<()> {
    put(out, &checked_len(routes.len())?);
    for route in routes {
        put_text(out, route.sink)?;
        put_text(out, route.event_type)?;
        put_text(out, route.route)?;
    }
    Ok(())
}

/// A record ready to stage, and the compressor's room `lease` holds for it until it is staged.
pub(super) struct EncodedEvent {
    pub(super) record: Vec<u8>,
    pub(super) compressor_room: u64,
}

/// The record with its body after `head` packed, when that saves room.
fn pack_body(mut record: Vec<u8>, head: usize, lease: &mut Lease) -> EncodedEvent {
    let body_len = record.len() - head;
    let compressor_room = match u32::try_from(body_len) {
        Ok(unpacked) if body_len >= record::PACK_FROM => {
            let squeezed = record::squeeze_at(&mut record, head, head + 4, lease);
            if squeezed.packed {
                record[0] = PACKED;
                record[head..head + 4].copy_from_slice(&unpacked.to_le_bytes());
            }
            squeezed.compressor_room
        }
        _ => 0,
    };
    EncodedEvent {
        record,
        compressor_room,
    }
}

// Saved: what the commit's write does to the saved events.

/// Writes what a commit does to the saved events: deletes the old events it chose, adds the
/// bytes of its own, and moves the oldest-event mark to the first event kept. With no event
/// left, the mark goes just past the last one deleted.
///
/// A commit written through calls this once for each part it writes. The deletion goes with
/// the first part; each part adds the bytes of the events it carries.
pub(super) fn delete_old_events_and_update_log_metadata(
    (vectors, beside): (&mut redb::Table<&[u8], &[u8]>, &mut Slices<'_>),
    numbers: &mut redb::Table<u64, u64>,
    changes: &mut ChangeSet,
    write: &redb::WriteTransaction,
) -> Stored<()> {
    let added = changes.new_event_bytes();
    let erased = std::mem::take(&mut changes.erased_event_bytes);
    let deleting = changes.deleting_old_events.take();
    if added == 0 && erased == 0 && deleting.is_none() {
        return Ok(());
    }
    let mut retained = number(numbers, EVENT_BYTES)?
        .checked_sub(erased)
        .ok_or_else(|| {
            redb::Error::Corrupted("saved events erased past their count of bytes".to_owned())
        })?;
    // The oldest event moves when old events go, or when the log was empty before this part.
    let oldest_moves = retained == 0 || deleting.is_some();
    let mut past_deleted = None;
    if let Some(DeletingOldEvents { first, last, bytes }) = deleting {
        let (from, to) = (key(first), key(last));
        // A deleted row's body kept in slices goes with it, found one at a time so that no
        // read of the log is open while its slices are removed.
        let mut after = Included(from.0.clone());
        loop {
            let range = (after.as_ref().map(Vec::as_slice), Included(to.0.as_slice()));
            let mut found = None;
            for entry in vectors.range(range)? {
                let (key, value) = entry?;
                if let Some(body) = sliced(value.value()) {
                    found = Some((key.value().to_vec(), body));
                    break;
                }
            }
            let Some((key, body)) = found else {
                break;
            };
            remove_slices(beside, &body, write)?;
            after = Excluded(key);
        }
        vectors.retain_in(from.0.as_slice()..=to.0.as_slice(), |_, _| false)?;
        retained = retained.checked_sub(bytes).ok_or_else(|| {
            redb::Error::Corrupted("saved events deleted past their count of bytes".to_owned())
        })?;
        past_deleted = Some(last.following());
    }
    if oldest_moves && let Some(oldest) = first_saved(vectors)?.or(past_deleted) {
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

    /// Where the log begins, as the oldest-event mark says: the oldest saved event kept, or,
    /// when none is kept, the place just past the last one deleted.
    pub(crate) fn oldest_event_mark(&self) -> Result<EventId> {
        let commit = TxId(self.number(OLDEST_EVENT_COMMIT)?);
        let index = u32::try_from(self.number(OLDEST_EVENT_INDEX)?);
        let index = index.map_err(|_| self.damaged("an invalid oldest-event mark"))?;
        Ok(EventId::new(commit, index))
    }

    /// The newest saved event, `None` when none is kept.
    pub(crate) fn newest_saved_event(&self) -> Result<Option<EventId>> {
        let range = [EVENT].as_slice()..[EVENT + 1].as_slice();
        let Some(newest) = self.told(self.tables.vectors.range(range))?.next_back() else {
            return Ok(None);
        };
        let (newest, _) = self.told(newest)?;
        let id = event_id(newest.value()).ok_or_else(|| self.damaged("an invalid event key"))?;
        Ok(Some(id))
    }

    /// Counts one delivery for each route to `sink` of the saved events from `from` on, `from`
    /// included.
    pub(crate) fn deliveries_from(&self, sink: &str, from: EventId) -> Result<u64> {
        let mut deliveries = 0;
        self.events_oldest_first((Included(from), Unbounded), &mut |_, bytes| {
            deliveries += self.count_routes_to(bytes, sink, None)?;
            Ok(true)
        })?;
        Ok(deliveries)
    }

    /// Reads the stored record `bytes` of a saved event. A record that does not read is damage.
    pub(crate) fn read_event<'a>(&self, bytes: &'a [u8]) -> Result<StoredEvent<'a>> {
        read_event(bytes).ok_or_else(|| self.damaged("an invalid event record"))
    }

    /// Lends `each` the stored record of event `id`, and answers whether the store keeps one.
    pub(crate) fn with_event(
        &self,
        id: EventId,
        each: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<bool> {
        let found = self.told(self.tables.vectors.get(key(id).0.as_slice()))?;
        let Some(found) = found else {
            return Ok(false);
        };
        if id.index() == u32::MAX {
            return Err(self.damaged("an invalid event key"));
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
        let bounds = KeyBounds::new(Unbounded, below.map_or(Unbounded, Excluded));
        let range = bounds.range();
        let mut layer = CommitLayer::default();
        for stored in self.told(self.tables.vectors.range(range))?.rev() {
            let (key, value) = self.told(stored)?;
            let id = event_id(key.value()).ok_or_else(|| self.damaged("an invalid event key"))?;
            // An erased event is passed over: it keeps its id and nothing to show.
            let record = match self.read_event(value.value())? {
                StoredEvent::Kept(record) => record,
                StoredEvent::Erased => continue,
            };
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
        let summary = self.told(self.tables.vectors.range(range))?.next_back();
        let missing = || self.damaged("a saved commit does not end in its summary");
        let (key, value) = self.told(summary.ok_or_else(missing)?)?;
        let summary = match (event_id(key.value()), read_event(value.value())) {
            (Some(_), Some(StoredEvent::Kept(record))) => record.commit_layer(),
            _ => None,
        };
        let (at, principal) = summary.ok_or_else(missing)?;
        layer.keep(id, at, principal, lease)
    }
}

/// The stored keys that bound the saved events from one id to another.
struct KeyBounds {
    from: Bound<Vec<u8>>,
    to: Bound<Vec<u8>>,
}

impl KeyBounds {
    fn new(from: Bound<EventId>, to: Bound<EventId>) -> Self {
        let edge = |bound: Bound<EventId>, open| match bound {
            Included(id) => Included(key(id).0),
            Excluded(id) => Excluded(key(id).0),
            Unbounded => open,
        };
        Self {
            from: edge(from, Included(vec![EVENT])),
            to: edge(to, Excluded(vec![EVENT + 1])),
        }
    }

    fn range(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let from = self.from.as_ref().map(Vec::as_slice);
        (from, self.to.as_ref().map(Vec::as_slice))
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

/// What is stored under an event's id.
#[derive(Clone, Copy)]
pub(crate) enum StoredEvent<'a> {
    Kept(EventRecord<'a>),
    /// One byte, where a row event was.
    Erased,
}

impl<'a> StoredEvent<'a> {
    /// Every saved route to this sink. An erased event has none.
    pub(crate) fn routes_to<'s>(
        &self,
        sink: &'s str,
    ) -> impl Iterator<Item = EventRoute<'a>> + use<'a, 's> {
        let kept = match *self {
            StoredEvent::Kept(record) => Some(record),
            StoredEvent::Erased => None,
        };
        kept.into_iter()
            .flat_map(move |record| record.routes_to(sink))
    }
}

/// A saved event's record, read in place. Its header is read and checked at once; its body is
/// read only when the change is asked for.
#[derive(Clone, Copy)]
pub(crate) struct EventRecord<'a> {
    head: Head<'a>,
    body: Body<'a>,
}

/// The header of a row event, lent from the stored bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowHeader<'a> {
    pub(crate) table: TableId,
    pub(crate) table_name: &'a str,
    pub(crate) key: &'a [u8],
    routes: &'a [u8],
}

/// The routes saved in a header, already checked whole by `split_head`.
fn saved_routes(mut rest: &[u8]) -> impl Iterator<Item = EventRoute<'_>> {
    let count = take::<4>(&mut rest).map_or(0, |count| u32::from_le_bytes(*count));
    (0..count).map_while(move |_| take_route(&mut rest))
}

/// The count and routes at the start of `rest`, checked whole and lent from it.
fn take_routes<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let routes = *rest;
    let count = u32::from_le_bytes(*take(rest)?);
    for _ in 0..count {
        take_route(rest)?;
    }
    Some(&routes[..routes.len() - rest.len()])
}

/// One route of a row's or tick's header, as `put_routes` writes it.
fn take_route<'a>(bytes: &mut &'a [u8]) -> Option<EventRoute<'a>> {
    Some(EventRoute {
        sink: take_text(bytes)?,
        event_type: take_text(bytes)?,
        route: take_text(bytes)?,
    })
}

/// The unpacked body and the decoded values of one event, with the memory charged for them.
pub(crate) struct EventScratch {
    body: Vec<u8>,
    values: Vec<Value>,
    held: Lease,
}

impl EventScratch {
    pub(crate) fn new(held: Lease) -> Self {
        Self {
            body: Vec::new(),
            values: Vec::new(),
            held,
        }
    }

    /// Gives up the values of the row last read, still charged to the scratch's lease.
    pub(crate) fn take_values(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.values)
    }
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
    Row {
        operation: RowOperation,
        header: RowHeader<'a>,
    },
    Tick {
        schedule: &'a str,
        routes: &'a [u8],
    },
}

#[derive(Clone, Copy)]
enum Body<'a> {
    Plain(&'a [u8]),
    Packed {
        len: u64,
        block: &'a [u8],
    },
    /// In slices: what the body would be in place, packed or not, its bytes and first place.
    Sliced {
        bytes: u64,
        place: u64,
        packed: bool,
    },
}

/// Reads a saved event's header and finds its body; `None` when the bytes are not a record:
/// an unknown form, type, kind or subject, an empty issuer or name, an actor acting for one
/// who acts for another, a cut text, or text that is not UTF-8.
pub(super) fn read_event(bytes: &[u8]) -> Option<StoredEvent<'_>> {
    if bytes == [ERASED] {
        return Some(StoredEvent::Erased);
    }
    let SplitHead {
        form,
        head,
        body: mut rest,
    } = split_head(bytes)?;
    let body = match form {
        _ if matches!(head, Head::Tick { .. }) => {
            return (form == PLAIN && rest.is_empty()).then_some(StoredEvent::Kept(EventRecord {
                head,
                body: Body::Plain(rest),
            }));
        }
        PLAIN => Body::Plain(rest),
        PACKED => Body::Packed {
            len: u64::from(u32::from_le_bytes(*take(&mut rest)?)),
            block: rest,
        },
        SLICED | SLICED_PACKED if matches!(head, Head::Row { .. }) => {
            let kept = sliced(bytes).filter(|_| rest.len() as u64 == SLICED_BODY)?;
            let (bytes, place) = (kept.bytes, kept.place);
            let packed = form == SLICED_PACKED;
            Body::Sliced {
                bytes,
                place,
                packed,
            }
        }
        _ => return None,
    };
    Some(StoredEvent::Kept(EventRecord { head, body }))
}

/// A record read as far as its body: its form, its header, and the bytes after the header.
struct SplitHead<'a> {
    form: u8,
    head: Head<'a>,
    body: &'a [u8],
}

fn split_head(bytes: &[u8]) -> Option<SplitHead<'_>> {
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
        row_type @ (EventType::RowInsert | EventType::RowUpdate | EventType::RowDelete) => {
            let table = TableId(u32::from_le_bytes(*take(&mut rest)?));
            let table_name = take_text(&mut rest)?;
            let key = take_bytes(&mut rest)?;
            let routes = take_routes(&mut rest)?;
            let header = RowHeader {
                table,
                table_name,
                key,
                routes,
            };
            let operation = RowOperation::from_event_type(row_type)?;
            Head::Row { operation, header }
        }
        EventType::ScheduleDue => Head::Tick {
            schedule: take_text(&mut rest)?,
            routes: take_routes(&mut rest)?,
        },
    };
    Some(SplitHead {
        form,
        head,
        body: rest,
    })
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
            let name = take_text(bytes)?;
            Subject::id_ref(issuer, name).ok()
        }
        _ => None,
    }
}

impl<'a> EventRecord<'a> {
    pub(crate) fn event_type(&self) -> EventType {
        match self.head {
            Head::Commit { .. } => EventType::Commit,
            Head::Setting { .. } => EventType::SettingSet,
            Head::Schema { op, .. } => op.event_type(),
            Head::Row { operation, .. } => operation.saved_event_type(),
            Head::Tick { .. } => EventType::ScheduleDue,
        }
    }

    /// The saved routes of a row or tick, empty for other events.
    /// Reading the routes opens no body.
    pub(crate) fn routes(&self) -> impl Iterator<Item = EventRoute<'a>> + use<'a> {
        let routes = match self.head {
            Head::Row { header, .. } => header.routes,
            Head::Tick { routes, .. } => routes,
            _ => &[],
        };
        saved_routes(routes)
    }

    /// Every saved route to this sink, including distinct routes from the same event.
    pub(crate) fn routes_to<'s>(
        &self,
        sink: &'s str,
    ) -> impl Iterator<Item = EventRoute<'a>> + use<'a, 's> {
        self.routes().filter(move |route| route.sink == sink)
    }

    /// The object, table or schedule named by the event. Summaries have no subject.
    pub(crate) fn subject(&self) -> Option<&'a str> {
        match self.head {
            Head::Commit { .. } => None,
            Head::Setting { name } | Head::Schema { name, .. } => Some(name),
            Head::Tick { schedule, .. } => Some(schedule),
            Head::Row { header, .. } => Some(header.table_name),
        }
    }

    /// The commit layer a summary carries; `None` for every other event.
    pub(super) fn commit_layer(&self) -> Option<(i64, PrincipalRef<'a>)> {
        match self.head {
            Head::Commit { at, principal } => Some((at, principal)),
            Head::Setting { .. } | Head::Schema { .. } | Head::Row { .. } | Head::Tick { .. } => {
                None
            }
        }
    }

    /// `None` for an event that is not of a row. Does not read the body.
    pub(crate) fn row_header(&self) -> Option<RowHeader<'a>> {
        match self.head {
            Head::Row { header, .. } => Some(header),
            _ => None,
        }
    }

    /// The body as it is in place, unpacked and gathered from slices into `buffer` when it must
    /// be, charged to `lease` before it is made; `None` when a packed body is damaged.
    fn plain_body<'s>(
        &'s self,
        view: &View,
        buffer: &'s mut Vec<u8>,
        lease: &mut Lease,
    ) -> Result<Option<&'s [u8]>> {
        let unpack = |block: &[u8], len, lease: &mut Lease| {
            record::unsqueeze(block, len, |len| lease.grow(len))
        };
        let plain = match self.body {
            Body::Plain(body) => return Ok(Some(body)),
            Body::Packed { len, block } => unpack(block, len, lease)?,
            Body::Sliced {
                bytes,
                place,
                packed,
            } => {
                let gathered = view.gather(&Beside { bytes, place }, lease)?;
                if !packed {
                    *buffer = gathered;
                    return Ok(Some(buffer));
                }
                let Some((len, block)) = gathered.split_first_chunk::<4>() else {
                    return Ok(None);
                };
                let plain = unpack(block, u64::from(u32::from_le_bytes(*len)), lease)?;
                lease.shrink(gathered.len() as u64);
                plain
            }
        };
        Ok(plain.map(|plain| {
            *buffer = plain;
            buffer.as_slice()
        }))
    }

    /// The values of the row's columns that `wanted` keeps, by column name, read once into the
    /// map the caller is handed. The map's entries and names are charged to `lease` before it
    /// is filled, and each value as it is read. A column left out is stepped over undecoded.
    pub(crate) fn row_values(
        &self,
        view: &View,
        lease: &mut Lease,
        wanted: impl Fn(&str) -> bool,
    ) -> Result<BTreeMap<String, Value>> {
        let damaged = || view.damaged("an invalid row event");
        // A separate lease covers the temporary body buffer, so its charge ends here. The
        // caller's lease still covers the returned map.
        let (mut buffer, mut body_lease) = (Vec::new(), lease.split(0));
        let body = self
            .plain_body(view, &mut buffer, &mut body_lease)?
            .ok_or_else(damaged)?;
        let row_body = split_row_body(body).ok_or_else(damaged)?;
        let kept = row_body.names.iter().filter(|name| wanted(name));
        let (count, name_bytes) = kept.fold((0, 0), |(count, bytes), name| {
            (count + 1, bytes + name.len())
        });
        let entry = crate::memory::node::<(String, Value)>();
        lease.grow(count * entry + name_bytes as u64)?;
        let mut row = BTreeMap::new();
        let sound = read_row_values(row_body, lease, &wanted, |name, value| {
            row.insert(name.to_owned(), value);
        })?;
        sound.then_some(row).ok_or_else(damaged)
    }

    /// The event's change, which borrows from `scratch` what had to be unpacked or decoded.
    pub(crate) fn change<'s>(
        &'s self,
        view: &View,
        scratch: &'s mut EventScratch,
    ) -> Result<Option<Change<'s>>> {
        let EventScratch { body, values, held } = scratch;
        held.shrink(held.bytes());
        (*body, *values) = (Vec::new(), Vec::new());
        let Some(body) = self.plain_body(view, body, held)? else {
            return Ok(None);
        };
        let Head::Row { operation, header } = self.head else {
            return Ok(read_change(self.head, body));
        };
        let Some(row_body) = split_row_body(body) else {
            return Ok(None);
        };
        let names = row_body.names;
        held.grow(names.len() as u64 * size_of::<Value>() as u64)?;
        *values = Vec::with_capacity(names.len());
        if !read_row_values(row_body, held, &|_| true, |_, value| values.push(value))? {
            return Ok(None);
        }
        let Some(row) = RowImage::new(names, values) else {
            return Ok(None);
        };
        let table = header.table_name;
        Ok(Some(match operation {
            RowOperation::Insert => Change::RowInsert { table, row },
            RowOperation::Update => Change::RowUpdate { table, row },
            RowOperation::Delete => Change::RowDelete { table, row },
        }))
    }
}

/// A row's body: its column names, and the bytes of its values in the same order.
struct RowBody<'a> {
    names: NameList<'a>,
    values: &'a [u8],
}

/// Reads a row body's values in column order, charging each to `lease`, and hands each column
/// `wanted` keeps to `each` with its name; the others are stepped over undecoded. Answers false
/// when the body is damaged: a value cannot be read or stepped over, or bytes are left over
/// after the last.
fn read_row_values<'a>(
    RowBody { names, mut values }: RowBody<'a>,
    lease: &mut Lease,
    wanted: &dyn Fn(&str) -> bool,
    mut each: impl FnMut(&'a str, Value),
) -> Result<bool> {
    for name in names.iter() {
        if !wanted(name) {
            if record::skip_event_value(&mut values).is_none() {
                return Ok(false);
            }
            continue;
        }
        let Some(value) = record::read_value(&mut values, lease)? else {
            return Ok(false);
        };
        each(name, value);
    }
    Ok(values.is_empty())
}

fn split_row_body(mut body: &[u8]) -> Option<RowBody<'_>> {
    let count = u32::from_le_bytes(*take(&mut body)?);
    let names = NameList::take_stored(count, &mut body)?;
    Some(RowBody {
        names,
        values: body,
    })
}

/// The change from a header and its plain body; `None` when the body does not hold exactly
/// what the header's type says.
fn read_change<'a>(head: Head<'a>, mut body: &'a [u8]) -> Option<Change<'a>> {
    let change = match head {
        Head::Commit { .. } => {
            let row_count = u64::from_le_bytes(*take(&mut body)?);
            let count = u32::from_le_bytes(*take(&mut body)?);
            let tables = NameList::take_stored(count, &mut body)?;
            Change::CommitSummary(CommitSummary::new(row_count, tables))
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
        Head::Tick { schedule, .. } => Change::ScheduleDue { schedule },
        Head::Row { .. } => return None,
    };
    body.is_empty().then_some(change)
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
    std::str::from_utf8(take_bytes(bytes)?).ok()
}

fn take_bytes<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(u32::from_le_bytes(*take(bytes)?)).ok()?;
    let (taken, rest) = bytes.split_at_checked(len)?;
    *bytes = rest;
    Some(taken)
}

fn take<'a, const N: usize>(bytes: &mut &'a [u8]) -> Option<&'a [u8; N]> {
    let (taken, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(taken)
}
