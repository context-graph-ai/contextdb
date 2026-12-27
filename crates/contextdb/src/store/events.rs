//! Saved events are `EVENT` records in `data`. A commit writes its events in its own write, so
//! after a kill they are there exactly when the commit is.
//!
//! The records live in the `VECTORS` table under the first byte `EVENT` (13), beside the store's
//! other records that are not rows. `events/notes.rs` and `events/rows.rs` make the events a
//! commit saves, `query/show_events.rs` prints them for `SHOW EVENTS`, `maintenance/verify.rs` checks
//! them, and `commit/disk_control.rs` decides when the oldest are deleted for room.
//!
//! Each event's key is its commit's number and its index inside the commit, so the log is in
//! commit order. A commit saves its setting changes and declarations first, then its routed
//! rows, then a schedule's tick, and its summary last. The summary carries the commit layer:
//! when the commit happened, who made it and which event caused it, if any.
//!
//! A record starts with a header that is never compressed: the record's form, its event type
//! and the few fields a reader filters on. For the summary these are the time and the
//! principal; for a setting, its name; for a declaration, the kind and name of what it
//! declared; for a row, its table, key, access values and selecting routes; for a tick, the
//! schedule's name and the routes that selected it. The body comes after the header. It holds
//! the rest of the change: the commit's rows and tables, the setting's values, the
//! declaration's statement, a row's values or purge key, or an access refusal's rule and count;
//! a tick's body is empty. A body of 256 bytes or more is kept
//! as one LZ4 block when that saves an eighth of it. A row's body that still takes more than
//! 1 KiB is kept in slices beside the log, as a large value is beside its row.
//!
//! A `PURGE` or a `DROP TABLE` erases the row events of the rows it takes: the record becomes one
//! byte, so its id stays and the ids kept stay without a gap.
//!
//! The oldest events are deleted first, and never the events of the commit being written. This
//! happens past the retention limits, and when a write needs room at the disk limit. A commit's
//! summary stays while any of its events are kept, so they can always find their commit layer.
//!
//! This file encodes, saves and reads saved events, and keeps the count of their bytes.
//! `old_events.rs` selects the oldest events to delete. For `PURGE` and `DROP TABLE`, it replaces
//! each event they reach with a one-byte tombstone under the same key.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io;
use std::ops::Bound::{Excluded, Included};
use std::ops::Range;

use redb::ReadableTable as _;

use super::disk::{EVENT, EVENT_BYTES, OLDEST_EVENT_COMMIT, OLDEST_EVENT_INDEX, SLICE, number};
use super::failure::Stored;
use super::old_events::DeletingOldEvents;
use super::write::{remove_slices, save_slices};
use super::{Beside, Cell, ChangeSet, Key, Read, TableId, View, record};
use crate::byte_reader;
use crate::memory::{Lease, PeakLease, Quota};
use crate::types::event::{
    AccessDenialRule, Change, Commit, CommitCause, CommitSummary, EventId, EventType, NameList,
    Principal, PrincipalRef, RowImage, SchemaObject, SchemaOp, SettingValue, Subject,
};
use crate::types::{
    Ceiling, ColumnDef, ColumnType, ContextId, Damage, Error, Result, RowOperation, TxId, Uuid,
    Value,
};

mod log;

pub(super) use log::CommitLayer;
pub(crate) use log::Saved;

// Born: an event is given its key, made into bytes and staged in its commit.

/// The bytes a saved event's key takes, counted in `EVENT_BYTES` with its value: the `EVENT`
/// tag, the commit's 8-byte number and the event's 4-byte index, both big-endian.
pub(crate) const EVENT_KEY_BYTES: u64 = 13;
const EVENT_RANGE: Range<&[u8]> = &[EVENT]..&[EVENT + 1];

fn key_bytes(id: EventId) -> [u8; 13] {
    let mut bytes = [EVENT; 13];
    bytes[1..9].copy_from_slice(&id.commit().get().to_be_bytes());
    bytes[9..].copy_from_slice(&id.index().to_be_bytes());
    bytes
}

pub(super) fn key(id: EventId) -> Key {
    Key::from_bytes(&key_bytes(id))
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
//              commit       at (8), cause flags (1), optional event id (12) and depth (4),
//                           then who made it: the actor, and the one it acted for
//                           when the actor's tag has its high bit set
//              setting.set  the setting's name
//              schema.*     schema object code (1), the declared thing's name
//              row.*        table id (4), the table's name, the key (length (4) and bytes),
//                           access flags (1), then present context (16), label (text) and
//                           grant (16), then the same for the old access values when present,
//                           then route count (4), and each route's sink, event type and name
//              access.denied target (text)
//   body     plain, or in the packed form its plain length (4) and one LZ4 block; in the
//            sliced forms, which only a row has, its bytes (8) and its first place (8) among
//            the slices of large values, holding what the body would be in place:
//              commit       rows (8), table count (4), each table's name
//              setting.set  from and to: a kind (1), and 8 bytes for a number
//              schema.*     the statement, to the end of the body
//              row.*        column count (4), each column's name, each value as a row's cell,
//                           then omitted count (4) and names (except for row.purge, key only)
//              access.denied rule (1), count (8)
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
pub(super) fn encoded_len(commit: Commit<'_>, change: Change<'_>) -> Result<usize> {
    // A writer that only counts the bytes put through it (`store/record.rs`); nothing is kept.
    let mut len = record::Length(0);
    put_change(&mut len, commit, change, |written| written.0)?;
    Ok(len.0)
}

/// An event as it is stored: its header, then its body, packed when that saves room.
pub(super) fn encode(
    commit: Commit<'_>,
    change: Change<'_>,
    len: usize,
    lease: &mut Lease,
) -> EncodedEvent {
    let mut record = Vec::with_capacity(len);
    let head = put_change(&mut record, commit, change, Vec::len)
        .expect("encoded_len checked every length");
    pack_body(record, head, lease)
}

/// Counts or writes an event with no routes. Each change marks the end of its plain header
/// before writing the body, so compression leaves the fields used for filtering in place.
fn put_change<W: io::Write>(
    out: &mut W,
    commit: Commit<'_>,
    change: Change<'_>,
    position: impl FnOnce(&W) -> usize,
) -> Result<usize> {
    put(out, &[PLAIN, change.event_type().code()]);
    let head;
    match change {
        Change::CommitSummary(summary) => {
            put(out, &commit.at().to_le_bytes());
            put(out, &[u8::from(commit.cause().is_some())]);
            if let Some(cause) = commit.cause() {
                put(out, &cause.event_id().to_le_bytes());
                put(out, &cause.depth().to_le_bytes());
            }
            put_principal(out, commit.principal())?;
            head = position(out);
            put(out, &summary.row_count().to_le_bytes());
            put(out, &checked_len(summary.table_count())?);
            summary.tables().try_for_each(|name| put_text(out, name))?;
        }
        Change::Setting { name, from, to } => {
            put_text(out, name)?;
            head = position(out);
            put_setting(out, from);
            put_setting(out, to);
        }
        Change::Schema {
            object,
            name,
            statement,
            ..
        } => {
            put(out, &[object.code()]);
            put_text(out, name)?;
            head = position(out);
            put(out, statement.as_bytes());
        }
        Change::AccessDenied {
            target,
            rule,
            count,
        } => {
            put_text(out, target)?;
            head = position(out);
            put(out, &[rule.code()]);
            put(out, &count.to_le_bytes());
        }
        Change::ScheduleDue { .. }
        | Change::SinkSuspended { .. }
        | Change::ScheduleSuspended { .. }
        | Change::ScheduleMissed { .. }
        | Change::RowInsert { .. }
        | Change::RowUpdate { .. }
        | Change::RowDelete { .. }
        | Change::RowPurge { .. } => {
            return Err(Error::EventNeedsItsRow);
        }
    }
    Ok(head)
}

fn put_principal(out: &mut impl io::Write, principal: PrincipalRef<'_>) -> Result<()> {
    let on_behalf_of = principal.on_behalf_of();
    let flag = if on_behalf_of.is_some() { ON_BEHALF } else { 0 };
    put_subject(out, principal.actor(), flag)?;
    on_behalf_of.map_or(Ok(()), |subject| put_subject(out, subject, 0))
}

/// A subject: its tag with `flag` set on it, then its texts.
fn put_subject(out: &mut impl io::Write, subject: &Subject<&str>, flag: u8) -> Result<()> {
    match subject {
        Subject::Host => put(out, &[HOST | flag]),
        Subject::System => put(out, &[SYSTEM | flag]),
        Subject::Id(issued) => {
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
    let len = u32::try_from(len).map_err(|_| Error::EventPartTooLong)?;
    Ok(len.to_le_bytes())
}

fn put(out: &mut (impl io::Write + ?Sized), bytes: &[u8]) {
    out.write_all(bytes).expect("writing to memory never fails");
}

impl ChangeSet {
    /// Saves a job event even when no route selects it. Returns its id and bytes per route.
    pub(crate) fn put_job_event(
        &mut self,
        commit: Commit<'_>,
        kind: EventType,
        name: &str,
        count: u64,
        routes: &[EventRoute<'_>],
    ) -> Result<(EventId, u64)> {
        let id = self.next_event(commit)?;
        let put_job = |out: &mut dyn io::Write| -> Result<()> {
            put(out, &[PLAIN, kind.code()]);
            put_text(out, name)?;
            if kind != EventType::ScheduleDue {
                put(out, &count.to_le_bytes());
            }
            put_routes(out, routes)
        };
        let mut len = record::Length(0);
        put_job(&mut len)?;
        let charge = self.counted(&key(id), len.0 as u64)?;
        let mut record = Vec::with_capacity(len.0);
        put_job(&mut record)?;
        let encoded = EncodedEvent {
            record,
            compressor_room: 0,
        };
        self.stage_event(id, encoded, charge)
    }

    /// Saves a summary, setting, declaration or access refusal. Rows and ticks have their
    /// own writers for the routes that matched. The event is charged as a staged record
    /// before its bytes are made and packed when that saves room.
    pub(crate) fn put_event(&mut self, commit: Commit<'_>, change: Change<'_>) -> Result<EventId> {
        let id = self.next_event(commit)?;
        let len = encoded_len(commit, change)?;
        let charge = self.counted(&key(id), len as u64)?;
        let encoded = encode(commit, change, len, &mut self.reserved);
        self.stage_event(id, encoded, charge).map(|(id, _)| id)
    }

    /// The id the next event takes, reserving the last index for an end-of-commit cursor.
    fn next_event(&self, commit: Commit<'_>) -> Result<EventId> {
        let index = self.next_event_index;
        (index < u32::MAX)
            .then_some(EventId::new(commit.id(), index))
            .ok_or(Error::TooManyEvents)
    }

    /// Stages the event and returns its id and the bytes billed to each route. The compressor's
    /// room counts toward a streaming part until the record has been staged.
    fn stage_event(
        &mut self,
        id: EventId,
        encoded: EncodedEvent,
        charge: u64,
    ) -> Result<(EventId, u64)> {
        // Staging can flush a streaming part. Count the record while it is still here.
        let bill = event_bill(&encoded.record);
        let staged = self.stage_record(key(id), Some(encoded.record), charge);
        self.reserved.shrink(encoded.compressor_room);
        staged?;
        self.next_event_index = id.index() + 1;
        Ok((id, bill))
    }

    /// The bytes of the events this commit has staged and not yet written, as `EVENT_BYTES`
    /// counts them. Erased events are accounted for separately.
    pub(super) fn new_event_bytes(&self) -> u64 {
        if self.vectors.is_empty() {
            return 0;
        }
        self.staged_events(EventId::new(self.commit_number(), 0))
            .map(|(_, value)| event_bill(value))
            .sum()
    }

    /// Staged records from `from` on, skipping removals.
    pub(super) fn staged_events(&self, from: EventId) -> impl Iterator<Item = (&Key, &[u8])> {
        self.vectors
            .range(key(from)..Key::from_bytes(EVENT_RANGE.end))
            .filter_map(|(key, value)| Some((key, value.as_deref()?)))
    }
}

/// The bytes a saved event counts for in `EVENT_BYTES`: its key and its record, and for a body
/// kept in slices, the body's bytes instead of the 16 bytes that say where the slices are. So an
/// event counts the same whether its body is in the record or in slices.
pub(crate) fn event_bill(value: &[u8]) -> u64 {
    let len = EVENT_KEY_BYTES + value.len() as u64;
    sliced(value).map_or(len, |body| len - SLICED_BODY + body.bytes)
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

/// Stores a row event body larger than 1 KiB in slices and returns the header and place to
/// write in the log. The staged record stays whole until the write succeeds. When the event
/// is removed or erased, removes the old body's slices instead.
pub(super) fn write_or_remove_body_slices(
    vectors: &mut redb::Table<&[u8], &[u8]>,
    (beside, free): (&mut Slices<'_>, &mut u64),
    key: &Key,
    value: Option<&[u8]>,
    write: &redb::WriteTransaction,
    unwritten: &mut u64,
    reserved: &mut Lease,
) -> Stored<Option<crate::memory::Owned<Vec<u8>>>> {
    let Some(value) = value.filter(|v| v.first() != Some(&ERASED)) else {
        let old = vectors
            .get(key.0.as_slice())?
            .and_then(|old| sliced(old.value()));
        if let Some(old) = old {
            remove_slices(beside, &old, write)?;
        }
        return Ok(None);
    };
    let Some((form @ (PLAIN | PACKED), Head::Row(..), section)) = split_head(value) else {
        return Ok(None);
    };
    if section.len() <= record::BESIDE_FROM {
        return Ok(None);
    }
    let at = value.len() - section.len();
    let mut held = reserved.split(0);
    held.grow(at as u64 + SLICED_BODY)?;
    let bytes = section.len() as u64;
    let first = *free;
    let place = save_slices(beside, free, section, write).inspect_err(|_| {
        *unwritten = bytes.saturating_sub((*free - first) * SLICE as u64);
    })?;
    let mut header = [&value[..at], &bytes.to_le_bytes(), &place.to_le_bytes()].concat();
    header[0] = if form == PLAIN { SLICED } else { SLICED_PACKED };
    Ok(Some(crate::memory::Owned::charged(header, held)))
}

// A routed row: the routes that selected it and how its values are read for its event.

/// One destination selected when a row or tick committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EventRoute<'a> {
    /// The sink this delivery waits for.
    pub(crate) sink: &'a str,
    /// The declared event type that matched.
    pub(crate) event_type: &'a str,
    /// The route name used for retry and replay.
    pub(crate) route: &'a str,
}

/// The values of the columns that govern access to a row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Access<'a> {
    pub context: Option<ContextId>,
    pub label: Option<&'a str>,
    pub grant: Option<Uuid>,
}

/// A row the commit changed, and its table's columns with the value an older row reads for each.
pub(crate) struct ChangedRow<'a> {
    pub(crate) table: TableId,
    pub(crate) table_name: &'a str,
    pub(crate) key: &'a Key,
    pub(crate) operation: RowOperation,
    pub(crate) columns: &'a [ColumnDef],
    pub(crate) missing: &'a [Value],
    pub(crate) access: Access<'a>,
    pub(crate) access_before: Option<Access<'a>>,
    pub(crate) event_excluded: &'a [usize],
}

/// The key and access values of an erased row.
pub(crate) struct PurgedRow<'a> {
    pub table: TableId,
    pub table_name: &'a str,
    pub key: &'a Key,
    pub primary_key: &'a [(&'a str, Value)],
    pub access: Access<'a>,
}

/// Where a changed row's values are: staged in the change set, or stored, as the commit leaves
/// it or, for a delete, as the write found it.
enum RowSource<'s> {
    Staged(&'s [Value], &'s [(usize, Beside)]),
    Stored(super::Row, bool),
}

/// The values of a changed row as the tests of a condition ask for them, each test for one.
pub(crate) struct ChangedValues<'a> {
    changes: &'a ChangeSet,
    row: &'a ChangedRow<'a>,
    source: RowSource<'a>,
    quota: &'a Quota,
    /// What the value loaded last holds.
    loaded: std::cell::Cell<Option<Lease>>,
    _cover: PeakLease,
}

impl ChangedValues<'_> {
    /// The value of a column. One kept beside the row is loaded, and takes the place in memory of
    /// the one loaded before it, which its test is done with.
    pub(crate) fn value(&self, column: usize) -> Result<Cow<'_, Value>> {
        self.loaded.take();
        let mut lease = self.quota.lease(0, "a route's WHERE")?;
        let value = (self.changes).source_value(&self.source, self.row, column, &mut lease)?;
        self.loaded.set(Some(lease));
        Ok(value)
    }

    /// Whether the column has no value; none is loaded to say so.
    pub(crate) fn is_null(&self, column: usize) -> bool {
        self.source.beside(column).is_none() && *self.source.here(self.row, column) == Value::Null
    }

    /// Room for what a condition works out.
    pub(crate) fn peak_lease(&self) -> Result<PeakLease> {
        self.quota.peak_lease("a route's WHERE")
    }
}

impl RowSource<'_> {
    /// The value of a column that is not kept beside the row; for a row older than the column,
    /// what the column gives such a row.
    fn here<'a>(&'a self, row: &'a ChangedRow<'_>, column: usize) -> &'a Value {
        let value = match self {
            Self::Staged(values, _) => values.get(column),
            Self::Stored(stored, _) => match stored.cells.get(column) {
                Some(Cell::Here(value)) => Some(value),
                _ => None,
            },
        };
        value
            .or_else(|| row.missing.get(column))
            .unwrap_or(&Value::Null)
    }

    fn beside(&self, column: usize) -> Option<&Beside> {
        match self {
            Self::Staged(_, left) => left
                .iter()
                .find(|(at, _)| *at == column)
                .map(|(_, place)| place),
            Self::Stored(stored, _) => match stored.cells.get(column) {
                Some(Cell::Beside(place)) => Some(place),
                _ => None,
            },
        }
    }
}

impl ChangeSet {
    fn row_source(&self, row: &ChangedRow<'_>, cover: &mut PeakLease) -> Result<RowSource<'_>> {
        let removed = row.operation == RowOperation::Delete;
        if !removed
            && let Some(rows) = self.rows.get(&row.table.0)
            && let Some(staged) = rows.get(row.key)
            && let Some(values) = staged.values.as_deref()
        {
            return Ok(RowSource::Staged(values, &staged.left));
        }
        let view: &dyn Read = if removed { self.first() } else { self };
        let stored = view.row(row.table, row.key, cover)?;
        let stored = stored.ok_or_else(|| self.damaged(Damage::ChangedRow))?;
        Ok(RowSource::Stored(stored, removed))
    }

    fn source_value<'s>(
        &self,
        source: &'s RowSource<'_>,
        row: &'s ChangedRow<'_>,
        column: usize,
        lease: &mut Lease,
    ) -> Result<Cow<'s, Value>> {
        if let Some(place) = source.beside(column) {
            let view = match source {
                RowSource::Stored(_, true) => self.first(),
                _ => &self.base,
            };
            return view.load(place, lease).map(Cow::Owned);
        }
        Ok(Cow::Borrowed(source.here(row, column)))
    }

    /// Lends a changed value while its row is held. A value stored beside the row is
    /// already owned and charged to `lease` when handed to `read`.
    pub(crate) fn with_changed_value<T>(
        &self,
        row: &ChangedRow<'_>,
        column: usize,
        lease: &mut Lease,
        read: impl FnOnce(Cow<'_, Value>, &mut Lease) -> Result<T>,
    ) -> Result<T> {
        let mut cover = lease.peak_lease();
        let source = self.row_source(row, &mut cover)?;
        read(self.source_value(&source, row, column, lease)?, lease)
    }

    /// The values of a changed row, for conditions.
    pub(crate) fn changed_values<'a>(
        &'a self,
        row: &'a ChangedRow<'a>,
        quota: &'a Quota,
    ) -> Result<ChangedValues<'a>> {
        let mut cover = quota.peak_lease("a route's WHERE")?;
        let source = self.row_source(row, &mut cover)?;
        Ok(ChangedValues {
            changes: self,
            row,
            source,
            quota,
            loaded: std::cell::Cell::new(None),
            _cover: cover,
        })
    }

    /// Saves the row as the commit's next event, reading one large value at a time so the row
    /// is never held twice. The key and other required columns are in `always`. Exclusions
    /// take precedence, and the names of all omitted columns follow the saved values.
    /// Returns the event id and bytes per route.
    pub(crate) fn put_row_event(
        &mut self,
        commit: Commit<'_>,
        row: &ChangedRow<'_>,
        routes: &[EventRoute<'_>],
        always: &[usize],
        inline: Ceiling,
    ) -> Result<(EventId, u64)> {
        let id = self.next_event(commit)?;
        let mut held = self.reserved.split(0);
        let mut loaded = self.reserved.split(0);
        let mut cover = self.reserved.peak_lease();
        let (record, head) = {
            let source = self.row_source(row, &mut cover)?;
            let header = (row.table, row.table_name, row.key);
            let access = (row.access, row.access_before);
            let kind = row.operation.saved_event_type();
            let mut head = record::Length(0);
            put_row_head(&mut head, kind, header, access, routes)?;
            let mut body = record::Length(8); // The counts of the carried and omitted columns.
            held.grow(row.columns.len() as u64)?;
            let mut carried = vec![false; row.columns.len()];
            for (at, column) in row.columns.iter().enumerate() {
                put_text(&mut body, &column.name)?;
                let kind = column.column_type;
                let included = always.contains(&at);
                if event_omits_column(kind, row.event_excluded.contains(&at), included) {
                    continue;
                }
                let limit = match kind {
                    ColumnType::Text | ColumnType::Json if !included => inline.bytes(),
                    _ => None,
                };
                // Even compressed, the stored value is already too large. Leave it unread.
                if let Some(limit) = limit
                    && source.beside(at).is_some_and(|p| p.bytes > limit)
                {
                    continue;
                }
                let value = self.source_value(&source, row, at, &mut loaded)?;
                let len = record::value_len(&value);
                if limit.is_none_or(|max| len as u64 <= max) {
                    carried[at] = true;
                    body.0 += len;
                }
                drop(value);
                loaded.shrink(loaded.bytes());
            }
            held.grow((head.0 + body.0) as u64)?;
            let mut record = Vec::with_capacity(head.0 + body.0);
            put_row_head(&mut record, kind, header, access, routes)?;
            let carried = &carried;
            let columns = |saved| (0..carried.len()).filter(move |&at| carried[at] == saved);
            let names = |out: &mut Vec<u8>, saved| {
                put(out, &checked_len(columns(saved).count())?);
                columns(saved).try_for_each(|at| put_text(out, &row.columns[at].name))
            };
            names(&mut record, true)?;
            for at in columns(true) {
                let value = self.source_value(&source, row, at, &mut loaded)?;
                record::put_value(&mut record, &value);
                drop(value);
                loaded.shrink(loaded.bytes());
            }
            names(&mut record, false)?;
            (record, head.0)
        };
        let len = record.len();
        // The row bytes are already reserved. Transfer them without freeing them first.
        let charge = self.counted(&key(id), 0)? + len as u64;
        held.give(&mut self.reserved, len as u64);
        let encoded = pack_body(record, head, &mut self.reserved);
        self.stage_event(id, encoded, charge)
    }

    /// Saves the erased row's primary key and routes. Returns the event id and bytes per route.
    pub(crate) fn put_purge_event(
        &mut self,
        commit: Commit<'_>,
        row: &PurgedRow<'_>,
        routes: &[EventRoute<'_>],
    ) -> Result<(EventId, u64)> {
        let id = self.next_event(commit)?;
        let header = (row.table, row.table_name, row.key);
        let access = (row.access, None);
        let primary_key = row.primary_key;
        let put_body = |mut out: &mut dyn io::Write| -> Result<()> {
            put(out, &checked_len(primary_key.len())?);
            for (name, _) in primary_key {
                put_text(out, name)?;
            }
            for (_, value) in primary_key {
                record::put_value(&mut out, value);
            }
            Ok(())
        };
        let mut len = record::Length(0);
        put_row_head(&mut len, EventType::RowPurge, header, access, routes)?;
        let head = len.0;
        put_body(&mut len)?;
        let charge = self.counted(&key(id), len.0 as u64)?;
        let mut record = Vec::with_capacity(len.0);
        put_row_head(&mut record, EventType::RowPurge, header, access, routes)?;
        put_body(&mut record)?;
        let encoded = pack_body(record, head, &mut self.reserved);
        self.stage_event(id, encoded, charge)
    }
}

#[must_use]
pub(crate) fn event_omits_column(kind: ColumnType, excluded: bool, included: bool) -> bool {
    excluded || (matches!(kind, ColumnType::Vector(_)) && !included)
}

fn put_row_head(
    out: &mut impl io::Write,
    kind: EventType,
    (table, table_name, key): (TableId, &str, &Key),
    (access, before): (Access<'_>, Option<Access<'_>>),
    routes: &[EventRoute<'_>],
) -> Result<()> {
    put(out, &[PLAIN, kind.code()]);
    put(out, &table.0.to_le_bytes());
    put_text(out, table_name)?;
    put(out, &checked_len(key.as_bytes().len())?);
    put(out, key.as_bytes());
    put_access(out, access, u8::from(before.is_some()) << 3)?;
    if let Some(before) = before {
        put_access(out, before, 0)?;
    }
    put_routes(out, routes)
}

fn put_access(out: &mut impl io::Write, access: Access<'_>, flags: u8) -> Result<()> {
    let flags = flags
        | u8::from(access.context.is_some())
        | (u8::from(access.label.is_some()) << 1)
        | (u8::from(access.grant.is_some()) << 2);
    put(out, &[flags]);
    if let Some(context) = access.context {
        put(out, context.0.as_bytes());
    }
    if let Some(label) = access.label {
        put_text(out, label)?;
    }
    if let Some(grant) = access.grant {
        put(out, grant.as_bytes());
    }
    Ok(())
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
    changes: &ChangeSet,
    write: &redb::WriteTransaction,
) -> Stored<()> {
    let added = changes.new_event_bytes();
    let erased = changes.erased_event_bytes;
    let deleting = &changes.deleting_old_events;
    if added == 0 && erased == 0 && deleting.is_none() {
        return Ok(());
    }
    let mut retained = number(numbers, EVENT_BYTES)?
        .checked_sub(erased)
        .ok_or(Damage::EventCounts)?;
    // The oldest event moves when old events go, or when the log was empty before this part.
    let oldest_moves = retained == 0 || deleting.is_some();
    let mut past_deleted = None;
    if let Some(DeletingOldEvents {
        first,
        last,
        bytes,
        kept,
        ..
    }) = deleting
    {
        let (from, to) = (key(*first), key(*last));
        let stays = |key: &[u8]| event_id(key).is_some_and(|id| kept.binary_search(&id).is_ok());
        // A deleted row's body kept in slices goes with it, found one at a time so that no
        // read of the log is open while its slices are removed.
        let mut after = Included(from.0.clone());
        loop {
            let range = (after.as_ref().map(Vec::as_slice), Included(to.0.as_slice()));
            let mut found = None;
            for entry in vectors.range(range)? {
                let (key, value) = entry?;
                if !stays(key.value())
                    && let Some(body) = sliced(value.value())
                {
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
        vectors.retain_in(from.0.as_slice()..=to.0.as_slice(), |key, _| stays(key))?;
        retained = retained.checked_sub(*bytes).ok_or(Damage::EventCounts)?;
        past_deleted = Some(last.following());
    }
    if oldest_moves && let Some(oldest) = first_saved(vectors)?.or(past_deleted) {
        numbers.insert_discard(OLDEST_EVENT_COMMIT, oldest.commit().get())?;
        numbers.insert_discard(OLDEST_EVENT_INDEX, u64::from(oldest.index()))?;
    }
    let counted = retained.checked_add(added).ok_or(Damage::EventCounts)?;
    numbers.insert_discard(EVENT_BYTES, counted)?;
    Ok(())
}

/// The first saved event in the commit's write, if any is kept.
fn first_saved(vectors: &redb::Table<&[u8], &[u8]>) -> Stored<Option<EventId>> {
    let Some((key, _)) = vectors.range(EVENT_RANGE)?.next().transpose()? else {
        return Ok(None);
    };
    let damaged = || Damage::EventKey;
    Ok(Some(event_id(key.value()).ok_or_else(damaged)?))
}

/// What is stored under an event's id.
#[derive(Clone, Copy)]
pub(crate) enum StoredEvent<'a> {
    Kept(EventRecord<'a>),
    /// One byte, where a row event was.
    Erased,
}

impl<'a> StoredEvent<'a> {
    /// The saved routes of a row or tick, empty for other events. Opens no body.
    pub(crate) fn routes(self) -> impl Iterator<Item = EventRoute<'a>> {
        let head = match self {
            Self::Kept(record) => record.head,
            Self::Erased => return saved_routes(&[]),
        };
        saved_routes(match head {
            Head::Row(_, header) => header.routes,
            Head::Job { routes, .. } => routes,
            _ => &[],
        })
    }

    /// Every saved route to this sink, including distinct routes from the same event.
    pub(crate) fn routes_to<'s>(
        self,
        sink: &'s str,
    ) -> impl Iterator<Item = EventRoute<'a>> + use<'a, 's> {
        self.routes().filter(move |route| route.sink == sink)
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
    pub(crate) access: Access<'a>,
    pub(crate) access_before: Option<Access<'a>>,
    routes: &'a [u8],
}

/// The routes saved in a header, already checked whole by `split_head`.
fn saved_routes(mut rest: &[u8]) -> impl Iterator<Item = EventRoute<'_>> {
    let count = byte_reader::array::<4>(&mut rest).map_or(0, u32::from_le_bytes);
    (0..count).map_while(move |_| take_route(&mut rest))
}

/// The count and routes at the start of `rest`, checked whole and lent from it.
fn take_routes<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let routes = *rest;
    let count = u32::from_le_bytes(byte_reader::array(rest)?);
    for _ in 0..count {
        take_route(rest)?;
    }
    Some(&routes[..routes.len() - rest.len()])
}

/// One route of a row's or tick's header, as `put_routes` writes it.
fn take_route<'a>(bytes: &mut &'a [u8]) -> Option<EventRoute<'a>> {
    Some(EventRoute {
        sink: byte_reader::text_after_u32_le(bytes)?,
        event_type: byte_reader::text_after_u32_le(bytes)?,
        route: byte_reader::text_after_u32_le(bytes)?,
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
    Commit(i64, PrincipalRef<'a>, Option<CommitCause>),
    Setting(&'a str),
    Schema(SchemaOp, SchemaObject, &'a str),
    AccessDenied(&'a str),
    Row(EventType, RowHeader<'a>),
    Job {
        kind: EventType,
        name: &'a str,
        count: u64,
        routes: &'a [u8],
    },
}

#[derive(Clone, Copy)]
enum Body<'a> {
    Plain(&'a [u8]),
    Packed {
        len: u32,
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
    let (form, head, mut rest) = split_head(bytes)?;
    let body = match form {
        _ if matches!(head, Head::Job { .. }) && (form != PLAIN || !rest.is_empty()) => {
            return None;
        }
        PLAIN => Body::Plain(rest),
        PACKED => Body::Packed {
            len: u32::from_le_bytes(byte_reader::array(&mut rest)?),
            block: rest,
        },
        SLICED | SLICED_PACKED if matches!(head, Head::Row(..)) => {
            let kept = sliced(bytes).filter(|_| rest.len() as u64 == SLICED_BODY)?;
            Body::Sliced {
                bytes: kept.bytes,
                place: kept.place,
                packed: form == SLICED_PACKED,
            }
        }
        _ => return None,
    };
    Some(StoredEvent::Kept(EventRecord { head, body }))
}

/// A record read as far as its body: its form, its header, and the bytes after the header.
fn split_head(mut rest: &[u8]) -> Option<(u8, Head<'_>, &[u8])> {
    let [form, code] = byte_reader::array::<2>(&mut rest)?;
    let head = match EventType::from_code(code)? {
        EventType::Commit => {
            let at = i64::from_le_bytes(byte_reader::array(&mut rest)?);
            let cause = match byte_reader::array::<1>(&mut rest)? {
                [0] => None,
                [1] => {
                    let event_id = EventId::from_le_bytes(byte_reader::array(&mut rest)?);
                    let depth = u32::from_le_bytes(byte_reader::array(&mut rest)?);
                    Some(CommitCause::checked(event_id, depth)?)
                }
                _ => return None,
            };
            Head::Commit(at, take_principal(&mut rest)?, cause)
        }
        EventType::SettingSet => Head::Setting(byte_reader::text_after_u32_le(&mut rest)?),
        schema @ (EventType::SchemaCreate | EventType::SchemaAlter | EventType::SchemaDrop) => {
            let [object] = byte_reader::array(&mut rest)?;
            Head::Schema(
                SchemaOp::of(schema)?,
                SchemaObject::from_code(object)?,
                byte_reader::text_after_u32_le(&mut rest)?,
            )
        }
        EventType::AccessDenied => Head::AccessDenied(byte_reader::text_after_u32_le(&mut rest)?),
        kind @ (EventType::RowInsert
        | EventType::RowUpdate
        | EventType::RowDelete
        | EventType::RowPurge) => {
            let table = TableId(u32::from_le_bytes(byte_reader::array(&mut rest)?));
            let table_name = byte_reader::text_after_u32_le(&mut rest)?;
            let key = byte_reader::slice_after_u32_le(&mut rest)?;
            let [flags] = byte_reader::array(&mut rest)?;
            let access = take_access(flags & !8, &mut rest)?;
            let access_before = match (flags & 8 != 0, kind) {
                (false, _) => None,
                (true, EventType::RowUpdate) => {
                    let [before] = byte_reader::array(&mut rest)?;
                    Some(take_access(before, &mut rest)?)
                }
                (true, _) => return None,
            };
            let routes = take_routes(&mut rest)?;
            let header = RowHeader {
                table,
                table_name,
                key,
                access,
                access_before,
                routes,
            };
            Head::Row(kind, header)
        }
        kind @ (EventType::ScheduleDue
        | EventType::SinkSuspended
        | EventType::ScheduleSuspended
        | EventType::ScheduleMissed) => {
            let name = byte_reader::text_after_u32_le(&mut rest)?;
            let count = if kind == EventType::ScheduleDue {
                0
            } else {
                u64::from_le_bytes(byte_reader::array(&mut rest)?)
            };
            if matches!(
                kind,
                EventType::SinkSuspended | EventType::ScheduleSuspended
            ) && u32::try_from(count).is_err()
            {
                return None;
            }
            Head::Job {
                kind,
                name,
                count,
                routes: take_routes(&mut rest)?,
            }
        }
    };
    Some((form, head, rest))
}

fn take_access<'a>(flags: u8, bytes: &mut &'a [u8]) -> Option<Access<'a>> {
    if flags & !7 != 0 {
        return None;
    }
    let mut access = Access::default();
    if flags & 1 != 0 {
        access.context = Some(ContextId(Uuid::from_bytes(byte_reader::array(bytes)?)));
    }
    if flags & 2 != 0 {
        access.label = Some(byte_reader::text_after_u32_le(bytes)?);
    }
    if flags & 4 != 0 {
        access.grant = Some(Uuid::from_bytes(byte_reader::array(bytes)?));
    }
    Some(access)
}

fn take_principal<'a>(bytes: &mut &'a [u8]) -> Option<PrincipalRef<'a>> {
    let [tag] = byte_reader::array(bytes)?;
    let actor = take_subject(tag & !ON_BEHALF, bytes)?;
    if tag & ON_BEHALF == 0 {
        return Some(Principal::of(actor));
    }
    // The one acted for has a plain tag: with its high bit set it is no known tag.
    let [tag] = byte_reader::array(bytes)?;
    Some(Principal::delegated(actor, take_subject(tag, bytes)?))
}

fn take_subject<'a>(tag: u8, bytes: &mut &'a [u8]) -> Option<Subject<&'a str>> {
    match tag {
        HOST => Some(Subject::Host),
        SYSTEM => Some(Subject::System),
        ID => {
            let issuer = byte_reader::text_after_u32_le(bytes)?;
            let name = byte_reader::text_after_u32_le(bytes)?;
            Subject::id_ref(issuer, name).ok()
        }
        _ => None,
    }
}

impl<'a> EventRecord<'a> {
    pub(crate) fn job_count(&self) -> Option<u64> {
        if let Head::Job { count, .. } = self.head {
            Some(count)
        } else {
            None
        }
    }
    pub(crate) fn event_type(&self) -> EventType {
        match self.head {
            Head::Commit(..) => EventType::Commit,
            Head::Setting(_) => EventType::SettingSet,
            Head::Schema(op, ..) => op.event_type(),
            Head::Row(kind, _) => kind,
            Head::AccessDenied(_) => EventType::AccessDenied,
            Head::Job { kind, .. } => kind,
        }
    }

    /// The object, table or schedule named by the event. Summaries have no subject.
    pub(crate) fn subject(&self) -> Option<&'a str> {
        match self.head {
            Head::Commit(..) => None,
            Head::Setting(name) | Head::Schema(.., name) => Some(name),
            Head::Job { name, .. } => Some(name),
            Head::AccessDenied(target) => Some(target),
            Head::Row(_, header) => Some(header.table_name),
        }
    }

    /// The commit layer a summary carries; `None` for every other event.
    pub(super) fn commit_layer(&self) -> Option<(i64, PrincipalRef<'a>, Option<CommitCause>)> {
        match self.head {
            Head::Commit(at, principal, cause) => Some((at, principal, cause)),
            _ => None,
        }
    }

    /// `None` for an event that is not of a row. Does not read the body.
    pub(crate) fn row_header(&self) -> Option<RowHeader<'a>> {
        match self.head {
            Head::Row(_, header) => Some(header),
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
        let mut held = lease.split(0);
        let unpack = |block: &[u8], len, lease: &mut Lease| {
            record::unsqueeze(block, len, |len| lease.grow(len))
        };
        let plain = match self.body {
            Body::Plain(body) => return Ok(Some(body)),
            Body::Packed { len, block } => unpack(block, u64::from(len), &mut held)?,
            Body::Sliced {
                bytes,
                place,
                packed,
            } => {
                let mut slices = held.split(0);
                let gathered = view.gather(&Beside { bytes, place }, &mut slices)?;
                if packed {
                    let Some((len, block)) = gathered.split_first_chunk::<4>() else {
                        return Ok(None);
                    };
                    unpack(block, u64::from(u32::from_le_bytes(*len)), &mut held)?
                } else {
                    slices.give(&mut held, bytes);
                    Some(gathered)
                }
            }
        };
        Ok(plain.map(|plain| {
            held.give(lease, plain.len() as u64);
            *buffer = plain;
            buffer.as_slice()
        }))
    }

    /// The values of the row's columns that `wanted` keeps, by column name, read once into the
    /// map the caller is handed. The map's entries and names are charged to `lease` before it
    /// is filled, and each value as it is read. An unwanted value is stepped over undecoded.
    /// Also returns the names of columns left out when the event was saved.
    pub(crate) fn row_values(
        &self,
        view: &View,
        lease: &mut Lease,
        wanted: impl Fn(&str) -> bool,
    ) -> Result<(BTreeMap<String, Value>, Vec<String>)> {
        let damaged = || view.damaged(Damage::RowEvent);
        // A separate lease covers the temporary body buffer, so its charge ends here. The
        // caller's lease still covers the returned map.
        let mut body_lease = lease.split(0);
        let mut buffer = Vec::new();
        let mut body = self
            .plain_body(view, &mut buffer, &mut body_lease)?
            .ok_or_else(damaged)?;
        let names = take_names(&mut body).ok_or_else(damaged)?;
        let kept = names.iter().filter(|name| wanted(name));
        let entry = crate::memory::node::<(String, Value)>();
        let mut values = lease.split(0);
        values.grow(kept.map(|name| entry + name.len() as u64).sum())?;
        let mut row = BTreeMap::new();
        let kind = self.event_type();
        let omitted = read_row_values((names, body), &mut values, kind, &wanted, |name, value| {
            row.insert(name.to_owned(), value);
        })?
        .ok_or_else(damaged)?;
        let omitted_bytes = omitted
            .iter()
            .map(|name| (size_of::<String>() + name.len()) as u64)
            .sum();
        values.grow(omitted_bytes)?;
        let mut names = Vec::with_capacity(omitted.len());
        names.extend(omitted.iter().map(str::to_owned));
        let retained = row
            .iter()
            .map(|(name, value)| entry + name.len() as u64 + crate::types::heap_bytes(value));
        values.give(lease, omitted_bytes + retained.sum::<u64>());
        Ok((row, names))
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
        let Some(mut body) = self.plain_body(view, body, held)? else {
            return Ok(None);
        };
        let Head::Row(kind, header) = self.head else {
            return Ok(read_change(self.head, body));
        };
        let Some(names) = take_names(&mut body) else {
            return Ok(None);
        };
        held.grow(names.len() as u64 * size_of::<Value>() as u64)?;
        *values = Vec::with_capacity(names.len());
        let Some(omitted) = read_row_values((names, body), held, kind, &|_| true, |_, value| {
            values.push(value)
        })?
        else {
            return Ok(None);
        };
        let Some(row) = RowImage::new(names, values, omitted) else {
            return Ok(None);
        };
        let table = header.table_name;
        Ok(Some(match kind {
            EventType::RowInsert => Change::RowInsert { table, row },
            EventType::RowUpdate => Change::RowUpdate { table, row },
            EventType::RowDelete => Change::RowDelete { table, row },
            EventType::RowPurge => Change::RowPurge { table, key: row },
            _ => return Ok(None),
        }))
    }
}

/// A row's body starts with column names and the values in the same order.
/// Reads the values, charging each to `lease`, and hands each column
/// `wanted` keeps to `each` with its name; the others are stepped over undecoded. Returns the
/// omitted names that follow the values, or `None` when a value or the rest of the body is damaged.
fn read_row_values<'a>(
    (names, mut values): (NameList<'a>, &'a [u8]),
    lease: &mut Lease,
    kind: EventType,
    wanted: &dyn Fn(&str) -> bool,
    mut each: impl FnMut(&'a str, Value),
) -> Result<Option<NameList<'a>>> {
    for name in names.iter() {
        if wanted(name) {
            let Some(value) = record::read_value(&mut values, lease)? else {
                return Ok(None);
            };
            each(name, value);
        } else if record::skip_event_value(&mut values).is_none() {
            return Ok(None);
        }
    }
    let omitted = if kind == EventType::RowPurge {
        Some(NameList::staged(&[]))
    } else {
        take_names(&mut values)
    };
    Ok(omitted.filter(|_| values.is_empty()))
}

fn take_names<'a>(bytes: &mut &'a [u8]) -> Option<NameList<'a>> {
    NameList::take_stored(u32::from_le_bytes(byte_reader::array(bytes)?), bytes)
}

/// The change from a header and its plain body; `None` when the body does not hold exactly
/// what the header's type says.
fn read_change<'a>(head: Head<'a>, mut body: &'a [u8]) -> Option<Change<'a>> {
    let change = match head {
        Head::Commit(..) => {
            let row_count = u64::from_le_bytes(byte_reader::array(&mut body)?);
            let tables = take_names(&mut body)?;
            Change::CommitSummary(CommitSummary::new(row_count, tables))
        }
        Head::Setting(name) => Change::Setting {
            name,
            from: take_setting(&mut body)?,
            to: take_setting(&mut body)?,
        },
        Head::Schema(op, object, name) => Change::Schema {
            op,
            object,
            name,
            statement: std::str::from_utf8(std::mem::take(&mut body)).ok()?,
        },
        Head::Job {
            kind, name, count, ..
        } => match kind {
            EventType::ScheduleDue => Change::ScheduleDue { schedule: name },
            EventType::SinkSuspended => Change::SinkSuspended {
                sink: name,
                failures: count as u32,
            },
            EventType::ScheduleSuspended => Change::ScheduleSuspended {
                schedule: name,
                failures: count as u32,
            },
            EventType::ScheduleMissed => Change::ScheduleMissed {
                schedule: name,
                missed_runs: count,
            },
            _ => return None,
        },
        Head::AccessDenied(target) => {
            let rule = AccessDenialRule::from_code(byte_reader::array::<1>(&mut body)?[0])?;
            let count = u64::from_le_bytes(byte_reader::array(&mut body)?);
            if count == 0 {
                return None;
            }
            Change::AccessDenied {
                target,
                rule,
                count,
            }
        }
        Head::Row(..) => return None,
    };
    body.is_empty().then_some(change)
}

fn take_setting(bytes: &mut &[u8]) -> Option<SettingValue> {
    let [kind] = byte_reader::array(bytes)?;
    Some(match kind {
        DEFAULT => SettingValue::Default,
        UNLIMITED => SettingValue::Unlimited,
        WHOLE => SettingValue::Whole(u64::from_le_bytes(byte_reader::array(bytes)?)),
        // A ratio is a fraction from 0 to 1, as `SET` takes it; any other number is damage.
        RATIO => {
            let ratio = f64::from_bits(u64::from_le_bytes(byte_reader::array(bytes)?));
            SettingValue::Ratio(Some(ratio).filter(|ratio| (0.0..=1.0).contains(ratio))?)
        }
        _ => return None,
    })
}
