//! Storing a declaration: the bytes of a table's schema record, and the table read back from
//! them.
//!
//! A record begins with one byte that says which kind of record follows, and then holds
//! the table field by field. A number is its bytes, low byte first; the number of a column and
//! a length are four bytes. A text is its length in bytes and then its bytes. A list is its
//! length and then its items. A value that may be absent is one byte, 0 or 1, and then the
//! value when it is there. One of several kinds is one byte that says which.
//!
//! Reading trusts no byte: a length past the record's end, a byte that names no kind, a column
//! number that is no column and bytes left over are all damage.

use std::{io::Write, num::NonZeroU32};

use super::rules::{Count, RankPolicy, Reference};
use super::vector_column::MAX_VECTOR_DIMENSIONS;
use super::{Compaction, Kind, Quantization, Rules, Table, VectorColumn};
use crate::byte_reader;
use crate::memory::{Lease, PeakLease};
use crate::sql::{self, ast};
use crate::store::{CountId, IndexId, Read, TableId, VectorId, View};
use crate::types::{
    CatchUpRange, ColumnDef, ColumnDefault, ColumnType, ConflictPolicy, Damage, Error, EventSource,
    EventTypeDecl, FunctionDecl, History, IndexDecl, IndexType, KeptCounts, Language,
    MissedTickPolicy, Result, Retain, RetainUnit, RowOperation, ScheduleDecl, ScheduleKind,
    SinkDecl, SinkOverflowPolicy, SinkType, SortDirection, StateMachine, SyncDirection, TableMeta,
    TriggerDecl, TriggerType, Value, VectorSearchMode,
};

/// The kind of a table's record, and the only one this code reads.
const VERSION: u8 = 1; // Event records prepend their own kind to this one.

type Encoded<W = Vec<u8>> = (W, u64);

fn write_table<W: Write>(table: &mut Table, mut out: Encoded<W>) -> W {
    VERSION.put(&mut out);
    table.put(&mut out);
    table.heap = out.1 + table.shape_bytes();
    out.0
}

pub(super) fn measure(table: &mut Table) {
    struct Length(usize);
    impl Write for Length {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    table.stored = write_table(table, (Length(0), 0)).0 as u32;
}

/// The schema record of a table.
pub(super) fn encode(table: &mut Table) -> Vec<u8> {
    let bytes = write_table(table, (Vec::new(), 0));
    table.stored = bytes.len() as u32;
    bytes
}

/// The table a schema record was written from; damage when the bytes are not a record.
pub(super) fn decode(
    record: &[u8],
    view: &View,
    held: &mut Lease,
    cover: &mut PeakLease,
) -> Result<(Table, u64)> {
    let mut read = Reader::new(record, held, cover)?;
    let table = match u8::get(&mut read) {
        Some(VERSION) => Table::get(&mut read),
        _ => None,
    };
    if let Some(error) = read.refused.take() {
        return Err(error);
    }
    table
        .filter(|table| read.bytes.is_empty() && agrees(table))
        .map(|mut table| {
            read.held.shrink(read.funded - read.heap);
            table.heap = read.heap + table.shape_bytes();
            (table, read.heap)
        })
        .ok_or_else(|| view.damaged(Damage::TableRecord))
}

/// Whether every column and index a table's rules name by number is one of the table's.
fn agrees(table: &Table) -> bool {
    let (meta, rules) = (&table.meta, &table.rules);
    let has = |name: &String| meta.columns.iter().any(|c| c.name == *name);
    let references = rules.references.iter();
    let policies = rules.rank_policies.iter();
    let mut columns = (table.key.iter())
        .chain(&rules.immutable_columns)
        .chain(references.clone().flat_map(|reference| &reference.columns))
        .chain(&rules.context_column)
        .chain(&rules.expires_column)
        .chain(rules.scope_labels.iter().map(|(column, _)| column))
        .chain(rules.acl.iter().map(|(column, ..)| column))
        .chain(policies.flat_map(|policy| [&policy.column, &policy.anchor]));
    columns.all(|column| *column < meta.columns.len())
        && rules.event_excluded_columns.iter().all(|&column| {
            column < meta.columns.len()
                && !table.key.contains(&column)
                && rules.context_column != Some(column)
                && rules
                    .scope_labels
                    .as_ref()
                    .is_none_or(|(at, _)| *at != column)
                && rules.acl.as_ref().is_none_or(|(at, ..)| *at != column)
        })
        && rules
            .event_excluded_columns
            .windows(2)
            .all(|pair| pair[0] < pair[1])
        && meta
            .indexes
            .iter()
            .flat_map(|i| &i.columns)
            .all(|(name, _)| has(name))
        && table.index_ids.iter().all(|id| id.0 != u32::MAX)
        && rules.counts.iter().all(|c| {
            c.id.0 != u32::MAX
                && meta.indexes.get(c.index).is_some_and(|i| {
                    c.prefix > 0 && c.prefix <= i.columns.len() && i.index_type == IndexType::Values
                })
        })
        && table.vectors.iter().all(|v| {
            let column = meta.columns.iter().find(|c| c.name == v.column);
            v.id.0 != u32::MAX
                && column.is_some_and(|c| matches!(c.column_type, ColumnType::Vector(_)))
                && v.partition_key.iter().all(has)
        })
        && meta.state_machine.as_ref().is_none_or(|m| has(&m.column))
        && (meta.retain.is_some() == rules.retain_since.is_some())
        && table.missing.len() == meta.columns.len()
        && table.index_ids.len() == meta.indexes.len() + usize::from(meta.retain.is_some())
        && { references }.all(|reference| reference.index < meta.indexes.len())
}

/// What is left of a record being read.
struct Reader<'a, 'b> {
    bytes: &'a [u8],
    heap: u64,
    funded: u64,
    held: &'b mut Lease,
    cover: &'b mut PeakLease,
    refused: Option<Error>,
}

impl<'a, 'b> Reader<'a, 'b> {
    fn new(bytes: &'a [u8], held: &'b mut Lease, cover: &'b mut PeakLease) -> Result<Self> {
        let funded = super::SCHEMA * bytes.len() as u64;
        held.grow(funded)?;
        Ok(Self {
            bytes,
            heap: 0,
            funded,
            held,
            cover,
            refused: None,
        })
    }

    fn count(&mut self, bytes: u64) -> Option<()> {
        self.heap += bytes;
        if self.heap > self.funded {
            if let Err(error) = self.held.grow(self.heap - self.funded) {
                self.refused = Some(error);
                return None;
            }
            self.funded = self.heap;
        }
        Some(())
    }

    fn bytes(&mut self, count: usize) -> Option<&'a [u8]> {
        byte_reader::slice(&mut self.bytes, count)
    }
}

/// A value as a schema record holds it.
trait Stored: Sized {
    fn put(&self, out: &mut Encoded<impl Write>);

    /// The value at the front of what is left; `None` when the bytes there are not one.
    fn get(read: &mut Reader) -> Option<Self>;
}

macro_rules! numbers {
    ($($number:ty),*) => {$(
        impl Stored for $number {
            fn put(&self, out: &mut Encoded<impl Write>) {
                out.0.write_all(&self.to_le_bytes()).unwrap();
            }

            fn get(read: &mut Reader) -> Option<Self> {
                let bytes = read.bytes(size_of::<Self>())?;
                Some(Self::from_le_bytes(bytes.try_into().ok()?))
            }
        }
    )*};
}
numbers!(u8, u32, u64, u128, i64, f32, f64);

impl Stored for usize {
    fn put(&self, out: &mut Encoded<impl Write>) {
        (*self as u32).put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        u32::get(read).map(|number| number as usize)
    }
}

impl Stored for bool {
    fn put(&self, out: &mut Encoded<impl Write>) {
        u8::from(*self).put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}

impl Stored for String {
    fn put(&self, out: &mut Encoded<impl Write>) {
        out.1 += self.len() as u64;
        self.len().put(out);
        out.0.write_all(self.as_bytes()).unwrap();
    }

    fn get(read: &mut Reader) -> Option<Self> {
        let count = usize::get(read)?;
        let bytes = read.bytes(count)?;
        read.count(count as u64)?;
        String::from_utf8(bytes.to_vec()).ok()
    }
}

impl<T: Stored> Stored for Vec<T> {
    fn put(&self, out: &mut Encoded<impl Write>) {
        out.1 += (self.len() * size_of::<T>()) as u64;
        self.len().put(out);
        self.iter().for_each(|item| item.put(out));
    }

    fn get(read: &mut Reader) -> Option<Self> {
        // Every item takes a byte at least, so a length past the record's end stops there.
        let count = usize::get(read).filter(|&count| count <= read.bytes.len())?;
        read.count((count * size_of::<T>()) as u64)?;
        let mut values = Vec::with_capacity(count);
        values.extend((0..count).map_while(|_| T::get(read)));
        (values.len() == count).then_some(values)
    }
}

impl<T: Stored> Stored for Option<T> {
    fn put(&self, out: &mut Encoded<impl Write>) {
        self.is_some().put(out);
        self.iter().for_each(|value| value.put(out));
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match bool::get(read)? {
            true => T::get(read).map(Some),
            false => Some(None),
        }
    }
}

macro_rules! tuples {
    ($(($($item:ident $at:tt),*))*) => {$(
        impl<$($item: Stored),*> Stored for ($($item,)*) {
            fn put(&self, out: &mut Encoded<impl Write>) {
                $(self.$at.put(out);)*
            }

            fn get(read: &mut Reader) -> Option<Self> {
                Some(($($item::get(read)?,)*))
            }
        }
    )*};
}
tuples!((A 0, B 1) (A 0, B 1, C 2));

/// A type whose record is its fields in this order. A field after `;` is not stored: it is
/// worked out from the others when the table is loaded.
macro_rules! fields {
    ($($name:ty { $($field:tt),* $(; $($made:ident),*)? })*) => {$(
        impl Stored for $name {
            fn put(&self, out: &mut Encoded<impl Write>) {
                $(self.$field.put(out);)*
            }

            fn get(read: &mut Reader) -> Option<Self> {
                Some(Self {
                    $($field: Stored::get(read)?,)*
                    $($($made: Default::default(),)*)?
                })
            }
        }
    )*};
}
fields! {
    TableId { 0 }
    IndexId { 0 }
    VectorId { 0 }
    CountId { 0 }
    Table { id, name, meta, index_ids, vectors, key, key_is_element, missing, rules; shapes, stored, heap }
    TableMeta {
        columns, unique_constraints, indexes, immutable, state_machine, dag, retain, history,
        sync, conflict, kept_counts; immutable_columns, event_excluded_columns, expires_column, delivery_manifest, edge_discard, propagation_rules, propagate_edges, exclude_vector_states, vectors, scope_label
    }
    ColumnDef { name, column_type, nullable, primary_key, unique, default; word_search }
    IndexDecl { name, columns, index_type }
    VectorColumn {
        id, column, partition_key, max_partitions, search_mode, indexing_threshold, probes, compaction,
        quantization
    }
    StateMachine { column, transitions }
    Retain { count, unit, sync_safe }
    Rules {
        immutable_columns, references, propagate_edges, exclude_vector_states,
        delivery_manifest, edge_discard, counts, context_column, scope_labels, acl,
        rank_policies, expires_column, retain_since, event_excluded_columns
    }
    Reference { columns, parent, parent_columns, on_state, index, follows_parent_purge }
    Count { id, index, prefix }
    RankPolicy { column, anchor, policy }
    ast::Propagation { on_state, set, max_depth, abort_on_failure }
    ast::EdgePropagation { edge_type, direction, rule }
    ast::ScopeLabels { read, write }
    ast::RankPolicy { table, column, formula, sort_key }
}

/// A type that is one of these kinds and nothing more: one byte, the kind's place here.
macro_rules! kinds {
    ($($name:ty { $($kind:ident),* })*) => {$(
        impl Stored for $name {
            fn put(&self, out: &mut Encoded<impl Write>) {
                (*self as u8).put(out);
            }

            fn get(read: &mut Reader) -> Option<Self> {
                let kind = u8::get(read)?;
                [$(Self::$kind),*].into_iter().find(|known| *known as u8 == kind)
            }
        }
    )*};
}
kinds! {
    SortDirection { Asc, Desc }
    VectorSearchMode { Auto, Exact, Indexed }
    Quantization { F32, Sq8 }
    RetainUnit { Seconds, Minutes, Hours, Days }
    History { All, CurrentOnly }
    SyncDirection { Off, PushOnly, PullOnly, TwoWay }
    ConflictPolicy { KeepFirst, KeepLatest }
    ast::EdgeDiscard { Never, AfterOutcome, Always }
}

impl Stored for Language {
    fn put(&self, out: &mut Encoded<impl Write>) {
        self.name().to_owned().put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        Language::named(&String::get(read)?)
    }
}

impl Stored for IndexType {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            IndexType::Values => 0u8.put(out),
            IndexType::JsonPath(path) => {
                1u8.put(out);
                path.put(out);
            }
            IndexType::Words(language) => (2u8, *language).put(out),
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(IndexType::Values),
            1 => Stored::get(read).map(IndexType::JsonPath),
            2 => Stored::get(read).map(IndexType::Words),
            _ => None,
        }
    }
}

impl Stored for ColumnType {
    fn put(&self, out: &mut Encoded<impl Write>) {
        let kind: (u8, usize) = match *self {
            ColumnType::Integer => (0, 0),
            ColumnType::Real => (1, 0),
            ColumnType::Text => (2, 0),
            ColumnType::Boolean => (3, 0),
            ColumnType::Json => (4, 0),
            ColumnType::Uuid => (5, 0),
            ColumnType::Timestamp => (6, 0),
            ColumnType::TxId => (7, 0),
            ColumnType::Vector(size) => (8, size),
        };
        kind.put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        let (kind, size) = <(u8, usize)>::get(read)?;
        Some(match kind {
            0 => ColumnType::Integer,
            1 => ColumnType::Real,
            2 => ColumnType::Text,
            3 => ColumnType::Boolean,
            4 => ColumnType::Json,
            5 => ColumnType::Uuid,
            6 => ColumnType::Timestamp,
            7 => ColumnType::TxId,
            8 if (1..=MAX_VECTOR_DIMENSIONS).contains(&size) => ColumnType::Vector(size),
            _ => return None,
        })
    }
}

impl Stored for ColumnDefault {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            ColumnDefault::Now => 0u8.put(out),
            ColumnDefault::Uuidv7 => 2u8.put(out),
            ColumnDefault::Literal(value) => {
                1u8.put(out);
                value.put(out);
            }
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(ColumnDefault::Now),
            1 if !matches!(read.bytes.first().copied(), Some(7 | 8 | 0x88)) => Value::get(read)
                .filter(|v| match v {
                    Value::Float64(real) => real.is_finite(),
                    _ => matches!(
                        v,
                        Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Text(_)
                    ),
                })
                .map(ColumnDefault::Literal),
            2 => Some(ColumnDefault::Uuidv7),
            _ => None,
        }
    }
}

/// A default's value, and what a row with no cell for a column reads as.
impl Stored for Value {
    fn put(&self, out: &mut Encoded<impl Write>) {
        out.1 += crate::types::heap_bytes(self);
        crate::store::put_value(&mut out.0, self);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match crate::store::value_prefix(&mut read.bytes, read.cover) {
            Ok(Some(value)) => {
                read.count(crate::types::heap_bytes(&value))?;
                Some(value)
            }
            Ok(None) => None,
            Err(error) => {
                read.refused = Some(error);
                None
            }
        }
    }
}

impl Stored for Compaction {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match *self {
            Compaction::None => 0u8.put(out),
            Compaction::Percent { change, tombstone } => (1u8, change, tombstone).put(out),
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(Compaction::None),
            1 => Some(Compaction::Percent {
                change: Stored::get(read)?,
                tombstone: Stored::get(read)?,
            }),
            _ => None,
        }
    }
}

impl Stored for KeptCounts {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            KeptCounts::None => 0u8.put(out),
            KeptCounts::AllPrefixes => 1u8.put(out),
            KeptCounts::Lists(lists) => {
                2u8.put(out);
                lists.put(out);
            }
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(KeptCounts::None),
            1 => Some(KeptCounts::AllPrefixes),
            2 => Stored::get(read).map(KeptCounts::Lists),
            _ => None,
        }
    }
}

/// What a trigger runs: one byte, 0 for the program's Rust code and 1 for a function, then the
/// function's name.
impl Stored for TriggerType {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            TriggerType::Callback => 0u8.put(out),
            TriggerType::Function { name } => {
                1u8.put(out);
                name.put(out);
            }
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(TriggerType::Callback),
            1 => Stored::get(read).map(|name| TriggerType::Function { name }),
            _ => None,
        }
    }
}

/// Stores the source of an event type with its own tag.
impl Stored for EventSource {
    /// Writes 0, the row table and operation, 1 and the schedule name, or 2 and the purge table.
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            EventSource::Row { table, operation } => {
                0u8.put(out);
                table.put(out);
                operation.put(out);
            }
            EventSource::Schedule { schedule } => {
                1u8.put(out);
                schedule.put(out);
            }
            EventSource::SinkSuspended { sink } => {
                3u8.put(out);
                sink.put(out);
            }
            EventSource::ScheduleSuspended { schedule } => {
                4u8.put(out);
                schedule.put(out);
            }
            EventSource::ScheduleMissed { schedule } => {
                5u8.put(out);
                schedule.put(out);
            }
            EventSource::Purge { table } => {
                2u8.put(out);
                table.put(out);
            }
        }
    }

    /// Rejects unknown source tags and incomplete names or operations.
    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Stored::get(read).map(|(table, operation)| EventSource::Row { table, operation }),
            1 => Stored::get(read).map(|schedule| EventSource::Schedule { schedule }),
            2 => Stored::get(read).map(|table| EventSource::Purge { table }),
            3 => Stored::get(read).map(|sink| EventSource::SinkSuspended { sink }),
            4 => Stored::get(read).map(|schedule| EventSource::ScheduleSuspended { schedule }),
            5 => Stored::get(read).map(|schedule| EventSource::ScheduleMissed { schedule }),
            _ => None,
        }
    }
}

/// Stores a callback tag or a function tag followed by its name.
impl Stored for SinkType {
    /// Writes the sink action and counts any function name in the heap charge.
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            SinkType::Callback => 0u8.put(out),
            SinkType::Function { name } => {
                1u8.put(out);
                name.put(out);
            }
        }
    }

    /// Rejects unknown kinds and a function without its name.
    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(SinkType::Callback),
            1 => Stored::get(read).map(|name| SinkType::Function { name }),
            _ => None,
        }
    }
}

/// Stores only the fields that apply to this schedule.
impl Stored for ScheduleKind {
    /// Writes the SaveTick tag alone or the Callback tag, name and policy.
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            ScheduleKind::SaveTick => 0u8.put(out),
            ScheduleKind::Callback {
                name,
                missed_tick_policy,
            } => {
                1u8.put(out);
                name.put(out);
                missed_tick_policy.put(out);
            }
        }
    }

    /// Rejects unknown tags and incomplete callback records.
    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(ScheduleKind::SaveTick),
            1 => Stored::get(read).map(|(name, missed_tick_policy)| ScheduleKind::Callback {
                name,
                missed_tick_policy,
            }),
            _ => None,
        }
    }
}

/// Stores the policy's tag, and the range behind `'catch-up'`.
impl Stored for MissedTickPolicy {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match self {
            Self::Skip => 0u8.put(out),
            Self::CatchUp(range) => {
                1u8.put(out);
                range.put(out);
            }
            Self::FailAndAudit => 2u8.put(out),
        }
    }

    fn get(read: &mut Reader) -> Option<Self> {
        match u8::get(read)? {
            0 => Some(Self::Skip),
            1 => Stored::get(read).map(Self::CatchUp),
            2 => Some(Self::FailAndAudit),
            _ => None,
        }
    }
}

/// Stores the two numbers of the range, each of them only when the range has it.
impl Stored for CatchUpRange {
    fn put(&self, out: &mut Encoded<impl Write>) {
        match *self {
            Self::All => (None, None),
            Self::Last { runs } => (Some(runs), None),
            Self::Within { seconds } => (None, Some(seconds)),
            Self::LastWithin { runs, seconds } => (Some(runs), Some(seconds)),
        }
        .put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        Some(match Stored::get(read)? {
            (None, None) => Self::All,
            (Some(runs), None) => Self::Last { runs },
            (None, Some(seconds)) => Self::Within { seconds },
            (Some(runs), Some(seconds)) => Self::LastWithin { runs, seconds },
        })
    }
}

/// The WHERE of a route is stored as its SQL and read again.
impl Stored for ast::RouteCondition {
    fn put(&self, out: &mut Encoded<impl Write>) {
        out.1 += sql::planning(&self.text);
        self.text.put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        let text = String::get(read)?;
        read.count(sql::planning(&text))?;
        sql::route_condition(&text).ok()
    }
}

fields! {
    TriggerDecl { name, table, operation, including_sync, trigger_type }
    FunctionDecl { name, text }
    EventTypeDecl { name, source, include_columns }
    SinkDecl { name, sink_type, max_waiting_bytes, overflow_policy, suspend_after_failures }
    ast::DeclaredRoute { name, event_type, sink, condition }
    ScheduleDecl { name, every_ms, kind, suspend_after_failures }
}
kinds! {
    Kind { Table, Trigger, EventType, Sink, Route, Schedule, Function }
    RowOperation { Insert, Update, Delete }
    SinkOverflowPolicy { DropOldest, RefuseWrites }
}
impl Stored for NonZeroU32 {
    fn put(&self, out: &mut Encoded<impl Write>) {
        self.get().put(out);
    }

    fn get(read: &mut Reader) -> Option<Self> {
        Self::new(u32::get(read)?)
    }
}
pub(super) fn encode_named(event: &ast::NamedDeclaration) -> Encoded {
    use ast::NamedDeclaration::*;
    let mut out = (vec![event.identity().0 as u8, VERSION], 0);
    match event {
        Trigger(d) => d.put(&mut out),
        EventType(d) => d.put(&mut out),
        Sink(d) => d.put(&mut out),
        Route(d) => d.put(&mut out),
        Schedule(d) => d.put(&mut out),
        Function(d) => d.put(&mut out),
    }
    out
}
pub(super) fn decode_named(
    bytes: &[u8],
    view: &View,
    held: &mut Lease,
    cover: &mut PeakLease,
) -> Result<(ast::NamedDeclaration, u64)> {
    use ast::NamedDeclaration::*;
    let mut read = Reader::new(bytes, held, cover)?;
    let parsed = (|| {
        let kind = Kind::get(&mut read)?;
        if u8::get(&mut read)? != VERSION {
            return None;
        }
        Some(match kind {
            Kind::Trigger => Trigger(Stored::get(&mut read)?),
            Kind::EventType => EventType(Stored::get(&mut read)?),
            Kind::Sink => Sink(Stored::get(&mut read)?),
            Kind::Route => Route(Stored::get(&mut read)?),
            Kind::Schedule => Schedule(Stored::get(&mut read)?),
            Kind::Function => Function(Stored::get(&mut read)?),
            Kind::Table => return None,
        })
    })();
    if let Some(error) = read.refused.take() {
        return Err(error);
    }
    parsed
        .filter(|_| read.bytes.is_empty())
        .map(|event| {
            read.held.shrink(read.funded - read.heap);
            (event, read.heap)
        })
        .ok_or_else(|| view.damaged(Damage::NamedRecord))
}
