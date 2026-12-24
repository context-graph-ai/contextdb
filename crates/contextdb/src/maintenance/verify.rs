//! `verify` reads every record of one committed view and checks that the store agrees with
//! itself. It answers how many bytes each table takes, or names the first damage it finds.
//!
//! It walks the records once, in key order, and checks each one as it meets it:
//!
//! - A row belongs to a declared table, has no more cells than the table has columns, and its
//!   large values kept beside it load. Each index it calls for an entry in is counted.
//! - A version of a row belongs to a declared table and has no undeclared cells either.
//! - An index entry points at a row that exists, and that row gives back the same entry. A
//!   kept count over the index checks each of its groups as the index's entries go by.
//! - A schedule's cursor belongs to a declared schedule.
//! - A sink's pending delivery comes before the sink's next event and names a kept event that
//!   routes to that sink by that route.
//! - A vector record agrees with its column (`vector::verify_record`).
//! - The saved events' indexes rise inside a commit and every retained commit ends with its
//!   summary. Retention can leave gaps between kept events. A purged event's tombstone keeps
//!   its place. The large body of a kept event loads from its slices.
//!
//! After the walk it checks the totals: the saved events against the store's oldest-event mark
//! and its count of their bytes, each sink's waiting deliveries and bytes against the pending
//! records and log entries it is owed, and each table's row count, index
//! entry counts and kept counts against what the walk met.

use std::collections::BTreeMap;
use std::ops::Bound::Included;

use crate::memory::{Lease, PeakLease, Quota};
use crate::schema::{Catalog, Table, VectorColumn};
use crate::store::{
    Cell, CountId, Entry, EventScratch, IndexId, Key, PendingState, Read, Record, Row,
    SinkPosition, SinkRecord, StoredEvent, TableId, VectorId, VectorRecord, View, event_bill,
    read_record, reading,
};
use crate::types::event::{EventId, EventType};
use crate::types::{ContentSize, Kind, Result, Value, VerifyReport};
use crate::vector::{Owners, verify_record};

/// Checks every record of `view` against `catalog` and against each other, and answers the
/// bytes each table takes.
pub(crate) fn verify(
    view: &View,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<crate::Owned<VerifyReport>> {
    view.settings()?;
    view.store_id()?;
    if view.schema_commit()? > view.commit() {
        return Err(view.damaged("the schema commit is newer than the store commit"));
    }
    let mut walk = Walk::start(view, catalog, quota)?;
    view.records(quota, |record, bytes| walk.meet(record, bytes))?;
    walk.finish()
}

/// What the walk keeps as it goes: the report it answers with, and what each table, index,
/// kept count and vector column has met so far.
struct Walk<'a> {
    view: &'a View,
    catalog: &'a Catalog,
    quota: &'a Quota,
    tables: Vec<&'a Table>,
    /// The memory of what the walk keeps, and of the report it answers with.
    held: Lease,
    answer: Lease,
    /// The memory of the row an index entry or a vector record is checked against.
    cover: PeakLease,
    report: VerifyReport,
    /// The rows met of each table.
    row_counts: Vec<u64>,
    indexes: BTreeMap<IndexId, IndexCheck>,
    counts: BTreeMap<CountId, CountCheck>,
    /// For each vector column: its table, the column, and the owners of its partitions.
    vectors: BTreeMap<VectorId, (usize, &'a VectorColumn, Owners)>,
    events: EventsMet,
    /// Each sink's position and the count and bytes of its pending deliveries.
    sinks: BTreeMap<String, (SinkPosition, u64, u64)>,
}

/// What the walk has met of one index.
struct IndexCheck {
    /// The index's table, as its place among the declared tables.
    table: usize,
    /// The index's place among its table's indexes.
    place: usize,
    /// The entries the rows met call for.
    called_for: u64,
    /// The entries met.
    met: u64,
}

/// What the walk has met of one kept count, whose entries come in key order.
struct CountCheck {
    /// The group being met.
    group: Key,
    /// The rows of that group met so far.
    group_rows: u64,
    /// The groups ended before it.
    groups_ended: u64,
    /// The count's own records met.
    records: u64,
}

impl<'a> Walk<'a> {
    /// Sets up the walk: a line of the report for each table, and a place for what each index,
    /// kept count and vector column meets. The owners of each vector column's partitions are
    /// read first, for its records to be checked against.
    fn start(view: &'a View, catalog: &'a Catalog, quota: &'a Quota) -> Result<Self> {
        let tables = catalog.tables();
        let mut held = quota.lease(0, "verify")?;
        let mut answer = quota.lease(0, "verify answer")?;
        let mut report = VerifyReport::default();
        let (mut indexes, mut counts, mut vectors) =
            (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for (at, table) in tables.iter().enumerate() {
            answer.room(&mut report.tables, usize::MAX)?;
            answer.grow(table.name.len() as u64)?;
            report.tables.push(ContentSize {
                table: table.name.clone(),
                ..ContentSize::default()
            });
            for (index, id) in table.index_ids.iter().enumerate() {
                held.grow(64)?;
                let check = IndexCheck {
                    table: at,
                    place: index,
                    called_for: 0,
                    met: 0,
                };
                indexes.insert(*id, check);
            }
            for count in &table.rules.counts {
                held.grow(96)?;
                let check = CountCheck {
                    group: Key::from_bytes(&[]),
                    group_rows: 0,
                    groups_ended: 0,
                    records: 0,
                };
                counts.insert(count.id, check);
            }
            for column in &table.vectors {
                held.grow(64)?;
                let owners =
                    crate::vector::owners(view, column, table.dimension(column).get(), &mut held);
                reading(None);
                vectors.insert(column.id, (at, column, owners?));
            }
        }
        Ok(Walk {
            view,
            catalog,
            quota,
            row_counts: vec![0; tables.len()],
            tables,
            held,
            answer,
            cover: quota.peak_lease("verify row")?,
            report,
            indexes,
            counts,
            vectors,
            events: EventsMet::default(),
            sinks: BTreeMap::new(),
        })
    }

    /// Checks one record as the walk meets it, by its kind. `bytes` is what it takes on disk.
    fn meet(&mut self, record: Record<'_>, bytes: u64) -> Result<()> {
        let view = self.view;
        let mut loaded = self.quota.lease(0, "verify record")?;
        match record {
            Record::Row(id, row, large) => self.row(id, &row, (bytes, large), &mut loaded),
            Record::Version(id, row) => self.version(id, &row, bytes, &mut loaded),
            Record::Index(id, joined, at) => self.index(id, &joined, at, bytes, &mut loaded),
            Record::Count(id) => {
                self.counts
                    .get_mut(&id)
                    .ok_or_else(|| undeclared(view))?
                    .records += 1;
                Ok(())
            }
            Record::Sink(key, value) => {
                let record = read_record(key, value);
                self.sink(record.ok_or_else(|| view.damaged("an invalid sink record"))?)
            }
            Record::Schedule(name, _) => {
                match self
                    .catalog
                    .named
                    .contains_key(&(Kind::Schedule, name.into()))
                {
                    true => Ok(()),
                    false => Err(view.damaged(&format!("undeclared schedule cursor '{name}'"))),
                }
            }
            Record::Event(id, value) => self.events.meet(view, id, value, &mut loaded),
            Record::Vector(id, block, record, value) => {
                self.vector(id, block, record, value, bytes)
            }
        }
    }

    /// A row: its table is declared, it has no more cells than the table has columns, and its
    /// large values kept beside it load. Each index whose entry the row calls for is counted,
    /// the primary key's aside, which every row is in.
    fn row(
        &mut self,
        id: TableId,
        row: &Row,
        (bytes, large): (u64, u64),
        loaded: &mut Lease,
    ) -> Result<()> {
        let view = self.view;
        let at = self.table_at(id)?;
        let table = self.tables[at];
        if row.cells.len() > table.meta.columns.len() {
            return Err(view.damaged("a row has undeclared cells"));
        }
        load_beside(view, row, loaded)?;
        for (index, id) in table.index_ids.iter().enumerate() {
            if index_name(table, index).starts_with("__pk_") {
                continue;
            }
            let called_for = entry(view, table, index, row, loaded)?.1.is_some();
            let check = self.indexes.get_mut(id).expect("set up for each index");
            check.called_for += u64::from(called_for);
            loaded.shrink(loaded.bytes());
        }
        self.row_counts[at] += 1;
        self.report.tables[at].rows += bytes;
        self.report.tables[at].large_values += large;
        Ok(())
    }

    /// An older version of a row: its table is declared, it has no undeclared cells, and its
    /// large values kept beside it load.
    fn version(&mut self, id: TableId, row: &Row, bytes: u64, loaded: &mut Lease) -> Result<()> {
        let at = self.table_at(id)?;
        if row.cells.len() > self.tables[at].meta.columns.len() {
            return Err(self.view.damaged("a version has undeclared cells"));
        }
        load_beside(self.view, row, loaded)?;
        self.report.tables[at].versions += bytes;
        Ok(())
    }

    /// An index entry: it points at a row that exists, and that row gives back the same entry,
    /// its key and its cut alike. Each kept count over the index then moves on by the entry.
    fn index(
        &mut self,
        id: IndexId,
        joined: &Key,
        (length, cut): (usize, Option<usize>),
        bytes: u64,
        loaded: &mut Lease,
    ) -> Result<()> {
        let view = self.view;
        let check = self.indexes.get_mut(&id).ok_or_else(|| undeclared(view))?;
        let (at, index) = (check.table, check.place);
        let table = self.tables[at];
        let name = index_name(table, index);
        let damage = || view.damaged(&format!("index {name} disagrees with its rows"));
        let key = Key::from_bytes(&joined.as_bytes()[length..]);
        let row = view
            .row(table.id, &key, &mut self.cover)?
            .ok_or_else(damage)?;
        let (values, expected) = entry(view, table, index, &row, loaded)?;
        let entry_bytes = &joined.as_bytes()[..length];
        if expected.is_none_or(|entry| entry.key.as_bytes() != entry_bytes || entry.cut != cut) {
            return Err(damage());
        }
        check.met += 1;
        for count in table
            .rules
            .counts
            .iter()
            .filter(|count| count.index == index)
        {
            let ways: Vec<_> = table
                .count_columns(count)
                .iter()
                .map(|(_, way)| *way)
                .collect();
            let group = Key::from_values(&values[..ways.len()], &ways)?;
            self.count_entry(count.id, group)?;
        }
        self.report.tables[at].indexes += bytes;
        Ok(())
    }

    /// Moves a kept count on by one entry of its index, which is in `group`. Entries come in key
    /// order, so the rows of one group come together. When a new group starts, the group
    /// before it must be kept with its number of rows.
    fn count_entry(&mut self, id: CountId, group: Key) -> Result<()> {
        let check = self.counts.get_mut(&id).expect("set up for each count");
        if check.group != group {
            if check.group_rows > 0 {
                ended_run(self.view, id, &check.group, check.group_rows)?;
                check.groups_ended += 1;
            }
            self.held.grow(group.as_bytes().len() as u64)?;
            self.held.shrink(check.group.as_bytes().len() as u64);
            check.group = group;
            check.group_rows = 0;
        }
        check.group_rows += 1;
        Ok(())
    }

    /// A vector record, a block of vectors or one of the column's other records: it agrees with
    /// its column and the owners of its partitions.
    fn vector(
        &mut self,
        id: VectorId,
        block: bool,
        record: VectorRecord<'_>,
        value: &[u8],
        bytes: u64,
    ) -> Result<()> {
        let (at, column, owners) = self.vectors.get(&id).ok_or_else(|| undeclared(self.view))?;
        let table = self.tables[*at];
        let checked = verify_record(
            self.view,
            table,
            column,
            owners,
            record,
            value,
            &mut self.cover,
        );
        reading(None);
        checked?;
        let size = &mut self.report.tables[*at];
        if block {
            size.blocks += bytes;
        } else {
            size.vectors += bytes;
        }
        Ok(())
    }

    /// After the walk: the saved events agree with the store's counts of them, and each table's
    /// totals agree with what the walk met.
    fn finish(self) -> Result<crate::Owned<VerifyReport>> {
        self.events.finish(self.view)?;
        for (sink, &(position, pending, pending_bytes)) in &self.sinks {
            let owed = self.view.deliveries_from(sink, position.next())?;
            if position.waiting.checked_add(pending) != Some(owed.deliveries)
                || position.waiting_bytes.checked_add(pending_bytes) != Some(owed.bytes)
            {
                let damage =
                    format!("sink {sink} has an inconsistent count of queued deliveries or bytes");
                return Err(self.view.damaged(&damage));
            }
        }
        for (at, table) in self.tables.iter().enumerate() {
            self.table_totals(at, table)?;
        }
        Ok(crate::Owned::charged(self.report, self.answer))
    }

    /// One table's totals: its row count is the rows met, each index has as many entries as its
    /// rows call for, and each kept count has a record for every group, the last one included.
    fn table_totals(&self, at: usize, table: &Table) -> Result<()> {
        let view = self.view;
        if self.row_counts[at] != view.count(table.id)? {
            let name = &table.name;
            return Err(view.damaged(&format!("row count of {name} differs from its rows")));
        }
        for (index, id) in table.index_ids.iter().enumerate() {
            let check = &self.indexes[id];
            if check.called_for != check.met {
                let name = index_name(table, index);
                return Err(view.damaged(&format!("index {name} has a different entry count")));
            }
        }
        for count in &table.rules.counts {
            let check = &self.counts[&count.id];
            if check.group_rows > 0 {
                ended_run(view, count.id, &check.group, check.group_rows)?;
            }
            if check.groups_ended + u64::from(check.group_rows > 0) != check.records {
                let id = count.id;
                return Err(view.damaged(&format!("kept count {id:?} has a group with no rows")));
            }
        }
        Ok(())
    }

    /// A sink's place, met before its pending deliveries: the sink is declared, and each of its
    /// pending deliveries comes before the next event and names a kept event that routes to the
    /// sink by its route.
    fn sink(&mut self, record: SinkRecord<'_>) -> Result<()> {
        let view = self.view;
        match record {
            SinkRecord::Position(sink, position) => {
                if self.catalog.require_sink(sink).is_err() {
                    let damage = format!("a place is kept for sink {sink}, which is not declared");
                    return Err(view.damaged(&damage));
                }
                self.held.grow(
                    sink.len() as u64 + crate::memory::node::<(String, SinkPosition, u64, u64)>(),
                )?;
                let mut met = (position, 0, 0);
                if position.route(position.next()) != 0 {
                    view.with_event(position.next(), |bytes| {
                        let count = view
                            .read_event(bytes)?
                            .routes()
                            .take(position.route(position.next()) as usize)
                            .filter(|r| r.sink == sink)
                            .count() as u64;
                        met = (position, count, count * event_bill(bytes));
                        Ok(())
                    })?;
                }
                self.sinks.insert(sink.to_owned(), met);
            }
            SinkRecord::Pending(id, delivery) => {
                let place = self.sinks.get_mut(id.sink);
                let bad = || view.damaged("a pending delivery names no saved event for its sink");
                let (position, pending, pending_bytes) = place.ok_or_else(bad)?;
                let mut routed = 0;
                let mut bill = 0;
                view.with_event(id.event, |bytes| {
                    routed = view.count_routes_to(bytes, id.sink, Some(id.route))?;
                    bill = event_bill(bytes);
                    Ok(())
                })?;
                // A delivery is uncertain only once a call was made.
                let uncertain = delivery.state == PendingState::Uncertain;
                if id.event < position.next() || routed != 1 || uncertain && delivery.attempts == 0
                {
                    return Err(bad());
                }
                if delivery.state == PendingState::Skipped {
                    *pending += 1;
                    *pending_bytes = pending_bytes.checked_add(bill).ok_or_else(bad)?;
                }
            }
        }
        Ok(())
    }

    /// Where the table `id` is among the declared tables.
    fn table_at(&self, id: TableId) -> Result<usize> {
        let at = self.tables.iter().position(|table| table.id == id);
        at.ok_or_else(|| undeclared(self.view))
    }
}

fn undeclared(view: &View) -> crate::types::Error {
    view.damaged("a record has no declared owner")
}

fn load_beside(view: &View, row: &Row, loaded: &mut Lease) -> Result<()> {
    let before = loaded.bytes();
    for cell in &row.cells {
        if let Cell::Beside(beside) = cell {
            view.load(beside, loaded)?;
            loaded.shrink(loaded.bytes() - before);
        }
    }
    Ok(())
}

/// The saved events the walk has met, in key order: the first, the last and whether it was its
/// commit's summary, and the bytes of all of them as `EVENT_BYTES` counts them.
#[derive(Default)]
struct EventsMet {
    first: Option<EventId>,
    last: Option<(EventId, bool)>,
    bytes: u64,
}

impl EventsMet {
    /// Checks one saved event: its header and body must read as an event, and it must follow
    /// the event before it. Inside a commit the indexes rise across gaps left by retention.
    /// A retained commit ends with its summary.
    fn meet(&mut self, view: &View, id: EventId, value: &[u8], lease: &mut Lease) -> Result<()> {
        let invalid = || view.damaged("an invalid event record");
        if id.commit() == crate::types::TxId(0) || id.commit() > view.commit() {
            return Err(invalid());
        }
        let summary = match view.read_event(value)? {
            StoredEvent::Kept(record) => {
                let mut scratch = EventScratch::new(lease.split(0));
                record.change(view, &mut scratch)?.ok_or_else(invalid)?;
                record.event_type() == EventType::Commit
            }
            StoredEvent::Erased => false,
        };
        let follows = match self.last {
            None => true,
            Some((last, true)) => id.commit() > last.commit(),
            Some((last, false)) => id.commit() == last.commit() && id.index() > last.index(),
        };
        if !follows {
            return Err(view.damaged("a saved event is missing"));
        }
        self.first.get_or_insert(id);
        self.last = Some((id, summary));
        self.bytes += event_bill(value);
        Ok(())
    }

    /// Checks the events met against what the store counts of them: the first is the oldest
    /// kept, the last ends its commit, and their bytes are the bill. With none kept, the bill
    /// is zero.
    fn finish(&self, view: &View) -> Result<()> {
        let oldest = view.oldest_event_mark()?;
        if oldest.index() == u32::MAX
            || oldest.commit().get() > view.commit().get().saturating_add(1)
        {
            return Err(view.damaged("an invalid oldest-event mark"));
        }
        let bytes = view.saved_event_bytes()?;
        let sound = match (self.first, self.last) {
            (Some(first), Some((_, ended))) => ended && first == oldest && self.bytes == bytes,
            _ => bytes == 0,
        };
        if !sound {
            return Err(view.damaged("the saved events disagree with their counts"));
        }
        Ok(())
    }
}

/// Checks that the kept count `id` keeps the group `key` with `rows` rows.
fn ended_run(view: &View, id: CountId, key: &Key, rows: u64) -> Result<()> {
    let mut found = view.kept(id, Included(key), Included(key))?;
    if found.next().transpose()?.is_none_or(|(_, n)| n != rows) {
        return Err(view.damaged(&format!("kept count {id:?} differs from its rows")));
    }
    Ok(())
}

/// The values of a row that `index` is over, and the entry the row calls for in it, if any.
fn entry(
    view: &View,
    table: &Table,
    index: usize,
    row: &Row,
    held: &mut Lease,
) -> Result<(Vec<Value>, Option<Entry>)> {
    if index == table.meta.indexes.len() {
        return Ok((Vec::new(), table.retention_entry(row)));
    }
    let columns = &table.meta.indexes[index].columns;
    let values = columns.iter().map(|(name, _)| {
        let cell = table.cell(row, table.column(name)?);
        match cell.into_owned() {
            Cell::Here(value) => Ok(value),
            Cell::Beside(beside) => view.load(&beside, held),
        }
    });
    let values = values.collect::<Result<Vec<_>>>()?;
    let entry = table.entry(index, &values)?;
    Ok((values, entry))
}

/// The name of an index, or `write time` for the index retention keeps.
fn index_name(table: &Table, index: usize) -> &str {
    table
        .meta
        .indexes
        .get(index)
        .map_or("write time", |i| &i.name)
}
