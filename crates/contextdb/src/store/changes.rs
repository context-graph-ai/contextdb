//! The change set: what one transaction means to change, staged in memory until commit.
use super::*;
use redb::ReadableTable as _;

/// The change set to write with: everything one transaction means to change, held in memory
/// until it is committed or dropped.
///
/// Its memory is charged to the quota it was made with, and every `put` refuses with
/// `MemoryLimitExceeded` rather than grow past the limit. Dropping it discards the changes.
/// `write` decides which index entries and count changes go with a row; this type records them
/// and nothing more.
pub(crate) struct ChangeSet {
    pub(crate) rows_read: Counter<u64>,
    pub(super) base: View,
    /// State retained across the parts of one private storage transaction.
    pub(super) data: Option<Arc<redb::Database>>,
    pub(super) first: Option<View>,
    pub(super) write: Option<WriteTransaction>,
    pub(super) written: bool,
    pub(super) derived: u64,
    /// Each table the write changed: for a write in parts, the rows written so far, and the
    /// kinds of change and of statement its rows had.
    pub(super) tally: BTreeMap<TableId, (u64, Kinds)>,
    pub(super) held: Lease,
    /// The number of the last note queued: a statement's own are those queued after its start.
    pub(crate) queued: u64,
    /// Staged rows by table and key.
    pub(super) rows: Staged<StagedRow>,
    /// Staged index entries by index, each entry joined to the key of its row: the length of
    /// the entry and where its first cut value's kept bytes end, or `None` for a removal.
    pub(super) index: Staged<Option<Joined>>,
    /// The change to each table's row count.
    pub(super) row_counts: BTreeMap<u32, i64>,
    /// The change to each record of a maintained count, by count and key.
    pub(super) maintained_counts: Staged<i64>,
    /// Staged schema records by name: the record, or `None` for a removal.
    pub(super) schema: BTreeMap<String, Option<Vec<u8>>>,
    /// What is to be dropped whole, in the order it was staged.
    pub(super) dropped: Vec<Dropped>,
    /// What a part has already dropped: a row of the first view still has it.
    pub(super) dropped_before: Vec<Dropped>,
    /// Tables whose replaced rows are versions, true when a removed row's is too (no RETAIN).
    pub(super) keeps: BTreeMap<u32, bool>,
    /// A PURGE: the versions of a removed row go with it.
    pub(crate) erasing: bool,
    /// A PURGE: every dropped range goes in its commit too.
    pub(crate) purging: bool,
    /// Of a saved PURGE: the newest moment before it, up to which every view shows erased rows.
    pub(crate) purged: Option<u64>,
    /// The row guards, in the order they were staged.
    pub(super) guards: Vec<RowGuard>,
    /// The number the transaction took when it began; zero when it took none.
    pub(super) number: TxId,
    /// A batch of the removal loop to run in this commit, and what it did.
    pub(crate) reclaim: Option<Arc<Mutex<Reclaim>>>,
    /// Staged records of the vector part and of word indexes by their stored key: the value, or
    /// `None` for a removal.
    pub(super) vectors: BTreeMap<Key, Option<Vec<u8>>>,
    /// Staged numbers of the vector part, by their place among the store's numbers.
    pub(super) numbers: BTreeMap<u64, u64>,
    /// The oldest saved events the commit deletes.
    pub(super) deleting_old_events: Option<super::old_events::DeletingOldEvents>,
    /// The bytes `EVENT_BYTES` loses because this commit replaced older events with tombstones.
    pub(super) erased_event_bytes: u64,
    /// The index the commit's next saved event takes. It lives outside the staged records, so
    /// a part written through keeps counting from where the last part stopped.
    pub(super) next_event_index: u32,
    /// A sink moved or was removed, so events once pinned may now be eligible.
    pub(crate) retention_changed: bool,
    pub(crate) released: old_events::Released,
    /// More old events may have to go. The count is this write's remaining share, zero for a
    /// change of limits. The job deals with the rest.
    pub(crate) more_retention: Option<u64>,
    pub(crate) versions_dropped: bool,
    pub(crate) expiry: BTreeMap<TableId, i64>,
    /// The sinks whose call counts no more, with the delivery it was for when that was erased.
    pub(crate) void_sinks: BTreeMap<String, Option<OwnedPendingId>>,
    pub(crate) routed: std::collections::BTreeSet<String>,
    /// The bytes of the large value a refused write left unwritten.
    pub(super) unwritten: u64,
    /// The extra pages a write refused at the disk limit needs to run again.
    /// `ChangeSet::record_write_shortfall` in `store/old_events.rs` sets it when deleting saved
    /// events can help; `None` when it cannot.
    pub(crate) missing_pages: Option<std::num::NonZeroU64>,
    /// Stored rows, maintained counts and beside slices whose framing must remain unchanged.
    pub(super) copied: Vec<(super::export::Walked, Vec<u8>, Vec<u8>)>,
    /// How many rows of tables that declare no primary key the change set has made.
    pub(super) made: u64,
    /// The statement operation for a trigger. None marks internal work such as removing a row
    /// during PURGE.
    pub(crate) operation: Option<RowOperation>,
    /// Every staging call of a statement in order, each with what it put aside and the bytes it
    /// was counted as, so that the calls after a mark can be undone.
    pub(super) calls: Vec<(Undo, u64)>,
    pub(super) undo: Lease,
    pub(super) reserved: Lease,
    pub(super) drain: bool,
}

/// A table the write changed.
pub(crate) struct ChangedTable {
    pub(crate) id: TableId,
    pub(crate) rows: u64,
    /// The kinds of change its rows end as, which the routes save. A row inserted and then
    /// updated in one write ends as an insert.
    pub(crate) ops: RowOps,
    /// The kinds of statement that wrote its rows, which the triggers listen to. A row inserted
    /// and then updated in one write counts here as both an insert and an update, so the
    /// table's `UPDATE` triggers fire for it. Like `ops`, it may name a kind that a later
    /// statement undid; every kind that a statement did is in it.
    pub(crate) written_by: RowOps,
}

/// The kinds of change a table's rows had in a write, and the kinds of statement that wrote
/// them: the two sets [`ChangedTable`] hands on.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Kinds {
    pub(super) ops: RowOps,
    pub(super) written_by: RowOps,
}

/// A commit that is on the disk, with all that waited for it. Whoever makes it hands it to
/// `Guard::make_visible`: until then no reader begins from it and nobody who waits is told.
#[must_use = "`Guard::make_visible` takes it, or those who wait for the disk are never told"]
#[derive(Debug)]
pub(crate) struct SavedCommit(pub(super) TxId);

impl SavedCommit {
    pub(crate) fn number(&self) -> TxId {
        self.0
    }
}

/// Which commit puts a commit on the disk.
pub(crate) enum SavedBy {
    /// It waited for the disk itself, and it and those that waited for it are there.
    ThisCommit(SavedCommit),
    /// The next one, which saves both or neither. Until then no other program sees it.
    NextCommit,
}

/// The kinds of change a table's rows may have had. It can name a kind that a later statement
/// undid, and it never leaves out one that happened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RowOps(u8);

impl RowOps {
    const INSERT: u8 = 1;
    const UPDATE: u8 = 2;
    const DELETE: u8 = 4;

    fn bit(op: RowOperation) -> u8 {
        match op {
            RowOperation::Insert => Self::INSERT,
            RowOperation::Update => Self::UPDATE,
            RowOperation::Delete => Self::DELETE,
        }
    }

    pub(crate) fn with(self, operation: RowOperation) -> Self {
        RowOps(self.0 | Self::bit(operation))
    }

    /// Whether this operation can be present.
    pub(crate) fn may_include(self, operation: RowOperation) -> bool {
        self.0 & Self::bit(operation) != 0
    }
}

/// Staged records of several tables, indexes or counts, by number and then by key.
pub(super) type Staged<C> = BTreeMap<u32, BTreeMap<Key, C>>;

/// The length of an index entry inside the key that joins it to its row, and where the
/// entry's first cut value's kept bytes end, when it holds one.
pub(super) type Joined = (usize, Option<usize>);

/// The values a row must still hold when its transaction is committed: the row's table and
/// key, and each guarded cell by its position.
pub(crate) struct RowGuard {
    pub table: TableId,
    pub key: Key,
    pub columns: Vec<(usize, Value)>,
}

/// Where a trigger gets its input for one key.
pub(crate) enum TriggerRow<'a> {
    /// Current staged values or previous values retained for rollback by DELETE.
    Staged {
        /// The statement that wrote or removed the row.
        operation: RowOperation,
        /// Inline values and references to cells kept beside the row.
        values: StagedValues<'a>,
    },
    /// DELETE removed a row with no previous staged replacement.
    /// Read it from the view beneath the transaction's in-memory changes.
    DeletedFromBase,
    /// A row read from a view, whose values kept outside the row are loaded from that same view.
    /// A row a streamed DELETE removed is read from the view the statement began with, since the
    /// write may already have freed those values.
    Read {
        /// The statement that wrote or removed the row.
        operation: RowOperation,
        /// Inline values and references to cells kept beside the row.
        values: StagedValues<'a>,
        /// The view the row and its large values are read from.
        from: &'a super::View,
    },
}

pub(super) struct StagedRow {
    pub(super) written: Option<u32>,
    /// The new values, or `None` for a removal.
    pub(super) values: Option<Vec<Value>>,
    /// The large values that stay where they are, each by its cell's position; NULL stands at
    /// that position in `values`.
    pub(super) left: Vec<(usize, Beside)>,
    /// The vector cells to write as a scale and codes.
    pub(super) compact: Vec<Compact>,
    /// What the transaction said when it first staged this key: it found no row there.
    pub(super) new_key: bool,
    /// The transaction deleted a row under this key before it put this one there.
    pub(super) after_another: bool,
    /// Whether this transaction inserted the row, even if an UPDATE changed it since.
    inserted: bool,
    /// Earliest call whose trigger can still see this key's current values.
    live_from: usize,
}

enum RowEdit {
    Put(Vec<Cell>),
    Delete,
    Lift,
}

/// What one staging call put aside: the record it changed and what was staged there before,
/// `None` when nothing was.
pub(super) enum Undo {
    Row(u32, Key, Option<StagedRow>, Option<RowOperation>),
    Entry(u32, Key, Option<Option<Joined>>),
    RowCount(u32, Option<i64>),
    MaintainedCount(u32, Key, Option<i64>),
    Schema(String, Option<Option<Vec<u8>>>),
    Vector(Key, Option<Option<Vec<u8>>>),
    Number(u64, Option<u64>),
    Dropped,
}

/// One staged map entry besides its key and payload; undo capacity is charged separately.
pub(super) const STAGED_BYTES: u64 = 320;
const _: () = assert!(size_of::<(Key, StagedRow)>() * 2 + 64 <= STAGED_BYTES as usize);
/// A commit notice's share for one table, the longest name (63 bytes) and its slot; the first
/// table also holds the notice's head (128 bytes).
pub(super) const TABLE_SUMMARY: u64 = 143;
pub(super) fn staged_bytes(key: &Key, held: u64) -> u64 {
    STAGED_BYTES + 2 * key.0.len() as u64 + held
}

impl ChangeSet {
    /// An empty change set over the moment its transaction began.
    pub(crate) fn new(base: View, quota: &Quota) -> Result<ChangeSet> {
        Ok(ChangeSet {
            rows_read: Counter::default(),
            base,
            data: None,
            first: None,
            write: None,
            written: false,
            derived: 0,
            tally: BTreeMap::new(),
            held: quota.lease(0, "transaction summary")?,
            queued: 0,
            rows: BTreeMap::new(),
            index: BTreeMap::new(),
            row_counts: BTreeMap::new(),
            maintained_counts: BTreeMap::new(),
            schema: BTreeMap::new(),
            dropped: Vec::new(),
            dropped_before: Vec::new(),
            keeps: BTreeMap::new(),
            erasing: false,
            purging: false,
            purged: None,
            guards: Vec::new(),
            number: TxId(0),
            reclaim: None,
            vectors: BTreeMap::new(),
            numbers: BTreeMap::new(),
            deleting_old_events: None,
            erased_event_bytes: 0,
            next_event_index: 0,
            retention_changed: false,
            released: old_events::Released::new(quota.lease(0, "released pins")?),
            more_retention: None,
            versions_dropped: false,
            expiry: BTreeMap::new(),
            void_sinks: Default::default(),
            routed: Default::default(),
            unwritten: 0,
            missing_pages: None,
            copied: Vec::new(),
            made: 0,
            operation: None,
            calls: Vec::new(),
            undo: quota.lease(0, "transaction undo")?,
            reserved: quota.lease(0, "transaction")?,
            drain: false,
        })
    }

    /// The drain bytes still to be reserved for this write.
    pub(super) fn drain_due(&self) -> u64 {
        if self.drain { 0 } else { DRAIN_BYTES as u64 }
    }

    pub(super) fn write_room(&mut self, bytes: u64) -> Result<()> {
        self.undo.reserve(&mut self.calls)?;
        self.reserved.grow(bytes + self.drain_due())?;
        self.drain = true;
        Ok(())
    }

    /// A staged change wins over a record already read by a scan. Otherwise look it up here.
    pub(super) fn staged_or_stored<T>(
        &self,
        key: &Key,
        stored: Option<&[u8]>,
        read: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        if let Some(value) = self.vectors.get(key) {
            return value.as_deref().map(read).transpose();
        }
        if let Some(bytes) = stored {
            return read(bytes).map(Some);
        }
        let found = self
            .base
            .told(self.base.tables.vectors.get(key.0.as_slice()))?;
        found.map(|value| read(value.value())).transpose()
    }

    /// The committed moment the staged changes are laid over.
    pub(crate) fn base(&self) -> &View {
        &self.base
    }

    /// Lays the same staged changes over a newer moment and returns the moment they were laid
    /// over before. The commit function does this, under its lock, and checks the rules again when
    /// another transaction committed first.
    pub(crate) fn rebase(&mut self, newest: View) -> View {
        std::mem::replace(&mut self.base, newest)
    }

    /// A point between two staging calls, to [`ChangeSet::rewind`] to.
    pub(crate) fn mark(&self) -> usize {
        self.calls.len()
    }

    /// Undoes every staging call made after the mark and gives back the memory they held.
    /// `database` takes a mark before each statement and rewinds when the statement is refused.
    pub(crate) fn rewind(&mut self, mark: usize) {
        for (undo, bytes) in self.calls.drain(mark..).rev() {
            match undo {
                Undo::Row(table, key, before, _) => {
                    put_back(self.rows.entry(table).or_default(), key, before);
                }
                Undo::Entry(index, joined, before) => {
                    put_back(self.index.entry(index).or_default(), joined, before);
                }
                Undo::RowCount(table, before) => put_back(&mut self.row_counts, table, before),
                Undo::MaintainedCount(count, key, before) => {
                    put_back(
                        self.maintained_counts.entry(count).or_default(),
                        key,
                        before,
                    );
                }
                Undo::Schema(name, before) => put_back(&mut self.schema, name, before),
                Undo::Vector(key, before) => put_back(&mut self.vectors, key, before),
                Undo::Number(at, before) => put_back(&mut self.numbers, at, before),
                Undo::Dropped => drop(self.dropped.pop()),
            }
            self.reserved.shrink(bytes);
        }
        let capacity = self.calls.capacity();
        self.calls.shrink_to_fit();
        self.undo
            .shrink(((capacity - self.calls.capacity()) * size_of::<(Undo, u64)>()) as u64);
    }

    /// The origin of the row at this key before an UPDATE changes it or takes it out.
    pub(crate) fn inserted(&self, table: TableId, key: &Key) -> bool {
        let row = self.rows.get(&table.0).and_then(|rows| rows.get(key));
        row.is_some_and(|row| row.inserted)
    }

    /// Stages a row, new or replacing the row with this key. Large text, JSON and vector values
    /// are kept beside the row when it is written; the caller does not split them. A
    /// [`Cell::Beside`] is a value this row holds already, handed back as it was read: it is
    /// written as the same place and none of its bytes is read or written.
    ///
    /// `compact` names the vector cells to keep in one byte a number, each with its scale and
    /// codes: such a cell is written as the tag `0x88`, its count of numbers, the scale and one
    /// signed byte a number, and every other vector as its numbers.
    ///
    /// `new_key` says the transaction found no row at this key. The answer given the first
    /// time a key is staged is the one kept, and [`ChangeSet::rows_changed`] hands it back.
    /// `inserted` follows the row instead, for a DELETE trigger.
    pub(crate) fn put_row(
        &mut self,
        table: TableId,
        key: Key,
        cells: Vec<Cell>,
        compact: Vec<Compact>,
        new_key: bool,
        inserted: bool,
    ) -> Result<()> {
        self.stage_row(table, key, RowEdit::Put(cells), compact, new_key, inserted)
    }

    /// Stages the removal of a row and of the values kept beside it. A key first staged here
    /// is one a row was at.
    pub(crate) fn delete_row(&mut self, table: TableId, key: &Key) -> Result<()> {
        self.stage_row(
            table,
            key.clone(),
            RowEdit::Delete,
            Vec::new(),
            false,
            false,
        )
    }

    /// Frees a key during a UNIQUE check without recording another trigger input.
    pub(crate) fn lift_row(&mut self, table: TableId, key: &Key) -> Result<()> {
        self.stage_row(table, key.clone(), RowEdit::Lift, Vec::new(), false, false)
    }

    fn stage_row(
        &mut self,
        table: TableId,
        key: Key,
        edit: RowEdit,
        compact: Vec<Compact>,
        new_key: bool,
        inserted: bool,
    ) -> Result<()> {
        let lift = matches!(edit, RowEdit::Lift);
        let operation = if lift { None } else { self.operation };
        let cells = match edit {
            RowEdit::Put(cells) => Some(record::split_cells(cells)),
            RowEdit::Delete | RowEdit::Lift => None,
        };
        let (values, left) = cells.unzip();
        let held: u64 = values.iter().flatten().map(held).sum();
        let codes: usize = compact.iter().map(|cell| cell.codes.len()).sum();
        let bytes = self.counted(&key, held + codes as u64)?;
        if self.data.is_none() && !self.rows.contains_key(&table.0) {
            let first_table_bytes = if self.rows.is_empty() { 128 } else { 0 };
            self.held.grow(TABLE_SUMMARY + first_table_bytes)?;
        }
        let rows = self.rows.entry(table.0).or_default();
        let before = rows.get(&key);
        let after_another =
            before.is_some_and(|row| row.after_another || new_key && row.values.is_none());
        let new_key = before.map_or(new_key, |row| row.new_key);
        let call = self.calls.len();
        let live_from = match operation {
            None | Some(RowOperation::Delete) if !lift => call,
            _ => before.map_or(call, |row| row.live_from.min(call)),
        };
        let op = match (&values, new_key) {
            (None, _) => RowOperation::Delete,
            (Some(_), new_key) if new_key || after_another => RowOperation::Insert,
            _ => RowOperation::Update,
        };
        let row = StagedRow {
            written: None,
            values,
            left: left.unwrap_or_default(),
            compact,
            new_key,
            after_another,
            inserted,
            live_from,
        };
        let before = rows.insert(key.clone(), row);
        self.remember((Undo::Row(table.0, key, before, operation), bytes))?;
        // Held with the table's summary charged above, or by `tallied` for a write in parts.
        let kinds = &mut self.tally.entry(table).or_default().1;
        kinds.ops = kinds.ops.with(op);
        kinds.written_by.0 |= operation.map_or(0, RowOps::bit);
        Ok(())
    }

    /// Stages an index entry pointing at a row.
    pub(crate) fn put_index(&mut self, index: IndexId, entry: Entry, row: Key) -> Result<()> {
        let joined = (entry.key.0.len(), entry.cut);
        self.stage_entry(index, entry.key.joined(&row), Some(joined))
    }

    /// Stages the removal of an index entry.
    pub(crate) fn delete_index(&mut self, index: IndexId, entry: &Key, row: &Key) -> Result<()> {
        self.stage_entry(index, entry.joined(row), None)
    }

    pub(super) fn stage_entry(
        &mut self,
        index: IndexId,
        joined: Key,
        entry: Option<Joined>,
    ) -> Result<()> {
        let bytes = self.counted(&joined, 0)?;
        let entries = self.index.entry(index.0).or_default();
        let before = entries.insert(joined.clone(), entry);
        self.remember((Undo::Entry(index.0, joined, before), bytes))?;
        Ok(())
    }

    /// Stages a change to a table's row count.
    pub(crate) fn add_to_row_count(&mut self, table: TableId, delta: i64) -> Result<()> {
        self.write_room(STAGED_BYTES)?;
        let before = self.row_counts.get(&table.0).copied();
        *self.row_counts.entry(table.0).or_default() += delta;
        self.remember((Undo::RowCount(table.0, before), STAGED_BYTES))?;
        Ok(())
    }

    /// Stages a schema record under a name, new or in place of the record with that name.
    pub(crate) fn put_schema(&mut self, name: &str, record: Vec<u8>) -> Result<()> {
        self.stage_schema(name, Some(record))
    }

    /// Stages the removal of the schema record under a name.
    pub(crate) fn delete_schema(&mut self, name: &str) -> Result<()> {
        self.stage_schema(name, None)
    }

    pub(super) fn stage_schema(&mut self, name: &str, record: Option<Vec<u8>>) -> Result<()> {
        let held = record.as_ref().map_or(0, Vec::len);
        let bytes = STAGED_BYTES + 2 * name.len() as u64 + held as u64;
        self.write_room(bytes)?;
        let before = self.schema.insert(name.to_owned(), record);
        self.remember((Undo::Schema(name.to_owned(), before), bytes))?;
        Ok(())
    }

    /// How many rows of tables that declare no primary key this change set has made, the one
    /// just made among them: with the transaction's number, the key such a row is kept under.
    pub(crate) fn next_row_number(&mut self) -> u64 {
        self.made += 1;
        self.made
    }

    /// Stages a row guard: the values the cells at these positions of a row, as this
    /// transaction shows it, must still hold when the transaction is committed. Each position
    /// is turned into the cell's position in the stored row, undoing, last first, the drops of
    /// cells this transaction has staged for the table before the guard. It writes nothing,
    /// so it is no staging call and no rewind takes it back; [`ChangeSet::guards`] hands it to
    /// the rule check at commit.
    pub(crate) fn guard_row(
        &mut self,
        table: TableId,
        key: Key,
        mut columns: Vec<(usize, Value)>,
    ) -> Result<()> {
        for (at, _) in &mut columns {
            for dropped in self.dropped.iter().rev() {
                if let Dropped::Cell(of, slot) = *dropped
                    && of == table
                    && slot <= *at
                {
                    *at += 1;
                }
            }
        }
        let held = columns.iter().map(|(_, value)| held(value)).sum();
        self.reserved.grow(staged_bytes(&key, held))?;
        self.guards.push(RowGuard {
            table,
            key,
            columns,
        });
        Ok(())
    }

    /// Marks a table whose replaced rows `write` keeps as versions; see `keeps`.
    pub(crate) fn keep_versions(&mut self, table: TableId, removed: bool) -> Result<()> {
        if self.keeps.insert(table.0, removed).is_none() {
            self.held.grow(64)?;
        }
        Ok(())
    }

    /// Every staged row guard, for the rule check at commit.
    pub(crate) fn guards(&self) -> &[RowGuard] {
        &self.guards
    }

    /// Records the number the transaction took when it began. Its commit is written under
    /// that number when no commit has taken it or a higher one since, and under the next
    /// number after the newest commit otherwise.
    pub(crate) fn set_number(&mut self, number: TxId) {
        self.number = number;
    }

    pub(crate) fn changed_setting(&self, at: usize) -> Option<Declared> {
        (self.numbers.get(&disk::setting_key(at)).copied()).map(|n| disk::declared(Some(n)))
    }
    pub(crate) fn put_setting(&mut self, at: usize, value: Declared) -> Result<()> {
        self.put_number(disk::setting_key(at), disk::stored_setting(value))
    }

    /// Stages a record of the vector part, new or in place of the record with that key. The
    /// value's bytes are charged to the change set's lease until it is committed or
    /// dropped.
    pub(crate) fn put_vector(&mut self, record: VectorRecord<'_>, value: Vec<u8>) -> Result<()> {
        self.stage_vector(record.key(), Some(value))
    }

    /// Stages the removal of a record of the vector part. Removing a record that is not there
    /// changes nothing.
    pub(crate) fn delete_vector(&mut self, record: VectorRecord<'_>) -> Result<()> {
        self.stage_vector(record.key(), None)
    }

    pub(super) fn stage_vector(&mut self, key: Key, value: Option<Vec<u8>>) -> Result<()> {
        let held = value.as_ref().map_or(0, Vec::len);
        let bytes = self.counted(&key, held as u64)?;
        self.stage_record(key, value, bytes)?;
        Ok(())
    }

    /// Stages a record of a word index, or its removal, as one of the vector part is staged.
    pub(crate) fn stage_word(
        &mut self,
        record: WordRecord<'_>,
        value: Option<Vec<u8>>,
    ) -> Result<()> {
        self.stage_vector(record.key(), value)
    }

    pub(super) fn stage_record(
        &mut self,
        key: Key,
        value: Option<Vec<u8>>,
        bytes: u64,
    ) -> Result<()> {
        let before = self.vectors.insert(key.clone(), value);
        self.remember((Undo::Vector(key, before), bytes))
    }

    /// A named runtime cursor uses the same charged record journal as a sink's position.
    pub(crate) fn put_schedule(&mut self, name: &str, due: Option<impl AsRef<[u8]>>) -> Result<()> {
        let due = due.as_ref().map(AsRef::as_ref);
        let value = due.map_or(0, <[u8]>::len);
        let bytes = STAGED_BYTES + (2 * (name.len() + 1) + value) as u64;
        self.write_room(bytes)?;
        let key = Key([&[SCHEDULE][..], name.as_bytes()].concat());
        self.stage_record(key, due.map(<[u8]>::to_vec), bytes)?;
        Ok(())
    }

    /// Stages the store id as the high and low halves of its UUID.
    pub(crate) fn put_store_id(&mut self, id: StoreId) -> Result<()> {
        let (high, low) = id.0.as_u64_pair();
        self.put_number(disk::STORE_ID_HIGH, high)?;
        self.put_number(disk::STORE_ID_LOW, low)
    }

    /// The commit number after numbering and rebase. The writer refuses MAX.
    pub(crate) fn commit_number(&self) -> TxId {
        TxId(self.number.0.max(self.base.commit().0.saturating_add(1)))
    }

    /// Stages one of the numbers kept for the vector part.
    pub(crate) fn put_vector_number(&mut self, number: VectorNumber, value: u64) -> Result<()> {
        self.put_number(disk::vector_number_at(number), value)
    }

    /// Stages a number at its physical key, also used to preserve export metadata.
    pub(super) fn put_number(&mut self, at: u64, value: u64) -> Result<()> {
        // The fixed setting inventory fits in the opening cushion, as MEMORY_LIMIT did.
        let bytes = if disk::is_setting_key(at) {
            0
        } else {
            STAGED_BYTES
        };
        self.write_room(bytes)?;
        let before = self.numbers.insert(at, value);
        self.remember((Undo::Number(at, before), bytes))
    }

    /// Counts one staging call against the quota before anything is kept: its key twice, once
    /// in the map and once in the list of calls, and what its values hold. Returns the bytes.
    pub(super) fn counted(&mut self, key: &Key, held: u64) -> Result<u64> {
        let bytes = staged_bytes(key, held);
        self.write_room(bytes)?;
        Ok(bytes)
    }

    pub(crate) fn stamp_table(&mut self, table: TableId, written: u32) {
        let rows = self.rows.get_mut(&table.0).into_iter().flatten();
        for (_, row) in rows {
            row.written = row.values.is_some().then_some(written);
        }
    }

    /// Every staged row, for the rule check at commit. A large value the row left where it is
    /// was not read: it is NULL among the values and its cell is handed over beside them.
    pub(crate) fn rows_changed(&self) -> StagedRows<'_> {
        Box::new(self.rows.iter().flat_map(|(table, staged)| {
            staged.iter().map(|(key, row)| {
                let staged = row.values.as_deref().map(|values| (values, &*row.left));
                (TableId(*table), key, staged, row.new_key)
            })
        }))
    }

    /// Visits trigger inputs since the mark in staging order. DELETE lends
    /// its previous values even though the key now has no row. An INSERT or
    /// UPDATE that a later removal of its key supersedes gives no input.
    pub(crate) fn rows_changed_since(
        &self,
        mark: usize,
    ) -> impl Iterator<Item = (TableId, &Key, TriggerRow<'_>)> {
        (mark..self.calls.len()).filter_map(move |i| {
            let Undo::Row(t, k, before, Some(operation)) = &self.calls[i].0 else {
                return None;
            };
            let operation = *operation;
            let row = match (operation, before) {
                (RowOperation::Delete, None) => TriggerRow::DeletedFromBase,
                (RowOperation::Delete, Some(before)) if before.inserted => return None,
                (RowOperation::Delete, Some(before)) => TriggerRow::Staged {
                    operation,
                    values: (before.values.as_deref()?, &before.left),
                },
                _ => {
                    let r = self.rows.get(t)?.get(k).filter(|row| i >= row.live_from)?;
                    let values = (r.values.as_deref()?, &*r.left);
                    TriggerRow::Staged { operation, values }
                }
            };
            Some((TableId(*t), k, row))
        })
    }

    /// The charge of a commit notice naming `tables` tables, taken from what the write holds.
    pub(crate) fn summary_charge(&mut self, tables: u64) -> Option<Lease> {
        (tables > 0).then(|| self.held.split(128 + TABLE_SUMMARY * tables))
    }
    /// True when nothing is staged to be written; a row guard writes nothing. The commit
    /// function asks before it commits, so that a transaction that changed nothing writes
    /// nothing and spends no commit number.
    pub(crate) fn is_empty(&self) -> bool {
        self.calls.is_empty() && !self.written && self.reclaim.is_none()
    }

    /// The stored row of `table` under `key` as it is once the cells this change set drops are
    /// gone and those it adds are there, so that a row is read by the same places inside the
    /// transaction as after its commit.
    pub(super) fn shaped(&self, table: TableId, key: &Key, row: Row) -> Row {
        reshaped(&self.dropped, table, key, row)
    }

    /// A row of [`ChangeSet::first`] shaped so, also after a part was written.
    pub(crate) fn shaped_first(&self, table: TableId, key: &Key, row: Row) -> Row {
        let row = reshaped(&self.dropped_before, table, key, row);
        self.shaped(table, key, row)
    }
}

/// Puts a staged record back as it was before one staging call.
pub(super) fn put_back<K: Ord, C>(records: &mut BTreeMap<K, C>, key: K, before: Option<C>) {
    match before {
        Some(before) => drop(records.insert(key, before)),
        None => drop(records.remove(&key)),
    }
}

/// What a value is counted as while a transaction holds it: its cell and what it takes outside.
pub(super) fn held(value: &Value) -> u64 {
    size_of::<Value>() as u64 + heap_bytes(value)
}

/// The stored row of `table` under `key` without the cells `dropped` drops, and with those it adds.
fn reshaped(dropped: &[Dropped], table: TableId, key: &Key, mut row: Row) -> Row {
    for dropped in dropped {
        match dropped {
            Dropped::Cell(of, slot) if *of == table && *slot < row.cells.len() => {
                row.cells.remove(*slot);
            }
            Dropped::Added {
                table: of,
                ids,
                at,
                text,
                missing,
            } if *of == table => {
                // A row read by the new declaration has the column already, with no id.
                row.cells.truncate(missing.len());
                let missed = missing.iter().skip(row.cells.len()).cloned();
                row.cells.extend(missed.map(Cell::Here));
                let id = ids.of(*at, &keys::stored(table.0, &key.0));
                let id = drop::added(id, *text);
                row.bytes += (row.cells.len() + 1) as u64 * size_of::<Cell>() as u64;
                row.bytes += crate::types::heap_bytes(&id);
                row.cells.push(Cell::Here(id));
            }
            _ => {}
        }
    }
    row
}
