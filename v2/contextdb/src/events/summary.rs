//! A durable commit's summary, worked out once for its own saved event and for its subscribers.
use crate::memory::Lease;
use crate::schema::Catalog;
use crate::store::ChangeSet;
use crate::types::{CommitSource, Result, TxId};
use std::sync::Arc;

/// A durable commit's summary. Receivers retain its memory charge until the event is dropped.
/// Its private lease keeps queued bytes charged; instances come from subscriptions.
#[derive(Clone)]
pub struct CommitEvent {
    pub source: CommitSource,
    pub lsn: TxId,
    pub row_count: usize,
    tables_changed: Option<Arc<Named>>,
}
/// A commit's tables' names in name order, the same as JSON text, and the charge of both.
type Named = (Box<[String]>, String, Lease);
impl CommitEvent {
    /// The names of the tables the commit changed, in name order.
    pub fn tables_changed(&self) -> &[String] {
        self.tables_changed.as_ref().map_or(&[][..], |t| &*t.0)
    }
    /// The same names as JSON text, as the commit's own event saves them.
    pub(crate) fn tables_json(&self) -> &str {
        self.tables_changed.as_ref().map_or("[]", |t| &t.1)
    }
}
impl std::fmt::Debug for CommitEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitEvent")
            .field("source", &self.source)
            .field("lsn", &self.lsn)
            .field("tables_changed", &self.tables_changed())
            .field("row_count", &self.row_count)
            .finish()
    }
}
impl PartialEq for CommitEvent {
    fn eq(&self, other: &Self) -> bool {
        (self.source, self.lsn, self.tables_changed(), self.row_count)
            == (
                other.source,
                other.lsn,
                other.tables_changed(),
                other.row_count,
            )
    }
}
/// What a commit changed, worked out once for its own event and its subscribers' notice: the
/// rows, and the tables' names in name order and as JSON text. The write set the notice's charge
/// aside as it staged each table; what the names and text may take past that is asked for
/// before they are made, and the last copy of the notice gives it all back.
pub(crate) fn summary(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    source: CommitSource,
) -> Result<CommitEvent> {
    let (mut row_count, mut tables, mut named, mut json) = (0, 0, 0, 2);
    for (id, count) in changes.changed_tables() {
        row_count += count as usize;
        if let Some(table) = catalog.by_id(id) {
            // JSON writes a byte of a name as at most six, the name in quotes after a comma.
            let len = table.name.len();
            (tables, named, json) = (tables + 1, named + len, json + 6 * len + 3);
        }
    }
    let mut event = CommitEvent {
        source,
        lsn: TxId(0),
        row_count,
        tables_changed: None,
    };
    let Some(mut held) = changes.summary_charge(tables as u64) else {
        return Ok(event);
    };
    let shared = size_of::<(usize, usize, Named)>();
    let bytes = shared + tables * size_of::<String>() + named + json;
    held.grow((bytes as u64).saturating_sub(held.bytes()))?;
    let mut names = Vec::with_capacity(tables);
    let changed = changes
        .changed_tables()
        .filter_map(|(id, _)| catalog.by_id(id));
    names.extend(changed.map(|table| table.name.clone()));
    names.sort_unstable();
    let mut text = Vec::with_capacity(json);
    serde_json::to_writer(&mut text, &names).expect("names write as JSON");
    let (names, text) = (names.into_boxed_slice(), String::from_utf8(text));
    event.tables_changed = Some(Arc::new((names, text.expect("JSON is text"), held)));
    Ok(event)
}
