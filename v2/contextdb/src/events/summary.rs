//! A durable commit's summary: how many rows it changed and the names of the tables it
//! changed. It is worked out once inside the commit. The commit's own saved event reads it, and
//! after the commit it is the notice every subscriber receives.

use std::sync::Arc;

use crate::memory::Lease;
use crate::schema::Catalog;
use crate::store::ChangeSet;
use crate::types::{CommitSource, Result, TxId};

/// A durable commit's summary, as subscribers receive it live after the commit. The saved log
/// keeps its own records of commits, shown by `SHOW EVENTS`.
///
/// Receivers keep its memory charge until the last copy is dropped. Its private lease keeps
/// queued bytes charged; instances come from subscriptions.
#[derive(Clone)]
#[non_exhaustive]
pub struct CommitEvent {
    pub source: CommitSource,
    pub commit: TxId,
    pub row_count: usize,
    tables_changed: Option<Arc<Named>>,
}

/// A commit's tables' names in name order, and their charge.
type Named = (Box<[String]>, Lease);

impl CommitEvent {
    /// The names of the tables the commit changed, in name order.
    pub fn tables_changed(&self) -> &[String] {
        self.tables_changed.as_ref().map_or(&[][..], |t| &*t.0)
    }
}

impl serde::Serialize for CommitEvent {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("CommitEvent", 4)?;
        state.serialize_field("source", &self.source)?;
        state.serialize_field("commit", &self.commit.get().to_string())?;
        state.serialize_field("row_count", &self.row_count)?;
        state.serialize_field("tables_changed", self.tables_changed())?;
        state.end()
    }
}

impl std::fmt::Debug for CommitEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitEvent")
            .field("source", &self.source)
            .field("commit", &self.commit)
            .field("tables_changed", &self.tables_changed())
            .field("row_count", &self.row_count)
            .finish()
    }
}

impl PartialEq for CommitEvent {
    fn eq(&self, other: &Self) -> bool {
        let fields = |e: &Self| (e.source, e.commit, e.row_count);
        fields(self) == fields(other) && self.tables_changed() == other.tables_changed()
    }
}

/// What a commit changed: its row count, and the names of its tables in name order.
///
/// The memory for the names is charged in two parts. The write already reserved a charge as
/// it staged each table. If the names take more than that reserve, the extra is charged here,
/// before the names are copied. The notice holds both parts, and the last copy of the notice
/// to be dropped gives them back.
pub(crate) fn summary(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    source: CommitSource,
) -> Result<CommitEvent> {
    let (mut row_count, mut tables, mut names_bytes) = (0, 0, 0);
    for changed in changes.changed_tables() {
        row_count += changed.rows as usize;
        if let Some(table) = catalog.by_id(changed.id) {
            tables += 1;
            names_bytes += table.name.len();
        }
    }
    let mut event = CommitEvent {
        source,
        commit: TxId(0),
        row_count,
        tables_changed: None,
    };
    let Some(mut held) = changes.summary_charge(tables as u64) else {
        return Ok(event);
    };
    // An `Arc` keeps its two reference counts beside the value it shares.
    let shared = size_of::<(usize, usize, Named)>();
    let bytes = shared + tables * size_of::<String>() + names_bytes;
    held.grow((bytes as u64).saturating_sub(held.bytes()))?;
    let mut names = Vec::with_capacity(tables);
    let changed = changes
        .changed_tables()
        .filter_map(|changed| catalog.by_id(changed.id));
    names.extend(changed.map(|table| table.name.clone()));
    names.sort_unstable();
    event.tables_changed = Some(Arc::new((names.into_boxed_slice(), held)));
    Ok(event)
}
