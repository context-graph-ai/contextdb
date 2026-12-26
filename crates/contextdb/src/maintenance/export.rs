//! Checks one committed moment of a store and has it copied to a new folder: `store::export` makes
//! the copy.

use crate::store::Read;
use crate::types::Result;

/// What a snapshot copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ExportReport {
    /// The source commit held throughout the copy.
    pub snapshot_tx: crate::TxId,
    /// Physical records copied, including slices and metadata, rather than logical rows.
    pub records: u64,
    /// Length of the completed destination data file, including physical page overhead.
    pub bytes_written: u64,
}

/// Validates and copies the same pinned moment through the store's bounded writer.
pub(crate) fn export(
    view: &crate::store::View,
    dest: &std::path::Path,
    quota: &crate::memory::Quota,
    id: crate::types::StoreId,
) -> Result<ExportReport> {
    let quota = quota.for_statement();
    let catalog = crate::schema::Catalog::load(view, &quota)?;
    super::verify(view, &catalog, &quota)?;
    let (records, bytes_written) = crate::store::Store::copy_view(view, dest, &quota, id)?;
    Ok(ExportReport {
        snapshot_tx: view.commit(),
        records,
        bytes_written,
    })
}
