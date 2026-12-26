//! Checks one committed moment of a store and has it copied to a new folder: `store::export` makes
//! the copy.

use std::path::Path;

use crate::memory::Quota;
use crate::policy::{IfStopped, Kind, Then, if_stopped};
use crate::query::ReadProgressObserver;
use crate::store::{Read, View};
use crate::types::{Error, Result, StoreId};

/// What a snapshot copied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ExportReport {
    /// The source commit that was copied.
    pub snapshot_tx: crate::TxId,
    /// Physical records copied, including slices and metadata, rather than logical rows.
    pub records: u64,
    /// Length of the completed destination data file, including physical page overhead.
    pub bytes_written: u64,
    /// How often the copy started over because a `PURGE` erased rows it was copying.
    pub started_over: u64,
}

/// Checks and copies the moment that `newest` gives. When a `PURGE` erased rows of that moment
/// before the copy was whole, it starts over on a newer one and tells `observer` so. The copy's id
/// is `id`, and without one the source's.
pub(crate) fn export(
    newest: impl Fn() -> Result<View>,
    dest: &Path,
    quota: &Quota,
    id: Option<StoreId>,
    observer: Option<&dyn ReadProgressObserver>,
) -> Result<ExportReport> {
    let quota = quota.for_statement();
    let mut started_over = 0;
    loop {
        let copied = (|| {
            let view = newest()?;
            let catalog = crate::schema::Catalog::load(&view, &quota)?;
            super::verify(&view, &catalog, &quota)?;
            let id = id.map_or_else(|| view.store_id(), Ok)?;
            let (records, bytes) =
                crate::store::Store::copy_view(&view, dest, &quota, id, &newest)?;
            Ok((view.commit(), records, bytes))
        })();
        match copied {
            Err(Error::AuthoritativeErasure)
                if matches!(
                    if_stopped(Kind::Copy),
                    IfStopped::CanBeDoneAgain {
                        erased: Then::StartsOver,
                        ..
                    }
                ) =>
            {
                started_over += 1;
                if let Some(observer) = observer {
                    observer.copy_starts_over(started_over);
                }
            }
            copied => {
                return copied.map(|(snapshot_tx, records, bytes_written)| ExportReport {
                    snapshot_tx,
                    records,
                    bytes_written,
                    started_over,
                });
            }
        }
    }
}
