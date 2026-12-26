//! reader: bounded sessions over the newest committed view, from a file or a live writer.
//! Sessions own their memory quota and their store's views, and never write to the store.

mod cursor;
mod row_versions;
mod session;
mod writer_sock;

pub use crate::query::{ReadLimits, ReadPhase, ReadProgress, ReadProgressObserver};
pub use cursor::Cursor;
pub use row_versions::RowVersions;
pub(crate) use row_versions::row_versions;
pub use session::{ReadSession, ReadSessionOptions};
pub use writer_sock::{
    CancellationListener, OwnerReadCancellation, OwnerRequestHandler, request_owner,
};
pub(crate) use writer_sock::{
    Channel, Draining, Retirements, Unstarted, defer, listening_here, retiring_here,
};
