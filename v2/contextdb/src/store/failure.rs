//! How a failure of the storage library or of a file is told as the engine tells it.

use std::io::{self, ErrorKind};
use std::path::Path;

use crate::types::Error;

/// What a call into the storage library gives, before it is told as the engine tells it.
pub(super) type Stored<T> = std::result::Result<T, Failed>;

#[derive(Debug)]
pub(super) enum Failed {
    Storage(redb::Error),
    Budget(Error),
}
macro_rules! storage_errors {
    ($($error:ty),*) => {$(impl From<$error> for Failed {
        fn from(error: $error) -> Self { Self::Storage(error.into()) }
    })*};
}
storage_errors!(
    redb::Error,
    redb::StorageError,
    redb::TableError,
    redb::DatabaseError,
    redb::TransactionError,
    redb::CommitError,
    redb::BackendError,
    io::Error
);
impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        Self::Budget(error)
    }
}

/// Tells a failure of the storage library or of a file as the engine tells it: as damage when
/// stored data failed its check, and otherwise as a failure of `operation`, which is what the
/// store was doing.
pub(super) fn failed(folder: &Path, operation: &'static str, error: impl Into<Failed>) -> Error {
    let path = folder.to_path_buf();
    match error.into() {
        Failed::Budget(error) => error,
        Failed::Storage(redb::Error::Io(error))
            if error
                .get_ref()
                .is_some_and(|e| e.is::<redb::FileSizeLimit>()) =>
        {
            let redb::FileSizeLimit(current_bytes, budget_limit_bytes) = *error
                .get_ref()
                .unwrap()
                .downcast_ref::<redb::FileSizeLimit>()
                .unwrap();
            Error::DiskLimitExceeded {
                operation,
                current_bytes,
                budget_limit_bytes,
                hint: "raise or clear DISK_LIMIT, or let maintenance free pages",
            }
        }

        Failed::Storage(redb::Error::Io(error))
            if matches!(
                error.get_ref().and_then(|e| e.downcast_ref::<Error>()),
                Some(Error::MemoryBudgetExceeded { .. })
            ) =>
        {
            *error.into_inner().unwrap().downcast::<Error>().unwrap()
        }
        Failed::Storage(redb::Error::Corrupted(reason)) => Error::StoreCorrupted {
            path,
            reason: crate::types::excerpt(reason),
        },
        // A read that came back short, or bytes the storage library does not know as its own,
        // are damage too.
        Failed::Storage(redb::Error::Io(error))
            if matches!(
                error.kind(),
                ErrorKind::UnexpectedEof | ErrorKind::InvalidData
            ) =>
        {
            Error::StoreCorrupted {
                path,
                reason: crate::types::excerpt(error),
            }
        }
        Failed::Storage(other) => Error::StoreIo {
            operation,
            path,
            reason: crate::types::excerpt(other),
        },
    }
}

/// What a record that is not one the store wrote is told as: a failed check.
pub(super) fn unsound() -> Failed {
    redb::Error::Corrupted("a stored record is not one the store wrote".to_owned()).into()
}
