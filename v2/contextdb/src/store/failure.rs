//! How a failure of the storage library or of a file is told as the engine tells it.

use std::io::{self, ErrorKind};
use std::path::Path;

use crate::types::Error;

/// What a call into the storage library gives, before it is told as the engine tells it.
pub(super) type Stored<T> = std::result::Result<T, Failed>;

#[derive(Debug)]
pub(super) enum Failed {
    Storage(redb::Error),
    Quota(Error),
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
        Self::Quota(error)
    }
}

/// The limit a growth refused by a full disk carries, told apart from a declared limit, which
/// can be neither this nor `u64::MAX`, the storage library's own when no limit is in force.
pub(super) const DISK_FULL: u64 = u64::MAX - 1;

/// Tells a failure of the storage library or of a file as the engine tells it: as damage when
/// stored data failed its check, and otherwise as a failure of `operation`, which is what the
/// store was doing.
pub(super) fn failed(folder: &Path, operation: &'static str, error: impl Into<Failed>) -> Error {
    let path = folder.to_path_buf();
    match error.into() {
        Failed::Quota(error) => error,
        Failed::Storage(redb::Error::Io(error))
            if error
                .get_ref()
                .is_some_and(|e| e.is::<redb::FileSizeLimit>()) =>
        {
            let redb::FileSizeLimit(current_bytes, limit_bytes) = *error
                .get_ref()
                .unwrap()
                .downcast_ref::<redb::FileSizeLimit>()
                .unwrap();
            if limit_bytes == DISK_FULL {
                return Error::DiskFull {
                    operation,
                    current_bytes,
                    hint: "free space on this disk, then run the statement again",
                };
            }
            Error::DiskLimitExceeded {
                operation,
                current_bytes,
                limit_bytes,
                hint: "raise or clear DISK_LIMIT, or let maintenance free pages",
            }
        }

        Failed::Storage(redb::Error::Io(error))
            if matches!(
                error.get_ref().and_then(|e| e.downcast_ref::<Error>()),
                Some(Error::MemoryLimitExceeded { .. })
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
