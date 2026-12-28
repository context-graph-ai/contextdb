//! The library's refusals. Their texts stand in `crate::user_texts`.

use super::event::EventId;
use super::store_format::{RELEASE, StoreFormat};
use super::*;
use crate::user_texts::{
    AvailabilityReason, Diagnostic, DiskHelp, EventsForRoom, HeldByRead, KeyHelp, MemoryHelp,
    NotAClue, NotASearch, NotAWordIndex, OpenOption, SqlStatement, Takes, full_disk, qualified,
};
use std::fmt::Display;

crate::user_texts!(errors);
crate::user_texts::printed!(ColumnType, EventId, StoreFormat, VectorIndexRef);

impl crate::GapValue for TxId {
    fn text(&self, _: crate::OptionName) -> std::borrow::Cow<'_, str> {
        self.get().to_string().into()
    }
}

impl Error {
    /// The refusal of `value`, given for `name`, which takes one of `takes`.
    pub(crate) fn invalid_value(
        name: impl Display,
        value: impl Display,
        takes: Vec<Takes>,
    ) -> Error {
        let (name, value) = (excerpt(name), excerpt(value));
        Error::InvalidValue { name, value, takes }
    }

    /// The underlying error of one or more trigger function failures.
    pub(crate) fn cause(&self) -> &Self {
        let mut cause = self;
        while let Error::TriggerFunctionFailed { error, .. } = cause {
            cause = error;
        }
        cause
    }

    /// This error, carried in [`Error::OpenedPastDamage`] when the failed open had `dropped` a
    /// damaged newest commit.
    pub(crate) fn past_damage(self, dropped: bool, path: &std::path::Path) -> Error {
        if dropped {
            let (path, error) = (path.into(), Box::new(self));
            return Error::OpenedPastDamage { path, error };
        }
        self
    }

    /// Whether this is a failure of the engine and not of a statement: a memory or disk limit,
    /// a full disk, a read ended for a write, a damaged or unreadable store, or a cancel. Such an
    /// error says nothing about the statement that met it, so it is handed on unchanged, never
    /// wrapped inside another error such as `TriggerFunctionFailed` or a definition's file and
    /// line.
    pub(crate) fn is_engine_error(&self) -> bool {
        matches!(
            self,
            Error::MemoryLimitExceeded { .. }
                | Error::DiskLimitExceeded { .. }
                | Error::DiskFull { .. }
                | Error::ReadEndedForWrite { .. }
                | Error::StoreCorrupted { .. }
                | Error::CommitNotFinished { .. }
                | Error::StoreIo { .. }
                | Error::StoreClosed { .. }
                | Error::GrowthNotCutBack
                | Error::DiskUsageNotCounted
                | Error::OpenedPastDamage { .. }
                | Error::QueryCanceled
                | Error::StatementTimeout
                | Error::OpenCancelled { .. }
        )
    }
}
