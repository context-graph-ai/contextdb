//! The store format: the number a store's data file carries, and why a store is refused for it.

use std::fmt;
use std::str::FromStr;

/// This contextdb release.
pub(crate) const RELEASE: &str = env!("CARGO_PKG_VERSION");

/// The store format a data file's line names, with the contextdb release that wrote the line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreFormat {
    pub number: u32,
    pub release: String,
}

impl StoreFormat {
    /// The format this release writes and the newest it reads.
    pub(crate) fn this() -> Self {
        let release = RELEASE.into();
        StoreFormat { number: 1, release }
    }
}

/// The line's text: `contextdb store format 1 marked by contextdb 2.0.0`.
impl fmt::Display for StoreFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let StoreFormat { number, release } = self;
        write!(
            f,
            "contextdb store format {number} marked by contextdb {release}"
        )
    }
}

impl FromStr for StoreFormat {
    type Err = std::num::ParseIntError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let text = text
            .strip_prefix("contextdb store format ")
            .unwrap_or_default();
        let (number, release) = text.split_once(" marked by contextdb ").unwrap_or_default();
        let release = release.into();
        Ok(StoreFormat {
            number: number.parse()?,
            release,
        })
    }
}

/// Why a store is refused for its format. The store is never damaged by it and never changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormatRefusal {
    /// A later release marked the store with a format this release cannot read.
    Newer(StoreFormat),
    /// The data file carries no line: no contextdb release made it.
    NoLine,
}
