//! Domain types for memory configuration.

/// The memory ceiling declared for a database or session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemoryLimit {
    /// The default ceiling. A writer takes the limit the store remembers, else a quarter of the
    /// memory the process may use, 2 GiB where that is unknown. A reader takes 16 MiB.
    #[default]
    Default,
    /// A ceiling of this many bytes. `u64::MAX` is not a size: [`MemoryLimit::from_bytes`]
    /// reads it as [`MemoryLimit::Unlimited`], and `Bytes(u64::MAX)` is refused.
    Bytes(u64),
    /// No ceiling. The page cache takes 8 MiB (0 bytes for a reader with `cache_share: Some(0)`).
    Unlimited,
}

impl MemoryLimit {
    /// An explicit limit given in bytes.
    ///
    /// Normalizes `u64::MAX` to [`MemoryLimit::Unlimited`].
    pub const fn from_bytes(bytes: u64) -> Self {
        if bytes == u64::MAX {
            Self::Unlimited
        } else {
            Self::Bytes(bytes)
        }
    }

    /// An explicit limit given in mebibytes (1 MiB = 1,048,576 bytes).
    ///
    /// Saturates on overflow; a saturated limit normalizes to [`MemoryLimit::Unlimited`].
    pub const fn from_mib(mib: u64) -> Self {
        Self::from_bytes(mib.saturating_mul(1 << 20))
    }

    /// An explicit limit given in gibibytes (1 GiB = 1,073,741,824 bytes).
    ///
    /// Saturates on overflow; a saturated limit normalizes to [`MemoryLimit::Unlimited`].
    pub const fn from_gib(gib: u64) -> Self {
        Self::from_bytes(gib.saturating_mul(1 << 30))
    }

    /// Whether this limit is [`MemoryLimit::Default`].
    pub const fn is_default(self) -> bool {
        matches!(self, Self::Default)
    }

    /// Whether this limit is [`MemoryLimit::Unlimited`].
    pub const fn is_unlimited(self) -> bool {
        matches!(self, Self::Unlimited)
    }
}

/// The limit in force once a store is open: a number of bytes, or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ceiling {
    Bytes(u64),
    Unlimited,
}

impl Ceiling {
    pub(crate) const fn bytes(self) -> Option<u64> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::Unlimited => None,
        }
    }
}

/// What `Database::memory_limit()` hands back to the user.
impl From<Ceiling> for MemoryLimit {
    fn from(ceiling: Ceiling) -> Self {
        match ceiling {
            Ceiling::Bytes(bytes) => Self::Bytes(bytes),
            Ceiling::Unlimited => Self::Unlimited,
        }
    }
}

impl From<u64> for MemoryLimit {
    fn from(bytes: u64) -> Self {
        Self::from_bytes(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_limit_variants() {
        assert!(MemoryLimit::Unlimited.is_unlimited());
        assert!(!MemoryLimit::Default.is_unlimited());
        assert!(!MemoryLimit::from_mib(16).is_unlimited());

        assert!(MemoryLimit::Default.is_default());
        assert!(!MemoryLimit::Unlimited.is_default());
        assert!(!MemoryLimit::from_mib(16).is_default());
    }

    #[test]
    fn memory_limit_conversions_and_normalization() {
        assert_eq!(MemoryLimit::from(1000_u64), MemoryLimit::Bytes(1000));
        assert_eq!(MemoryLimit::from(u64::MAX), MemoryLimit::Unlimited);
        assert_eq!(
            MemoryLimit::from(u64::MAX - 1),
            MemoryLimit::Bytes(u64::MAX - 1)
        );
        assert_eq!(MemoryLimit::from_bytes(u64::MAX), MemoryLimit::Unlimited);
        assert_eq!(MemoryLimit::from_mib(1), MemoryLimit::Bytes(1 << 20));
        assert_eq!(MemoryLimit::from_gib(1), MemoryLimit::Bytes(1 << 30));
    }

    #[test]
    fn memory_limit_overflow_saturation() {
        assert_eq!(MemoryLimit::from_mib(u64::MAX), MemoryLimit::Unlimited);
        assert_eq!(MemoryLimit::from_gib(u64::MAX), MemoryLimit::Unlimited);
        assert_eq!(
            MemoryLimit::from_mib(u64::MAX / (1 << 20) + 1),
            MemoryLimit::Unlimited
        );
        assert_eq!(
            MemoryLimit::from_gib(u64::MAX / (1 << 30) + 1),
            MemoryLimit::Unlimited
        );
    }
}
