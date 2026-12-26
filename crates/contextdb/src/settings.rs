//! Declared settings: one slot, reader and check for every policy.
use crate::types::event::SettingValue;
pub(crate) use crate::types::quantity::{RESET, UNLIMITED};
use crate::types::{Ceiling, MemoryLimit, excerpt};
use crate::user_texts::{OpenOption, Quantity, Takes};
use crate::{Error, Result};

pub(crate) type Values = [Declared; SETTINGS.len()];
/// What a statement or the store declares for a setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Declared {
    /// Nothing declared, or `DEFAULT`: the setting's default is in force.
    Default,
    /// `UNLIMITED`: a byte or age limit with no ceiling.
    Unlimited,
    Value(u64),
}
impl Declared {
    /// The number declared, if one was.
    pub(crate) fn number(self) -> Option<u64> {
        match self {
            Declared::Value(n) => Some(n),
            Declared::Default | Declared::Unlimited => None,
        }
    }
    /// The word reports and events give a declaration: `default`, `unlimited`, or `declared`
    /// for a number.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Declared::Default => "default",
            Declared::Unlimited => "unlimited",
            Declared::Value(_) => "declared",
        }
    }
}
/// The ratio a setting at `at` stores, or `None` when the setting holds a whole number.
fn ratio(at: usize, number: u64) -> Option<f64> {
    matches!(SETTINGS[at].1, Quantity::Ratio).then(|| f64::from_bits(number))
}
/// The declared value a setting change records.
pub(crate) fn event_value(at: usize, declared: Declared) -> SettingValue {
    match declared {
        Declared::Default => SettingValue::Default,
        Declared::Unlimited => SettingValue::Unlimited,
        Declared::Value(n) => ratio(at, n).map_or(SettingValue::Whole(n), SettingValue::Ratio),
    }
}
/// The number the setting at `at` stores, as users read it.
pub(crate) fn value(at: usize, number: u64) -> crate::types::Value {
    ratio(at, number).map_or_else(|| exact(number), crate::types::Value::Float64)
}
/// A whole number as a number, or as its digits in text above `i64::MAX`.
pub(crate) fn exact(n: u64) -> crate::types::Value {
    i64::try_from(n).map_or_else(|_| crate::types::Value::Text(n.to_string()), Into::into)
}
/// Each setting's slot: its row of [`SETTINGS`]. The store keeps it at that row's number plus
/// `FIRST_SETTING_KEY` (`store/disk.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Setting {
    MemoryLimit = 0,
    DiskLimit = 1,
    CompactionStart = 2,
    CompactionStop = 3,
    CompactionInterval = 4,
    UnindexedVectorLimit = 5,
    StatementStatisticsLimit = 6,
    MaintenancePollInterval = 7,
    EventRetentionSize = 8,
    EventRetentionAge = 9,
    CascadeDepthLimit = 10,
    EventInlineLimit = 11,
}
pub(crate) use Setting::*;
impl Setting {
    const ALL: [Setting; 12] = [
        MemoryLimit,
        DiskLimit,
        CompactionStart,
        CompactionStop,
        CompactionInterval,
        UnindexedVectorLimit,
        StatementStatisticsLimit,
        MaintenancePollInterval,
        EventRetentionSize,
        EventRetentionAge,
        CascadeDepthLimit,
        EventInlineLimit,
    ];
    pub(crate) const fn default(self) -> u64 {
        SETTINGS[self as usize].2
    }

    /// The name that a statement gives it.
    fn name(self) -> &'static str {
        &SETTINGS[self as usize].0[4..]
    }

    /// The words that a statement may give it in place of a quantity: a size and the age of
    /// events have no ceiling under `UNLIMITED`, and a disk limit, which is a size or no limit,
    /// has no default to go back to.
    fn words(self) -> &'static [&'static str] {
        match (SETTINGS[self as usize].1, self) {
            (_, DiskLimit) => &["UNLIMITED"],
            (Quantity::Size, _) | (_, EventRetentionAge) => &["UNLIMITED", "DEFAULT"],
            _ => &["DEFAULT"],
        }
    }

    /// Resolves a numeric default. Only an explicit `UNLIMITED` has no number.
    /// Memory and disk resolve their nonnumeric defaults separately.
    pub(crate) fn effective(self, value: Declared) -> Option<u64> {
        match value {
            Declared::Default => Some(self.default()),
            other => other.number(),
        }
    }

    #[must_use]
    pub(crate) fn cascade_limit_exceeded(declared: Declared, depth: u32) -> bool {
        match CascadeDepthLimit.effective(declared) {
            Some(limit) => u64::from(depth) > limit,
            None => false,
        }
    }
}
/// A time of any length, and one above zero.
const TIME: Quantity = Quantity::Time { least: 0 };
const WAIT: Quantity = Quantity::Time { least: 1 };
const COUNT: Quantity = Quantity::Count {
    least: 0,
    most: u32::MAX as u64,
};
const START: u64 = 0.05f64.to_bits();
const STOP: u64 = 0.02f64.to_bits();
/// Each setting's statement, what it takes and its default number. Memory and disk have no default
/// number: memory's default is a share of the machine, and the disk's is no ceiling.
pub(crate) const SETTINGS: [(&str, Quantity, u64); Setting::ALL.len()] = [
    ("SET MEMORY_LIMIT", Quantity::Size, 0),
    ("SET DISK_LIMIT", Quantity::Size, 0),
    ("SET STORAGE_COMPACTION START_RATIO", Quantity::Ratio, START),
    ("SET STORAGE_COMPACTION STOP_RATIO", Quantity::Ratio, STOP),
    ("SET STORAGE_COMPACTION MIN_INTERVAL", TIME, 60_000),
    (
        "SET UNINDEXED_VECTOR_LIMIT",
        Quantity::Count {
            least: 1,
            most: u32::MAX as u64,
        },
        0,
    ),
    ("SET STATEMENT_STATISTICS_LIMIT", COUNT, 1024),
    ("SET MAINTENANCE_POLL_INTERVAL", WAIT, 60_000),
    (
        "SET EVENT_RETENTION_SIZE",
        Quantity::Size,
        64 * crate::types::MIB,
    ),
    ("SET EVENT_RETENTION_AGE", TIME, 7 * 86_400_000),
    ("SET CASCADE_DEPTH_LIMIT", COUNT, 16),
    ("SET EVENT_INLINE_LIMIT", Quantity::Size, crate::types::KIB),
];
impl From<Declared> for MemoryLimit {
    fn from(declared: Declared) -> Self {
        match declared {
            Declared::Default => MemoryLimit::Default,
            Declared::Unlimited => MemoryLimit::Unlimited,
            Declared::Value(bytes) => MemoryLimit::Bytes(bytes),
        }
    }
}

/// The ceiling a declared disk limit puts in force: its number, and none for `DEFAULT` or
/// no limit.
pub(crate) fn disk_ceiling(declared: Declared) -> Ceiling {
    declared.number().map_or(Ceiling::Unlimited, Ceiling::Bytes)
}

impl From<crate::types::DiskLimit> for Declared {
    fn from(limit: crate::types::DiskLimit) -> Self {
        match limit {
            crate::types::DiskLimit::Unlimited => Declared::Unlimited,
            crate::types::DiskLimit::Bytes(bytes) => Declared::Value(bytes),
        }
    }
}

impl From<MemoryLimit> for Declared {
    fn from(limit: MemoryLimit) -> Self {
        match limit {
            MemoryLimit::Default => Declared::Default,
            MemoryLimit::Unlimited => Declared::Unlimited,
            MemoryLimit::Bytes(bytes) => Declared::Value(bytes),
        }
    }
}
/// The setting that SET or SHOW names, in any letter case and with any spaces between two words.
pub(crate) fn named(verb: &str, name: &str) -> Result<Setting> {
    let name = &name.split_whitespace().collect::<Vec<_>>().join(" ");
    Setting::ALL
        .into_iter()
        .find(|at| at.name().eq_ignore_ascii_case(name))
        .ok_or_else(|| match name.to_ascii_uppercase().as_str() {
            "READ_CACHE_SHARE" | "VECTOR_SERVING_CACHE" => Error::SettingGivenAtOpen {
                setting: name.to_owned(),
            },
            "STORAGE_COMPACTION MAX_SWEEPS" => Error::MaxSweepsNotSupported,
            _ => Error::NotSupported {
                what: excerpt(format_args!("{verb} {name}")),
            },
        })
}
/// Reads a size as SQL settings read it: bytes, or a number with K, M, G or T.
pub fn parse_size(text: &str) -> Result<u64> {
    Quantity::Size.read("size", text, &[])
}
impl std::str::FromStr for MemoryLimit {
    type Err = Error;
    /// What `SET MEMORY_LIMIT` takes: a size, `unlimited` or `default`, in any letter case.
    fn from_str(text: &str) -> Result<Self> {
        read(Setting::MemoryLimit, text).map(Into::into)
    }
}
impl std::str::FromStr for crate::types::DiskLimit {
    type Err = Error;
    /// What `SET DISK_LIMIT` takes: a size or `unlimited`, in any letter case.
    fn from_str(text: &str) -> Result<Self> {
        let limit = read(DiskLimit, text)?.number();
        Ok(limit.map_or(Self::Unlimited, Self::Bytes))
    }
}
/// Refuses `Bytes(u64::MAX)`, which a quota would read as no ceiling while sizing caches from it.
/// `option` is the one the limit was given with.
pub(crate) fn sized(limit: MemoryLimit, option: OpenOption) -> Result<()> {
    if limit == MemoryLimit::Bytes(UNLIMITED) {
        let word = "MemoryLimit::Unlimited";
        let takes = vec![Takes::FewerBytes, Takes::Word { word }];
        return Err(Error::invalid_value(option.rust_name(), UNLIMITED, takes));
    }
    Ok(())
}
/// Reads what a setting is set to: one of its words, or the quantity it takes.
pub(crate) fn read(at: Setting, text: &str) -> Result<Declared> {
    let word = at.words().iter().find(|w| w.eq_ignore_ascii_case(text));
    Ok(match word {
        Some(&"DEFAULT") => Declared::Default,
        Some(_) => Declared::Unlimited,
        None => Declared::Value(SETTINGS[at as usize].1.read(at.name(), text, at.words())?),
    })
}
/// Checks a declaration, and a compaction ratio against the other ratio in `values`.
pub(crate) fn check(at: Setting, declared: Declared, values: &Values) -> Result<()> {
    if let Declared::Value(number) = declared {
        SETTINGS[at as usize]
            .1
            .check(at.name(), number, at.words())?;
    }
    let ratio = |of: Setting| {
        let declared = if of == at {
            declared
        } else {
            values[of as usize]
        };
        f64::from_bits(declared.number().unwrap_or(of.default()))
    };
    let (start, stop) = (ratio(CompactionStart), ratio(CompactionStop));
    if matches!(at, CompactionStart | CompactionStop) && start <= stop {
        return Err(Error::CompactionRatios { start, stop });
    }
    Ok(())
}

/// Checks a single stored declaration without its peer.
pub(crate) fn stored(slot: usize, declared: Declared) -> Option<Declared> {
    let valid = match declared {
        Declared::Default => true,
        Declared::Unlimited => Setting::ALL[slot].words().contains(&"UNLIMITED"),
        Declared::Value(number) => SETTINGS[slot].1.holds(number),
    };
    valid.then_some(declared)
}

pub(crate) fn load(mut get: impl FnMut(usize) -> Result<Declared>) -> Result<Values> {
    let mut values = [Declared::Default; SETTINGS.len()];
    for (at, value) in values.iter_mut().enumerate() {
        *value = get(at)?;
    }
    check(CompactionStart, values[CompactionStart as usize], &values)?;
    Ok(values)
}
