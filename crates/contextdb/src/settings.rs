//! Declared settings: one slot, reader and check for every policy.
use crate::types::event::SettingValue;
use crate::types::{Ceiling, MemoryLimit};
use crate::{Error, Result};

pub(crate) type Values = [Declared; SETTINGS.len()];
/// The stored numbers for `DEFAULT` and for no ceiling, the one place they are written down.
pub(crate) const RESET: u64 = u64::MAX - 1;
pub(crate) const UNLIMITED: u64 = u64::MAX;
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
    matches!(SETTINGS[at].1, Ratio(_)).then(|| f64::from_bits(number))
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
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Bytes,
    /// A ratio and the other of its pair.
    Ratio(Setting),
    Seconds,
    Age,
    Count,
    /// A count that may be 0.
    Many,
}
use Kind::*;
const START: u64 = 0.05f64.to_bits();
const STOP: u64 = 0.02f64.to_bits();
const DAY_MS: u64 = 86_400_000;
/// Each setting's statement, kind and default number. Memory and disk have no default number:
/// memory's default is a share of the machine, and the disk's is no ceiling.
pub(crate) const SETTINGS: [(&str, Kind, u64); Setting::ALL.len()] = [
    ("SET MEMORY_LIMIT", Bytes, 0),
    ("SET DISK_LIMIT", Bytes, 0),
    (
        "SET STORAGE_COMPACTION START_RATIO",
        Ratio(CompactionStop),
        START,
    ),
    (
        "SET STORAGE_COMPACTION STOP_RATIO",
        Ratio(CompactionStart),
        STOP,
    ),
    ("SET STORAGE_COMPACTION MIN_INTERVAL", Seconds, 60_000),
    ("SET UNINDEXED_VECTOR_LIMIT", Count, 0),
    ("SET STATEMENT_STATISTICS_LIMIT", Many, 1024),
    ("SET MAINTENANCE_POLL_INTERVAL", Seconds, 60_000),
    ("SET EVENT_RETENTION_SIZE", Bytes, 64 * crate::types::MIB),
    ("SET EVENT_RETENTION_AGE", Age, 7 * DAY_MS),
    ("SET CASCADE_DEPTH_LIMIT", Many, 16),
    ("SET EVENT_INLINE_LIMIT", Bytes, crate::types::KIB),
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
        .find(|at| SETTINGS[*at as usize].0[4..].eq_ignore_ascii_case(name))
        .ok_or_else(|| match name.to_ascii_uppercase().as_str() {
            "READ_CACHE_SHARE" | "VECTOR_SERVING_CACHE" => crate::types::not_carried(
                name,
                "the page cache share is set when a reader opens: ReadLimits::cache_share",
            ),
            "STORAGE_COMPACTION MAX_SWEEPS" => crate::types::not_carried(
                name,
                "a background job compacts in small steps and VACUUM compacts at once",
            ),
            _ => crate::types::not_supported(&format!("{verb} {name}")),
        })
}
/// Reads bytes for command-line options using the same byte reader as SQL settings.
pub fn parse_size(text: &str) -> Result<usize> {
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let factor = match text[end..].to_ascii_uppercase().as_str() {
        "" => 1,
        "K" => crate::types::KIB as usize,
        "M" => crate::types::MIB as usize,
        "G" => crate::types::GIB as usize,
        _ => 0,
    };
    text[..end]
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(factor))
        .filter(|_| factor != 0)
        .ok_or_else(|| Error::ParseError(format!("'{text}' is not a size in bytes, K, M or G")))
}
impl std::str::FromStr for MemoryLimit {
    type Err = Error;
    /// A size as [`parse_size`] reads it, `unlimited` or `default`, in any letter case.
    fn from_str(text: &str) -> Result<Self> {
        match text.to_ascii_lowercase().as_str() {
            "default" => Ok(MemoryLimit::Default),
            "unlimited" => Ok(MemoryLimit::Unlimited),
            _ => parse_size(text)
                .ok()
                .map(|n| MemoryLimit::Bytes(n as u64))
                .filter(|limit| sized(*limit).is_ok())
                .ok_or_else(|| {
                    Error::ParseError(format!(
                        "'{text}' is not a size in bytes, K, M or G, unlimited or default"
                    ))
                }),
        }
    }
}
impl std::str::FromStr for crate::types::DiskLimit {
    type Err = Error;
    /// A size as [`parse_size`] reads it, or `unlimited`, in any letter case.
    fn from_str(text: &str) -> Result<Self> {
        match text.to_ascii_lowercase().as_str() {
            "unlimited" => Ok(Self::Unlimited),
            _ => parse_size(text)
                .ok()
                .map(|n| n as u64)
                .filter(|n| *n < RESET)
                .map(Self::Bytes)
                .ok_or_else(|| {
                    Error::ParseError(format!(
                        "'{text}' is not a size in bytes, K, M or G, or unlimited"
                    ))
                }),
        }
    }
}
/// Refuses `Bytes(u64::MAX)`, which a quota would read as no ceiling while sizing caches from it.
/// `RESET` is a valid ceiling for a session; only a stored declaration refuses it (`check`).
pub(crate) fn sized(limit: MemoryLimit) -> Result<()> {
    if limit == MemoryLimit::Bytes(UNLIMITED) {
        return Err(Error::PlanError(
            "a memory limit of u64::MAX bytes is not a size; use MemoryLimit::Unlimited".into(),
        ));
    }
    Ok(())
}
/// The interval shared by settings and schedules.
pub(crate) fn interval_ms(text: &str) -> Option<u64> {
    let (count, unit) = text.trim().split_once(char::is_whitespace)?;
    let factor = match unit.trim().to_ascii_lowercase().as_str() {
        "millisecond" | "milliseconds" => 1,
        "second" | "seconds" => 1000,
        "minute" | "minutes" => 60_000,
        "hour" | "hours" => 3_600_000,
        "day" | "days" => DAY_MS,
        _ => return None,
    };
    count.parse::<u64>().ok()?.checked_mul(factor)
}
pub(crate) fn read(at: Setting, text: &str) -> Result<Declared> {
    let row = &SETTINGS[at as usize];
    let text = text.trim().trim_matches('\'');
    // A disk limit is a size or no limit: it has no default to go back to.
    if at != DiskLimit && text.eq_ignore_ascii_case("DEFAULT") {
        return Ok(Declared::Default);
    }
    if matches!(row.1, Bytes | Age) && text.eq_ignore_ascii_case("UNLIMITED") {
        return Ok(Declared::Unlimited);
    }
    let bad = || Error::PlanError(format!("{} has an invalid value", row.0));
    let n = match row.1 {
        Bytes
            if matches!(at, EventRetentionSize | EventInlineLimit)
                || text.ends_with(['K', 'M', 'G']) =>
        {
            parse_size(text).map(|n| n as u64).map_err(|_| bad())
        }
        Bytes => Err(bad()),
        Ratio(_) => text.parse::<f64>().map(f64::to_bits).map_err(|_| bad()),
        Seconds | Age => interval_ms(text).ok_or_else(bad),
        Count | Many => text.parse().map_err(|_| bad()),
    };
    n.map(Declared::Value)
}
pub(crate) fn check(at: Setting, declared: Declared, values: &Values) -> Result<()> {
    let slot = at as usize;
    let fits_peer = match SETTINGS[slot].1 {
        Ratio(other) => {
            let peer = f64::from_bits(values[other as usize].number().unwrap_or(other.default()));
            let next = f64::from_bits(declared.number().unwrap_or(at.default()));
            if at == CompactionStart {
                next > peer
            } else {
                next < peer
            }
        }
        _ => true,
    };
    if !fits_peer || stored(slot, declared).is_none() {
        return Err(Error::PlanError(format!(
            "{} is out of range or crosses the other ratio",
            SETTINGS[at as usize].0
        )));
    }
    Ok(())
}

/// Checks a single stored declaration without its peer.
pub(crate) fn stored(slot: usize, declared: Declared) -> Option<Declared> {
    use Declared::{Default, Unlimited, Value};
    let valid = match (SETTINGS[slot].1, declared) {
        (_, Default) | (Bytes | Age, Unlimited) => true,
        (_, Unlimited) => false,
        (Bytes | Age, Value(n)) => n < RESET,
        (Ratio(_), Value(n)) => (0.0..=1.0).contains(&f64::from_bits(n)),
        (Seconds, Value(n)) => (n > 0 || slot == CompactionInterval as usize) && n < RESET,
        (Count, Value(n)) => (1..=u32::MAX as u64).contains(&n),
        (Many, Value(n)) => n <= u32::MAX as u64,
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
