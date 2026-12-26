//! How a size, a time, a ratio and a count are read and checked.

use super::{Error, Result};
use crate::user_texts::{Quantity, Takes};
use std::fmt::Display;

/// The stored numbers for `DEFAULT` and for no ceiling, the one place they are written down. No
/// quantity reaches them.
pub(crate) const RESET: u64 = u64::MAX - 1;
pub(crate) const UNLIMITED: u64 = u64::MAX;

impl Quantity {
    /// Reads what the user gave for `name`: bytes, milliseconds, the bits of a ratio, or a count.
    /// `words` are the words that may stand in place of the quantity, for the help of a refusal.
    pub(crate) fn read(
        self,
        name: impl Display,
        text: &str,
        words: &[&'static str],
    ) -> Result<u64> {
        let number = match self {
            Quantity::Size => size(text),
            Quantity::Time { .. } => interval_ms(text),
            // Rust reads a plus sign too; no other quantity takes one.
            Quantity::Ratio if text.starts_with('+') => None,
            Quantity::Ratio => text.parse().ok().map(f64::to_bits),
            Quantity::Count { .. } => whole(text),
        };
        (number.filter(|n| self.holds(*n))).ok_or_else(|| self.refused(name, text, words))
    }

    /// Checks a number that a program gave for `name`, as `read` checks the one it has read.
    pub(crate) fn check(
        self,
        name: impl Display,
        number: u64,
        words: &[&'static str],
    ) -> Result<()> {
        match self.holds(number) {
            true => Ok(()),
            false => Err(self.refused(name, number, words)),
        }
    }

    /// Whether the number is one that this quantity can be.
    pub(crate) fn holds(self, number: u64) -> bool {
        match self {
            Quantity::Size => number < RESET,
            Quantity::Time { least } => (least..RESET).contains(&number),
            Quantity::Ratio => {
                let ratio = f64::from_bits(number);
                (0.0..=1.0).contains(&ratio) && ratio.is_sign_positive()
            }
            Quantity::Count { least, most } => (least..=most).contains(&number),
        }
    }

    fn refused(self, name: impl Display, value: impl Display, words: &[&'static str]) -> Error {
        let mut takes = vec![Takes::Quantity { quantity: self }];
        takes.extend(words.iter().map(|word| Takes::Word { word }));
        Error::invalid_value(name, value, takes)
    }
}

/// A number of nothing but digits: no sign, no fraction.
fn whole(text: &str) -> Option<u64> {
    let digits = text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse().ok().filter(|_| digits)
}

/// A size in bytes: a whole number, then B, or K, M, G or T with or without a B, in any letter
/// case, with or without a space before it.
fn size(text: &str) -> Option<u64> {
    let digits = text.find(|c: char| !c.is_ascii_digit());
    let (number, unit) = text.split_at(digits.unwrap_or(text.len()));
    let unit = unit.trim_start();
    let factor = match unit.strip_suffix(['b', 'B']).unwrap_or(unit) {
        "" => 1,
        "k" | "K" => super::KIB,
        "m" | "M" => super::MIB,
        "g" | "G" => super::GIB,
        "t" | "T" => 1024 * super::GIB,
        _ => return None,
    };
    whole(number)?.checked_mul(factor)
}

/// The interval shared by settings and schedules, in milliseconds.
pub(crate) fn interval_ms(text: &str) -> Option<u64> {
    let (count, unit) = text.trim().split_once(char::is_whitespace)?;
    let factor = match unit.trim().to_ascii_lowercase().as_str() {
        "millisecond" | "milliseconds" => 1,
        "second" | "seconds" => 1000,
        "minute" | "minutes" => 60_000,
        "hour" | "hours" => 3_600_000,
        "day" | "days" => 86_400_000,
        _ => return None,
    };
    whole(count)?.checked_mul(factor)
}
