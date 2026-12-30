//! Shared by `behaviour/queries.rs` and `limits/queries.rs`.

pub const MIB: usize = 1 << 20;

/// Exactly `len` bytes of text that begin with this number, in six digits.
pub fn padded(number: i64, len: usize) -> String {
    format!("{number:06}-{}", "x".repeat(len - 7))
}
