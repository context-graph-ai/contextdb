//! Shared by `behaviour/purge_orders.rs` and `crash/purge_orders.rs`.

pub fn has(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|part| part == needle)
}
