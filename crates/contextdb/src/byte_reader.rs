//! Reads numbers, slices and text off the front of stored bytes. Each answers `None` when the bytes
//! end too soon; the caller says what is damaged.

pub(crate) fn array<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (taken, rest) = bytes.split_first_chunk()?;
    *bytes = rest;
    Some(*taken)
}

pub(crate) fn slice<'a>(bytes: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
    let (taken, rest) = bytes.split_at_checked(count)?;
    *bytes = rest;
    Some(taken)
}

/// A slice after its length in four little-endian bytes: names, and what an event holds.
pub(crate) fn slice_after_u32_le<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let count = u32::from_le_bytes(array(bytes)?).try_into().ok()?;
    slice(bytes, count)
}

pub(crate) fn text_after_u32_le<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    std::str::from_utf8(slice_after_u32_le(bytes)?).ok()
}
