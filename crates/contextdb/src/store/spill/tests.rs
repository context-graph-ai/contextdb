//! Tests of how the spill store, where a statement moves rows that do not fit in its memory,
//! writes a batch's length and reads rows back: a whole row reads back as written, and a row cut
//! short or followed by an unknown byte is refused instead of read.

use super::{Quota, Value, batch_length, record, row, take};
use crate::types::Ceiling;

#[test]
fn a_damaged_row_in_work_is_refused_and_never_read_on() {
    #[cfg(target_pointer_width = "64")]
    assert_eq!(batch_length(1_usize << 32), 0x1_0000_0000_u64.to_be_bytes());
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut lease = quota.lease(0, "query").unwrap();
    let mut good = 7_u64.to_be_bytes().to_vec();
    let values = [Value::Int64(1), Value::Text("two".into())];
    let first = good.len() + record::value_len(&values[0]);
    values
        .iter()
        .for_each(|value| record::put_value(&mut good, value));
    let mut read = |bytes: &[u8]| row(bytes, 2, &mut lease).unwrap();
    let batch = [&batch_length(good.len())[..], &good].concat();
    let mut rest = batch.as_slice();
    assert_eq!(read(take(&mut rest)), Some((values.to_vec(), 7)));
    assert_eq!(rest.len(), 0);
    for end in [5, first, good.len() - 1] {
        assert_eq!(read(&good[..end]), None, "cut at {end}");
    }
    good.push(0xFF);
    assert_eq!(read(&good), None, "unknown trailing byte");
}
