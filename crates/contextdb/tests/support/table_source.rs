//! Shared by `behaviour/table_source.rs` and `operation_counts/table_source.rs`.

use contextdb::Uuid;

pub fn case_id(no: i64) -> Uuid {
    Uuid::from_u128(0xCA5E_0000 + u128::try_from(no).expect("a small number"))
}
