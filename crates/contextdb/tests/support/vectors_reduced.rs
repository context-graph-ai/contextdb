//! Shared by `behaviour/vectors/reduced.rs` and `limits/vectors/reduced.rs`.

use crate::support;
use contextdb::Value;

pub const REDUCED: &str = "WITH (quantization = 'SQ8')";

/// What row `n` is written with: numbers up to three, so that the scale is not that of a
/// vector at length one.
pub fn written(n: i64, dimension: usize) -> Vec<f32> {
    let scatter = support::vector(n, dimension);
    scatter.iter().map(|number| 3.0 * number).collect()
}

/// The vector the store returns for row `id` of `docs`.
pub fn kept(db: &contextdb::Database, id: i64) -> Vec<f32> {
    let rows = support::rows(db, &format!("SELECT v FROM docs WHERE id = {id}"));
    match rows.as_slice() {
        [row] => match &row[0] {
            Value::Vector(numbers) => numbers.clone(),
            other => panic!("row {id} holds {other:?}"),
        },
        rows => panic!("{} rows with the id {id}", rows.len()),
    }
}
