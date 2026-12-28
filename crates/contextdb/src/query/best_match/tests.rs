//! Scores of a table of numbers, without a store. A vector's number is the distance.

use super::ClueKind::Vector;
use super::*;
use crate::memory::Quota;
use crate::types::Ceiling;

/// A number for each clue, or none.
type Numbers = Vec<Option<f64>>;

fn key(id: i64) -> Key {
    Key::from_values(&[Value::Int64(id)], &[]).unwrap()
}

/// The scales of these rows, each a key and its numbers.
fn fixed(kinds: &[ClueKind], rows: impl Iterator<Item = (i64, Numbers)>) -> Scales {
    let quota = Quota::new(Ceiling::Unlimited).unwrap();
    let mut held = quota.lease(0, "query").unwrap();
    let clue = |kind: &ClueKind| Clue {
        value: Expr::Literal(Value::Null),
        kind: *kind,
        target: None,
    };
    let clues: Vec<Clue> = kinds.iter().map(clue).collect();
    let mut scales = Scales {
        scales: Vec::new(),
        first: kinds.iter().map(|_| Vec::new()).collect(),
    };
    for (id, numbers) in rows {
        scales
            .take((&clues, false), &numbers, &key(id), &mut held)
            .unwrap();
    }
    let none = spill::Rows::new(&mut held, None, (&[], "sort"));
    scales.finish(&clues, &none, &mut held).unwrap();
    scales
}

fn near(given: &[f64], wanted: &[f64]) -> bool {
    let each = given.iter().zip(wanted);
    given.len() == wanted.len() && each.into_iter().all(|(a, b)| (a - b).abs() < 1e-4)
}

#[test]
fn past_the_hundredth_a_vector_gives_nothing_and_still_tells_which_row_is_nearer() {
    // Row n is at n on the first clue and at 2n on the second, the farthest first; 0 is no number.
    let some = |numbers: [i32; 2]| numbers.map(|n| (n > 0).then_some(f64::from(n)));
    let rows = (1..=150).rev().map(|n| (n.into(), some([n, 2 * n]).into()));
    let scales = fixed(&[Vector, Vector], rows);
    for (numbers, row, scores) in [
        ([1, 2], 1, [1.0, 1.0, 1.0]),
        ([34, 0], 34, [2.0 / 3.0, 0.0, 2.0 / 3.0]),
        ([100, 200], 100, [0.0, 0.0, 0.0]),
        ([150, 300], 150, [0.0, 0.0, -50.0 / 99.0]),
        ([199, 220], 151, [0.0, 0.0, -20.0 / 198.0]),
        ([50, 0], 151, [0.0, 0.0, 0.0]),
    ] {
        let (given, best) = scales.scores(&some(numbers), Some(&key(row)));
        assert!(
            near(&[given[0], given[1], best], &scores) && (row != 151 || best < 0.0),
            "{numbers:?}: two scores, and unclamped the one it is nearer on, below 0 for a row that \
             is not among the hundred: {scores:?}, not {given:?} and {best}"
        );
    }
}
