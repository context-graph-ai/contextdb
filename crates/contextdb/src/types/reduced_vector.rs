//! `Reduced`, the arithmetic of a column that keeps one byte for each number of a vector.

/// A vector in one byte a number: what a column declared `WITH (quantization = 'SQ8')` keeps
/// in place of the vector a statement wrote. This is the one place a vector is brought to
/// whole steps for storing: `stage` asks for a vector that is written, `schema` for the default of
/// an added column, and the store writes the scale and the codes it is handed.
pub(crate) struct Reduced {
    /// What every code is multiplied by.
    pub scale: f32,
    /// One whole number from -127 to 127 for each number of the vector.
    pub codes: Vec<i8>,
}

impl Reduced {
    /// The reduced form nearest `vector`. Answers `None`, and the vector is kept unreduced, in
    /// two cases: it has no number other than zero, or its largest number is so close to
    /// `f32::MAX` that `scale * 127` overflows to infinity. In that second case decoding the
    /// codes would give infinity or NaN instead of the original numbers.
    ///
    /// `scale` begins as the largest size among the numbers over 127 and is moved until
    /// `(scale * 127.0) / 127.0` gives it back in 32-bit arithmetic; each code is its number
    /// over the scale, rounded. `Reduced::of(&r.numbers())` is `r` to the bit. The
    /// caller has reserved a byte for each number before it calls.
    pub(crate) fn of(vector: &[f32]) -> Option<Reduced> {
        let largest = vector.iter().fold(0.0_f32, |most, x| most.max(x.abs()));
        let mut scale = largest / 127.0;
        // Four moves to the value the arithmetic gives back, then one step up, and again.
        let mut moves = 0;
        while (scale * 127.0) / 127.0 != scale {
            scale = if moves < 4 {
                (scale * 127.0) / 127.0
            } else {
                scale.next_up()
            };
            moves = (moves + 1) % 5;
        }
        if scale == 0.0 || !(scale * 127.0).is_finite() {
            return None;
        }
        let code = |x: &f32| (x / scale).round().clamp(-127.0, 127.0) as i8;
        Some(Reduced {
            scale,
            codes: vector.iter().map(code).collect(),
        })
    }

    /// The vector the column keeps: each code times the scale, in 32-bit arithmetic. The
    /// caller has reserved four bytes for each number before it calls.
    pub(crate) fn numbers(&self) -> Vec<f32> {
        let codes = self.codes.iter();
        codes.map(|code| self.scale * f32::from(*code)).collect()
    }
}
