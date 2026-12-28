use super::*;

/// A fixed scatter of numbers: a xorshift that starts from a seed.
struct Fixed(u64);

impl Fixed {
    fn seeded(seed: u64) -> Fixed {
        let spread = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD6E8_FEB8_6659_FD93;
        let mut fixed = Fixed(if spread == 0 { 1 } else { spread });
        for _ in 0..8 {
            fixed.unit();
        }
        fixed
    }

    /// The next number from -1 up to, not including, 1.
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1_u64 << 23) as f32 - 1.0
    }
}

pub(super) fn vector(seed: u64, dimension: usize) -> Vec<f32> {
    let mut fixed = Fixed::seeded(seed);
    (0..dimension).map(|_| fixed.unit()).collect()
}

/// The distance as the design writes it: each number widened to 64 bits, the three sums added
/// in the order of the numbers, and 1 for a vector of zeros.
fn written_out(stored: &[f32], query: &[f32]) -> f64 {
    let (mut dot, mut aa, mut bb) = (0.0_f64, 0.0_f64, 0.0_f64);
    for (x, y) in stored.iter().zip(query) {
        let (x, y) = (f64::from(*x), f64::from(*y));
        dot += x * y;
        aa += x * x;
        bb += y * y;
    }
    if aa == 0.0 || bb == 0.0 {
        1.0
    } else {
        1.0 - dot / (aa.sqrt() * bb.sqrt())
    }
}

/// Asserts that the slot written from `stored` gives a range that holds the similarity of
/// `stored` to `query`, one minus their distance, and that the distance is the design's to
/// the bit.
pub(super) fn the_range_holds(stored: &[f32], query: &[f32], what: &str) {
    let found = distance(stored, query);
    assert_eq!(
        found.to_bits(),
        written_out(stored, query).to_bits(),
        "{what}: the distance {found:e}"
    );
    let mut slot = vec![0_u8; quantized_len(stored.len())];
    write_quantized(stored, &mut slot);
    let (low, high, _) = Screen::new(query).range(&slot);
    let similarity = 1.0 - found;
    assert!(
        f64::from(low) <= similarity && similarity <= f64::from(high),
        "{what}: the similarity {similarity:e} is outside the range from {low:e} to {high:e}"
    );
}

/// A key of one of several lengths: an INTEGER, or a TEXT of 1 to 40 letters.
pub(super) fn key(n: i64) -> Key {
    let value = if n % 3 == 0 {
        Value::Text("k".repeat((n % 40) as usize + 1))
    } else {
        Value::Int64(n)
    };
    Key::from_values(&[value], &[]).expect("a key of one value")
}

// ---- the records of an IVF ----

/// The column every record of the tests below is kept for.
pub(super) const COLUMN: VectorId = VectorId(3);

/// An empty store in a folder of its own.
pub(super) fn a_store(test: &str) -> (PathBuf, Store, Quota) {
    let folder = fresh(test);
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(&folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open a fresh store");
    (folder, store, quota)
}

/// Commits one record of the vector part and returns the store as of that commit.
pub(super) fn put(store: &Store, quota: &Quota, record: VectorRecord<'_>, value: Vec<u8>) -> View {
    let mut changes = ChangeSet::new(store.view().expect("a view"), quota).expect("begin");
    changes.put_vector(record, value).expect("stage");
    let _ = store.commit(changes).expect("commit");
    store.view().expect("the newest commit")
}

/// A record with four of its bytes, from `at` on, set to this number.
pub(super) fn with(record: &[u8], at: usize, number: u32) -> Vec<u8> {
    let mut record = record.to_vec();
    record[at..at + 4].copy_from_slice(&number.to_le_bytes());
    record
}

pub(super) fn unit(vector: &[f32]) -> Vec<f32> {
    let length = vector
        .iter()
        .map(|x| f64::from(*x).powi(2))
        .sum::<f64>()
        .sqrt()
        .max(f64::MIN_POSITIVE);
    vector
        .iter()
        .map(|x| (f64::from(*x) / length) as f32)
        .collect()
}

pub(super) fn slot_of(vector: &[f32]) -> Vec<u8> {
    let mut slot = vec![0_u8; quantized_len(vector.len())];
    write_quantized(vector, &mut slot);
    slot
}

/// A slot written by hand: this scale, no rounding error, these codes.
pub(super) fn hand_slot(scale: f32, codes: &[i8]) -> Vec<u8> {
    let mut slot = scale.to_le_bytes().to_vec();
    slot.extend(0.0_f32.to_le_bytes());
    slot.extend(codes.iter().map(|code| code.cast_unsigned()));
    slot
}

/// The vector a slot keeps: its scale times each code.
pub(super) fn kept_by(slot: &[u8]) -> Vec<f32> {
    let scale = f32::from_le_bytes(std::array::from_fn(|at| slot[at]));
    let codes = slot[8..].iter();
    codes
        .map(|code| scale * f32::from(code.cast_signed()))
        .collect()
}

pub(super) fn close_to(found: &[f32], wanted: &[f32], what: &str) {
    assert_eq!(found.len(), wanted.len(), "{what}");
    for (at, (found, wanted)) in found.iter().zip(wanted).enumerate() {
        assert!(
            (found - wanted).abs() < 0.01,
            "{what}, number {at}: {found:e}, not {wanted:e}"
        );
    }
}

/// A partition with tail blocks 2 through 5, an IVF of 17
/// groups in force, another being built, and 23 outside slots assigned.
pub(super) fn a_partition() -> Partition {
    Partition {
        number: 7,
        live: 300,
        pending: 0,
        pending_bytes: 0,
        ungrouped_room: 0,
        ungrouped_end: 6,
        ungrouped_start: 2,
        closed: 4,
        ungrouped_slots: 500,
        slots_written: 9000,
        ivf: Some(Grouped {
            number: 9,
            blocks: 3,
            groups: 17,
            slots: 290,
            upto: 8500,
        }),
        building: Some((11, 0)),
        assigned: 23,
        needing: 0,
    }
}

/// What a partition entry says of the IVF of the next tests, and that IVF: three
/// groups in two blocks.
pub(super) const GROUPED: Grouped = Grouped {
    number: 9,
    blocks: 2,
    groups: 3,
    slots: 500,
    upto: 500,
};

pub(super) fn an_ivf() -> Ivf {
    let place = |block, slot| Place { block, slot };
    Ivf {
        gap: 780,
        probes: 2,
        width: 4,
        starts: vec![place(0, 0), place(0, 200), place(1, 50), place(1, 300)],
        reach: [2; LEVELS],
    }
}

// ---- finding centroids ----

// ---- the record of a build ----

/// A build of 45 groups over the one tail block of 2,000 slots, at this phase.
pub(super) fn a_build(phase: Phase) -> Build {
    Build {
        number: 12,
        steps: 5,
        from: None,
        ungrouped: (0, 1),
        slots: 2000,
        upto: 2000,
        stale: false,
        reusing: false,
        outside: 0,
        sum: Vec::new(),
        groups: 45,
        phase,
        counts: vec![0; 45],
        starts: Vec::new(),
        tens: Vec::new(),
        reach: [0; LEVELS],
    }
}

/// The slots each group was given, and where each group then begins in the one new block.
pub(super) fn given() -> (Vec<u32>, Vec<Place>) {
    let mut counts = vec![44_u32; 45];
    counts[0] = 64;
    let mut starts = vec![Place::default()];
    for count in &counts {
        let slot = starts[starts.len() - 1].slot + count;
        starts.push(Place { block: 0, slot });
    }
    (counts, starts)
}

// ---- binary codes ----

/// The vector of a search at length one, as numbers of 32 bits.
pub(super) fn asked_unit(query: &[f32]) -> Vec<f32> {
    unit(query)
}

/// The record of the binary codes of these slots, each from this reference.
pub(super) fn record_of(slots: &[Vec<u8>], reference: &[f32]) -> Vec<u8> {
    let mut record = (slots.len() as u32).to_le_bytes().to_vec();
    for slot in slots {
        let mut code = vec![0_u8; code_len(reference.len())];
        write_code(slot, reference, &mut code);
        record.extend(code);
    }
    record
}
