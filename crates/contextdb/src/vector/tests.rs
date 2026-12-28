//! The pure functions of the vector part: the range a slot proves for its vector's similarity,
//! the bytes of a block, and the record of a partition. And what sealing makes of a store whose
//! records do not agree, and what a write and sealing make of a schema record whose VECTOR
//! column is not one: no public call writes such a store, so the last tests here write one
//! through the store itself.

#[path = "../../tests/support/report.rs"]
pub(crate) mod report;
pub(crate) use damaged_stores::fresh;
use report::count;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::calculation::binary_code::{Codes, Estimate, WIDEST, code_len, write_code};
use super::calculation::block::{BLOCK_BYTES, BlockReader, BlockWriter, takes};
use super::ivf::build::{Build, Phase, unindexed_work};
use super::ivf::{
    Ivf, LEVELS, MARGIN, MARGIN_FROM, Place, centroids, centroids_per_record, mean,
    nearest as nearest_groups, put_centroids, put_mean,
};
use super::partition::{self, Grouped, Partition};

use super::calculation::centroids::{
    Mean, Round, first_centroids, groups_for, nearest, product, sampled,
};
use super::calculation::quantized_vector::{Screen, distance, quantized_len, write_quantized};
use super::write::stage_records;
use crate::memory::{Lease, Quota};
use crate::schema::Catalog;
use crate::store::{Cell, ChangeSet, Key, Read, Store, VectorId, VectorRecord, View};
use crate::types::{Ceiling, Error, Reduced, Value};
use crate::{Database, DatabaseOpenOptions, StorageBackend, WrapStorage};

#[path = "tests/records_and_arithmetic/tests.rs"]
mod records_and_arithmetic;
use records_and_arithmetic::{
    COLUMN, GROUPED, a_build, a_partition, a_store, an_ivf, asked_unit, close_to, given, hand_slot,
    kept_by, key, put, record_of, slot_of, the_range_holds, unit, vector, with,
};

#[path = "tests/damaged_stores/tests.rs"]
mod damaged_stores;
use damaged_stores::{
    BUILT, Damage, IN_FORCE, Kind, a_store_with_vectors, advance_to, beneath, build_under_way,
    damage_stores, damaged, first_record, gathered, insert_gathered, loose, maintenance_shown, met,
    opened, records_from, ten, vectors_for_damage,
};

thread_local! {
    /// Blocks read on this thread, counted as each is checked.
    pub(super) static BLOCKS_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[test]
fn a_purge_reads_only_the_blocks_of_the_groups_it_erases_from_and_keeps_the_mean() {
    // A block holds 15 slots of 16,384 numbers: 125 rows in 11 groups take several blocks.
    const WIDE: usize = 16384;
    let folder = fresh("targeted-purge");
    let db = opened(&folder);
    let run = |db: &Database, sql: &str, id: u64, seed: u64| {
        let given = crate::params! { "id" => id as i64, "v" => vector(seed, WIDE) };
        db.execute(sql, &given).expect("a statement")
    };
    run(
        &db,
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, v VECTOR(16384) INDEXING_THRESHOLD 100)",
        0,
        0,
    );
    let tx = db.transaction().expect("begin");
    for id in 1..=125 {
        let given = crate::params! { "id" => id as i64, "v" => vector(id, WIDE) };
        tx.execute("INSERT INTO docs (id, v) VALUES ($id, $v)", &given)
            .expect("insert");
    }
    tx.commit().expect("commit");
    db.execute("SET UNINDEXED_VECTOR_LIMIT 1", &HashMap::new())
        .unwrap();
    while db.step_background_work().unwrap().work_remaining == Some(true) {}
    // Row 7 again under its key, its first vector still in the IVF and its second in the tail.
    run(&db, "DELETE FROM docs WHERE id = $id", 7, 0);
    run(&db, "INSERT INTO docs (id, v) VALUES ($id, $v)", 7, 9_999);
    db.step_background_work().expect("seal row 7 again");
    let (store, quota, column, entry) = beneath(&folder, db);
    let g = entry.ivf.expect("an IVF");
    assert!(
        g.groups > 1 && g.blocks >= 7 && entry.ungrouped_end > entry.ungrouped_start,
        "{entry:?}"
    );
    drop(store);

    let db = opened(&folder);
    for id in [7, 100] {
        BLOCKS_READ.with(|read| read.set(0));
        run(&db, "PURGE FROM docs WHERE id = $id", id, 0);
        let read = BLOCKS_READ.with(std::cell::Cell::get);
        // Each erased slot's block, its group's two at most to sum and to code, the tail's one.
        assert!(read <= 8, "{read} blocks read of {} in the IVF", g.blocks);
    }
    db.verify()
        .expect("every slot noted and no erased row kept");
    let (store, quota2, column2, entry) = beneath(&folder, db);
    let (view, held) = (store.view().unwrap(), &mut quota2.lease(0, "q").unwrap());
    let mut sum = Mean::new(WIDE, held).expect("a sum");
    let mut count = 0;
    for at in 0..g.blocks {
        let (_, bytes) = first_record(&view, VectorRecord::Block(column2, g.number, at));
        let block = BlockReader::new(&bytes, WIDE);
        for slot in (0..block.len()).filter(|s| !block.key(*s).as_bytes().is_empty()) {
            let erased = [7, 100].map(|n| Key::from_values(&[Value::Int64(n)], &[]).unwrap());
            assert!(!erased.contains(&block.key(slot)), "an erased key kept");
            sum.take(block.quantized(slot));
            count += 1;
        }
    }
    let total = super::ivf::total(&view, column2, g.number, WIDE, held).expect("the total");
    assert_eq!(
        (total.0, entry.ivf.map(|g| g.number)),
        (count, Some(g.number))
    );
    let found = mean(&view, column2, g.number, WIDE, held).expect("the mean");
    let wanted = sum.finish();
    assert!(found.iter().zip(wanted).all(|(a, b)| (a - b).abs() < 1e-6));
    drop((view, store, quota, column));
    let db = opened(&folder);
    run(&db, "INSERT INTO docs (id, v) VALUES ($id, $v)", 126, 126);
    run(&db, "PURGE FROM docs WHERE id < $id", 126, 0);
    db.verify().expect("the tail survives an emptied IVF");
    db.close().unwrap();
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

#[test]
fn the_work_list_puts_a_partition_never_built_before_those_with_an_ivf() {
    let (f, b) = (fresh("work-order"), Quota::new(Ceiling::Unlimited).unwrap());
    let (db, p) = (opened(&f), crate::params! { "v" => vector(1, 256) });
    let run = |s| drop(db.execute(s, &p).unwrap());
    run(
        "CREATE TABLE d (id INT PRIMARY KEY, c INT NOT NULL, v VECTOR(256) \
         PARTITION_KEY (c) INDEXING_THRESHOLD 4, state TEXT DEFAULT 'open') \
         STATE MACHINE (state: open -> archived) PROPAGATE ON STATE archived EXCLUDE VECTOR",
    );
    run("SET UNINDEXED_VECTOR_LIMIT 1");
    run("INSERT INTO d (id,c,v) VALUES (1,1,$v),(2,1,$v),(3,2,$v),(4,2,$v)");
    while db.step_background_work().unwrap().work_remaining == Some(true) {}
    run("INSERT INTO d (id,c,v) VALUES (5,1,$v),(6,2,$v),(7,4,$v)");
    let s = crate::store::ReadStore::open(&f, &b, None, None).unwrap();
    let catalog = Catalog::load(&s.view().unwrap(), &b).unwrap();
    let (table, mut cover) = (catalog.table("d").unwrap().id, b.peak_lease("row").unwrap());
    let mut kept = || {
        let view = s.view().unwrap();
        let mut row = view.row(table, &key(1), &mut cover).unwrap().unwrap();
        row.cells.swap_remove(2)
    };
    let before = kept();
    assert!(matches!(before, Cell::Beside(_)));
    run("UPDATE d SET state = 'archived' WHERE id = 1");
    assert_eq!(kept(), before, "a state-only update keeps the vector slice");
    let (v, h) = (s.view().unwrap(), &mut b.lease(0, "q").unwrap());
    let w = unindexed_work(&v, &catalog.table("d").unwrap().vectors[0], h, 6).unwrap();
    let got: Vec<_> = w.iter().map(|w| &w.tuple).collect();
    assert_eq!(got, [&key(4), &key(1), &key(2)]);
}

/// A vector whose largest number is at the 32-bit limit is kept as it is: its scale times 127 is
/// past the limit, so its codes would give back no number. One whose largest number is below
/// the limit is reduced, and every number it gives back is a number.
#[test]
fn a_vector_at_the_32_bit_limit_is_kept_whole_and_never_reduced_to_no_number() {
    for vector in [vec![f32::MAX], vec![-f32::MAX, 1.0], vec![0.5, f32::MAX]] {
        assert!(Reduced::of(&vector).is_none(), "{vector:?} is kept whole");
    }
    for largest in [f32::MAX / 2.0, 1.0e38, 3.0e37] {
        let reduced = Reduced::of(&[largest, -1.0]).expect("reduced below the limit");
        let numbers = reduced.numbers();
        assert!(
            numbers.iter().all(|n| n.is_finite()),
            "{largest}: {numbers:?}"
        );
    }
}

#[test]
fn the_range_of_a_slot_holds_the_similarity_of_its_vector() {
    for dimension in [1, 7, 16, 33, 768] {
        // Two hundred pairs: scattered, nearly the same direction, nearly opposite, and of
        // lengths a million million apart.
        for pair in 0..200_u64 {
            let seed = dimension as u64 * 1000 + 2 * pair;
            let mut stored = vector(seed, dimension);
            let mut query = vector(seed + 1, dimension);
            let nudges = query.iter().zip(&stored);
            let nudged: Vec<f32> = nudges
                .map(|(nudge, number)| number + 0.001 * nudge)
                .collect();
            match pair % 4 {
                1 => query = nudged,
                2 => query = nudged.iter().map(|number| -number).collect(),
                3 => {
                    stored.iter_mut().for_each(|number| *number *= 1e-6);
                    query.iter_mut().for_each(|number| *number *= 1e6);
                }
                _ => {}
            }
            the_range_holds(
                &stored,
                &query,
                &format!("dimension {dimension}, pair {pair}"),
            );
        }
        // A vector of zeros, on either side, is at distance 1; and the largest numbers a
        // vector can hold.
        let zeros = vec![0.0_f32; dimension];
        let largest = vec![f32::MAX; dimension];
        let other = vector(dimension as u64 * 7919, dimension);
        for (stored, query, what) in [
            (&zeros, &other, "a stored vector of zeros"),
            (&other, &zeros, "a search for a vector of zeros"),
            (&zeros, &zeros, "zeros on both sides"),
            (&largest, &other, "a stored vector of the largest number"),
            (
                &other,
                &largest,
                "a search for a vector of the largest number",
            ),
            (&largest, &largest, "the largest number on both sides"),
            (&other, &other, "a vector and itself"),
        ] {
            the_range_holds(stored, query, &format!("dimension {dimension}, {what}"));
        }
        assert_eq!(distance(&zeros, &other), 1.0);
        assert_eq!(distance(&other, &zeros), 1.0);
    }
}

#[test]
fn a_block_reads_back_every_slot_and_key_and_stays_within_its_bytes() {
    const DIMENSION: usize = 16;
    // Every slot and key of a block, as they were pushed.
    let reads_back = |block: &[u8], pushed: &[(Key, Vec<f32>)]| {
        let reader = BlockReader::new(block, DIMENSION);
        assert_eq!(reader.len(), pushed.len());
        for (at, (key, vector)) in pushed.iter().enumerate() {
            let mut slot = vec![0_u8; quantized_len(DIMENSION)];
            write_quantized(vector, &mut slot);
            assert_eq!(reader.quantized(at), slot.as_slice(), "slot {at}");
            assert_eq!(reader.key(at), *key, "key {at}");
        }
    };

    // Slots are pushed for as many keys as the writer says its block takes, of more keys than
    // a block has room for.
    let offered: Vec<Key> = (0..(BLOCK_BYTES / quantized_len(DIMENSION)) as i64)
        .map(key)
        .collect();
    let (mut writer, taken) = BlockWriter::new(DIMENSION, None, &offered);
    assert!(writer.len() == 0);
    let pushed: Vec<_> = offered[..taken]
        .iter()
        .cloned()
        .zip((0..).map(|n| vector(n, DIMENSION)))
        .collect();
    for (key, vector) in &pushed {
        writer.push(key, vector);
        assert!(writer.len() > 0);
    }
    let refused = &offered[taken];
    let block = writer.finish();
    // A block is its count, the slots, one key end for each slot, and the keys.
    let keys: usize = pushed.iter().map(|(key, _)| key.as_bytes().len()).sum();
    assert_eq!(
        block.len(),
        4 + pushed.len() * (quantized_len(DIMENSION) + 4) + keys
    );
    assert_eq!(block[..4], (pushed.len() as u32).to_le_bytes());
    // It is within the most a block may be, and the slot that was refused would have passed it.
    assert!(block.len() <= BLOCK_BYTES);
    assert!(block.len() + quantized_len(DIMENSION) + 4 + refused.as_bytes().len() > BLOCK_BYTES);
    reads_back(&block, &pushed);

    // A writer that starts from a block goes on where the block ends.
    let (mut first, _) = BlockWriter::new(DIMENSION, None, &offered[..10]);
    for (key, vector) in &pushed[..10] {
        first.push(key, vector);
    }
    let first = first.finish();
    reads_back(&first, &pushed[..10]);
    let (mut second, room) = BlockWriter::new(DIMENSION, Some(&first), &offered[10..15]);
    assert!(second.len() > 0);
    for (at, (key, vector)) in pushed[10..15].iter().enumerate() {
        assert!(at < room);
        second.push(key, vector);
    }
    let second = second.finish();
    reads_back(&second, &pushed[..15]);
    let (mut at_once, _) = BlockWriter::new(DIMENSION, None, &offered[..15]);
    for (key, vector) in &pushed[..15] {
        at_once.push(key, vector);
    }
    assert_eq!(second, at_once.finish(), "same block in two writes");

    // Even the first slot must fit.
    let long = Key::from_values(&[Value::Text("k".repeat(BLOCK_BYTES))], &[]).expect("a key");
    assert_eq!(takes(DIMENSION, 4, &[long]).0, 0);
}

#[test]
fn centroids_read_back_in_records_of_a_block() {
    const DIMENSION: usize = 16;
    const GROUPS: u32 = 5000;
    assert_eq!(centroids_per_record(768), 85);
    assert_eq!(centroids_per_record(DIMENSION), 4095);
    let all: Vec<f32> = (0..u64::from(GROUPS))
        .flat_map(|group| unit(&vector(group, DIMENSION)))
        .collect();
    let (folder, store, quota) = a_store("centroids");
    let mut changes = ChangeSet::new(store.view().expect("a view"), &quota).expect("begin");
    put_centroids(&mut changes, COLUMN, 9, DIMENSION, &all).expect("stage the centroids");
    let _ = store.commit(changes).expect("commit");

    // One full record and the rest in the next.
    let view = store.view().expect("the newest commit");
    let mut records = Vec::new();
    let from = VectorRecord::Centroids(COLUMN, 9, 0);
    view.vectors(from, &mut |record, value| match record {
        VectorRecord::Centroids(COLUMN, 9, place) => {
            records.push((place, value.len()));
            Ok(true)
        }
        _ => Ok(false),
    })
    .expect("read the records");
    assert_eq!(records, [(0, 4095 * 64), (1, 905 * 64)]);

    let mut held = quota.lease(0, "query").expect("a lease");
    let read = centroids(&view, COLUMN, 9, GROUPS, DIMENSION, &mut held).expect("read centroids");
    assert!(read == all, "the centroids read back");
    assert_eq!(held.bytes(), 4 * DIMENSION as u64 * u64::from(GROUPS));

    // Ranked for the vector that is centroid 1,234: that group first, then by product, groups
    // of one product in the order of their numbers.
    let grouped = Grouped {
        groups: GROUPS,
        ..GROUPED
    };
    let asked = &all[1234 * DIMENSION..1235 * DIMENSION];
    let ranked = nearest_groups(&view, COLUMN, grouped, asked, &mut held, None).expect("rank");
    assert_eq!(ranked.len(), GROUPS as usize);
    assert_eq!(ranked[0].0, 1234);
    for pair in ranked.windows(2) {
        let ((first, high), (second, low)) = (pair[0], pair[1]);
        assert!(high > low || high == low && first < second, "{pair:?}");
    }
    drop(held);
    drop((view, store));
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

#[test]
fn the_groups_of_a_partition_follow_the_square_root() {
    let wanted = [
        (0, 1),
        (1, 1),
        (2, 1),
        (3, 2),
        (2000, 45),
        (100_008, 316),
        (1_000_000, 1000),
        (5_000_000, 2236),
        (u64::MAX, 65_535),
    ];
    for (slots, groups) in wanted {
        assert_eq!(groups_for(slots), groups, "{slots} slots");
    }
}

#[test]
fn the_first_centroids_are_the_same_for_the_same_numbers() {
    let first = first_centroids(1000, 10);
    assert_eq!(first, first_centroids(1000, 10));
    assert_eq!(first.len(), 10);
    assert!(first.windows(2).all(|pair| pair[0] < pair[1]), "{first:?}");
    assert!(first[9] < 1000, "{first:?}");
    assert_eq!(first_centroids(10, 10), (0..10).collect::<Vec<u64>>());
    // The sample: every slot of a small partition, and 64 a group evenly spread of a large.
    assert_eq!(
        sampled(10, 1).collect::<Vec<u64>>(),
        (0..10).collect::<Vec<u64>>()
    );
    let spread: Vec<u64> = sampled(1000, 2).collect();
    assert_eq!(spread.len(), 128);
    assert_eq!((&spread[..4], spread[127]), (&[0, 7, 15, 23][..], 992));
}

#[test]
fn a_round_moves_each_centroid_to_its_slots() {
    const DIMENSION: usize = 4;
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let mut held = quota.lease(0, "maintenance").expect("a lease");
    let mut found = vec![
        1.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0_f32,
    ];
    let near_first = [
        slot_of(&[1.0, 0.2, 0.0, 0.0]),
        slot_of(&[1.0, -0.2, 0.0, 0.0]),
    ];
    let near_second = slot_of(&[0.0, 1.0, 0.5, 0.0]);
    // The nearest centroid is the one with the greatest product, the lower number of two alike.
    assert_eq!(nearest(&found, DIMENSION, &near_first[0]).0, 0);
    let (group, greatest) = nearest(&found, DIMENSION, &near_second);
    assert_eq!(group, 1);
    assert!((greatest - 0.894).abs() < 0.01, "the product {greatest:e}");
    assert_eq!(
        product(&found[4..8], &near_second).to_bits(),
        greatest.to_bits()
    );
    assert_eq!(
        nearest(&found, DIMENSION, &slot_of(&[1.0, 1.0, 0.0, 0.0])).0,
        0
    );

    let mut round = Round::new(3, DIMENSION, &mut held).expect("a round");
    assert_eq!(held.bytes(), 8 * 4 * 3 + 4 * 3);
    for slot in near_first.iter().chain([&near_second]) {
        round.take(&found, slot);
    }
    round.finish(&mut found);
    // Each centroid that drew a slot is the direction of its slots' sum; the third drew none.
    close_to(&found[..4], &[1.0, 0.0, 0.0, 0.0], "the first centroid");
    close_to(&found[4..8], &[0.0, 0.894, 0.447, 0.0], "second centroid");
    assert_eq!(found[8..], [0.0, 0.0, 1.0, 0.0]);
    for centroid in found.chunks(DIMENSION) {
        let length: f32 = centroid.iter().map(|x| x * x).sum();
        assert!(
            (length - 1.0).abs() < 1e-5,
            "a centroid of squared length {length:e}"
        );
    }

    // The mean is not brought to length one, and is zeros when nothing was taken.
    let mut middle = Mean::new(DIMENSION, &mut held).expect("a mean");
    middle.take(&near_first[0]);
    middle.take(&near_second);
    close_to(&middle.finish(), &[0.490, 0.545, 0.224, 0.0], "the mean");
    let nothing = Mean::new(DIMENSION, &mut held).expect("a mean");
    assert_eq!(nothing.finish(), [0.0; DIMENSION]);
}

#[test]
fn a_code_holds_the_signs_and_the_factor_of_its_slot() {
    // Sixteen numbers worked out by hand. The slot keeps an eighth of each code; the
    // reference is a half for the first eight numbers and zero for the rest.
    let codes = [8, -8, 4, -4, 2, -2, 1, -1, 0, 0, 8, 8, -8, -8, 4, 4];
    let slot = hand_slot(0.125, &codes);
    let reference = [[0.5_f32; 8], [0.0; 8]].concat();
    // The differences are 0.5, -1.5, 0, -1, -0.25, -0.75, -0.375, -0.625, then 0, 0, 1, 1,
    // -1, -1, 0.5, 0.5: bits 0 and 2 of the first byte, and all but bits 4 and 5 of the
    // second. Their squares come to 9.15625 and their sizes to 10: the factor is 30,003.
    assert_eq!(code_len(16), 4);
    let mut code = [0xAA_u8; 4];
    write_code(&slot, &reference, &mut code);
    assert_eq!(code, [0b0000_0101, 0b1100_1111, 0x33, 0x75]);

    // No difference at all: every bit, and a factor of zero.
    write_code(&slot, &kept_by(&slot), &mut code);
    assert_eq!(code, [0xFF, 0xFF, 0, 0]);

    // Twelve numbers: the four bits past them stay zero. Differences of one give a factor
    // of 32,768, and differences of two one that is held to 65,535.
    assert_eq!(code_len(12), 4);
    for (code, factor) in [(8_i8, 32_768_u16), (16, u16::MAX)] {
        let mut binary = [0xAA_u8; 4];
        write_code(&hand_slot(0.125, &[code; 12]), &[0.0; 12], &mut binary);
        let [low, high] = factor.to_le_bytes();
        assert_eq!(binary, [0xFF, 0x0F, low, high]);
    }
}

#[test]
fn a_code_estimates_a_product_within_its_factor() {
    const DIMENSION: usize = 16;
    for pair in 0..20_u64 {
        let slot = slot_of(&vector(3 * pair, DIMENSION));
        let reference: Vec<f32> = vector(3 * pair + 1, DIMENSION)
            .iter()
            .map(|number| 0.1 * number)
            .collect();
        let query = vector(3 * pair + 2, DIMENSION);
        let asked = asked_unit(&query);
        let dot = |a: &[f32], b: &[f32]| -> f64 {
            a.iter()
                .zip(b)
                .map(|(x, y)| f64::from(*x) * f64::from(*y))
                .sum()
        };
        let truth = dot(&kept_by(&slot), &asked);
        let base = dot(&reference, &asked) as f32;

        let record = record_of(std::slice::from_ref(&slot), &reference);
        let factor = f64::from(u16::from_le_bytes([record[6], record[7]])) / 32_768.0;
        let mut ranges = Vec::new();
        let codes = Codes::new(&record, DIMENSION);
        Estimate::new(&query).ranges(&codes, 0..1, base, WIDEST, &mut ranges);
        let [(low, high)] = ranges[..] else {
            panic!("pair {pair}: {} ranges for one code", ranges.len())
        };
        // At the widest, a range is four factors to each side of the estimate.
        let (low, high) = (f64::from(low), f64::from(high));
        assert!(
            ((high - low) - 8.0 * factor).abs() < 1e-4,
            "pair {pair}: a range from {low:e} to {high:e} with the factor {factor:e}"
        );
        assert!(
            low - 1e-5 <= truth && truth <= high + 1e-5,
            "pair {pair}: the product {truth:e} is outside the range from {low:e} to {high:e}"
        );
    }
}

#[test]
fn the_ranges_of_a_run_of_codes_are_those_of_the_plain_arithmetic() {
    // A hundred numbers: a binary code's second word is completed with zeros.
    const DIMENSION: usize = 100;
    const WIDTH: u8 = 6;
    let reference: Vec<f32> = vector(500, DIMENSION).iter().map(|x| 0.1 * x).collect();
    let slots: Vec<Vec<u8>> = (0..40)
        .map(|n| slot_of(&vector(600 + n, DIMENSION)))
        .collect();
    let record = record_of(&slots, &reference);
    let query = vector(700, DIMENSION);
    let base = 0.125_f32;
    let mut ranges = Vec::new();
    let codes = Codes::new(&record, DIMENSION);
    Estimate::new(&query).ranges(&codes, 3..37, base, WIDTH, &mut ranges);
    assert_eq!(ranges.len(), 34);

    // The same worked out bit by bit: the search's vector at length one in whole steps of a
    // seventh of its largest number, and for each binary code the steps under its set bits.
    let asked = asked_unit(&query);
    let step = asked.iter().fold(0.0_f32, |most, x| most.max(x.abs())) / 7.0;
    let steps: Vec<i32> = asked
        .iter()
        .map(|x| ((x / step).round() as i32).clamp(-7, 7))
        .collect();
    let sum: i32 = steps.iter().sum();
    for (place, (low, high)) in (3..37).zip(ranges) {
        let code = codes.at(place);
        let set = |at: usize| code[at / 8] >> (at % 8) & 1 == 1;
        let under: i32 = (0..DIMENSION)
            .filter(|at| set(*at))
            .map(|at| steps[at])
            .sum();
        let factor = f32::from(u16::from_le_bytes([code[13], code[14]])) / 32_768.0;
        let estimate = base + factor * step * (2 * under - sum) as f32;
        let wide = f32::from(WIDTH) / 4.0 * factor;
        for (found, wanted) in [(low, estimate - wide), (high, estimate + wide)] {
            assert!(
                (found - wanted).abs() <= 1e-5 * wanted.abs().max(1.0),
                "code {place}: {found:e} where the plain arithmetic gives {wanted:e}"
            );
        }
    }
}

// Extends the centroid record roundtrip to records written by first builds and rebuilds.
#[test]
fn every_build_renews_the_mean_and_each_centroid_from_its_members() {
    let (folder, mut db) = a_store_with_vectors("member-means", IN_FORCE);
    for last in [2000, 2400] {
        insert_gathered(&db, 2001..=last);
        for _ in 0..20 {
            db.step_background_work().expect("finish the build");
        }
        let (store, quota, column, entry) = beneath(&folder, db);
        let view = store.view().expect("a view");
        let g = entry.ivf.expect("an IVF");
        assert_eq!((g.blocks, g.slots), (1, last));
        let held = &mut quota.lease(0, "query").expect("a lease");
        let centroids =
            centroids(&view, column, g.number, g.groups, BUILT, held).expect("centroids");
        let shape = Ivf::read(&view, column, g, held).expect("group boundaries");
        let (_, bytes) = first_record(&view, VectorRecord::Block(column, g.number, 0));
        let block = BlockReader::new(&bytes, BUILT);
        let mut average = |from, to| {
            let mut sum = Mean::new(BUILT, held).expect("a sum");
            for n in from..to {
                sum.take(block.quantized(n));
            }
            sum.finish()
        };
        let at = |p: Place| p.block as usize * block.len() + p.slot as usize;
        for (places, found) in shape.starts.windows(2).zip(centroids.chunks(BUILT)) {
            let wanted = unit(&average(at(places[0]), at(places[1])));
            assert!(found.iter().zip(wanted).all(|(a, b)| (a - b).abs() < 1e-6));
        }
        let wanted = average(0, block.len());
        let found = mean(&view, column, g.number, BUILT, held).expect("the IVF's mean");
        assert!(found.iter().zip(wanted).all(|(a, b)| (a - b).abs() < 1e-6));
        // The build measured a reach; a cutoff exactly at a level takes that level's, and from
        // the margin's floor up the level's below it.
        assert!(
            shape.reach[0] > 0,
            "a reach at the lowest level: {:?}",
            shape.reach
        );
        for at in (0..LEVELS).filter(|at| shape.reach[*at] > 0) {
            let read = if at < MARGIN_FROM { at } else { at - MARGIN };
            let wanted = Some(shape.reach[read] as usize);
            assert_eq!(shape.reach_at(super::ivf::level(at)), wanted);
        }
        drop((view, store));
        db = opened(&folder);
    }
}

/// How many records of each kind a vector column may keep `docs.v` keeps, in a closed store.
fn vector_records(folder: &Path) -> [usize; 11] {
    let quota = Quota::new(Ceiling::Unlimited).expect("a quota");
    let store = Store::open_for_writing(folder, &quota, &DatabaseOpenOptions::default())
        .and_then(Store::publish_new_file)
        .expect("open the store");
    let view = store.view().expect("the newest commit");
    let catalog = Catalog::load(&view, &quota).expect("the tables");
    let column = catalog.table("docs").expect("the table").vectors[0].id;
    let none = Key::from_values(&[], &[]).unwrap();
    [
        VectorRecord::Partition(column, &none),
        VectorRecord::Pending(column, 0, &none),
        VectorRecord::Block(column, 0, 0),
        VectorRecord::Ivf(column, 0),
        VectorRecord::Centroids(column, 0, 0),
        VectorRecord::Build(column, 0),
        VectorRecord::Assigned(column, 0, 0),
        VectorRecord::Binary(column, 0, 0),
        VectorRecord::Mean(column, 0),
        VectorRecord::Departed(column, 0, &none),
        VectorRecord::SlotPlaces(column, 0, &none),
    ]
    .map(|from| records_from(&view, from))
}

#[test]
fn a_partition_that_empties_leaves_no_record_of_its_ivf_or_its_build() {
    for later in [false, true] {
        // An IVF in force; then more vectors sealed into its tail, a row that left
        // its slot, and the regrouping those make due begun.
        let (folder, mut db) =
            a_store_with_vectors(&format!("emptied-partition-{later}"), IN_FORCE);
        insert_gathered(&db, 2001..=5000);
        let changed = crate::params! { "v" => gathered(50_000) };
        db.execute("UPDATE docs SET v = $v WHERE id = 5", &changed)
            .expect("change a vector");
        // A cycle advances builds before it seals what commits left: the first seals the
        // new rows, the second begins the regrouping it made due.
        db.step_background_work().expect("a maintenance cycle");
        db.step_background_work().expect("a maintenance cycle");
        if later {
            db = advance_to(&folder, db, |_, p| {
                matches!(p, Some(Phase::Train { round: 1 }))
            });
            db.execute("DELETE FROM docs WHERE id = 5", &HashMap::new())
                .unwrap();
        }
        db.close().expect("close");
        let before = vector_records(&folder);
        let empty: Vec<_> = before[..6].iter().map(|count| *count == 0).collect();
        assert_eq!(
            empty,
            [false, true, false, false, false, false],
            "{before:?}"
        );
        assert!(
            before[7] > 0 && before[8] == 1 && before[9] == 1 && before[10] > 0,
            "{before:?}"
        );

        let db = opened(&folder);
        db.execute("DELETE FROM docs WHERE id > 0", &HashMap::new())
            .expect("delete every row");
        db.close().expect("close");
        let after = vector_records(&folder);
        assert_eq!(after, [0; 11], "records left by the emptied partition");
        std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    }
}

/// Copies of one store at each phase of a build whose record then loses its last byte: of the
/// first build of a partition, and of a later one beside the IVF in force. Row 5, and in
/// the later build row 6, changed its vector after the build began, so a slot of it is stale.
fn stores_with_a_damaged_build(test: &str) -> Vec<(String, PathBuf)> {
    let (mut stores, mut every) = (Vec::new(), Vec::new());
    for later in [false, true] {
        let (source, mut db) = vectors_for_damage(&format!("{test}-source-{later}"), 300);
        // Enough that the column keeps its size when three of its rows are erased.
        insert_gathered(&db, 301..=320);
        if later {
            db = advance_to(&source, db, IN_FORCE);
            // A build that reads a stale slot has departed rows to remove at its end.
            db.execute("DELETE FROM docs WHERE id = 8", &HashMap::new())
                .expect("leave a stale slot");
            insert_gathered(&db, 321..=640);
        }
        let mut met = Vec::new();
        for _ in 0..40 {
            db = advance_to(&source, db, |_, _| true);
            let (store, quota, column, entry) = beneath(&source, db);
            let held = &mut quota.lease(0, "query").expect("a lease");
            let view = store.view().expect("the newest commit");
            let build = Build::read(&view, column, entry.number, BUILT, held).expect("the build");
            drop((view, store));
            db = opened(&source);
            let Some(build) = build else { continue };
            let phase = std::mem::discriminant(&build.phase);
            if met.contains(&phase) {
                continue;
            }
            met.push(phase);
            every.push(phase);
            let state = format!("{:?}, a later build: {later}", build.phase);
            if met.len() == 1 {
                let changed = crate::params! { "id" => 5 + i64::from(later), "v" => gathered(50_000 + u64::from(later)) };
                db.execute("UPDATE docs SET v = $v WHERE id = $id", &changed)
                    .expect("change a vector the build reads");
            }
            db.verify().expect("the store is sound before the damage");
            db.close().expect("close");
            let folder = fresh(&format!("{test}-{}-{later}", met.len()));
            std::fs::create_dir(&folder).expect("a copy's folder");
            std::fs::copy(source.join("data"), folder.join("data")).expect("copy the store");
            let (store, quota, column, entry) = beneath(&folder, opened(&folder));
            let mut cut = build.encode();
            cut.pop();
            put(
                &store,
                &quota,
                VectorRecord::Build(column, entry.number),
                cut,
            );
            stores.push((state, folder));
            db = opened(&source);
        }
        db.close().expect("close");
        std::fs::remove_dir_all(&source).expect("remove the source");
    }
    let phases: std::collections::HashSet<_> = every.into_iter().collect();
    let states: Vec<_> = stores.iter().map(|(state, _)| state).collect();
    assert_eq!(phases.len(), 7, "a build is met in each phase: {states:?}");
    stores
}

#[test]
fn a_purge_beside_a_damaged_build_erases_its_rows_and_the_build_is_made_again() {
    for (state, folder) in stores_with_a_damaged_build("purge-damaged-build") {
        let db = opened(&folder);
        assert_eq!(
            maintenance_shown(&db, &state),
            ["pending", "damaged"].map(|word| Value::Text(word.into())),
            "{state}: SHOW says that the index is to be built again and that its build is damaged"
        );
        // The numbers of an erased vector as its row has them and as a block has them.
        let erased = [5, 6, 7, 50_000, 50_001].map(gathered);
        let kept = |folder: &Path| -> Vec<bool> {
            let file = std::fs::read(folder.join("data")).expect("read the store");
            let find = |part: &[u8]| file.windows(part.len()).any(|bytes| bytes == part);
            let forms = erased.iter().flat_map(|numbers| {
                let mut quantized = vec![0; quantized_len(BUILT)];
                write_quantized(numbers, &mut quantized);
                let row: Vec<u8> = numbers.iter().flat_map(|n| n.to_le_bytes()).collect();
                [quantized[8..].to_vec(), row]
            });
            forms.map(|form| find(&form)).collect()
        };
        assert!(
            kept(&folder).contains(&true),
            "{state}: the search finds them before"
        );
        let purged = db
            .execute("PURGE FROM docs WHERE id IN (5, 6, 7)", &HashMap::new())
            .unwrap_or_else(|told| {
                panic!("{state}: a PURGE works beside a damaged build: {told:?}")
            });
        assert_eq!(purged.rows_affected(), 3, "{state}: the rows it erased");
        let after = folder.join("after");
        db.export_snapshot(&after).expect("export");
        assert_eq!(
            kept(&after),
            [false; 10],
            "{state}: once a PURGE has answered, no record of the store has an erased vector"
        );
        db.verify()
            .unwrap_or_else(|told| panic!("{state}: the PURGE leaves a sound store: {told:?}"));
        for _ in 0..60 {
            db.step_background_work().expect("a maintenance cycle");
        }
        assert_eq!(
            maintenance_shown(&db, &state),
            ["idle", "none"].map(|word| Value::Text(word.into())),
            "{state}: the index is built again without the erased rows"
        );
        let exact = ten(&db, "EXACT").expect("EXACT answers");
        assert_eq!(
            ten(&db, "INDEXED").expect("INDEXED answers"),
            exact,
            "{state}"
        );
        db.verify().expect("the rebuilt store is sound");
        assert_eq!(
            loose(&folder, db),
            (0, 0),
            "{state}: at rest no note names a block that is gone, and no departed row is kept"
        );
        std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    }
}

#[test]
fn a_delete_of_every_row_beside_a_damaged_build_empties_the_partition() {
    for (state, folder) in stores_with_a_damaged_build("delete-damaged-build") {
        let db = opened(&folder);
        db.execute("DELETE FROM docs", &HashMap::new())
            .unwrap_or_else(|told| {
                panic!("{state}: a DELETE works beside a damaged build: {told:?}")
            });
        assert_eq!(
            maintenance_shown(&db, &state),
            ["idle", "none"].map(|word| Value::Text(word.into())),
            "{state}: a partition with no vector has no index to build"
        );
        db.verify().expect("the emptied store is sound");
        db.close().expect("close");
        assert_eq!(
            vector_records(&folder),
            [0; 11],
            "{state}: records left by the emptied partition, by kind"
        );
        let db = opened(&folder);
        insert_gathered(&db, 1..=20);
        assert_eq!(
            ten(&db, "EXACT").expect("a search").len(),
            10,
            "{state}: the partition is made anew by the rows that come"
        );
        db.verify().expect("the store is sound");
        drop(db);
        std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    }
}

/// Corruption retrains under the same limit; centroid I/O must escape without a commit.
#[test]
fn a_damaged_ivf_is_rebuilt_by_the_cycles_under_the_same_limit() {
    let wide = |record: &mut Vec<u8>| record[..4].copy_from_slice(&20_001_u32.to_le_bytes());
    let in_force = |column| VectorRecord::Ivf(column, 0);
    // The reach on and off (an IVF of no reach walks as before it): rows and units both ways,
    // full, short under a bound that cut, full under a bound that cut nothing, and filtered.
    // The store is a hundred tight clumps of twenty in scattered directions, so the ten nearest
    // of a question near one clump lie in few groups while the gap the build measured covers
    // many: there the reach has a walk to end. In the gathered store below the gap covers no
    // more groups than the reach, and the reach ends no walk.
    let clumped = |id: u64| -> Vec<f32> {
        let (base, moved) = (vector(7_000_000 + id % 100, BUILT), vector(id, BUILT));
        (0..BUILT).map(|at| base[at] + 0.05 * moved[at]).collect()
    };
    let folder = fresh("reach-on-and-off");
    let db = opened(&folder);
    let table = "CREATE TABLE docs (id INTEGER PRIMARY KEY, n INTEGER, v VECTOR(16) INDEXING_THRESHOLD 1000)";
    db.execute(table, &HashMap::new()).expect("declare");
    let tx = db.transaction().expect("begin");
    for id in 1..=2000_u64 {
        let row = crate::params! { "id" => id as i64, "v" => clumped(id) };
        tx.execute("INSERT INTO docs (id, v) VALUES ($id, $v)", &row)
            .expect("insert a row");
    }
    tx.commit().expect("commit");
    let db = advance_to(&folder, db, IN_FORCE);
    let asked = |db: &Database, filter: &str| {
        let sql = format!(
            "SELECT id, v <=> $q AS distance FROM docs {filter} ORDER BY distance USE VECTOR INDEXED LIMIT 10"
        );
        let found = db
            .execute(&sql, &crate::params! { "q" => clumped(40_003) })
            .unwrap();
        (
            found.rows().to_vec(),
            found.rows_examined() + found.distance_evaluations(),
        )
    };
    let shapes = [
        "",
        "WHERE v <=> $q < 0.02",
        "WHERE v <=> $q < 2.0",
        "WHERE id <= 900",
    ];
    let on = shapes.map(|filter| asked(&db, filter));
    let db = damaged(&folder, db, in_force, |record| {
        let at = record.len() - 4 * LEVELS;
        record[at..].fill(0);
    });
    let off = shapes.map(|filter| asked(&db, filter));
    assert!(
        on[0].0 == off[0].0 && on[0].1 < off[0].1,
        "full: {on:?} {off:?}"
    );
    assert!(
        on[1].0 == off[1].0 && on[1].1 < off[1].1,
        "short: {on:?} {off:?}"
    );
    assert_eq!(
        on[2], off[2],
        "a bound that cut nothing walks without the reach"
    );
    assert_eq!(
        on[3], off[3],
        "a filter on the rows walks without the reach"
    );
    drop(db);
    std::fs::remove_dir_all(&folder).expect("remove the reach's store");

    let (folder, db) = a_store_with_vectors("rebuilt-ivf", IN_FORCE);
    let db = damaged(&folder, db, in_force, wide);
    let exact = ten(&db, "EXACT").expect("EXACT reads no record of the index");
    let auto = ten(&db, "AUTO").expect("AUTO answers over a damaged IVF");
    assert!(auto == exact, "AUTO {auto:?}, EXACT {exact:?}");
    for ran in 1..=100 {
        let cycle = db.step_background_work().expect("a cycle").vector;
        assert!(count(cycle.stalled_partitions) == 0, "cycle {ran} stalled");
        if count(cycle.maintenance_vectors_remaining) + count(cycle.remaining_partitions) == 0 {
            break;
        }
        assert!(ran < 100, "100 cycles left the damaged IVF unbuilt");
    }
    let indexed = ten(&db, "INDEXED").expect("the rebuilt IVF answers USE VECTOR INDEXED");
    assert_eq!(indexed.len(), exact.len(), "the rebuilt IVF's answer");
    let durable = db
        .execute("SELECT id FROM docs", &crate::params! {})
        .unwrap();
    let durable: Vec<_> = durable.rows().iter().map(|row| &row[0]).collect();
    assert!(
        indexed.iter().all(|id| durable.contains(&id)),
        "durable ids"
    );
    insert_gathered(&db, 2001..=2400);
    let (store, quota, column, entry) = beneath(&folder, db);
    let ivf = entry.ivf.unwrap();
    assert!(ivf.groups > 1);
    let held = &mut quota.lease(0, "query").expect("a lease");
    Ivf::read(&store.view().unwrap(), column, ivf, held).unwrap();
    assert_eq!(
        ivf.slots + entry.ungrouped_slots + u64::from(entry.pending),
        entry.live
    );
    assert!(entry.assigned + entry.ungrouped_slots < u64::from(ivf.groups).pow(2));
    let from = VectorRecord::Centroids(column, ivf.number, 0);
    let (record, centroids) = first_record(&store.view().unwrap(), from);
    drop(store);
    let saved = std::fs::read(folder.join("data")).unwrap();
    let fault = report::Fault::new("reuse-centroid-sentinel");
    let options = || fault.options(Default::default());
    let db = Database::open_with_options(&folder, options()).unwrap();
    fault.clear();
    db.step_background_work().unwrap();
    db.step_background_work().unwrap();
    fault.identify(&centroids);
    drop(db);
    for io_failure in [false, true] {
        std::fs::write(folder.join("data"), &saved).unwrap();
        if !io_failure {
            let store = Store::open_for_writing(&folder, &quota, &DatabaseOpenOptions::default())
                .and_then(Store::publish_new_file)
                .unwrap();
            let mut bad = centroids.clone();
            bad[..4].copy_from_slice(&f32::NAN.to_le_bytes());
            put(&store, &quota, record, bad);
        }
        let mut db = Database::open_with_options(&folder, options()).unwrap();
        let answer = ten(&db, "EXACT").unwrap();
        db.step_background_work().unwrap();
        if io_failure {
            db = fault.refuse_cycle(db, || {
                Database::open_with_options(&folder, options()).unwrap()
            });
            let sql = "SHOW VECTOR_PARTITIONS";
            let shown = db.execute(sql, &HashMap::new()).unwrap();
            assert_eq!(shown.rows()[0][10], Value::Text("pending".into()));
            db.step_background_work().unwrap();
        } else {
            db.step_background_work().unwrap();
            let (store, quota, column, entry) = beneath(&folder, db);
            let held = &mut quota.lease(0, "query").expect("a lease");
            let build = build_under_way(&store, column, &entry, held);
            assert!(matches!(build.phase, Phase::Train { round: 0 }) && !build.reusing);
            drop(store);
            db = opened(&folder);
        }
        assert_eq!(ten(&db, "EXACT").unwrap(), answer);
        db.step_background_work().unwrap();
        db.close().unwrap();
    }
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}

#[test]
fn every_damaged_vector_record_is_told_as_damage_by_each_path_that_meets_it() {
    use {Damage::*, Kind::Centroids as Groups};
    let (e, g) = (a_partition().encode(), an_ivf().encode());
    let huge = |mut b: Vec<u8>, at: usize| {
        b[at..at + 8].fill(255);
        Alone(Kind::Partition, b)
    };
    let flags = |flags: u8| [&e[..40], &[flags], &e[41..]].concat();
    let back = with(&g, 28, 0);
    let bytes = |numbers: Vec<f32>| numbers.into_iter().flat_map(f32::to_le_bytes).collect();
    let c: Vec<u8> = bytes((0..3).flat_map(|group| unit(&vector(group, 16))).collect());
    let m: Vec<u8> = bytes(vector(77, 16));
    let not_finite = |bytes: &[u8], at: usize, n: f32| {
        [&bytes[..at], &n.to_le_bytes(), &bytes[at + 4..]].concat()
    };
    let (entry, ivf) = (|b| Alone(Kind::Partition, b), |b| Alone(Kind::Ivf, b));
    let (means, builds) = (|b| Alone(Kind::Mean, b), |b| Alone(Kind::Build, b));
    let assign = a_build(Phase::Assign { next: 5 }).encode();
    let mut pack = a_build(Phase::WriteGroups { group: 46 });
    pack.counts = given().0;
    let train = a_build(Phase::Train { round: 3 }).encode();
    let binary = |column| VectorRecord::Binary(column, 0, 0);
    let in_force = |column| VectorRecord::Ivf(column, 0);
    let assigned = |column| VectorRecord::Assigned(column, 0, 0);
    // One binary code fewer than the block has slots, and the record saying so.
    let fewer = |record: &mut Vec<u8>| {
        let count = u32::from_le_bytes(std::array::from_fn(|at| record[at])) - 1;
        record[..4].copy_from_slice(&count.to_le_bytes());
        record.truncate(record.len() - code_len(BUILT));
    };
    let wide = |record: &mut Vec<u8>| record[..4].copy_from_slice(&20_001_u32.to_le_bytes());
    // Every slot is given its group in two bytes.
    let two = |record: &mut Vec<u8>| record.extend([0, 0]);
    let one = |record: &mut Vec<u8>| record.push(0);
    let swapped = |mut build: Build| {
        assert!(build.starts.len() == 3 && build.starts[1] < build.starts[2]);
        build.starts.swap(1, 2);
        build
    };
    let block = |v| VectorRecord::Block(v, 0, 0);
    let framing = |b: &mut Vec<u8>| b[..4].fill(255);
    let orphan = |b: &mut Vec<u8>| *b.last_mut().unwrap() = 127;
    let past_build = Place("assigned", assigned, Some(u32::MAX));
    let no_centroids = Place("training", |v| VectorRecord::Centroids(v, 0, 0), None);
    // A checkpoint of the reach that no build measures: a level above a lower one, or more
    // groups than the build has.
    let rising = |mut build: Build| {
        build.reach[LEVELS - 1] = build.reach[0] + 1;
        build
    };
    let past = |mut build: Build| {
        build.reach[0] = build.groups + 1;
        build
    };
    let wrong_build = Building("begun", |mut b| {
        b.number += 1;
        b
    });
    let overflow = |record: &mut Vec<u8>| {
        let q = unit(&gathered(40_003));
        let c: Vec<_> = q.iter().map(|x| f32::MAX.copysign(*x)).collect();
        assert!(c.iter().chain(&q).all(|x| x.is_finite()));
        assert!(q.iter().map(|x| x.abs()).sum::<f32>() > 1.0);
        let product: f32 = c.iter().zip(&q).map(|(x, y)| x * y).sum();
        assert!(!product.is_finite());
        for (bytes, n) in record.chunks_exact_mut(4).zip(c.iter().cycle()) {
            bytes.copy_from_slice(&n.to_le_bytes());
        }
    };
    let bad_product = Built("built", |v| VectorRecord::Centroids(v, 0, 0), overflow);
    let extra_sum = |mut b: Build| {
        b.sum.push(0.0);
        b
    };
    let empty = |mut b: Build| {
        b.counts.fill(0);
        b.starts.fill(super::ivf::Place::default());
        b.tens.clear();
        b
    };
    let sentinel = Build {
        groups: 65_536,
        slots: 65_536,
        upto: 65_536,
        ungrouped: (0, 8),
        counts: vec![0; 65_536],
        ..a_build(Phase::Train { round: 0 })
    };
    let saved = damage_stores();
    let mut rows = vec![
        ("partition tuple has an extra cell", Tuple),
        (
            "missing grouped block and codes",
            Place("built", block, None),
        ),
        ("stray build on idle partition", Building("built", |b| b)),
        ("finite centroid product overflows", bad_product),
        ("entry of 16 bytes", entry(e[..16].to_vec())),
        ("entry a byte longer", entry([&e[..], &[0]].concat())),
        ("entry, a flag above three", entry(flags(15))),
        ("entry, tail past sealed", entry(with(&e, 32, 499))),
        ("entry, first block past closed", entry(with(&e, 16, 5))),
        ("entry, closed block past last", entry(with(&e, 20, 7))),
        ("entry, IVF of no group", entry(with(&e, 49, 0))),
        ("live exceeds the slots and pending rows", Live),
        ("pending bytes overflow", huge(with(&e, 73, 1), 77)),
        ("sealed passes its blocks", huge(e.clone(), 32)),
        ("IVF slot count overflow", huge(e.clone(), 53)),
        ("block rounding error", Header(true, 8, -1.0)),
        ("pending scale", Header(false, 0, f32::INFINITY)),
        ("zero scale", Header(false, 0, 0.0)),
        ("reduced row scale", Reduced(f32::NAN, 0)),
        ("reduced row product", Reduced(f32::MAX / 127.5, i8::MIN)),
        ("no IVF", ivf(Vec::new())),
        ("IVF, two groups' places", ivf(g[..g.len() - 8].to_vec())),
        ("IVF, gap above 20,000", ivf(with(&g, 0, 20_001))),
        ("IVF, width a quarter", ivf(with(&g, 4, 1))),
        ("IVF, width past 16", ivf(with(&g, 4, 17))),
        ("IVF, scans no group", ivf(with(&g, 8, 0))),
        ("IVF, scans past groups", ivf(with(&g, 8, 4))),
        ("IVF, not from slot 0", ivf(with(&g, 16, 1))),
        ("IVF, a place going back", ivf(with(&back, 32, 100))),
        ("IVF, ends past blocks", ivf(with(&g, 36, 5))),
        (
            "IVF, start past a block's capacity",
            ivf(with(
                &g,
                24,
                super::calculation::block::MAX_SLOTS as u32 + 1,
            )),
        ),
        (
            "IVF, reach past groups",
            ivf(with(&g, g.len() - 4 * LEVELS, 4)),
        ),
        ("IVF, reach rising", ivf(with(&g, g.len() - 4, 3))),
        ("three centroids, four groups", Alone(Groups(4), c.clone())),
        (
            "centroids, part of one",
            Alone(Groups(3), c[..c.len() - 1].to_vec()),
        ),
        (
            "centroid not finite",
            Alone(Groups(3), not_finite(&c, 4, f32::NAN)),
        ),
        ("no centroids", Alone(Groups(3), Vec::new())),
        ("mean of fifteen numbers", means(m[..m.len() - 4].to_vec())),
        ("mean not finite", means(not_finite(&m, 0, f32::INFINITY))),
        ("no mean", means(Vec::new())),
        ("build assigning past blocks", builds(assign)),
        ("build packing a missing group", builds(pack.encode())),
        ("build cut short", builds(train[..train.len() - 1].to_vec())),
        // The first pending row and a later one, each with no vector.
        ("first pending row, no vector", NoVector(1)),
        ("later pending row, no vector", NoVector(2)),
        ("VECTOR entry of no column", Named(b'w')),
        ("VECTOR entry of an INTEGER", Named(b'n')),
        (
            "codes fewer than the block's",
            Built("built", binary, fewer),
        ),
        (
            "code cut short",
            Built("built", binary, |b| b.truncate(b.len() - 1)),
        ),
        ("code count", Built("built", binary, |b| b[..4].fill(255))),
        ("missing codes", Place("built", binary, None)),
        ("codes out of order", Place("built", binary, Some(1))),
        ("assigned beyond build", past_build),
        ("later training lacks centroids", no_centroids),
        ("build identity", wrong_build),
        ("block framing", Built("built", block, framing)),
        ("block orphan slot", Built("built", block, orphan)),
        ("build sum dimension", Building("begun", extra_sum)),
        ("packed sum dimension", Building("packed", extra_sum)),
        ("a built IVF too wide", Built("built", in_force, wide)),
        ("assigned, a slot more", Built("assigned", assigned, two)),
        ("assigned, odd bytes", Built("assigned", assigned, one)),
        ("unknown group", Built("assigned", assigned, |b| b[0] = 1)),
        (
            "build, more groups than slots",
            Building("begun", |mut b| {
                assert_eq!((b.slots, b.groups), (1, 1));
                (b.groups, b.counts) = (2, vec![0; 2]);
                b
            }),
        ),
        ("build, groups out of order", Building("packed", swapped)),
        ("measure with no slot", Building("packed", empty)),
        ("width with no question", Building("width", empty)),
        (
            "build collides with stale slot marker",
            builds(sentinel.encode()),
        ),
        (
            "reuse missing source IVF",
            Building("begun", |mut b| {
                b.reusing = true;
                b
            }),
        ),
        ("measuring, reach rising", Building("packed", rising)),
        ("measured, reach past groups", Building("width", past)),
        ("sweeping, reach past", Building("left-sweeping", past)),
        (
            "sweeping, more groups than slots",
            Building("sparse-sweeping", past),
        ),
        ("left of 15 bytes, building", Left("left-building", 15)),
        ("left of 15 bytes, sweeping", Left("left-sweeping", 15)),
        ("left of 17 bytes, sweeping", Left("left-sweeping", 17)),
    ];
    for (state, name) in [
        ("packed", "Measure build mean"),
        ("width", "Width build mean"),
        ("switch", "Switch build mean"),
    ] {
        let build_mean = |v| VectorRecord::Mean(v, 0);
        rows.extend([
            (name, Built(state, build_mean, |b| b.truncate(1))),
            (name, Place(state, build_mean, None)),
        ]);
    }
    let mut failures = Vec::new();
    for (at, (what, damage)) in rows.into_iter().enumerate() {
        // A record never written leaves an empty store, which is sound: its reader alone meets it.
        let query_only = matches!(&damage, Built(_, from, _) if matches!(from(COLUMN), VectorRecord::Centroids(..)));
        let unwritten = matches!(&damage, Alone(_, bytes) if bytes.is_empty());
        let (folder, mut given) = met(&format!("vector-damage-{at}"), damage, &saved);
        if !unwritten && !query_only && given.iter().all(|g| g.0 != "the whole-store check") {
            let check = Database::open(&folder).and_then(|db| db.verify());
            given.push(("the whole-store check", check.map(drop)));
        }
        for (path, given) in given {
            // An index whose own record cannot be read is not searched: INDEXED is refused with
            // the reason that SHOW gives. Every other damage is met while records are read.
            let refused = (what, path) == ("a built IVF too wide", "a search USE VECTOR INDEXED");
            let told = match &given {
                Err(Error::VectorIndexedRouteUnavailable { reason, .. }) => {
                    refused && *reason == crate::user_texts::AvailabilityReason::Damaged
                }
                Err(Error::StoreCorrupted { path, .. }) => !refused && *path == folder,
                _ => false,
            };
            if !told {
                failures.push(format!("{what}, met by {path}: {given:?}"));
            }
        }
        std::fs::remove_dir_all(&folder).expect("remove the test's folder");
    }

    assert!(failures.is_empty(), "{failures:#?}");

    // A mean as it is put reads back.
    let (folder, store, quota) = a_store("mean");
    let mut changes = ChangeSet::new(store.view().unwrap(), &quota).unwrap();
    let sum = vector(77, 16).iter().map(|n| 2.0 * f64::from(*n)).collect();
    put_mean(&mut changes, COLUMN, 7, &(2, sum)).expect("stage the mean");
    let _ = store.commit(changes).expect("commit");
    let held = &mut quota.lease(0, "query").unwrap();
    let read = mean(&store.view().unwrap(), COLUMN, 7, 16, held).unwrap();
    assert_eq!(read, vector(77, 16));
    std::fs::remove_dir_all(&folder).expect("remove the test's folder");
}
