# Performance result: the size and the build time of a word index on a 16-core desktop-class machine, 2026-12-28

## Promise

- Promise, in the product's words: "The words take room in `data`". No figure promised for the size or the time
- Counted test that guards it: `a_word_index_costs_a_fixed_count_of_bytes_a_note` (`crates/contextdb/tests/operation_counts/counted_work.rs`) holds the bytes kept for each note, and `a_word_index_over_long_texts_is_filled_and_verified_within_its_memory` (`crates/contextdb/tests/limits/memory_ceiling.rs`) the memory of the build. None yet for the work of the build

## Measurement

- Date: 2026-12-28; revision measured: the commit that adds this page; only a line of `EXPLAIN` and pages of text differ
- Program and command: `cargo run --release -p contextdb --example notes -- make <data> 1037484 <store>`, then `notes index <store> <indexed store>`
- Data: 1,037,484 notes of 768 bytes on average: 57,638 English texts of a public set on finance, each stored 18 times. A note has a key, one of 64 Contexts, one of 200 authors, a fact, a time and a vector of 768 numbers, made by a model of 384 numbers and written twice with a little noise; 100 questions
- Passes and statistic: one `CREATE INDEX`; `VACUUM` before each size; one statement at a time
- Resources: the writer with its default memory, a quarter of the machine's; all cores available
- Storage: ext4 on a local NVMe disk; the store lay in the page cache of the operating system
- Comparison: not applicable: a first measurement
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| the store without the index; the texts alone are 760.0 MiB | 5,492 | MiB | none: first measurement |
| the store with it | 5,919 | MiB | none: first measurement |
| the index for each note | 430.9 | bytes | none: first measurement |
| `CREATE INDEX` | 58.7 | s | none: first measurement |
| the most memory allocated in it | 19.6 | MiB | none: first measurement |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- One build of an index over a table that nobody writes to. The size after months of changes was not measured.
- Each text stands in the store 18 times, so the index has fewer different words than as many texts of their own would give it.
