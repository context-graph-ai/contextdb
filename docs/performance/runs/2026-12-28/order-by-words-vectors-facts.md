# Performance result: one order out of words, vectors and facts on a 16-core desktop-class machine, 2026-12-28

## Promise

- Promise, in the product's words: "A page by `<@>` or `best_match` reads only the rows that can still come onto it when the `SELECT` begins its `ORDER BY` with it, has a `LIMIT` and reads one table". No figure promised for the time
- Counted test that guards it: `an_order_by_clues_or_by_nearness_reads_the_rows_that_can_still_come_onto_the_page` (`crates/contextdb/tests/operation_counts/counted_work.rs`) and `an_order_of_clues_fits_a_reader_of_16_mb_however_many_rows_have_the_word` (`crates/contextdb/tests/limits/memory.rs`)

## Measurement

- Date: 2026-12-28; revision measured: the commit that adds this page; only a line of `EXPLAIN` and pages of text differ
- Program and command: `cargo run --release -p contextdb --example notes -- make <data> 1037484 <store>`, then `notes index <store> <indexed store>`, then `notes ask <data> <indexed store> <case>` for each row, where a case is the name in brackets, and `notes pending <data> <indexed store> <scratch>` for the last two rows
- Data: 1,037,484 notes of 768 bytes on average: 57,638 English texts of a public set on finance, each stored 18 times. A note has a key, one of 64 Contexts, one of 200 authors, a fact, a time and a vector of 768 numbers, made by a model of 384 numbers and written twice with a little noise; 100 questions
- Passes and statistic: 100 questions, 5 untimed first, up to three rounds; the slowest median and 95th percentile of the rounds. A statement without a value is asked 10 times; one statement at a time
- Resources: the default read session, 16 MiB of memory, with its time limit of 5 s per statement off; all cores available, and a statement uses one; the last two rows are asked of the writer, with its default memory
- Storage: ext4 on a local NVMe disk; the store lay in the page cache of the operating system
- Comparison: not applicable: a first measurement
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| the ten best by words alone (`words`) | 24.1; 33.6; 172.7 | ms; ms; KiB | none: first measurement |
| the ten best by words and one vector (`page`) | 44.3; 73.6; 1,072 | ms; ms; KiB | none: first measurement |
| by words and two vectors (`page_two_vectors`) | 63.4; 102.3; 1,823 | ms; ms; KiB | none: first measurement |
| by words, a vector, a fact and a nearness in time (`page_fact_nearness`) | 176.4; 207.3; 3,456 | ms; ms; KiB | none: first measurement |
| the ten best by words, of the writer, no note waiting for the word index | 23.0; 31.4 | ms; ms | none: first measurement |
| the same, 249 notes waiting | 36.1; 44.1 | ms; ms | none: first measurement |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- The third figure is the most that one statement held.
- A search by words and vectors passes over a row that the vector index passed over. 99 of 100 pages by words and one vector held the same rows in the same order as reading every row, and 100 of 100 with `USE VECTOR EXACT` (`notes pages`).
- Each text stands in the store 18 times, so the rows with a word are spread evenly over the table and over time.
