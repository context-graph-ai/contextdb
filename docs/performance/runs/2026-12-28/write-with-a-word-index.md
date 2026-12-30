# Performance result: saving, changing and erasing a note beside a word index on a 16-core desktop-class machine, 2026-12-28

## Promise

- Promise, in the product's words: "The index is saved with the row, in one commit, so a search is current with the last commit ... the commit that finds 250 waiting puts their words into the index and takes longer for it. The words take room in `data`, and `PURGE` erases them with the row." No figure promised for the time
- Counted test that guards it: `a_word_index_costs_a_fixed_count_of_bytes_a_note` (`crates/contextdb/tests/operation_counts/counted_work.rs`) holds the bytes one changed note reads at 4,096 and at 12,288 notes to within 256 KiB of each other. None yet for the bytes a saved note writes and for what a `PURGE` reads

## Measurement

- Date: 2026-12-28; revision measured: the commit that adds this page; only a line of `EXPLAIN` and pages of text differ
- Program and command: `cargo run --release -p contextdb --example notes -- make <data> 1037484 <store>`, then `notes index <store> <indexed store>`, then `notes <save, thousand, purge, update or change> <data> <store> <scratch>`, on the store without and on the one with the index
- Data: 1,037,484 notes of 768 bytes on average: 57,638 English texts of a public set on finance, each stored 18 times. A note has a key, one of 64 Contexts, one of 200 authors, a fact, a time and a vector of 768 numbers, made by a model of 384 numbers and written twice with a little noise; 100 questions
- Passes and statistic: over a new copy of the store each time: 5,000 notes with a commit each, 2,000 more without a vector, 20 commits of 1,000 notes, 50 `PURGE`s, 100 `UPDATE`s by a rare word, 500 `UPDATE`s and 500 `DELETE`s by key; median and 95th percentile. Saves, thousands and `PURGE`s twice, the store with the index and the one without in turn; the higher of the two is given; one statement at a time
- Resources: the writer with its default memory, a quarter of the machine's; all cores available
- Storage: ext4 on a local NVMe disk; the store lay in the page cache of the operating system; the drive of the machine's data, the same for every store measured, where writing 4 KB to the end of a file and syncing it took 7.4 to 7.9 ms in the median, before, between and after the saves
- Comparison: not applicable: a first measurement
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Without a word index | With one | Unit | Previous figure and its date |
|---|---|---|---|---|
| one note in its own commit | 2.20; 3.34 | 2.19; 8.66 | ms; ms | none: first measurement |
| the slowest commit of each 250, the median of 20 | 11.1 | 32.8 | ms | none: first measurement |
| bytes written for one note | 102,362 | 123,079 | bytes | none: first measurement |
| the same, a note without a vector | 63,695 | 83,491 | bytes | none: first measurement |
| 1,000 notes in one commit | 64.5 | 139.9 | ms | none: first measurement |
| bytes written for each of them | 22,080 | 29,997 | bytes | none: first measurement |
| `PURGE` of one note by its key | 7.68; 11.9 | 12.0; 25.2 | ms; ms | none: first measurement |
| `UPDATE` of one note by its key | 2.33; 3.35 | 2.33; 3.37 | ms; ms | none: first measurement |
| `DELETE` of one note by its key | 2.35; 3.38 | 1.27; 2.82 | ms; ms | none: first measurement |
| `UPDATE .. WHERE body @@` a word in 54 notes, 186 notes changed on average | not measured | 6.75; 25.9 | ms; ms | none: first measurement |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- One save takes about 1.1 or about 2.3 ms from one commit to the next, with an index and without, so the median of a round lies between the two.
- Without a word index an `UPDATE` by `@@` reads the text of every row, so it was not timed.
- Each text stands in the store 18 times, so the rows with a word are spread evenly over the table and over time.
