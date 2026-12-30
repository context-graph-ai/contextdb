# Performance result: finding and counting rows by words on a 16-core desktop-class machine, 2026-12-28

## Promise

- Promise, in the product's words: "no row in the index is read that lacks one of its words, unless the rest leaves fewer than 100 rows. A `COUNT(*)` by the `@@` alone reads only the texts that wait." No figure promised for the time
- Counted test that guards it: `past_50_000_rows_with_a_word_only_those_are_read_and_a_delete_takes_them_all`, `a_count_by_a_word_reads_only_the_texts_that_are_not_in_a_block_yet`, `a_statement_reads_the_rows_with_the_words_or_the_fewer_that_another_condition_names` and `a_word_beside_a_condition_that_names_a_few_rows_reads_nothing_of_the_word_index` (`crates/contextdb/tests/operation_counts/counted_work.rs`)

## Measurement

- Date: 2026-12-28; revision measured: the commit that adds this page; only a line of `EXPLAIN` and pages of text differ
- Program and command: `cargo run --release -p contextdb --example notes -- make <data> 1037484 <store>`, then `notes index <store> <indexed store>`, then `notes ask <data> <indexed store> <case>` for each row, where a case is the name in brackets
- Data: 1,037,484 notes of 768 bytes on average: 57,638 English texts of a public set on finance, each stored 18 times. A note has a key, one of 64 Contexts, one of 200 authors, a fact, a time and a vector of 768 numbers, made by a model of 384 numbers and written twice with a little noise; 100 questions
- Passes and statistic: 100 questions, 5 untimed first, up to three rounds; the slowest median and 95th percentile of the rounds. A statement without a value is asked 10 times; one statement at a time
- Resources: the default read session, 16 MiB of memory, with its time limit of 5 s per statement off; all cores available, and a statement uses one
- Storage: ext4 on a local NVMe disk; the store lay in the page cache of the operating system
- Comparison: not applicable: a first measurement
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| `COUNT(*)` of a word in 54 notes (`rare_count`) | 2.10; 3.65 | ms; ms | none: first measurement |
| the ten newest with it (`rare_rows`) | 2.44; 7.23 | ms; ms | none: first measurement |
| `COUNT(*)` of a word in 23,490 notes (`common_count`) | 49.0; 85.5 | ms; ms | none: first measurement |
| the ten newest with it (`common_rows`) | 168.4; 2,665 | ms; ms | none: first measurement |
| `COUNT(*)` of a word in some 183,000 notes (`everywhere_count`) | 2.99; 3.94 | ms; ms | none: first measurement |
| the ten newest with it (`everywhere_rows`) | 1,733; 2,286 | ms; ms | none: first measurement |
| `COUNT(*)` of `the`, in 962,100 notes (`the_count`) | 3.03; 3.09 | ms; ms | none: first measurement |
| the ten newest with it (`the_rows`) | 2,402; 2,416 | ms; ms | none: first measurement |
| `COUNT(*)` of a word in some 183,000 notes, in the newer half of the table (`later_count`) | 1,739; 2,277 | ms; ms | none: first measurement |
| the ten newest with it there (`later_rows`) | 1,714; 2,277 | ms; ms | none: first measurement |
| the ten newest with a phrase of two frequent words (`phrase_rows`) | 6,517; 6,590 | ms; ms | none: first measurement |

The same without a word index, what a user had before `@@`. It finds the letters, not the word, so it also gives other rows:

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| `COUNT(*)` with `LIKE '%word%'`, a word in some 183,000 notes (`like_count`) | 2,495; 2,709 | ms; ms | none: first measurement |
| the ten newest with it (`like_rows`) | 2,522; 2,645 | ms; ms | none: first measurement |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- The number of notes with a word is the median of the words asked for. The word index names the rows to read for a word in at most 50,000 notes; past that the table is walked and only the rows with the word are read. Asked once for each of 100 words, the ten newest took 69 to 357 ms for a word in 10,962 to 49,374 notes, and 1.6 to 2.9 s for a word in 51,480 to 187,920. So the 95th percentile of `common_rows` is that of the more frequent words.
- A phrase of frequent words takes longer than the 2.5 s in which `LIKE` reads every text: the index does not know places, so the texts of the 123,786 notes with both words were read and searched.
- The table has no index on the time the newest are asked by, so the ten newest are sorted out of all rows found.
- Times with writes arriving meanwhile, and with the store outside the page cache, were not measured.
- Each text stands in the store 18 times, so the rows with a word are spread evenly over the table and over time.
