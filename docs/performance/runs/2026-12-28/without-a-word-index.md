# Performance result: searches, commits and size of a store without a word index, before and after word search on a 16-core desktop-class machine, 2026-12-28

## Promise

- Promise, in the product's words: "As a store grows, a vector search stays within the time the product promises." and "Rows, relationships, vectors and the index state built from them commit together or not at all." No figure promised for either time
- Counted test that guards it: `a_million_sightings_are_found_with_the_recorded_work_recall_and_length` (`crates/contextdb/tests/operation_counts/vectors/find_at_scale.rs`) and `a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing` (`crates/contextdb/tests/crash/main.rs`)

## Measurement

- Date: 2026-12-28; revision measured: the commit that adds this page; only a line of `EXPLAIN` and pages of text differ
- Program and command: the `notes` example at both revisions: `notes make <data> 1037484 <store>` at the one before, then in turn `notes ask <data> <store> nearest who_else by_key` and `notes ask <data> <store> nearest_then_time`, three times each, and `notes save <data> <store> <scratch>`, eight times each
- Data: 1,037,484 notes of 768 bytes on average: 57,638 English texts of a public set on finance, each stored 18 times. A note has a key, one of 64 Contexts, one of 200 authors, a fact, a time and a vector of 768 numbers, made by a model of 384 numbers and written twice with a little noise; 100 questions
- Passes and statistic: median of the runs' medians and of their 95th percentiles; 100 questions, and 7,000 commits; one statement at a time
- Resources: the default read session, 16 MiB of memory, with its time limit of 5 s per statement off; all cores available, and a statement uses one; the commits with the writer's default memory
- Storage: ext4 on a local NVMe disk; the store lay in the page cache of the operating system; the drive of the machine's data, the same for every store measured, where writing 4 KB to the end of a file and syncing it took 7.4 to 7.9 ms in the median, before, between and after the saves
- Comparison: baseline `bb4714d67d16b08a0525327a508dcae4afaf2248`; candidate the revision measured; one store, same machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Before | After | Unit | Previous figure and its date |
|---|---|---|---|---|
| the 5 nearest of all notes by one vector (`nearest`) | 3.24; 11.1 | 3.33; 11.2 | ms; ms | none on this data |
| the authors of the 500 nearest (`who_else`) | 22.9; 68.4 | 22.9; 68.4 | ms; ms | none on this data |
| one note by its key (`by_key`) | 0.027; 0.033 | 0.027; 0.034 | ms; ms | none on this data |
| the 10 nearest, and by time among equals (`nearest_then_time`) | 3.86; 13.8 | 3.85; 13.8 | ms; ms | none on this data |
| one note in its own commit | 2.14; 3.33 | 2.30; 3.34 | ms; ms | none on this data |
| bytes written for one note | 101,371 | 101,371 | bytes | none on this data |
| the store after 7,000 such commits | 5,822 | 5,822 | MiB | none on this data |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- The medians of the eight runs of saves lay between 1.43 and 2.33 ms before and between 2.13 and 2.33 ms after. A commit takes about 1.1 or about 2.3 ms in both programs, from one to the next.
- For `nearest_then_time` a first run of each program is left out: the store was then not yet in the page cache.
- Neither program reads a store of the other, because the record of an index now says of which kind it is. The program after was therefore built once more with a reader for the older record and nothing else changed, so that both read one store.
