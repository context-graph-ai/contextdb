# Performance result: find time at 100,000 real passages on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "As a store grows, a vector search stays within the time the product promises." No figure promised for the time or for recall.
- Counted test that guards it: `an_indexed_search_does_fewer_distance_evaluations_than_exact` (`v2/contextdb/tests/vectors_index.rs`) counts the vectors compared on a small store; `a_hundred_thousand_sightings_are_found_with_the_recorded_work_recall_and_length` (`v2/contextdb/tests/find_at_scale.rs`) holds the vectors compared, the questions whose ten hold all of exact search's ten, and the data file's length at 100,000 generated sightings to recorded numbers.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: lines `passages_100008_*` and `passages_165855_*` of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: 100,008 real search passages (and, in the last rows, 165,855), each a vector of 768 numbers and other columns, in eight partitions, sealed and grouped before searching; the ten nearest asked for, over one partition (`one`), several (`several`) or all (`all`); 100 questions; recall is the share of the recorded true ten nearest found, `all_ten` the questions that found all ten
- Passes and statistic: one run; p95 as the lines print it; threads: 1
- Resources: engine memory limit: 1,073,741,824 bytes in the find sessions (the `_session` lines), threads 1; no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: build rustflags none; popcount counting; index reader limit 1,073,741,824 bytes; index threads 1; search mode as named in each row

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| one partition, exact, p95 (`passages_100008_find_one_exact_p95`) | 2.225 | ms | 2.203, 2026-12-01 |
| one partition, indexed, p95 and recall | 1.286 and 1.0000 (100 of 100); mean vectors compared 11,390.6, exact 12,100.7 | ms | 1.459 and 1.0000, 2026-12-01 |
| one partition, automatic, p95 and recall | 2.229 and 1.0000 (100 of 100) | ms | 2.208 and 1.0000, 2026-12-01 |
| several partitions, exact, p95 | 5.674 | ms | 5.660, 2026-12-01 |
| several partitions, indexed, p95 and recall | 3.087 and 1.0000 (100 of 100) | ms | 3.576 and 1.0000, 2026-12-01 |
| several partitions, automatic, p95 and recall | 5.676 and 1.0000 (100 of 100) | ms | 5.669 and 1.0000, 2026-12-01 |
| all partitions, exact, p95 | 15.129 | ms | 14.708, 2026-12-01 |
| all partitions, indexed, p95 and recall | 7.776 and 0.9980 (98 of 100) | ms | 9.169 and 0.9980, 2026-12-01 |
| all partitions, automatic, p95 and recall | 43.295 and 0.9980 (98 of 100); rows read, median, 12,702 (exact: 170) | ms | 48.258 and 0.9980; 12,702 rows, 2026-12-01 |
| one partition, indexed, in a read session of 67,108,864 bytes, p95 and recall | 1.494 and 1.0000 (100 of 100) | ms | 3.094 and 1.0000, 2026-12-01 |
| several partitions, indexed, in 67,108,864 bytes, p95 and recall | 6.135 and 1.0000 (100 of 100) | ms | 11.321 and 1.0000, 2026-12-01 |
| all partitions, indexed, in 67,108,864 bytes, p95 and recall | 17.699 and 0.9980 (98 of 100) | ms | 24.074 and 0.9980, 2026-12-01 |
| 165,855 passages, one partition, exact, p95 | 3.357 | ms | 3.287, 2026-12-01 |
| 165,855 passages, one partition, indexed, p95 and recall | 1.824 and 0.9990 (99 of 100) | ms | 2.086 and 0.9990, 2026-12-01 |
| 165,855 passages, all partitions, exact, p95 | 25.169 | ms | 24.380, 2026-12-01 |
| 165,855 passages, all partitions, indexed, p95 and recall | 14.094 and 1.0000 (100 of 100) | ms | 16.260 and 1.0000, 2026-12-01 |
| 165,855 passages, all partitions, automatic, p95 and recall | 72.925 and 1.0000 (100 of 100); rows read, median, 18,991 | ms | 81.049 and 1.0000; 18,991 rows, 2026-12-01 |

## Limitations

- Automatic mode over all partitions reads 12,702 rows at the median where the exact search reads 170, on both revisions, and its p95 is above exact's.
- Recall of the all-partitions search at 100,008 passages is 0.9980 (98 of 100 questions found all ten) in indexed and automatic mode, on both revisions.
- One run; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
- Recall is over 100 recorded questions.
