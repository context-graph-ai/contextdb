# Performance result: find time at 1,000,000 vectors on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "As a store grows, a vector search stays within the time the product promises". No figure promised.
- Counted test that guards it: `a_million_sightings_are_found_with_the_recorded_work_recall_and_length` (`v2/contextdb/tests/find_at_scale.rs`, release build, nightly) holds the vectors compared, the questions whose ten hold all of exact search's ten, and the data file's length at 1,000,000 generated sightings.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: lines `synthetic_1000000_*`, `sightings_1000000_*` and `sightings_1000000_contexts_{1,8,64}_*` of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: 1,000,000 generated vectors of 768 numbers (random near centroids, `synthetic`) and 1,000,000 generated sightings (tracks of ten whose appearance drifts), one partition each, loaded, sealed and grouped before searching; the last rows spread the sightings over 1, 8 and 64 contexts; 100 questions; recall is the share of the recorded true ten nearest found
- Passes and statistic: one run; p50 and p95 as the lines print them; threads: 1
- Resources: engine memory limit: 1,073,741,824 bytes in the find sessions, threads 1; no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: build rustflags none; popcount counting; index reader limit 1,073,741,824 bytes; index threads 1; search mode as named in each row

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| generated, exact, p50 and p95 | 232.152 and 234.539 | ms | 238.088 and 241.687, 2026-12-01 |
| generated, indexed, p95 and recall | 1.424 and 1.0000 (100 of 100) | ms | 1.483 and 1.0000, 2026-12-01 |
| generated, automatic, p95 and recall | 1.254 and 1.0000 (100 of 100) | ms | 1.297 and 1.0000, 2026-12-01 |
| generated, first automatic search after open | 3.119 | ms | 3.059, 2026-12-01 |
| sightings, exact, p50 and p95 | 225.663 and 230.365 | ms | 221.140 and 235.063, 2026-12-01 |
| sightings, indexed, p50, p95 and recall | 0.905, 29.375 and 1.0000 (100 of 100) | ms | 0.919, 30.734 and 1.0000, 2026-12-01 |
| sightings, automatic, p50, p95 and recall | 0.907, 28.300 and 1.0000 (100 of 100) | ms | 0.916, 30.096 and 1.0000, 2026-12-01 |
| sightings, mean vectors compared: indexed and automatic; exact | 73,170.6; 1,000,360.1 | vectors | 73,001.4; 1,000,378.2, 2026-12-01 |
| sightings, first automatic search after open | 2.119 | ms | 2.591, 2026-12-01 |
| sightings, `find_own_grouped_found` at limit 1 and limit 10, as printed | 100 of 100 and 100 of 100 (the `exact` lines: 100 of 100 and 100 of 100) | questions | the same, 2026-12-01 |
| sightings over 1 context, one context, indexed, p95 and recall | 36.572 and 1.0000 (100 of 100) | ms | 38.836 and 1.0000, 2026-12-01 |
| sightings over 1 context, all contexts, indexed, p95 and recall | 34.009 and 1.0000 (100 of 100) | ms | 37.245 and 1.0000, 2026-12-01 |
| sightings over 8 contexts, one context, exact; indexed, p95 | 20.858; 4.333 (recall 1.0000, 100 of 100) | ms | 20.807; 4.358 (1.0000), 2026-12-01 |
| sightings over 8 contexts, all contexts, indexed, p95 and recall | 47.923 and 1.0000 (100 of 100) | ms | 51.361 and 1.0000, 2026-12-01 |
| sightings over 64 contexts, one context, exact; indexed, p95 | 3.031; 1.121 (recall 1.0000, 100 of 100) | ms | 2.892; 1.068 (1.0000), 2026-12-01 |
| sightings over 64 contexts, all contexts, indexed, p95 and recall | 74.018 and 1.0000 (100 of 100) | ms | 74.373 and 1.0000, 2026-12-01 |
| load of 1,000,000 generated vectors | 38.6 | s | 48.1, 2026-12-01 |
| load of 1,000,000 sightings | 39.1 | s | 41.5, 2026-12-01 |

## Limitations

- The p95 of the sightings searches is far above their p50 (indexed 29.375 against 0.905 ms), on both revisions; the tail is not explained here. Over all 64 contexts the indexed p95 is 74.018 ms and exact is 227.567 ms.
- One run on one machine; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed. Recall is over 100 questions.
