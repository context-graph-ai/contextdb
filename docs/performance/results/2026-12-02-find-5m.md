# Performance result: find time at 5,000,000 sightings on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "As a store grows, a vector search stays within the time the product promises". No figure promised.
- Counted test that guards it: none yet at 5,000,000 vectors. `a_million_sightings_are_found_with_the_recorded_work_recall_and_length` (`v2/contextdb/tests/find_at_scale.rs`) holds the counted work at 1,000,000.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: lines `sightings_5000000_*` of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`, which runs `measure sightings 5000000 <folder>` and then `measure bound 5000000 <folder>/built`
- Data: 5,000,000 generated sightings of 768 numbers in one partition, loaded, sealed and grouped, then reopened; 100 questions, eighty of stored subjects and twenty of subjects never stored; recall is the share of the recorded true ten nearest found
- Passes and statistic: one run; p50 and p95 as the lines print them; threads: 1
- Resources: engine memory limit: 1,073,741,824 bytes in the find sessions (the `_session` lines), threads 1; no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: build rustflags none; popcount counting; index reader limit 1,073,741,824 bytes; index threads 1; search mode as named in each row; bound distance 0.5

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| exact, p50 and p95 | 1,184.826 and 1,203.366 | ms | 1,145.028 and 1,191.765, 2026-12-01 |
| indexed, p50, p95 and recall | 2.152, 159.223 and 1.0000 (100 of 100) | ms | 2.055, 162.177 and 1.0000, 2026-12-01 |
| automatic, p50, p95 and recall | 2.174, 159.055 and 1.0000 (100 of 100) | ms | 2.050, 162.114 and 1.0000, 2026-12-01 |
| mean vectors compared: indexed and automatic; exact | 367,269.1; 5,000,461.7 | vectors | 354,743.9; 5,000,568.4, 2026-12-01 |
| first automatic search after open | 3.904 | ms | 7.166, 2026-12-01 |
| `bound_auto_with` (bound distance 0.5, automatic): p50 and p95; refused | 1.359 and 12.915; 0 statements | ms | 1.643 and 17.377; 0, 2026-12-01 |
| `bound_auto_with`, as printed | stored right 80 of 80 against 76; never right 20 of 20 against 19; exact rows held 100.0 in 100 against 95 | as printed | the same, 2026-12-01 |
| `bound_auto_without`: p50 and p95; refused | 2.098 and 154.383; 0 statements | ms | 2.058 and 160.650; 0, 2026-12-01 |
| `bound_indexed_with`: p50 and p95; its stored right, never right, exact rows held | 1.370 and 12.611; 80 of 80 against 76, 20 of 20 against 19, 100.0 in 100 against 95 | ms | 1.373 and 16.738; the same counts, 2026-12-01 |
| `bound_indexed_without`: p50 and p95 | 2.138 and 156.014 | ms | 2.185 and 161.161, 2026-12-01 |
| load | 231.2 | s | 238.0, 2026-12-01 |
| sealed, 1 cycle | 0.0 | s | 0.0, 2026-12-01 |
| grouped, 1 partition; cycles | 1,912.4; 7,501 cycles | s | 2,072.8; 7,818 cycles, 2026-12-01 |
| the store | 26,112.0 MiB; 1.78 times its data | MiB | 26,112.0 MiB; 1.78, 2026-12-01 |
| open of the reopened store; its anonymous memory | 0.148 ms; 10.3 MiB | ms; MiB | 0.116 ms; 18.4 MiB, 2026-12-01 |

## Limitations

- Indexed search at 5,000,000 vectors has a p95 of 159.223 ms against a p50 of 2.152 ms; the exact search is 1,203.366 ms at p95.
- The "against" numbers in the bound rows are the least counts the program accepts: 76 of the 80 stored subjects, 19 of the 20 never stored, 95 exact rows held in 100.
- One run on one machine; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
