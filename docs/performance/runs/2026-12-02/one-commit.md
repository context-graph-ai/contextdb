# Performance result: the cost of one commit on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "Rows, relationships, vectors and the index state built from them commit together or not at all". No figure promised for its speed.
- Counted test that guards it: `a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing` and `a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together` (`v2/contextdb/tests/crash/main.rs`) stop the process at every storage call of a commit and check that all of it or none of it is there.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the `readme_*` lines of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: 20,000 notes of 1.6 KB, one commit per row
- Passes and statistic: one run; as printed; threads: 1
- Resources: no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| 20,000 commits of one row (`readme_insert`) | 29.4 | s | 30.2, 2026-12-01 |
| the store they leave (`readme_store_size`) | 2.0 | MiB | 2.0, 2026-12-01 |
| open of that store (`readme_open`) | 1.240 | ms | 1.200, 2026-12-01 |
| idle anonymous memory (`readme_idle_rss_anon`) | 1.1 | MiB | 1.0, 2026-12-01 |
| a count of all rows (`readme_count_star`); rows examined | 0.099 ms; 0 | ms; rows | 0.099 ms; 0, 2026-12-01 |

## Limitations

- The time is of this machine only; no timed figure is a promise.
- One run. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
