# Performance result: import and load rates on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "A large import therefore runs only as fast as maintenance keeps up." No figure promised.
- Counted test that guards it: `the_worker_runs_cycles_until_nothing_is_left` (`v2/contextdb/tests/vectors_maintenance.rs`) and `a_cycle_reads_no_row_to_seal_or_pack` (`v2/contextdb/tests/cycle_work.rs`) guard progress and sealing work; `imports_and_one_row_commits_keep_their_counted_write_bounds` (`v2/contextdb/tests/performance_bars.rs`) holds the 4 KiB units written and the syncs of imports to fixed bounds. None yet for the complete paced-import promise.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the `import_*`, `append_*`, load and maintenance lines of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: as named in each row; the passages are 100,008 real search passages of 768 numbers each
- Passes and statistic: one run; wall time and rows per second as the lines print them; the import of 100,008 passages is printed twice (the first with searches taken during it), both shown
- Resources: the import lines run under a limit of 6 GiB of memory with no swap, which `v2/numbers.sh` sets itself; the cgroup peaks are the lines' own; `million_rows_load` runs under an engine limit of 64 MiB; otherwise no limit, with all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: import from the larger passage dump

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| import of 10,000 passages | 0.4 s; 23,036 rows per second; 0 statements refused | s | 0.4 s; 23,070 rows per second; 0, 2026-12-01 |
| import of 100,008 passages, with searches taken during it | 15.2 s; 6,563 rows per second; 0 statements refused | s | 15.6 s; 6,420 rows per second; 0, 2026-12-01 |
| import of 100,008 passages, the second printing | 15.0 s; 6,648 rows per second; 0 statements refused | s | 15.3 s; 6,536 rows per second; 0, 2026-12-01 |
| memory of the 100,008-passage import: memory used peak; resident peak; cgroup peak | 21.5 MiB; 219.9 MiB; 734.8 MiB (second printing: 21.4, 37.8 and 551.0) | MiB | 21.4; 211.6; 727.3 (second: 21.6, 37.3 and 550.5), 2026-12-01 |
| append of another 100,008 passages after it | 15.8 s; 6,315 rows per second; 0 statements refused; memory used peak 404.6 MiB; resident peak 287.3 MiB; cgroup peak 1,212.1 MiB | s | 16.2 s; 6,168 rows per second; 0; 404.6; 288.0; 1,213.7, 2026-12-01 |
| 100,008 passages loaded (`passages_100008_load`) | 3.5 | s | 3.5, 2026-12-01 |
| 138,084 rows of 62,447 commands loaded | 15.5 | s | 15.4, 2026-12-01 |
| 1,000,000 sightings loaded | 39.1 | s | 41.5, 2026-12-01 |
| those sightings sealed, 1 cycle | 0.0 | s | 0.0, 2026-12-01 |
| those sightings grouped | 223.7 (1,078 cycles) | s | 238.6 (1,121 cycles), 2026-12-01 |
| 1,000,000 generated vectors loaded | 38.6 | s | 48.1, 2026-12-01 |
| those vectors sealed, 1 cycle | 0.0 | s | 0.0, 2026-12-01 |
| those vectors grouped | 258.7 (1,164 cycles) | s | 262.5 (1,163 cycles), 2026-12-01 |
| 5,000,000 sightings loaded; sealed; grouped | 231.2; 0.0; 1,912.4 (7,501 cycles) | s | 238.0; 0.0; 2,072.8 (7,818 cycles), 2026-12-01 |
| 1,000,000 small rows loaded (`million_rows_load`), under a 64 MiB limit | 4.6 | s | 4.5, 2026-12-01 |
| 173 session files, 150,756 rows loaded | 3.6 | s | 4.9, 2026-12-01 |

## Limitations

- No pacing figure: the lines do not say how far the writer was slowed.
- One run; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
