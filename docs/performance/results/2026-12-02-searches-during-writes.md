# Performance result: searches while writes arrive on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "When new vectors arrive faster than maintenance keeps up with them, searches are protected and the writer is slowed. ... a search made in the middle of it stays fast."
- Counted test that guards it: `the_worker_runs_cycles_until_nothing_is_left` and `sealing_advances_only_when_asked_and_in_bounded_cycles` (`v2/contextdb/tests/vectors_maintenance.rs`) guard automatic progress and bounded sealing; `a_reader_does_the_same_counted_work_early_and_late_while_a_writer_never_stops` (`v2/contextdb/tests/readers.rs`) holds the rows read and vectors compared by a reader's search the same while a writer commits. None yet for the complete overlapping-write latency promise.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: lines `import_100008_find_*` and `sightings_1000000_contexts_{1,8,64}_find_during_backfill_*` of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`
- Data: a 100,008-passage import with searches taken during it (and 100 taken afterwards, `idle`); and 1,000,000 sightings over 1, 8 and 64 contexts with searches taken while the index was being built (`backfill`)
- Passes and statistic: one run; p50 and p95 over the searches the lines count; threads: 1
- Resources: engine memory limit: 1,073,741,824 bytes in the find sessions (the `_session` lines), threads 1; the import under a limit of 6 GiB of memory with no swap, which `v2/numbers.sh` sets itself; otherwise no limit, with all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: which search mode the searches during the import and the backfill ran in is not recorded in the lines

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| searches during the import of 100,008 passages (1,510 searches), p50 and p95 | 7.208 and 23.910 | ms | 10.174 and 22.879 (1,558 searches), 2026-12-01 |
| searches after the import (100 searches), p50 and p95 (`find_idle`) | 110.077 and 112.220 | ms | 121.876 and 125.194, 2026-12-01 |
| the import itself | 15.2 s wall; 6,563 rows per second; 0 statements refused | s | 15.6 s; 6,420 rows per second; 0, 2026-12-01 |
| searches during the build of the index over 1 context (1,314 searches; backfill 192.7 s, 818 cycles), p50 and p95 | 206.353 and 211.071 | ms | 210.378 and 221.448 (1,345 searches; 197.2 s, 818 cycles), 2026-12-01 |
| the same over 8 contexts (780 searches; backfill 127.9 s, 91 cycles) | 217.862 and 229.496 | ms | 207.602 and 213.865 (847 searches; 131.0 s, 91 cycles), 2026-12-01 |
| the same over 64 contexts (520 searches; backfill 104.4 s, 23 cycles) | 236.040 and 237.951 | ms | 213.330 and 221.157 (593 searches; 108.8 s, 23 cycles), 2026-12-01 |
| camera smoke, 60 s: `camera_500_60_writer_lag_max`, as printed | 0.000 | ms | 0.000, 2026-12-01 |

## Limitations

- The searches taken during the index build took 206.353 to 236.040 ms at the p50 and 211.071 to 237.951 ms at the p95, about the time the exact searches over all contexts of the same stores took (p95 218.787 to 228.712 ms in [the 1,000,000-vector result](2026-12-02-find-1m.md)); once the index is built the same searches take 0.236 to 8.078 ms at the p50. **This measurement does not show a search staying fast while a million-vector index is built;** it shows searches answered at exact speed meanwhile, on both revisions.
- The searches after the 100,008-passage import took 110.077 ms at the p50, slower than the searches taken during it (7.208 ms), on both revisions; the cause was not looked for.
- The camera smoke ran 60 s, not a day, and its writer lag of 0.000 ms is of that run only.
- One run; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
