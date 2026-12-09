# Performance result: store sizes against their data on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "After maintenance, a store that has been written to and expired for any length of time takes at most twice the bytes of the data it holds now. ... The engine reports how much disk each table takes and how much free space the store holds."
- Counted test that guards it: `a_store_with_twelve_indexes_stays_under_twice_its_bytes_and_under_its_recorded_size` and `two_hundred_rows_of_50_000_byte_indexed_values_make_a_store_smaller_than_twice_their_bytes` (`v2/contextdb/tests/long_keys.rs`) guard freshly loaded stores; `a_season_stays_level` (`v2/contextdb/tests/performance_bars.rs`) holds a store's file at or under twice the bytes put in after each of eight turnovers of a fixed clock, with the maintenance cycle's compaction moving at most 256 pages a cycle. None yet for the report of disk per table and free space, which the engine does not make.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC; the 10,000,000 and 20,000,000 rows 00:45 to 07:51 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the `*_store_size` and `*_size_over_held` lines of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`; the 10,000,000 and 20,000,000 rows as in [their result](2026-12-02-find-10m-20m.md). The store at rest of 20,000,000 sightings was taken on a copy of the store, opened and given maintenance cycles until the compaction pass had run; that is not a command of the program
- Data: as named in each row; a store's size is the bytes of every file in its folder after it was closed; "times its data" is that size over the bytes the store holds
- Passes and statistic: one run; sizes as the lines print them
- Resources: no limit on the process, with all 16 cores and 59 GiB of memory available; the imports under a limit of 6 GiB of memory with no swap, which `v2/numbers.sh` sets itself; the 10,000,000 and 20,000,000 rows limited to 4 cores and 16 GiB of memory
- Storage: ext4 on a local NVMe disk, which also held the temporary folder
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: none

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| 62,447 commands (138,084 rows, 70,944 of them events) | 270.9 MiB, 1.59 | MiB; times its data | 257.3 MiB, 1.51, 2026-12-01 |
| 100,008 passages, grouped | 512.3 MiB, 1.72 | MiB; times its data | 514.8 MiB, 1.73, 2026-12-01 |
| the declared-find store of 100,008 passages | 562.4 MiB, 1.83 | MiB; times its data | 565.9 MiB, 1.84, 2026-12-01 |
| 165,855 passages | 884.1 MiB, 1.79 | MiB; times its data | 888.5 MiB, 1.80, 2026-12-01 |
| 173 session files | 212.6 MiB, 0.62 | MiB; times its data | 214.5 MiB, 0.62, 2026-12-01 |
| 1,000,000 generated vectors, sealed (4,034.0 MiB) and grouped | 5,073.3 MiB, 1.73 | MiB; times its data | 5,087.2 MiB, 1.73 (sealed 4,096.0), 2026-12-01 |
| 1,000,000 sightings, sealed (4,034.0 MiB) and grouped | 5,072.1 MiB, 1.73 | MiB; times its data | 5,087.2 MiB, 1.73 (sealed 4,096.0), 2026-12-01 |
| 5,000,000 sightings, sealed (20,167.0 MiB) and grouped | 26,112.0 MiB, 1.78 | MiB; times its data | 26,112.0 MiB, 1.78 (sealed 20,167.5), 2026-12-01 |
| 10,000,000 sightings, sealed (40,333.0 MiB) and grouped | 52,096.3 MiB, 1.77 | MiB; times its data | 52,192.0 MiB, 1.78 (sealed 40,333.0), 2026-12-01 |
| 20,000,000 sightings, sealed (80,665.0 MiB) and grouped: the store at rest, after the compaction pass | 83,583.0 MiB (87,643,131,904 bytes), 1.42, taken on a copy of the store, opened and given maintenance cycles until the compaction pass had run | MiB; times its data | 83,564.0 MiB, 1.42 (sealed 80,665.0), as the program read it, 2026-12-01 |
| 20,000 vectors (`vectors_20000_*`) | 42.5 MiB, 1.44 | MiB; times its data | 43.3 MiB, 1.47, 2026-12-01 |
| 10,000 vectors in one partition (`single_10000_*`), grouped; 11,588 passages | 53.0 MiB, 1.78; 51.1 MiB, 1.48 | MiB; times its data | 53.2 MiB, 1.79; 51.4 MiB, 1.49, 2026-12-01 |
| 100,008 passages imported | 536.3 MiB, 1.80 | MiB; times its data | 537.0 MiB, 1.80, 2026-12-01 |
| the same store after appending another 100,008 passages (`append_100008_*`) | 925.5 MiB, 1.55 | MiB; times its data | 926.8 MiB, 1.56, 2026-12-01 |
| the 8 GiB flat-open store (`opens_8589934592_*`), 1,904,500 rows | 7,868.0 MiB | MiB | 7,884.5 MiB (1,906,500 rows), 2026-12-01 |
| 20,000 notes of 1.6 KB, one commit each | 2.0 | MiB | 2.0, 2026-12-01 |
| a flip of 10,045 rows' current flag: bytes written; the store before and after three flips | 3.6 MiB; 562.4 MiB and 562.4 MiB | MiB | 3.6 MiB; 565.9 MiB and 565.9 MiB, 2026-12-01 |

## Limitations

- `measure sightings` reads `store_size` when maintenance first reports no work left. The compaction pass is due at most once a minute, so on a store whose build leaves much free space the size read depends on when the build ends. For 20,000,000 sightings the program read 100,394.8 MiB, 1.71 times its data, before the pass was due; the parent revision's build happened to end after a pass was due.
- The camera smoke of 60 s reports stores of 1.47 to 2.09 times their data; it did not run a store through a full retention period ([camera smoke](2026-12-02-camera-smoke.md)).
- Not measured: how much disk each table takes and how much free space the store holds (the engine does not report them); the twice-live-data promise over weeks.
- No timed figure here; sizes are of this machine's filesystem only.
