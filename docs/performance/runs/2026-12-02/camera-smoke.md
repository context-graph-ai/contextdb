# Performance result: a camera-day smoke of 60 seconds on a 16-core desktop-class machine, 2026-12-02

## Promise

- Promise, in the product's words: "Once a table's retention period is full and old rows expire as fast as new ones arrive, the store stays level however long it runs without a restart: the disk it takes, the memory its process holds and the work a search does stop growing."
- Counted test that guards it: `a_season_stays_level` (`v2/contextdb/tests/performance_bars.rs`) runs eight turnovers of a fixed clock and holds the file's size at or under twice the bytes put in, its drift under one tenth, the statement peak equal, and the vectors compared by a fixed find within one tenth. It does not run for months.

## Measurement

- Date: 2026-12-02 (2026-12-01 23:15 to 2026-12-02 00:43 UTC); revision measured: the commit that adds this file; its parent is `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and its storage library is contextdb-redb 1.0.0+redb.5.0.0 at `2d0cda11f7fa60d08b676389a8ffa49440513ed5`
- Program and command: the `camera_500_60_*` lines of `NUMBERS_LARGE=1 IMPORT=<dump> CAMERA_SECONDS=60 PASSAGES=<dump>:<answers> PASSAGES_LARGE=<dump>:<answers> PASSAGES_LARGER=<dump>:<answers> SESSIONS=<folder>:<list file>:173 v2/numbers.sh`, which runs `measure camera 500 60 <folder>`. **The camera day ran 60 s as a smoke, not 86,400 s. The 24-hour soak is not measured.**
- Data: 500 rows a second, a turnover period of 7 s; nine turnovers (0 to 8) in 60.0 s of wall time
- Passes and statistic: one run; values as the lines print them at each turnover; three more runs of this revision and eight of the parent revision for the size at turnover 0 (Limitations)
- Resources: no limit on the process; all 16 cores and 59 GiB of memory available
- Storage: ext4 on a local NVMe disk, which also held the temporary folder; cache state not recorded
- Comparison: baseline `315bb9cf2bc657ff10837a9f9e016ff252bab52e`, measured on 2026-12-01; candidate the commit that adds this file; same fixtures, machine and limits
- Machine: AMD Ryzen 9 9955HX, 16 cores and 32 threads, 59 GiB of memory (a desktop-class build machine, with no other build or measurement on it during the measurement); operating system: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic; Rust toolchain: 1.94.0, the version `rust-toolchain.toml` pins; user's machine: no
- Settings that can change the result: `CAMERA_SECONDS=60`

## Figures

| Row | Figure | Unit | Previous figure and its date |
|---|---|---|---|
| turnover 0: live rows; store; times its data; memory used; resident; a find | 3,430; 21.2 MiB; **2.09, outside the bar of 2.00**; 10.8 MiB; 22.2 MiB; 0.718 ms (34 rows read, 3,454 vectors compared) | rows; MiB; ms | 3,412; 20.1 MiB; 1.99; 10.8 MiB; 22.0 MiB; 0.716 ms (34 rows, 3,436 vectors), 2026-12-01 |
| turnover 1 | 6,930; 32.4 MiB; 1.58; 10.8 MiB; 21.4 MiB; 3.428 ms (128 rows, 6,966 vectors) | as above | 6,912; 32.7 MiB; 1.60; 10.8 MiB; 21.1 MiB; 3.659 ms (152 rows, 6,948 vectors), 2026-12-01 |
| turnover 2 | 10,430; 46.7 MiB; 1.51; 10.8 MiB; 21.9 MiB; 5.476 ms (137 rows, 10,475 vectors) | as above | 10,412; 47.1 MiB; 1.53; 10.8 MiB; 21.4 MiB; 4.895 ms (162 rows, 10,458 vectors), 2026-12-01 |
| turnover 3 | 13,930; 63.2 MiB; 1.53; 10.8 MiB; 20.6 MiB; 7.554 ms (147 rows, 13,985 vectors) | as above | 13,912; 63.8 MiB; 1.55; 10.8 MiB; 19.6 MiB; 6.594 ms (172 rows, 13,968 vectors), 2026-12-01 |
| turnover 4 | 17,430; 75.8 MiB; 1.47; 10.8 MiB; 21.7 MiB; 8.399 ms (156 rows, 17,494 vectors) | as above | 17,412; 76.5 MiB; 1.48; 10.8 MiB; 21.2 MiB; 7.842 ms (181 rows, 17,477 vectors), 2026-12-01 |
| turnover 5 | 20,930; 91.0 MiB; 1.47; 10.8 MiB; 20.1 MiB; 10.759 ms (158 rows, 20,996 vectors) | as above | 20,912; 91.8 MiB; 1.48; 10.8 MiB; 21.5 MiB; 9.126 ms (183 rows, 20,979 vectors), 2026-12-01 |
| turnover 6 | 24,430; 109.1 MiB; 1.51; 10.8 MiB; 20.1 MiB; 11.707 ms (159 rows, 24,497 vectors) | as above | 24,412; 103.6 MiB; 1.43; 10.8 MiB; 21.5 MiB; 10.736 ms (184 rows, 24,480 vectors), 2026-12-01 |
| turnover 7 | 27,930; 123.2 MiB; 1.49; 10.8 MiB; 20.1 MiB; 13.799 ms (160 rows, 27,998 vectors) | as above | 27,912; 124.3 MiB; 1.50; 10.8 MiB; 21.6 MiB; 12.705 ms (185 rows, 27,981 vectors), 2026-12-01 |
| turnover 8 | 31,430; 139.1 MiB; 1.49; 10.8 MiB; 20.1 MiB; 14.617 ms (164 rows, 31,502 vectors) | as above | 31,412; 140.3 MiB; 1.51; 10.8 MiB; 20.4 MiB; 14.255 ms (189 rows, 31,485 vectors), 2026-12-01 |
| last turnover over first: store; memory used; vectors compared by a find | 4.29 times; 1.00 times; 4.52 times | times | 4.29 times; 1.00 times; 4.53 times, 2026-12-01 |
| statements refused; wall; longest writer lag; worker busy | 0 statements; 60.0 s; 0.000 ms; 0.002 cores | as printed | the same, 2026-12-01 |
| page slack ratio at turnovers 1 to 8 | 0.11030438109842744, 0.08819538579051553, 0.07648894219586544, 0.06927878044540947, 0.06385650056526505, 0.06043738639458602, 0.05791211502249651, 0.05602282038903193 (turnover 0: 0.17147404419176945) | ratio | 0.111030695424206, 0.08866461704949376, 0.0768929856482389, 0.06960061271728117, 0.06412213959026829, 0.06066365561438469, 0.058109998441396506, 0.05619781653161639 (turnover 0: 0.17287126344545942), 2026-12-01 |
| pages compacted by a cycle, turnovers 0 to 8 | 0 at every turnover; the compaction free ratio printed NaN at turnovers 0 to 8 | pages | the same, 2026-12-01 |

## Limitations

- **The store at turnover 0 is 2.09 times its data, outside the bar of 2.00.** The parent revision read 1.99 in its main measurement. At the moment it is read, the store of this revision is one growth step (about 1.1 MiB) larger: 21.2 MiB against 20.1 MiB. Three more runs of this revision read 2.10, 2.10 and 1.99 (21.2, 21.2 and 20.0 MiB); eight more runs of the parent read 20.1 MiB each time, 2.00 six times, 2.01 once and 2.02 once.
- **This run does not show the store staying level.** Live rows grew at every turnover (3,430 to 31,430), the store grew 4.29 times and the vectors a find compares grew 4.52 times; live rows were still growing at the last turnover. Only memory used stayed level (10.8 MiB at every turnover, 1.00 times).
- The 86,400 s camera day was not run; the 24-hour soak is not measured, and months are not measured.
- One run of the main measurement; no timed figure is a promise. Two runs of the parent line, at `315bb9cf2bc657ff10837a9f9e016ff252bab52e` and `eb0d71834996cbe07193ced82f0b15a2b641d60d`, one commit apart and with the same storage library, differed by a median of 2.3 % and at most 7.0 % across the 79 search rows both printed.
